package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "time/tzdata"

	"github.com/robfig/cron/v3"

	"dp2strm/pkg/config"
	"dp2strm/pkg/db"
	"dp2strm/pkg/proxy"
	"dp2strm/pkg/source/xc"
	"dp2strm/pkg/syncer"
)

func main() {
	syncOnce := flag.Bool("sync-once", false, "Execute a single sync pass and exit")
	dryRun := flag.Bool("dry-run", false, "Perform dry-run (log actions without modifying disk)")
	batchSize := flag.Int("batch-size", 0, "Limit maximum number of items to process in --sync-once (0 = unlimited)")
	flag.Parse()

	proxy.InitGlobalLogger()

	log.Println("==================================================")
	log.Println("           Fencerr (XC-First VOD Bridge)          ")
	log.Println("==================================================")

	cfg := config.LoadConfig()
	config.WarnDeprecatedEnvVars()

	if strings.TrimSpace(cfg.XCURL) == "" || strings.TrimSpace(cfg.XCUser) == "" || strings.TrimSpace(cfg.XCPassword) == "" {
		log.Println("[Warning] Incomplete XC configuration: ensure XC_URL, XC_USER, and XC_PASSWORD are set.")
	}

	// 1. Open SQLite database engine (auto-migrates legacy dp2strm.db -> fencerr.db and v1 -> v2 schema)
	dbPath := cfg.ResolveDBPath()
	database, err := db.Open(dbPath)
	if err != nil {
		log.Fatalf("[DB] Fatal: Failed to initialize SQLite database: %v", err)
	}
	defer database.Close()
	log.Printf("[DB] SQLite database online at: %s", dbPath)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var bgWg sync.WaitGroup
	defer bgWg.Wait()

	xcClient := xc.NewClient(cfg.XCURL, cfg.XCUser, cfg.XCPassword, cfg.XCStripLanguageTags)
	syncEngine := syncer.NewSyncer(cfg, xcClient, database)

	// Series VIP Activation Callback (runs immediately when an unactivated series is played)
	onActivation := func(seriesID int) error {
		log.Printf("[Activation] Fast stream resolution triggered for Series ID %d...", seriesID)
		actCtx, actCancel := context.WithTimeout(ctx, 25*time.Minute)

		unlock := syncEngine.BeginVIPActivation(actCtx, seriesID)
		episodes, changedEpKeys, st, err := syncEngine.ResolveSeriesStreamVariants(actCtx, seriesID, false)
		if err != nil {
			log.Printf("[Activation] Error resolving streams for Series ID %d: %v", seriesID, err)
			unlock()
			actCancel()
			return err
		}

		// Stream variants are committed in SQLite; unblock the 302 redirect immediately
		// and finish disk .strm creation + targeted Emby refresh asynchronously.
		bgWg.Add(1)
		go func() {
			defer bgWg.Done()
			defer actCancel()
			defer unlock()
			newEps, wErr := syncEngine.WriteActivatedSeriesFiles(st, episodes, changedEpKeys)
			if wErr != nil {
				log.Printf("[Activation] Error writing series disk files for Series ID %d: %v", seriesID, wErr)
			} else {
				log.Printf("[Activation] Series ID %d activated on disk (%d new episode .strm file(s)).", seriesID, newEps)
			}
			_ = database.RecordActivationAudit(seriesID, "vip")
			syncEngine.TriggerTargetedEmbySeriesRefresh(actCtx, seriesID)
		}()
		return nil
	}

	// 2. Start HTTP Playback Proxy Server (skipped during --sync-once --dry-run)
	proxyServer := proxy.NewServer(cfg, database, onActivation)
	proxyServer.SetMovieRediscoveryCallback(func(movieID int) (int, string, error) {
		log.Printf("[Proxy] Soft-deleted Movie ID %d played! Verifying/rediscovering upstream...", movieID)
		mCtx, mCancel := context.WithTimeout(ctx, 1*time.Minute)
		defer mCancel()
		return syncEngine.RediscoverMovie(mCtx, movieID)
	})
	proxyServer.SetSeriesRediscoveryCallback(func(seriesID int) (int, error) {
		log.Printf("[Proxy] Soft-deleted Series ID %d played! Verifying/rediscovering upstream...", seriesID)
		sCtx, sCancel := context.WithTimeout(ctx, 2*time.Minute)
		defer sCancel()
		return syncEngine.RediscoverSeries(sCtx, seriesID)
	})
	if healer := syncEngine.Healer(); healer != nil {
		proxyServer.SetPlaybackCallback(healer.ObservePlayback)
	}
	proxyServer.SetSyncCallback(func() error {
		bgWg.Add(1)
		defer bgWg.Done()
		return syncEngine.StageCatalog(ctx)
	})
	if embyClient := syncEngine.EmbyClient(); embyClient != nil {
		proxyServer.SetEmbyStatusCallback(embyClient.StatusSnapshot)
	}
	proxyServer.SetShardStatusCallback(syncEngine.ShardStatusSnapshot)

	proxyStarted := !(*syncOnce && *dryRun)
	if proxyStarted {
		proxyServer.Start()
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	stopProxy := func() {
		if !proxyStarted {
			return
		}
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer shutdownCancel()
		_ = proxyServer.Stop(shutdownCtx)
	}

	if *syncOnce {
		log.Println("[Main] Executing single XC sync pass...")
		if err := syncEngine.RunOnce(ctx, *dryRun, *batchSize); err != nil {
			log.Printf("[Main] Error during sync pass: %v", err)
		}
		cancel()
		stopProxy()
		log.Println("[Main] Single sync pass completed. Exiting.")
		return
	}

	// 3. Daemon Mode Execution
	go func() {
		<-sigChan
		log.Println("[Main] Shutdown signal received. Stopping Fencerr...")
		cancel()
		stopProxy()
	}()

	loc, err := time.LoadLocation(cfg.TZ)
	if err != nil {
		log.Printf("[Main] Warning: Could not load timezone %q (%v). Defaulting to UTC.", cfg.TZ, err)
		loc = time.UTC
	}
	log.Printf("[Main] Daemon active. Timezone: %s", loc.String())

	if !cfg.SkipStartupSync {
		syncEngine.DeferStartupReconcile()
	}
	syncEngine.StartWorkers(ctx)
	defer syncEngine.StopWorkers()

	if !cfg.SkipStartupSync {
		log.Println("[Main] Executing initial startup XC catalog staging pass...")
		if err := syncEngine.StageCatalog(ctx); err != nil {
			log.Printf("[Main] Error during initial staging pass: %v", err)
		}
		syncEngine.SignalInitialStageComplete()
	} else {
		log.Println("[Main] SKIP_STARTUP_SYNC enabled. Skipping initial catalog staging pass.")
	}

	if cfg.SyncCron != "" {
		cronRunner := cron.New(cron.WithLocation(loc))
		_, err := cronRunner.AddFunc(cfg.SyncCron, func() {
			log.Printf("[Main] Cron schedule %q triggered (Time: %s). Executing catalog staging pass...", cfg.SyncCron, time.Now().In(loc).Format(time.RFC3339))
			if err := syncEngine.StageCatalog(ctx); err != nil {
				log.Printf("[Main] Error during scheduled staging pass: %v", err)
			}
		})
		if err == nil {
			cronRunner.Start()
			defer cronRunner.Stop()
			log.Printf("[Main] Scheduled cron active: %q (Timezone: %s)", cfg.SyncCron, loc.String())

			<-ctx.Done()
			log.Println("[Main] Context cancelled. Exiting daemon.")
			return
		}
		log.Printf("[Main] Warning: Failed to parse SYNC_CRON %q (%v). Falling back to interval ticker.", cfg.SyncCron, err)
	}

	syncInterval := cfg.SyncInterval
	if syncInterval <= 0 {
		syncInterval = 4 * time.Hour
	}
	log.Printf("[Main] Scheduled catalog staging ticker active every: %v", syncInterval)
	ticker := time.NewTicker(syncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("[Main] Context cancelled. Exiting daemon.")
			return
		case <-ticker.C:
			log.Println("[Main] Ticker fired. Executing scheduled catalog staging pass...")
			if err := syncEngine.StageCatalog(ctx); err != nil {
				log.Printf("[Main] Error during scheduled staging pass: %v", err)
			}
		}
	}
}
