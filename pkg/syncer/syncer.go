package syncer

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/emby"
	"dp2strm/pkg/models"
	"dp2strm/pkg/source/xc"
)

// Syncer coordinates XC catalog staging, unified queue workers, drip auto-activation,
// disk reconciliation, and Emby indexing & healing.
type Syncer struct {
	cfg        *models.Config
	source     *xc.Client
	embyClient *emby.Client
	healer     *emby.Healer
	database   *db.DB

	mu             sync.Mutex
	circuitTripped bool
	stagingActive  atomic.Bool
	workerCancel   context.CancelFunc
	workerWg       sync.WaitGroup

	// VIP activation lock
	activationMu      sync.Mutex
	activationCond    *sync.Cond
	activeActivations int64
	activeSeriesVIP   map[int]int
	interruptedScan   bool

	// Pending upstream last_modified stamps captured by StageCatalog for activated series
	pendingModMu sync.Mutex
	pendingMod   map[int]int64

	// Pace tracking for drip activations and reconciler placeholder backfill
	paceMu                      sync.Mutex
	lastAutoActivatePace        time.Time
	reconcileRefreshPace        time.Duration
	hasTestReconcileRefreshPace bool

	// Queue progress & Emby scan duration metrics
	progressMu         sync.Mutex
	completedTasks     int64
	completedScanCount int64
	totalScanDuration  time.Duration
	lastScanDuration   time.Duration

	// Sharding & overnight legacy resharding state
	shardMu              sync.RWMutex
	effectiveShardCount  int
	movieShardingEnabled bool
	tvShardingEnabled    bool
	migrateWindow        models.TimeWindow
	migrateWindowEnabled bool
	tzLoc                *time.Location
	lastPlaybackPauseLog time.Time
	lastPlaybackCheck    time.Time
	lastPlaybackActive   bool
	reshardSkipUntil     map[string]time.Time
	nowFn                func() time.Time
	readInotifyFn        func() (int, bool)

	// Shard-scoped zero-XC .strm base-URL migration state
	urlMigrateMu         sync.Mutex
	urlMigrateAll        bool
	urlMigrateRoots      map[urlMigrateLocation]bool
	urlRewriteChunkLimit int
}

// NewSyncer initializes a unified v2 Syncer.
func NewSyncer(cfg *models.Config, source *xc.Client, database *db.DB) *Syncer {
	embyClient := emby.NewClient(cfg)
	s := &Syncer{
		cfg:             cfg,
		source:          source,
		embyClient:      embyClient,
		database:        database,
		activeSeriesVIP: make(map[int]int),
		pendingMod:      make(map[int]int64),
	}
	s.activationCond = sync.NewCond(&s.activationMu)
	var probeFn func(context.Context, string) (int, error)
	if source != nil {
		probeFn = source.ProbeStreamURL
	}
	s.healer = emby.NewHealer(embyClient, cfg, probeFn, s.refreshUpstreamOnPlaybackHeal)
	s.healer.SetSkipHealFunc(func(ev emby.PlaybackEvent) bool {
		return ev.ItemType == "series" && s.IsSeriesVIPActivationInProgress(ev.ItemID)
	})
	return s
}

// SetTestReconcileRefreshPace overrides the pacing delay between reconciler S01E01 refreshes during tests.
func (s *Syncer) SetTestReconcileRefreshPace(d time.Duration) {
	s.mu.Lock()
	s.reconcileRefreshPace = d
	s.hasTestReconcileRefreshPace = true
	s.mu.Unlock()
}

func (s *Syncer) effectiveReconcileRefreshPace() time.Duration {
	s.mu.Lock()
	hasOverride := s.hasTestReconcileRefreshPace
	override := s.reconcileRefreshPace
	s.mu.Unlock()
	if hasOverride {
		return override
	}
	return 1 * time.Second
}

// EmbyClient returns the Syncer's Emby API client.
func (s *Syncer) EmbyClient() *emby.Client {
	return s.embyClient
}

// Healer returns the Syncer's Emby stale-metadata & playback healer.
func (s *Syncer) Healer() *emby.Healer {
	return s.healer
}

func (s *Syncer) isCircuitTripped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.circuitTripped
}

func (s *Syncer) tripCircuitBreaker() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.circuitTripped {
		s.circuitTripped = true
		log.Println("[Syncer] Circuit breaker tripped due to HTTP 429 Rate Limit from XC source! Halting current pass.")
	}
}

func (s *Syncer) resetCircuitBreaker() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.circuitTripped = false
}

func (s *Syncer) setPendingSeriesLastMod(seriesID int, lastMod int64) {
	if lastMod <= 0 {
		return
	}
	s.pendingModMu.Lock()
	if cur, ok := s.pendingMod[seriesID]; !ok || lastMod > cur {
		s.pendingMod[seriesID] = lastMod
	}
	s.pendingModMu.Unlock()
}

func (s *Syncer) consumePendingSeriesLastMod(seriesID int) int64 {
	s.pendingModMu.Lock()
	val := s.pendingMod[seriesID]
	delete(s.pendingMod, seriesID)
	s.pendingModMu.Unlock()
	return val
}

// BeginVIPActivation acquires a reference-counted VIP activation lock, interrupts any active
// Emby global library scan, and pauses background batch workers until VIP work finishes.
func (s *Syncer) BeginVIPActivation(ctx context.Context, seriesID int) func() {
	s.activationMu.Lock()
	s.activeActivations++
	if s.activeSeriesVIP == nil {
		s.activeSeriesVIP = make(map[int]int)
	}
	s.activeSeriesVIP[seriesID]++
	activeCount := s.activeActivations
	s.activationMu.Unlock()

	log.Printf("[VIP Activation] VIP lock acquired for Series ID %d (active: %d). Pausing background batch workers...", seriesID, activeCount)
	if cancelled, _ := s.CancelRunningEmbyScan(ctx); cancelled {
		s.activationMu.Lock()
		s.interruptedScan = true
		s.activationMu.Unlock()
	}

	return func() {
		s.activationMu.Lock()
		s.activeActivations--
		if s.activeActivations < 0 {
			s.activeActivations = 0
		}
		if s.activeSeriesVIP != nil {
			s.activeSeriesVIP[seriesID]--
			if s.activeSeriesVIP[seriesID] <= 0 {
				delete(s.activeSeriesVIP, seriesID)
			}
		}
		remaining := s.activeActivations
		shouldRecallScan := false
		if remaining == 0 {
			shouldRecallScan = s.interruptedScan
			s.interruptedScan = false
		}
		s.activationMu.Unlock()

		if remaining == 0 {
			if shouldRecallScan && s.embyClient != nil && s.embyClient.IsConfigured() {
				log.Println("[VIP Activation] Recalling interrupted Emby library scan before resuming background workers...")
				_ = s.embyClient.TriggerGlobalRefresh(ctx)
				time.Sleep(2 * time.Second)
			}
			s.activationMu.Lock()
			s.activationCond.Broadcast()
			s.activationMu.Unlock()
			log.Println("[VIP Activation] All VIP series activations completed. Resuming background workers.")
		} else {
			log.Printf("[VIP Activation] VIP activation for Series ID %d completed (%d still active).", seriesID, remaining)
		}
	}
}

// WaitForVIPActivations blocks while any VIP series activation is active, waking immediately on ctx cancellation.
func (s *Syncer) WaitForVIPActivations(ctx context.Context) {
	stop := context.AfterFunc(ctx, func() {
		s.activationMu.Lock()
		s.activationCond.Broadcast()
		s.activationMu.Unlock()
	})
	defer stop()

	s.activationMu.Lock()
	defer s.activationMu.Unlock()
	for s.activeActivations > 0 && ctx.Err() == nil {
		s.activationCond.Wait()
	}
}

// IsVIPActivationInProgress returns true if any VIP series activation is active.
func (s *Syncer) IsVIPActivationInProgress() bool {
	s.activationMu.Lock()
	defer s.activationMu.Unlock()
	return s.activeActivations > 0
}

// IsSeriesVIPActivationInProgress returns true if a VIP activation for seriesID is currently active.
func (s *Syncer) IsSeriesVIPActivationInProgress(seriesID int) bool {
	s.activationMu.Lock()
	defer s.activationMu.Unlock()
	return s.activeSeriesVIP[seriesID] > 0
}

// IsStagingInProgress returns true while StageCatalog is running.
func (s *Syncer) IsStagingInProgress() bool {
	return s.stagingActive.Load()
}

// CancelRunningEmbyScan cancels any active global Emby library scan.
func (s *Syncer) CancelRunningEmbyScan(ctx context.Context) (bool, error) {
	if s.embyClient != nil && s.embyClient.IsConfigured() {
		return s.embyClient.CancelRunningLibraryScan(ctx)
	}
	return false, nil
}

// StartWorkers discovers Emby libraries, resets interrupted queue tasks, and launches the single
// coordinated worker, async reconciler, and drip activator (if enabled).
func (s *Syncer) StartWorkers(ctx context.Context) {
	if s.embyClient != nil && s.embyClient.IsConfigured() {
		if err := s.embyClient.DiscoverLibraries(ctx); err != nil {
			log.Printf("[Emby] Library auto-discovery notice: %v", err)
		}
	}
	s.InitializeSharding(ctx)
	s.initURLMigrationCheck()

	if s.database != nil {
		if err := s.database.ResetInProgressTasks(); err != nil {
			log.Printf("[Syncer] Error resetting in-progress tasks: %v", err)
		}
		if normalized, err := s.database.NormalizeAutoActivatePriorities(); err != nil {
			log.Printf("[Syncer] Error normalizing drip activation priorities: %v", err)
		} else if normalized > 0 {
			log.Printf("[Syncer] Demoted %d queued drip activation task(s) to idle priority (%d)", normalized, models.PriorityAutoActivate)
		}
		if pruned, err := s.database.DeduplicateQueue(); err != nil {
			log.Printf("[Syncer] Error deduplicating queue: %v", err)
		} else if pruned > 0 {
			log.Printf("[Syncer] Pruned %d duplicate queue task(s)", pruned)
		}
		if updated, err := s.database.RefreshPendingSortKeys(s.cfg.IngestOrder, s.cfg.EffectiveAutoActivateOrder()); err != nil {
			log.Printf("[Syncer] Error refreshing queue sort keys: %v", err)
		} else if updated > 0 {
			log.Printf("[Syncer] Refreshed sort keys for %d pending queue task(s)", updated)
		}
	}

	workerCtx, cancel := context.WithCancel(ctx)
	s.workerCancel = cancel

	orderLabel := s.cfg.IngestOrder
	if orderLabel == "" {
		orderLabel = "provider"
	}
	summary := s.GetQueueProgressSummary()
	log.Printf("[Queue] Starting coordinated Emby ingestion worker (Item Batch: %d, Episode Batch: %d, Cooldown: %v, Order: %s) | Initial Queue: %s | %s",
		s.embyItemBatchSize(), s.embyEpisodeBatchSize(), s.cfg.EmbyBatchCooldown, orderLabel, summary.RemainingString(), summary.EstimateString())

	s.workerWg.Add(1)
	go s.embyWorkerLoop(workerCtx)

	s.workerWg.Add(1)
	go s.reconcilerLoop(workerCtx)

	if s.cfg.AutoActivateDailyLimit > 0 {
		s.workerWg.Add(1)
		go s.dripActivatorLoop(workerCtx)
	}
}

// StopWorkers stops all background worker goroutines cleanly.
func (s *Syncer) StopWorkers() {
	if s.workerCancel != nil {
		s.workerCancel()
	}
	s.workerWg.Wait()
}

// RunOnce executes a unified single sync pass (StageCatalog + draining queued disk writes up to limit).
// When dryRun is true, logs staged counts without modifying SQLite or disk.
func (s *Syncer) RunOnce(ctx context.Context, dryRun bool, limit int) error {
	if dryRun {
		return s.DryRunCatalog(ctx)
	}

	if err := s.StageCatalog(ctx); err != nil {
		return err
	}
	if s.database == nil {
		return nil
	}
	if err := s.database.ResetInProgressTasks(); err != nil {
		return err
	}

	if s.embyClient != nil && s.embyClient.IsConfigured() && !s.embyClient.IsDiscovered() {
		if err := s.embyClient.DiscoverLibraries(ctx); err != nil {
			log.Printf("[Emby] Library auto-discovery notice: %v", err)
		}
	}
	s.InitializeSharding(ctx)
	s.initURLMigrationCheck()
	s.runPendingURLMigration(ctx)

	preferredType := "series"
	processedNew := 0
	itemBatchLimit := s.embyItemBatchSize()
	epBatchLimit := s.embyEpisodeBatchSize()
	lastMaintenanceFlush := time.Now()
	batch := newIngestBatch()

	for {
		if limit > 0 && processedNew >= limit {
			break
		}
		task, err := s.database.PopNextTaskForBatchMode(batch.popPreference(preferredType), batch.itemType, batch.shard, batch.shardLocked, batch.isDrip)
		if err != nil {
			return fmt.Errorf("queue pop failed: %w", err)
		}
		if task == nil {
			if !batch.isEmpty() {
				wasFileBatch := batch.hasDiskWork()
				batch.flush(ctx, s, &preferredType, &lastMaintenanceFlush, wasFileBatch)
				continue
			}
			break
		}
		if batch.conflictsWithTask(task) {
			_ = s.database.RequeueTask(task.ID)
			batch.flush(ctx, s, &preferredType, &lastMaintenanceFlush, true)
			continue
		}

		batch.maybeSnapshotBeforeCount(ctx, s.embyClient, task)
		pErr, summary := s.processQueueTaskInBatch(ctx, task, batch.episodeCount, epBatchLimit)
		if pErr != nil {
			log.Printf("[Queue] Task %d failed (%s %d: %s): %v", task.ID, task.ItemType, task.ItemID, task.Action, pErr)
			_ = s.database.MarkTaskFailed(task.ID, pErr.Error())
			continue
		}

		batch.addSuccess(task, summary)
		if summary != nil && summary.Pass1Files > 0 {
			processedNew++
		}

		if batch.shouldFlush(itemBatchLimit, epBatchLimit) {
			batch.flush(ctx, s, &preferredType, &lastMaintenanceFlush, true)
		}
	}
	batch.flush(ctx, s, &preferredType, &lastMaintenanceFlush, false)

	return nil
}

func (s *Syncer) embyItemBatchSize() int {
	if s.cfg != nil && s.cfg.EmbyBatchSize > 0 {
		return s.cfg.EmbyBatchSize
	}
	return 50
}

func (s *Syncer) embyEpisodeBatchSize() int {
	if s.cfg != nil && s.cfg.EmbyEpisodeBatchSize > 0 {
		return s.cfg.EmbyEpisodeBatchSize
	}
	return 150
}
