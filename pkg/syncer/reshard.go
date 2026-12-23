package syncer

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/models"
	"dp2strm/pkg/sanitizer"
)

const activeShardCountMetaKey = "active_shard_count"

type resharder struct {
	mu                   sync.RWMutex
	effectiveShardCount  int
	movieShardingEnabled bool
	tvShardingEnabled    bool
	migrateWindow        models.TimeWindow
	migrateWindowEnabled bool
	tzLoc                *time.Location
	lastPlaybackPauseLog time.Time
	lastPlaybackCheck    time.Time
	lastPlaybackActive   bool
	skipUntil            map[string]time.Time
	nowFn                func() time.Time
	readInotifyFn        func() (int, bool)
}

// SetTestClock overrides time.Now lookups for deterministic migration-window tests.
func (s *Syncer) SetTestClock(fn func() time.Time) {
	s.shard.mu.Lock()
	s.shard.nowFn = fn
	s.shard.mu.Unlock()
}

// SetTestInotifyReader overrides /proc/sys/fs/inotify/max_user_instances reads during tests.
func (s *Syncer) SetTestInotifyReader(fn func() (int, bool)) {
	s.shard.mu.Lock()
	s.shard.readInotifyFn = fn
	s.shard.mu.Unlock()
}

func (s *Syncer) nowInTZ() time.Time {
	s.shard.mu.RLock()
	fn := s.shard.nowFn
	loc := s.shard.tzLoc
	s.shard.mu.RUnlock()

	var now time.Time
	if fn != nil {
		now = fn()
	} else {
		now = time.Now()
	}
	if loc != nil {
		return now.In(loc)
	}
	return now
}

func (s *Syncer) readInotifyMaxUserInstances() (int, bool) {
	s.shard.mu.RLock()
	fn := s.shard.readInotifyFn
	s.shard.mu.RUnlock()
	if fn != nil {
		return fn()
	}
	return models.ReadInotifyMaxUserInstances()
}

// InitializeSharding resolves SHARD_COUNT (auto / explicit / 0), validates local inotify headroom,
// creates <OutputDir>/Movie Shards and TV Shards directories, registers missing shard locations in Emby
// with RefreshLibrary=false, backfills unwritten pending queue items into shards, and configures
// the overnight resharding window.
func (s *Syncer) InitializeSharding(ctx context.Context) {
	tzName := "UTC"
	rawWindow := ""
	cfgShardCount := 0
	outputDir := ""
	if s.cfg != nil {
		if strings.TrimSpace(s.cfg.TZ) != "" {
			tzName = strings.TrimSpace(s.cfg.TZ)
		}
		rawWindow = s.cfg.ShardMigrateWindow
		cfgShardCount = s.cfg.ShardCount
		outputDir = s.cfg.OutputDir
	}

	loc, err := time.LoadLocation(tzName)
	if err != nil {
		loc = time.UTC
	}

	win, winEnabled, winErr := models.ParseTimeWindow(rawWindow)
	if winErr != nil {
		log.Printf("[Shard] Warning: Invalid SHARD_MIGRATE_WINDOW %q (%v); disabling overnight resharding.", rawWindow, winErr)
		winEnabled = false
	}

	maxInst, hasInotify := s.readInotifyMaxUserInstances()
	embyConfigured := s.embyClient != nil && s.embyClient.IsConfigured()

	persistedCount := 0
	hasPersisted := false
	if s.database != nil {
		if rawMeta, ok, mErr := s.database.GetSchemaMeta(activeShardCountMetaKey); mErr == nil && ok {
			if n, nErr := strconv.Atoi(strings.TrimSpace(rawMeta)); nErr == nil && models.IsValidShardCount(n) {
				persistedCount = n
				hasPersisted = true
			}
		}
	}

	resolvedCount := 0
	modeLabel := "disabled"
	switch {
	case cfgShardCount == models.ShardCountDisabled:
		resolvedCount = 0
		modeLabel = "disabled"
		if s.cfg != nil && s.cfg.ShardCountExplicit {
			log.Println("[Shard] Library sharding disabled via SHARD_COUNT=0.")
		}
	case cfgShardCount == models.ShardCountAuto:
		if !embyConfigured {
			resolvedCount = 0
			modeLabel = "disabled"
			log.Println("[Shard] SHARD_COUNT=auto requires EMBY_URL and EMBY_API_KEY to auto-register shard folders; keeping legacy flat roots (set SHARD_COUNT=16/32/64 explicitly for manual sharding).")
		} else {
			modeLabel = "auto"
			if hasPersisted {
				resolvedCount = persistedCount
				rec := models.RecommendShardCountForInotify(maxInst, hasInotify)
				if hasInotify && rec > persistedCount {
					log.Printf("[Shard] Notice: Persisted shard count is %d; host fs.inotify.max_user_instances=%d supports %d shards (set SHARD_COUNT=%d to expand).",
						persistedCount, maxInst, rec, rec)
				}
			} else {
				resolvedCount = models.RecommendShardCountForInotify(maxInst, hasInotify)
				if s.database != nil {
					_ = s.database.SetSchemaMeta(activeShardCountMetaKey, strconv.Itoa(resolvedCount))
				}
			}
		}
	case models.IsValidShardCount(cfgShardCount):
		modeLabel = "explicit"
		resolvedCount = cfgShardCount
		if s.database != nil && (!hasPersisted || persistedCount != resolvedCount) {
			_ = s.database.SetSchemaMeta(activeShardCountMetaKey, strconv.Itoa(resolvedCount))
		}
	default:
		resolvedCount = models.RecommendShardCountForInotify(maxInst, hasInotify)
		modeLabel = "auto"
	}

	if resolvedCount > 0 && hasInotify {
		neededPerEmby := models.EstimatedInotifyInstancesPerEmby(resolvedCount)
		if maxInst < neededPerEmby {
			log.Printf("[Shard] WARNING: Local fs.inotify.max_user_instances=%d is below ~%d instances needed per media server for %d shards (ignore if your media server runs on a remote host). Raise on Linux host via: sysctl -w fs.inotify.max_user_instances=%d",
				maxInst, neededPerEmby, resolvedCount, maxInt(256, 2*neededPerEmby))
		} else if maxInst < 2*neededPerEmby {
			log.Printf("[Shard] Notice: Local fs.inotify.max_user_instances=%d fits 1 media server (~%d instances) for %d shards, but 2 media servers on the same host need ~%d (raise fs.inotify.max_user_instances if running multiple media servers; ignore if remote).",
				maxInst, neededPerEmby, resolvedCount, 2*neededPerEmby)
		}
	}

	movieReady := false
	tvReady := false
	if resolvedCount > 0 && outputDir != "" {
		shardNames := models.ShardNames(resolvedCount)
		movieDirsOK := true
		for _, sh := range shardNames {
			dir := models.ItemRootDir(outputDir, "movie", sh)
			if mkErr := os.MkdirAll(dir, 0777); mkErr != nil {
				log.Printf("[Shard] Warning: Failed to create movie shard directory %q: %v. Keeping Movies on legacy root.", dir, mkErr)
				movieDirsOK = false
				break
			}
		}
		tvDirsOK := true
		for _, sh := range shardNames {
			dir := models.ItemRootDir(outputDir, "series", sh)
			if mkErr := os.MkdirAll(dir, 0777); mkErr != nil {
				log.Printf("[Shard] Warning: Failed to create TV shard directory %q: %v. Keeping TV Shows on legacy root.", dir, mkErr)
				tvDirsOK = false
				break
			}
		}

		if embyConfigured {
			var probeName string
			if movieDirsOK || tvDirsOK {
				candidateName := fmt.Sprintf("fencerr_shard_probe_%d.tmp", time.Now().UnixNano())
				candidatePath := filepath.Join(outputDir, candidateName)
				if pf, pErr := os.OpenFile(candidatePath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666); pErr != nil {
					log.Printf("[Shard] Warning: Could not create temporary shard probe file %q: %v", candidatePath, pErr)
				} else {
					_ = pf.Close()
					probeName = candidateName
					defer os.Remove(candidatePath)
				}
			}

			if movieDirsOK {
				if added, mErr := s.embyClient.EnsureShardLocationsWithProbe(ctx, "movie", shardNames, probeName); mErr != nil {
					log.Printf("[Shard] Warning: Failed to register Movie Shards in Emby (ensure Emby mounts parent %s rather than only Movies/, or set EMBY_MEDIA_PATH / EMBY_MOVIES_LIBRARY: %v). Keeping Movies on legacy root.",
						outputDir, mErr)
				} else {
					movieReady = true
					if added > 0 {
						log.Printf("[Shard] Auto-registered %d Movie Shards location(s) on Emby Movies library (RefreshLibrary=false).", added)
					}
				}
			}

			if tvDirsOK {
				if added, tErr := s.embyClient.EnsureShardLocationsWithProbe(ctx, "series", shardNames, probeName); tErr != nil {
					log.Printf("[Shard] Warning: Failed to register TV Shards in Emby (ensure Emby mounts parent %s rather than only TV Shows/, or set EMBY_MEDIA_PATH / EMBY_TV_LIBRARY: %v). Keeping TV Shows on legacy root.",
						outputDir, tErr)
				} else {
					tvReady = true
					if added > 0 {
						log.Printf("[Shard] Auto-registered %d TV Shards location(s) on Emby TV library (RefreshLibrary=false).", added)
					}
				}
			}
		} else {
			movieReady = movieDirsOK
			tvReady = tvDirsOK
		}

		if s.database != nil {
			if movieReady {
				legacyMovies := readFolderSet(filepath.Join(outputDir, models.LegacyMoviesDir))
				if assigned, bErr := s.database.BackfillUnwrittenQueueShards("movie", legacyMovies, resolvedCount); bErr != nil {
					log.Printf("[Shard] Warning: Failed backfilling movie queue shards: %v", bErr)
				} else if assigned > 0 {
					log.Printf("[Shard] Assigned %d queued unwritten movie(s) into %d Movie Shards.", assigned, resolvedCount)
				}
			}
			if tvReady {
				legacyTV := readFolderSet(filepath.Join(outputDir, models.LegacyTVDir))
				if assigned, bErr := s.database.BackfillUnwrittenQueueShards("series", legacyTV, resolvedCount); bErr != nil {
					log.Printf("[Shard] Warning: Failed backfilling TV queue shards: %v", bErr)
				} else if assigned > 0 {
					log.Printf("[Shard] Assigned %d queued unwritten series into %d TV Shards.", assigned, resolvedCount)
				}
			}
		}
	}

	s.shard.mu.Lock()
	s.shard.effectiveShardCount = resolvedCount
	s.shard.movieShardingEnabled = resolvedCount > 0 && movieReady
	s.shard.tvShardingEnabled = resolvedCount > 0 && tvReady
	s.shard.migrateWindow = win
	s.shard.migrateWindowEnabled = winEnabled
	s.shard.tzLoc = loc
	s.shard.mu.Unlock()

	if resolvedCount > 0 {
		winDesc := "disabled"
		if winEnabled {
			winDesc = fmt.Sprintf("%s (%s)", strings.TrimSpace(rawWindow), loc.String())
		}
		var stats db.ShardStats
		if s.database != nil {
			stats, _ = s.database.GetShardStats()
		}
		log.Printf("[Shard] Active configuration: %d shards (%s), Movies: %v, TV: %v, Migrate Window: %s | Legacy: %d movies, %d series | Sharded: %d movies, %d series | Pending Cleanup: %d movies, %d series",
			resolvedCount, modeLabel, movieReady, tvReady, winDesc,
			stats.LegacyMovies, stats.LegacySeries, stats.ShardedMovies, stats.ShardedSeries,
			stats.PendingCleanupMovies, stats.PendingCleanupSeries)
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func readFolderSet(dir string) map[string]bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	set := make(map[string]bool, len(entries))
	for _, ent := range entries {
		if ent.IsDir() {
			set[ent.Name()] = true
		}
	}
	return set
}

// EffectiveShardCount returns the active resolved shard count (0 if disabled).
func (s *Syncer) EffectiveShardCount() int {
	if s == nil {
		return 0
	}
	s.shard.mu.RLock()
	defer s.shard.mu.RUnlock()
	return s.shard.effectiveShardCount
}

// IsShardingEnabledFor reports whether new items/batches of itemType write into shards.
func (s *Syncer) IsShardingEnabledFor(itemType string) bool {
	if s == nil {
		return false
	}
	s.shard.mu.RLock()
	defer s.shard.mu.RUnlock()
	if s.shard.effectiveShardCount <= 0 {
		return false
	}
	if itemType == "series" {
		return s.shard.tvShardingEnabled
	}
	return s.shard.movieShardingEnabled
}

func (s *Syncer) targetShardForItem(itemType string, itemID int, tmdbID, imdbID, title string, year int) string {
	s.shard.mu.RLock()
	enabled := s.shard.effectiveShardCount > 0 && ((itemType == "series" && s.shard.tvShardingEnabled) || (itemType != "series" && s.shard.movieShardingEnabled))
	cnt := s.shard.effectiveShardCount
	s.shard.mu.RUnlock()
	if !enabled {
		return ""
	}
	return models.ComputeShard(itemType, itemID, tmdbID, imdbID, title, year, cnt)
}

func (s *Syncer) resolveItemWriteRoot(
	itemType, currentShard string,
	itemID int,
	tmdbID, imdbID, canonicalFolder, currentFolder, cleanTitle string,
	year int,
) (resolvedShard, rootDir string, newlyAssigned bool) {
	trimmed := strings.TrimSpace(currentShard)
	if trimmed != "" {
		return trimmed, models.ItemRootDir(s.cfg.OutputDir, itemType, trimmed), false
	}
	legacyRoot := models.ItemRootDir(s.cfg.OutputDir, itemType, "")
	if !s.IsShardingEnabledFor(itemType) {
		return "", legacyRoot, false
	}
	if folderExistsInRoot(legacyRoot, canonicalFolder, currentFolder, cleanTitle, year) {
		return "", legacyRoot, false
	}
	assigned := s.targetShardForItem(itemType, itemID, tmdbID, imdbID, cleanTitle, year)
	if assigned == "" {
		return "", legacyRoot, false
	}
	return assigned, models.ItemRootDir(s.cfg.OutputDir, itemType, assigned), true
}

func folderExistsInRoot(rootDir, canonicalFolder, currentFolder, cleanTitle string, year int) bool {
	if rootDir == "" {
		return false
	}
	for _, cand := range sanitizer.CandidateFolderNames(canonicalFolder, currentFolder, cleanTitle, year) {
		if _, err := os.Stat(filepath.Join(rootDir, cand)); err == nil {
			return true
		}
	}
	return false
}

// ShardStatusSnapshot returns live sharding & resharding metrics for /status.
func (s *Syncer) ShardStatusSnapshot() map[string]any {
	if s == nil {
		return map[string]any{"enabled": false}
	}
	s.shard.mu.RLock()
	cnt := s.shard.effectiveShardCount
	mEnabled := s.shard.movieShardingEnabled
	tvEnabled := s.shard.tvShardingEnabled
	winEnabled := s.shard.migrateWindowEnabled
	s.shard.mu.RUnlock()

	winStr := ""
	if s.cfg != nil && winEnabled {
		winStr = s.cfg.ShardMigrateWindow
	}
	snap := map[string]any{
		"enabled":                cnt > 0,
		"shard_count":            cnt,
		"movies_sharding_active": mEnabled,
		"tv_sharding_active":     tvEnabled,
		"migrate_window":         winStr,
		"migrate_window_enabled": winEnabled,
	}
	if s.database != nil {
		if stats, err := s.database.GetShardStats(); err == nil {
			snap["legacy_movies"] = stats.LegacyMovies
			snap["sharded_movies"] = stats.ShardedMovies
			snap["pending_cleanup_movies"] = stats.PendingCleanupMovies
			snap["legacy_series"] = stats.LegacySeries
			snap["sharded_series"] = stats.ShardedSeries
			snap["pending_cleanup_series"] = stats.PendingCleanupSeries
		}
	}
	return snap
}

func (s *Syncer) logThrottledPlaybackPause(msg string) {
	s.shard.mu.Lock()
	defer s.shard.mu.Unlock()
	if s.shard.lastPlaybackPauseLog.IsZero() || time.Since(s.shard.lastPlaybackPauseLog) >= 5*time.Minute {
		s.shard.lastPlaybackPauseLog = time.Now()
		log.Println(msg)
	}
}

func (s *Syncer) isEmbyPlaybackActiveForReshard(ctx context.Context, now time.Time) bool {
	if s.embyClient == nil || !s.embyClient.IsConfigured() {
		return false
	}
	s.shard.mu.RLock()
	cached := s.shard.lastPlaybackActive && !s.shard.lastPlaybackCheck.IsZero() && !now.Before(s.shard.lastPlaybackCheck) && now.Sub(s.shard.lastPlaybackCheck) < 15*time.Second
	s.shard.mu.RUnlock()
	if cached {
		return true
	}
	active := s.embyClient.HasActivePlayback(ctx)
	s.shard.mu.Lock()
	s.shard.lastPlaybackCheck = now
	s.shard.lastPlaybackActive = active
	s.shard.mu.Unlock()
	return active
}

func (s *Syncer) deferReshardItem(itemType string, itemID int, until time.Time) {
	s.shard.mu.Lock()
	if s.shard.skipUntil == nil {
		s.shard.skipUntil = make(map[string]time.Time)
	}
	s.shard.skipUntil[fmt.Sprintf("%s:%d", itemType, itemID)] = until
	s.shard.mu.Unlock()
}

func (s *Syncer) reshardSkipSet(itemType string, now time.Time) map[int]bool {
	prefix := itemType + ":"
	s.shard.mu.Lock()
	defer s.shard.mu.Unlock()
	if len(s.shard.skipUntil) == 0 {
		return nil
	}
	var out map[int]bool
	for k, exp := range s.shard.skipUntil {
		if !now.Before(exp) {
			delete(s.shard.skipUntil, k)
			continue
		}
		if strings.HasPrefix(k, prefix) {
			if id, err := strconv.Atoi(strings.TrimPrefix(k, prefix)); err == nil {
				if out == nil {
					out = make(map[int]bool)
				}
				out[id] = true
			}
		}
	}
	return out
}

func (s *Syncer) hasDeferredReshardItems(now time.Time) bool {
	s.shard.mu.Lock()
	defer s.shard.mu.Unlock()
	for k, exp := range s.shard.skipUntil {
		if !now.Before(exp) {
			delete(s.shard.skipUntil, k)
		}
	}
	return len(s.shard.skipUntil) > 0
}

func (s *Syncer) maybeRunReshardStep(ctx context.Context, preferredType *string) bool {
	if s == nil || s.cfg == nil || s.database == nil {
		return false
	}
	s.shard.mu.RLock()
	cnt := s.shard.effectiveShardCount
	anyEnabled := cnt > 0 && (s.shard.movieShardingEnabled || s.shard.tvShardingEnabled)
	win := s.shard.migrateWindow
	winEnabled := s.shard.migrateWindowEnabled
	s.shard.mu.RUnlock()

	if !anyEnabled || !winEnabled {
		return false
	}
	if s.IsVIPActivationInProgress() || s.IsStagingInProgress() {
		return false
	}
	if urgent, err := s.database.HasPendingUrgentTasks(); err != nil || urgent {
		return false
	}

	now := s.nowInTZ()
	inWindow := win.Contains(now)
	inPostGrace := !inWindow && win.WithinPostWindowGrace(now, models.PostWindowCleanupGrace)
	if !inWindow && !inPostGrace {
		return false
	}

	if s.isEmbyPlaybackActiveForReshard(ctx, now) {
		if inWindow {
			s.logThrottledPlaybackPause("[Reshard] Active Emby playback detected inside migration window; pausing resharding.")
		} else {
			s.logThrottledPlaybackPause("[Reshard] Active Emby playback detected during post-window cleanup; waiting for playback to finish.")
		}
		return false
	}

	if inWindow {
		didCopy := s.runReshardCopyBatch(ctx, preferredType)
		if didCopy {
			if s.cfg.EmbyBatchCooldown > 0 && !s.IsVIPActivationInProgress() && !s.IsStagingInProgress() {
				t := time.NewTimer(s.cfg.EmbyBatchCooldown)
				select {
				case <-ctx.Done():
					t.Stop()
				case <-t.C:
				}
			}
			return true
		}
		if !s.hasDeferredReshardItems(now) {
			if stats, err := s.database.GetShardStats(); err == nil && (stats.PendingCleanupMovies > 0 || stats.PendingCleanupSeries > 0) {
				log.Printf("[Reshard] All reshard candidates copied; running legacy cleanup sweep (%d movies, %d series)...",
					stats.PendingCleanupMovies, stats.PendingCleanupSeries)
				s.flushPendingLegacyCleanup(ctx)
				return true
			}
		}
		return false
	}

	// Post-window cleanup (05:00-06:00 grace after window ends)
	stats, err := s.database.GetShardStats()
	if err != nil || (stats.PendingCleanupMovies == 0 && stats.PendingCleanupSeries == 0) {
		return false
	}
	s.flushPendingLegacyCleanup(ctx)
	return true
}

func (s *Syncer) runReshardCopyBatch(ctx context.Context, preferredType *string) bool {
	pref := "series"
	if preferredType != nil && *preferredType != "" {
		pref = *preferredType
	}
	alt := oppositeItemType(pref)

	for _, itemType := range []string{pref, alt} {
		if !s.IsShardingEnabledFor(itemType) {
			continue
		}
		if itemType == "series" {
			if s.runSeriesReshardCopyBatch(ctx) {
				if preferredType != nil {
					*preferredType = "movie"
				}
				return true
			}
		} else {
			if s.runMovieReshardCopyBatch(ctx) {
				if preferredType != nil {
					*preferredType = "series"
				}
				return true
			}
		}
	}
	return false
}

type reshardCopiedMovie struct {
	state           *db.MovieState
	oldShard        string
	oldFolder       string
	canonicalFolder string
}

type reshardCopiedSeries struct {
	state           *db.SeriesState
	oldShard        string
	oldFolder       string
	canonicalFolder string
}

func (s *Syncer) runMovieReshardCopyBatch(ctx context.Context) bool {
	shardCount := s.EffectiveShardCount()
	now := s.nowInTZ()
	targetShard, batch, err := s.database.GetReshardMovieBatch(shardCount, s.embyItemBatchSize(), s.reshardSkipSet("movie", now))
	if err != nil || len(batch) == 0 || targetShard == "" {
		return false
	}

	var copied []reshardCopiedMovie
	var embyNotifyDirs []string
	for _, mst := range batch {
		if ctx.Err() != nil || s.IsVIPActivationInProgress() {
			return len(copied) > 0
		}
		cleanTitle := sanitizer.CleanTitle(mst.Title)
		canonicalFolder := sanitizer.BuildFolderName(cleanTitle, mst.Year, mst.TMDBID, mst.IMDBID)
		srcDir, usedFolder := resolveExistingItemDir(s.cfg.OutputDir, "movie", mst.Shard, mst.FolderName, canonicalFolder, cleanTitle, mst.Year)
		if srcDir == "" {
			// Legacy directory missing on disk: transition DB shard & enqueue reconcile so it won't stall resharding.
			_ = s.database.UpdateMovieShard(mst.MovieID, targetShard)
			sortFields := models.ParseIngestOrder(s.cfg.IngestOrder)
			sk := models.ComputeSortKey(sortFields, mst.AddedAt, mst.Year, mst.Rating)
			_ = s.database.EnqueueTaskWithSortKeyAndShard("movie", mst.MovieID, "reconcile_movie", models.PriorityReconcile, sk, targetShard)
			continue
		}

		dstDir := models.ItemFolderDir(s.cfg.OutputDir, "movie", targetShard, canonicalFolder)
		filesCopied, cErr := copyMovieSTRMs(srcDir, dstDir)
		if cErr != nil || filesCopied == 0 {
			log.Printf("[Reshard] Warning: Could not copy movie %q (%d) to shard %s: %v", mst.Title, mst.MovieID, targetShard, cErr)
			s.deferReshardItem("movie", mst.MovieID, s.nowInTZ().Add(2*time.Hour))
			continue
		}
		if mst.FolderName != canonicalFolder {
			_ = s.database.UpdateMovieFolderName(mst.MovieID, canonicalFolder)
			mst.FolderName = canonicalFolder
		}
		copied = append(copied, reshardCopiedMovie{
			state:           mst,
			oldShard:        mst.Shard,
			oldFolder:       usedFolder,
			canonicalFolder: canonicalFolder,
		})
		if s.embyClient != nil && s.embyClient.IsConfigured() {
			if embyRoot := s.embyClient.GetItemEmbyRootPath("movie", targetShard); embyRoot != "" {
				embyNotifyDirs = append(embyNotifyDirs, filepath.Join(embyRoot, canonicalFolder))
			}
		}
	}

	if len(copied) == 0 {
		return false
	}

	if s.embyConfigured() {
		log.Printf("[Reshard] Copied %d movie(s) into shard %s (0 XC calls). Waiting for Emby shard index...", len(copied), targetShard)
		if s.embyClient.HasRealtimeMonitor("movie") && len(embyNotifyDirs) > 0 {
			_ = s.embyClient.NotifyPathsUpdated(ctx, embyNotifyDirs, "Created")
		}
		last := copied[len(copied)-1]
		sampleFn := func(cctx context.Context) bool {
			return s.embyClient.HasItemAtShardPath(cctx, "movie", targetShard, last.state.TMDBID, last.state.IMDBID, last.state.Title, last.canonicalFolder)
		}
		res := s.embyClient.WaitForLibraryBatchSyncForShard(ctx, "movie", targetShard, -1, 0, sampleFn, s.IsVIPActivationInProgress)
		if res.InterruptedByVIP {
			log.Printf("[Reshard] Paused movie shard %s verification for VIP activation.", targetShard)
			return true
		}

		verified := 0
		for _, c := range copied {
			if !s.embyClient.HasItemAtShardPath(ctx, "movie", targetShard, c.state.TMDBID, c.state.IMDBID, c.state.Title, c.canonicalFolder) {
				log.Printf("[Reshard] Movie %q (ID %d) not yet visible in Emby shard %s; deferring cleanup & retry.", c.state.Title, c.state.MovieID, targetShard)
				s.deferReshardItem("movie", c.state.MovieID, s.nowInTZ().Add(2*time.Hour))
				continue
			}
			relLegacy := models.ItemRelFolderPath("movie", c.oldShard, c.oldFolder)
			if err := s.database.MarkMovieResharded(c.state.MovieID, targetShard, relLegacy); err == nil {
				verified++
			}
		}
		log.Printf("[Reshard] Copied & verified %d/%d movie(s) in shard %s in %s (legacy cleanup queued).",
			verified, len(copied), targetShard, formatDuration(res.Duration))
		return verified > 0
	}

	for _, c := range copied {
		relLegacy := models.ItemRelFolderPath("movie", c.oldShard, c.oldFolder)
		_ = s.database.MarkMovieResharded(c.state.MovieID, targetShard, relLegacy)
	}
	log.Printf("[Reshard] Copied %d movie(s) into shard %s (0 XC calls; legacy cleanup queued).", len(copied), targetShard)
	return true
}

func (s *Syncer) runSeriesReshardCopyBatch(ctx context.Context) bool {
	shardCount := s.EffectiveShardCount()
	now := s.nowInTZ()
	targetShard, batch, err := s.database.GetReshardSeriesBatch(shardCount, s.embyItemBatchSize(), s.embyEpisodeBatchSize(), s.reshardSkipSet("series", now))
	if err != nil || len(batch) == 0 || targetShard == "" {
		return false
	}

	var copied []reshardCopiedSeries
	var embyNotifyDirs []string
	totalFiles := 0
	for _, st := range batch {
		if ctx.Err() != nil || s.IsVIPActivationInProgress() {
			return len(copied) > 0
		}
		cleanTitle := sanitizer.CleanTitle(st.Title)
		canonicalFolder := sanitizer.BuildFolderName(cleanTitle, st.Year, st.TMDBID, st.IMDBID)
		srcDir, usedFolder := resolveExistingItemDir(s.cfg.OutputDir, "series", st.Shard, st.FolderName, canonicalFolder, cleanTitle, st.Year)
		if srcDir == "" {
			_ = s.database.UpdateSeriesShard(st.SeriesID, targetShard)
			sortFields := models.ParseIngestOrder(s.cfg.IngestOrder)
			sk := models.ComputeSortKey(sortFields, st.LastModified, st.Year, st.Rating)
			_ = s.database.EnqueueTaskWithSortKeyAndShard("series", st.SeriesID, "reconcile_series", models.PriorityReconcile, sk, targetShard)
			continue
		}

		dstDir := models.ItemFolderDir(s.cfg.OutputDir, "series", targetShard, canonicalFolder)
		filesCopied, cErr := copySeriesFiles(srcDir, dstDir, !st.IsActivated)
		if cErr != nil || filesCopied == 0 {
			log.Printf("[Reshard] Warning: Could not copy series %q (%d) to shard %s: %v", st.Title, st.SeriesID, targetShard, cErr)
			s.deferReshardItem("series", st.SeriesID, s.nowInTZ().Add(2*time.Hour))
			continue
		}
		if st.FolderName != canonicalFolder {
			_ = s.database.UpdateSeriesFolderName(st.SeriesID, canonicalFolder)
			st.FolderName = canonicalFolder
		}
		totalFiles += filesCopied
		copied = append(copied, reshardCopiedSeries{
			state:           st,
			oldShard:        st.Shard,
			oldFolder:       usedFolder,
			canonicalFolder: canonicalFolder,
		})
		if s.embyClient != nil && s.embyClient.IsConfigured() {
			if embyRoot := s.embyClient.GetItemEmbyRootPath("series", targetShard); embyRoot != "" {
				embyNotifyDirs = append(embyNotifyDirs, filepath.Join(embyRoot, canonicalFolder))
			}
		}
	}

	if len(copied) == 0 {
		return false
	}

	if s.embyConfigured() {
		log.Printf("[Reshard] Copied %d series (%d file(s)) into shard %s (0 XC calls). Waiting for Emby shard index...",
			len(copied), totalFiles, targetShard)
		if s.embyClient.HasRealtimeMonitor("series") && len(embyNotifyDirs) > 0 {
			_ = s.embyClient.NotifyPathsUpdated(ctx, embyNotifyDirs, "Created")
		}
		last := copied[len(copied)-1]
		sampleFn := func(cctx context.Context) bool {
			return s.embyClient.HasItemAtShardPath(cctx, "series", targetShard, last.state.TMDBID, last.state.IMDBID, last.state.Title, last.canonicalFolder)
		}
		res := s.embyClient.WaitForLibraryBatchSyncForShard(ctx, "series", targetShard, -1, 0, sampleFn, s.IsVIPActivationInProgress)
		if res.InterruptedByVIP {
			log.Printf("[Reshard] Paused series shard %s verification for VIP activation.", targetShard)
			return true
		}

		verified := 0
		for _, c := range copied {
			if !s.embyClient.HasItemAtShardPath(ctx, "series", targetShard, c.state.TMDBID, c.state.IMDBID, c.state.Title, c.canonicalFolder) {
				log.Printf("[Reshard] Series %q (ID %d) not yet visible in Emby shard %s; deferring cleanup & retry.", c.state.Title, c.state.SeriesID, targetShard)
				s.deferReshardItem("series", c.state.SeriesID, s.nowInTZ().Add(2*time.Hour))
				continue
			}
			relLegacy := models.ItemRelFolderPath("series", c.oldShard, c.oldFolder)
			if err := s.database.MarkSeriesResharded(c.state.SeriesID, targetShard, relLegacy); err == nil {
				verified++
			}
		}
		log.Printf("[Reshard] Copied & verified %d/%d series in shard %s in %s (legacy cleanup queued).",
			verified, len(copied), targetShard, formatDuration(res.Duration))
		return verified > 0
	}

	for _, c := range copied {
		relLegacy := models.ItemRelFolderPath("series", c.oldShard, c.oldFolder)
		_ = s.database.MarkSeriesResharded(c.state.SeriesID, targetShard, relLegacy)
	}
	log.Printf("[Reshard] Copied %d series (%d file(s)) into shard %s (0 XC calls; legacy cleanup queued).",
		len(copied), totalFiles, targetShard)
	return true
}

func resolveExistingItemDir(outputDir, itemType, shard, storedFolder, canonicalFolder, cleanTitle string, year int) (fullDir, matchedName string) {
	rootDir := models.ItemRootDir(outputDir, itemType, shard)
	for _, name := range sanitizer.CandidateFolderNames(canonicalFolder, storedFolder, cleanTitle, year) {
		p := filepath.Join(rootDir, name)
		if info, err := os.Stat(p); err == nil && info.IsDir() && dirHasAnySTRM(p) {
			return p, name
		}
	}
	return "", ""
}

func dirHasAnySTRM(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, ent := range entries {
		if !ent.IsDir() && strings.HasSuffix(strings.ToLower(ent.Name()), ".strm") {
			return true
		}
		if ent.IsDir() && dirHasAnySTRM(filepath.Join(dir, ent.Name())) {
			return true
		}
	}
	return false
}

func copyMovieSTRMs(srcDir, dstDir string) (int, error) {
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(dstDir, 0777); err != nil {
		return 0, err
	}
	copied := 0
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(strings.ToLower(ent.Name()), ".strm") {
			continue
		}
		if err := copyFileContents(filepath.Join(srcDir, ent.Name()), filepath.Join(dstDir, ent.Name())); err != nil {
			return copied, err
		}
		copied++
	}
	return copied, nil
}

func copySeriesFiles(srcDir, dstDir string, includeActivationNFO bool) (int, error) {
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(dstDir, 0777); err != nil {
		return 0, err
	}
	copied := 0
	for _, ent := range entries {
		if !ent.IsDir() || !strings.HasPrefix(ent.Name(), "Season ") {
			continue
		}
		srcSeason := filepath.Join(srcDir, ent.Name())
		dstSeason := filepath.Join(dstDir, ent.Name())
		epEntries, rErr := os.ReadDir(srcSeason)
		if rErr != nil {
			continue
		}
		for _, epEnt := range epEntries {
			if epEnt.IsDir() {
				continue
			}
			lower := strings.ToLower(epEnt.Name())
			isSTRM := strings.HasSuffix(lower, ".strm")
			isActNFO := includeActivationNFO && ent.Name() == "Season 01" && strings.HasSuffix(lower, ".nfo") && strings.Contains(epEnt.Name(), "S01E01")
			if !isSTRM && !isActNFO {
				continue
			}
			if err := os.MkdirAll(dstSeason, 0777); err != nil {
				return copied, err
			}
			if err := copyFileContents(filepath.Join(srcSeason, epEnt.Name()), filepath.Join(dstSeason, epEnt.Name())); err != nil {
				return copied, err
			}
			copied++
		}
	}
	return copied, nil
}

func copyFileContents(srcPath, dstPath string) error {
	srcData, err := os.ReadFile(srcPath)
	if err != nil {
		return err
	}
	if existing, err := os.ReadFile(dstPath); err == nil && string(existing) == string(srcData) {
		return nil
	}
	tmpPath := dstPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
	if err != nil {
		return err
	}
	if _, wErr := io.Writer(f).Write(srcData); wErr != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return wErr
	}
	if cErr := f.Close(); cErr != nil {
		_ = os.Remove(tmpPath)
		return cErr
	}
	return os.Rename(tmpPath, dstPath)
}

func (s *Syncer) flushPendingLegacyCleanup(ctx context.Context) {
	if s.database == nil || s.cfg == nil || s.cfg.OutputDir == "" {
		return
	}

	// 1. Movies legacy bulk cleanup (fast)
	if moviesPending, err := s.database.GetMoviesPendingLegacyCleanup(); err == nil && len(moviesPending) > 0 {
		s.cleanupLegacyType(ctx, "movie", moviesPendingToTargets(moviesPending))
	}

	// Re-check viewer/VIP/staging gates before starting potentially slower TV cleanup sweep
	if ctx.Err() != nil || s.IsVIPActivationInProgress() || s.IsStagingInProgress() {
		return
	}
	if s.embyClient != nil && s.embyClient.IsConfigured() && s.embyClient.HasActivePlayback(ctx) {
		s.logThrottledPlaybackPause("[Reshard] Active Emby playback detected before TV legacy cleanup; deferring TV cleanup.")
		return
	}

	// 2. Series legacy bulk cleanup (single coalesced Emby prune walk)
	if seriesPending, err := s.database.GetSeriesPendingLegacyCleanup(); err == nil && len(seriesPending) > 0 {
		s.cleanupLegacyType(ctx, "series", seriesPendingToTargets(seriesPending))
	}
}

type cleanupTarget struct {
	itemID     int
	shard      string
	folderName string
	legacyRel  string
}

func moviesPendingToTargets(list []*db.MovieState) []cleanupTarget {
	out := make([]cleanupTarget, 0, len(list))
	for _, m := range list {
		out = append(out, cleanupTarget{
			itemID:     m.MovieID,
			shard:      m.Shard,
			folderName: m.FolderName,
			legacyRel:  m.LegacyPath,
		})
	}
	return out
}

func seriesPendingToTargets(list []*db.SeriesState) []cleanupTarget {
	out := make([]cleanupTarget, 0, len(list))
	for _, s := range list {
		out = append(out, cleanupTarget{
			itemID:     s.SeriesID,
			shard:      s.Shard,
			folderName: s.FolderName,
			legacyRel:  s.LegacyPath,
		})
	}
	return out
}

func (s *Syncer) embyPathForLegacyRel(itemType, rel string) string {
	if s.embyClient == nil || !s.embyClient.IsConfigured() {
		return ""
	}
	relSlash := filepath.ToSlash(strings.TrimSpace(rel))
	if relSlash == "" {
		return ""
	}
	legacyPrefix := models.LegacyDirName(itemType) + "/"
	if strings.HasPrefix(relSlash, legacyPrefix) {
		embyBase := s.embyClient.GetItemEmbyRootPath(itemType, "")
		suffix := strings.TrimPrefix(relSlash, legacyPrefix)
		if embyBase != "" && suffix != "" {
			return filepath.Join(embyBase, filepath.FromSlash(suffix))
		}
		return ""
	}
	shardPrefix := models.ShardedBaseDirName(itemType) + "/"
	if strings.HasPrefix(relSlash, shardPrefix) {
		rest := strings.TrimPrefix(relSlash, shardPrefix)
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
			embyBase := s.embyClient.GetItemEmbyRootPath(itemType, parts[0])
			if embyBase != "" {
				return filepath.Join(embyBase, filepath.FromSlash(parts[1]))
			}
		}
	}
	return ""
}

func shardForLegacyRel(itemType, rel string) string {
	relSlash := filepath.ToSlash(strings.TrimSpace(rel))
	shardPrefix := models.ShardedBaseDirName(itemType) + "/"
	if strings.HasPrefix(relSlash, shardPrefix) {
		rest := strings.TrimPrefix(relSlash, shardPrefix)
		if parts := strings.SplitN(rest, "/", 2); len(parts) == 2 {
			return strings.TrimSpace(parts[0])
		}
	}
	return ""
}

func (s *Syncer) cleanupLegacyType(ctx context.Context, itemType string, targets []cleanupTarget) {
	cleanedOutputDir := filepath.Clean(s.cfg.OutputDir)
	removed := 0
	var deletedEmbyPaths []string
	vacatedMap := make(map[string]bool)

	for _, t := range targets {
		if ctx.Err() != nil || s.IsVIPActivationInProgress() {
			break
		}
		rel := strings.TrimSpace(t.legacyRel)
		if rel == "" || filepath.IsAbs(rel) {
			continue
		}
		oldAbs := filepath.Clean(filepath.Join(cleanedOutputDir, rel))
		if oldAbs == cleanedOutputDir || !strings.HasPrefix(oldAbs, cleanedOutputDir+string(filepath.Separator)) {
			continue
		}

		// Safety gate: never delete legacy folder unless new shard folder has .strm content on disk and differs from oldAbs.
		newAbs := filepath.Clean(models.ItemFolderDir(cleanedOutputDir, itemType, t.shard, t.folderName))
		if newAbs == oldAbs || !dirHasAnySTRM(newAbs) {
			log.Printf("[Reshard] Safety skip: sharded copy %q missing or identical to legacy %q; keeping legacy folder.", newAbs, oldAbs)
			continue
		}

		if removedOK, err := safeRemoveUnderDir(cleanedOutputDir, oldAbs); err == nil && removedOK {
			removed++
			vacatedMap[shardForLegacyRel(itemType, rel)] = true
			if itemType == "series" {
				_ = s.database.ClearSeriesLegacyPath(t.itemID)
			} else {
				_ = s.database.ClearMovieLegacyPath(t.itemID)
			}
			if embyPath := s.embyPathForLegacyRel(itemType, rel); embyPath != "" {
				deletedEmbyPaths = append(deletedEmbyPaths, embyPath)
			}
		}
	}

	if removed == 0 {
		return
	}

	vacatedShards := make([]string, 0, len(vacatedMap))
	for sh := range vacatedMap {
		vacatedShards = append(vacatedShards, sh)
	}
	sort.Strings(vacatedShards)

	if s.embyConfigured() {
		log.Printf("[Reshard] Bulk legacy cleanup removed %d verified %s folder(s); waiting for Emby prune sync...", removed, itemType)
		if s.embyClient.HasRealtimeMonitor(itemType) && len(deletedEmbyPaths) > 0 && len(deletedEmbyPaths) <= 500 {
			for i := 0; i < len(deletedEmbyPaths); i += 100 {
				end := i + 100
				if end > len(deletedEmbyPaths) {
					end = len(deletedEmbyPaths)
				}
				_ = s.embyClient.NotifyPathsUpdated(ctx, deletedEmbyPaths[i:end], "Deleted")
			}
		}
		var totalDur time.Duration
		interrupted := false
		for _, vacatedShard := range vacatedShards {
			if ctx.Err() != nil || s.IsVIPActivationInProgress() {
				interrupted = true
				break
			}
			res := s.embyClient.WaitForLibraryBatchSyncForShard(ctx, itemType, vacatedShard, -1, 0, nil, s.IsVIPActivationInProgress)
			totalDur += res.Duration
			if res.InterruptedByVIP {
				interrupted = true
				break
			}
		}
		if interrupted {
			log.Printf("[Reshard] Legacy %s prune sync yielded to VIP activation after %s.", itemType, formatDuration(totalDur))
		} else {
			log.Printf("[Reshard] Legacy %s prune sync completed in %s.", itemType, formatDuration(totalDur))
		}
	} else {
		log.Printf("[Reshard] Bulk legacy cleanup removed %d verified %s folder(s).", removed, itemType)
	}

	if stats, err := s.database.GetShardStats(); err == nil {
		if itemType == "movie" && stats.LegacyMovies == 0 && stats.PendingCleanupMovies == 0 {
			log.Printf("[Reshard] Milestone: All %d movie(s) are now migrated into Movie Shards; legacy Movies/ root is clean.", stats.ShardedMovies)
		} else if itemType == "series" && stats.LegacySeries == 0 && stats.PendingCleanupSeries == 0 {
			log.Printf("[Reshard] Milestone: All %d series are now migrated into TV Shards; legacy TV Shows/ root is clean.", stats.ShardedSeries)
		}
	}
}
