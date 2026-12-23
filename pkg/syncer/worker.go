package syncer

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"strings"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/emby"
	"dp2strm/pkg/models"
	"dp2strm/pkg/sanitizer"
)

type batchSample struct {
	itemType   string
	shard      string
	tmdbID     string
	imdbID     string
	title      string
	folderName string
}

type taskSummary struct {
	Pass1Files      int
	EpisodeFiles    int
	DeletedFiles    int
	Shard           string
	IsAutoActivate  bool
	DeletedEmbyPath string
	Sample          *batchSample
	EpisodeSample   *batchSample
	ActivatedSeries *activatedSeriesRef
}

type ingestBatch struct {
	itemType         string
	shard            string
	shardLocked      bool
	isDrip           bool
	tasks            []*models.QueueItem
	pass1Count       int
	episodeCount     int
	deleteCount      int
	beforeCount      int
	hasBeforeCount   bool
	hadAuto          bool
	samples          []batchSample
	episodeSample    *batchSample
	activatedSeries  []activatedSeriesRef
	deletedEmbyPaths []string
}

func newIngestBatch() *ingestBatch {
	return &ingestBatch{beforeCount: -1}
}

func (b *ingestBatch) isEmpty() bool {
	return len(b.tasks) == 0
}

func (b *ingestBatch) hasDiskWork() bool {
	return b.pass1Count > 0 || b.episodeCount > 0 || b.deleteCount > 0
}

func (b *ingestBatch) reset() {
	b.itemType = ""
	b.shard = ""
	b.shardLocked = false
	b.isDrip = false
	b.tasks = nil
	b.pass1Count = 0
	b.episodeCount = 0
	b.deleteCount = 0
	b.beforeCount = -1
	b.hasBeforeCount = false
	b.hadAuto = false
	b.samples = nil
	b.episodeSample = nil
	b.activatedSeries = nil
	b.deletedEmbyPaths = nil
}

func (b *ingestBatch) popPreference(fallbackType string) string {
	if b.itemType != "" {
		return b.itemType
	}
	return fallbackType
}

func (b *ingestBatch) conflictsWithTask(task *models.QueueItem) bool {
	if task == nil || !b.hasDiskWork() {
		return false
	}
	taskIsDrip := task.Action == "activate" && task.Priority < models.PriorityVIP
	if b.isDrip != taskIsDrip {
		return true
	}
	if b.itemType != "" && task.ItemType != b.itemType {
		return true
	}
	if b.shardLocked && task.Shard != b.shard {
		return true
	}
	return false
}

func (b *ingestBatch) shouldFlush(itemLimit, epLimit int) bool {
	return b.pass1Count >= itemLimit || b.episodeCount >= epLimit || b.deleteCount >= 500
}

func (b *ingestBatch) addSuccess(task *models.QueueItem, sum *taskSummary) {
	b.tasks = append(b.tasks, task)
	if sum == nil {
		return
	}
	b.pass1Count += sum.Pass1Files
	b.episodeCount += sum.EpisodeFiles
	b.deleteCount += sum.DeletedFiles
	if sum.IsAutoActivate {
		b.hadAuto = true
	}
	if (sum.Pass1Files > 0 || sum.EpisodeFiles > 0 || sum.DeletedFiles > 0) && !b.shardLocked {
		b.itemType = task.ItemType
		if sum.Shard != "" {
			b.shard = sum.Shard
		} else {
			b.shard = task.Shard
		}
		b.shardLocked = true
		b.isDrip = task.Action == "activate" && task.Priority < models.PriorityVIP
	}
	if sum.DeletedEmbyPath != "" {
		b.deletedEmbyPaths = append(b.deletedEmbyPaths, sum.DeletedEmbyPath)
	}
	if sum.Sample != nil {
		b.samples = append(b.samples, *sum.Sample)
		if len(b.samples) > 3 {
			b.samples = b.samples[len(b.samples)-3:]
		}
	}
	if sum.EpisodeSample != nil {
		epSample := *sum.EpisodeSample
		b.episodeSample = &epSample
	}
	if sum.ActivatedSeries != nil {
		b.activatedSeries = append(b.activatedSeries, *sum.ActivatedSeries)
	}
}

func isLibraryCountAction(action string) bool {
	switch action {
	case "write_movie", "write_series_shell", "reconcile_movie", "reconcile_series", "activate", "delete":
		return true
	default:
		return false
	}
}

func (b *ingestBatch) maybeSnapshotBeforeCount(ctx context.Context, client *emby.Client, task *models.QueueItem) {
	if b.hasBeforeCount || client == nil || !client.IsConfigured() || task == nil || !isLibraryCountAction(task.Action) {
		return
	}
	if b.itemType != "" && b.itemType != task.ItemType {
		return
	}
	if cnt, err := client.GetLibraryItemCount(ctx, task.ItemType); err == nil {
		b.beforeCount = cnt
		b.hasBeforeCount = true
	}
}

func oppositeItemType(t string) string {
	if t == "series" {
		return "movie"
	}
	return "series"
}

func (b *ingestBatch) flush(ctx context.Context, s *Syncer, preferredType *string, lastMaintenanceFlush *time.Time, waitCooldown bool) {
	if len(b.tasks) == 0 {
		return
	}
	if b.hasDiskWork() {
		targetType := b.itemType
		if targetType == "" {
			targetType = b.tasks[0].ItemType
		}
		beforeCnt := -1
		if b.hasBeforeCount {
			beforeCnt = b.beforeCount
		}
		s.flushEmbyBatch(ctx, targetType, b.shard, b.tasks, b.pass1Count, b.episodeCount, b.deleteCount, beforeCnt, b.samples, b.episodeSample, b.activatedSeries, b.deletedEmbyPaths, b.hadAuto, waitCooldown)
		if preferredType != nil {
			*preferredType = oppositeItemType(targetType)
		}
	} else {
		s.flushMaintenanceBatch(ctx, b.tasks, time.Since(*lastMaintenanceFlush))
		if len(b.activatedSeries) > 0 {
			s.refreshActivatedSeriesPlaceholders(ctx, b.activatedSeries)
		}
	}
	b.reset()
	*lastMaintenanceFlush = time.Now()
}

func (s *Syncer) embyWorkerLoop(ctx context.Context) {
	defer s.workerWg.Done()
	if s.embyConfigured() {
		log.Println("[Queue] Coordinated Emby ingestion worker online.")
	} else {
		log.Println("[Queue] Standalone disk ingestion worker online.")
	}

	preferredType := "series"
	reshardPreferredType := "series"
	batch := newIngestBatch()
	lastMaintenanceFlush := time.Now()
	loggedEmpty := false

	itemBatchLimit := s.embyItemBatchSize()
	epBatchLimit := s.embyEpisodeBatchSize()
	var lastScanCheck time.Time

	for {
		select {
		case <-ctx.Done():
			if s.embyConfigured() {
				log.Println("[Queue] Emby ingestion worker shutting down.")
			} else {
				log.Println("[Queue] Standalone disk ingestion worker shutting down.")
			}
			return
		default:
		}

		if s.database == nil {
			time.Sleep(1 * time.Second)
			continue
		}

		s.WaitForVIPActivations(ctx)

		if batch.isEmpty() && s.embyClient != nil && s.embyClient.IsConfigured() && time.Since(lastScanCheck) >= 5*time.Second {
			lastScanCheck = time.Now()
			if s.embyClient.IsLibraryScanRunning(ctx) {
				log.Println("[Ingest] Emby library scan running; pausing worker until Idle...")
				scanStart := time.Now()
				if s.embyClient.WaitForScanCompletion(ctx, 24*time.Hour) && !s.IsVIPActivationInProgress() {
					dur := time.Since(scanStart)
					s.recordEmbyScanDuration(dur)
					log.Printf("[Ingest] Emby library scan completed in %s. Resuming worker.", formatDuration(dur))
				}
				lastScanCheck = time.Now()
			} else if libName, _, pct, active := s.embyClient.GetAnyLibraryRefreshProgress(ctx); active {
				log.Printf("[Ingest] Emby %s library refresh active (%.1f%%); waiting before starting next batch...", libName, pct)
				_ = s.embyClient.WaitForAnyRefreshIdle(ctx)
				lastScanCheck = time.Now()
			}
		}

		s.WaitForVIPActivations(ctx)

		if batch.isEmpty() && s.runPendingURLMigration(ctx) {
			loggedEmpty = false
			continue
		}

		task, err := s.database.PopNextTaskForBatchMode(batch.popPreference(preferredType), batch.itemType, batch.shard, batch.shardLocked, batch.isDrip)
		if err != nil {
			log.Printf("[Queue] Error polling queue: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		if task == nil {
			if !batch.isEmpty() {
				wasFileBatch := batch.hasDiskWork()
				batch.flush(ctx, s, &preferredType, &lastMaintenanceFlush, wasFileBatch)
				continue
			}
			if s.maybeRunReshardStep(ctx, &reshardPreferredType) {
				loggedEmpty = false
				continue
			}
			if !loggedEmpty {
				summary := s.GetQueueProgressSummary()
				if summary.RemainingTasks == 0 && summary.CompletedTasks > 0 {
					log.Printf("[Queue] All sync queue tasks completed! Progress: %s.", summary.ProgressString())
				}
				loggedEmpty = true
			}
			time.Sleep(1 * time.Second)
			continue
		}

		loggedEmpty = false
		if batch.conflictsWithTask(task) {
			_ = s.database.RequeueTask(task.ID)
			batch.flush(ctx, s, &preferredType, &lastMaintenanceFlush, true)
			continue
		}

		// Background drip activation guards (disabled check + active viewer yield + daily cap + pace delay)
		if task.Action == "activate" && task.Priority < models.PriorityVIP {
			if s.cfg.AutoActivateDailyLimit <= 0 {
				_ = s.database.MarkTaskComplete(task.ID)
				continue
			}
			if s.cfg.AutoActivatePauseOnPlayback && s.embyClient != nil && s.embyClient.IsConfigured() && s.embyClient.HasActivePlayback(ctx) {
				_ = s.database.RequeueTask(task.ID)
				log.Println("[Drip] Active Emby playback detected; pausing drip activation for 15s.")
				select {
				case <-ctx.Done():
					return
				case <-time.After(15 * time.Second):
				}
				continue
			}

			if s.cfg.AutoActivateDailyLimit > 0 {
				if used, uErr := s.database.GetRecentAutoActivationCount(24 * time.Hour); uErr == nil && used >= s.cfg.AutoActivateDailyLimit {
					// Daily budget reached; drop pending background task cleanly until next drip window.
					_ = s.database.MarkTaskComplete(task.ID)
					continue
				}
			}

			s.waitAutoActivatePace(ctx)
		}

		batch.maybeSnapshotBeforeCount(ctx, s.embyClient, task)
		pErr, sum := s.processQueueTaskInBatch(ctx, task, batch.episodeCount, epBatchLimit)
		if pErr != nil {
			log.Printf("[Queue] Task %d failed (%s %d: %s): %v", task.ID, task.ItemType, task.ItemID, task.Action, pErr)
			_ = s.database.MarkTaskFailed(task.ID, pErr.Error())
		} else {
			batch.addSuccess(task, sum)
		}

		if batch.shouldFlush(itemBatchLimit, epBatchLimit) {
			batch.flush(ctx, s, &preferredType, &lastMaintenanceFlush, true)
		} else if !batch.hasDiskWork() && (time.Since(lastMaintenanceFlush) >= 10*time.Second || len(batch.tasks) >= 1000) {
			batch.flush(ctx, s, &preferredType, &lastMaintenanceFlush, false)
		}
	}
}

func (s *Syncer) canInlineAutoActivate(ctx context.Context, st *db.SeriesState, batchEpisodes, epBatchLimit int) bool {
	if s.cfg == nil || s.cfg.AutoActivateDailyLimit <= 0 || s.source == nil || !s.source.IsConfigured() || s.database == nil || st == nil || st.IsActivated {
		return false
	}
	if st.ActivationRetryAfter != nil && st.ActivationRetryAfter.After(time.Now()) {
		return false
	}
	if s.isCircuitTripped() || s.IsVIPActivationInProgress() {
		return false
	}
	if epBatchLimit <= 0 || batchEpisodes >= epBatchLimit {
		return false
	}
	usedToday, err := s.database.GetRecentAutoActivationCount(24 * time.Hour)
	if err != nil || usedToday >= s.cfg.AutoActivateDailyLimit {
		return false
	}
	interval := s.cfg.AutoActivateInterval
	if interval <= 0 {
		interval = 1 * time.Hour
	}
	batchCap := s.cfg.AutoActivateBatchSize
	if batchCap <= 0 {
		batchCap = 5
	}
	usedWindow, err := s.database.GetRecentAutoActivationCount(interval)
	if err != nil || usedWindow >= batchCap {
		return false
	}
	if s.cfg.AutoActivatePauseOnPlayback && s.embyClient != nil && s.embyClient.IsConfigured() && s.embyClient.HasActivePlayback(ctx) {
		return false
	}
	return true
}

func (s *Syncer) processQueueTask(ctx context.Context, task *models.QueueItem) (error, *taskSummary) {
	return s.processQueueTaskInBatch(ctx, task, 0, s.embyEpisodeBatchSize())
}

func (s *Syncer) processQueueTaskInBatch(ctx context.Context, task *models.QueueItem, batchEps, epLimit int) (error, *taskSummary) {
	sum := &taskSummary{}

	switch task.Action {
	case "write_movie":
		mst, err := s.database.GetMovieState(task.ItemID)
		if err != nil || mst == nil {
			return nil, sum
		}
		variants, err := s.database.GetMovieStreamVariants(task.ItemID)
		if err != nil {
			return err, nil
		}
		created, migrated, wErr := s.WriteMovieFilesDetailed(mst, variants, false)
		if wErr != nil {
			return wErr, nil
		}
		sum.Shard = mst.Shard
		if created > 0 {
			sum.Pass1Files = 1
			if !migrated {
				sum.Sample = &batchSample{
					itemType:   "movie",
					shard:      mst.Shard,
					tmdbID:     mst.TMDBID,
					imdbID:     mst.IMDBID,
					title:      mst.Title,
					folderName: mst.FolderName,
				}
			}
		}
		return nil, sum

	case "write_series_shell":
		st, err := s.database.GetSeriesState(task.ItemID)
		if err != nil || st == nil {
			return nil, sum
		}
		if st.IsActivated {
			created, pErr := s.PopulateActivatedSeries(ctx, st.SeriesID, false)
			if pErr != nil {
				return pErr, nil
			}
			sum.Shard = st.Shard
			sum.EpisodeFiles = created
			sum.ActivatedSeries = &activatedSeriesRef{SeriesID: st.SeriesID, ForceS01E01: false}
			if created > 0 {
				sum.EpisodeSample = &batchSample{
					itemType:   "series",
					shard:      st.Shard,
					tmdbID:     st.TMDBID,
					imdbID:     st.IMDBID,
					title:      st.Title,
					folderName: st.FolderName,
				}
			}
			return nil, sum
		}
		inlineAttempted := false
		existedBefore := false
		if s.canInlineAutoActivate(ctx, st, batchEps, epLimit) {
			inlineAttempted = true
			cleanTitle := sanitizer.CleanTitle(st.Title)
			canonicalFolder := sanitizer.BuildFolderName(cleanTitle, st.Year, st.TMDBID, st.IMDBID)
			resolvedShard, _, assignDB := s.resolveItemWriteRoot("series", st.Shard, st.SeriesID, st.TMDBID, st.IMDBID, canonicalFolder, st.FolderName, cleanTitle, st.Year)
			if assignDB && s.database != nil {
				_ = s.database.UpdateSeriesShard(st.SeriesID, resolvedShard)
				st.Shard = resolvedShard
			}
			existedBefore = dirHasAnySTRM(models.ItemFolderDir(s.cfg.OutputDir, "series", st.Shard, canonicalFolder))
			s.waitAutoActivatePace(ctx)
			createdEps, pErr := s.PopulateActivatedSeries(ctx, st.SeriesID, false)
			if pErr == nil {
				refreshed, gErr := s.database.GetSeriesState(st.SeriesID)
				if gErr == nil && refreshed != nil {
					st = refreshed
				}
				if createdEps > 0 {
					if st.FolderName == "" {
						st.FolderName = canonicalFolder
					}
					_ = s.database.RecordActivationAudit(st.SeriesID, "auto")
					sum.Shard = st.Shard
					sum.EpisodeFiles = createdEps
					sum.IsAutoActivate = true
					sample := &batchSample{
						itemType:   "series",
						shard:      st.Shard,
						tmdbID:     st.TMDBID,
						imdbID:     st.IMDBID,
						title:      st.Title,
						folderName: st.FolderName,
					}
					if !existedBefore {
						sum.Pass1Files = 1
						sum.Sample = sample
					} else {
						sum.EpisodeSample = sample
						sum.ActivatedSeries = &activatedSeriesRef{SeriesID: st.SeriesID, ForceS01E01: true}
					}
					log.Printf("[Ingest] Direct-activated new series %q (ID %d, %d episode(s)) inline in shard %q.",
						st.Title, st.SeriesID, createdEps, st.Shard)
					return nil, sum
				}
				if st != nil && st.IsActivated {
					sum.Shard = st.Shard
					log.Printf("[Ingest] Inline direct-activation left series %q (ID %d) activated with 0 new files; skipping placeholder shell.",
						st.Title, st.SeriesID)
					return nil, sum
				}
			}
			if pErr != nil {
				log.Printf("[Ingest] Inline direct-activation skipped for series %q (ID %d): %v; falling back to placeholder shell.", st.Title, st.SeriesID, pErr)
			}
		}
		created, migrated, wErr := s.WriteSeriesShellDetailed(st)
		if wErr != nil {
			return wErr, nil
		}
		if inlineAttempted && created == 0 && !existedBefore && dirHasAnySTRM(models.ItemFolderDir(s.cfg.OutputDir, "series", st.Shard, sanitizer.BuildFolderName(sanitizer.CleanTitle(st.Title), st.Year, st.TMDBID, st.IMDBID))) {
			created = 1
		}
		sum.Shard = st.Shard
		if created > 0 {
			sum.Pass1Files = 1
			if !migrated {
				sum.Sample = &batchSample{
					itemType:   "series",
					shard:      st.Shard,
					tmdbID:     st.TMDBID,
					imdbID:     st.IMDBID,
					title:      st.Title,
					folderName: st.FolderName,
				}
			}
		}
		return nil, sum

	case "activate":
		if task.ItemType != "series" {
			return nil, sum
		}
		newEps, err := s.PopulateActivatedSeries(ctx, task.ItemID, false)
		if err != nil {
			return err, nil
		}
		sum.EpisodeFiles = newEps
		sum.Shard = task.Shard
		st, sErr := s.database.GetSeriesState(task.ItemID)
		if sErr == nil && st != nil {
			sum.Shard = st.Shard
		}
		if task.Priority < models.PriorityVIP {
			sum.IsAutoActivate = true
			sum.ActivatedSeries = &activatedSeriesRef{SeriesID: task.ItemID, ForceS01E01: true}
			if newEps > 0 && st != nil {
				sum.EpisodeSample = &batchSample{
					itemType:   "series",
					shard:      st.Shard,
					tmdbID:     st.TMDBID,
					imdbID:     st.IMDBID,
					title:      st.Title,
					folderName: st.FolderName,
				}
			}
			_ = s.database.RecordActivationAudit(task.ItemID, "auto")
			log.Printf("[Drip] Auto-activated Series ID %d (%d new episode .strm files written).", task.ItemID, newEps)
		} else {
			_ = s.database.RecordActivationAudit(task.ItemID, "vip")
			s.TriggerTargetedEmbySeriesRefresh(ctx, task.ItemID)
		}
		return nil, sum

	case "update_episodes":
		if task.ItemType != "series" {
			return nil, sum
		}
		newEps, createdPaths, err := s.PopulateActivatedSeriesDetailed(ctx, task.ItemID, true)
		if err != nil {
			return err, nil
		}
		sum.Shard = task.Shard
		if st, sErr := s.database.GetSeriesState(task.ItemID); sErr == nil && st != nil {
			sum.Shard = st.Shard
		}
		sum.EpisodeFiles = newEps
		if newEps > 0 {
			log.Printf("[Worker] Series ID %d updated with %d new episode .strm file(s).", task.ItemID, newEps)
			if newEps < s.embyEpisodeBatchSize() {
				if s.TriggerEmbyEpisodeUpdateRefresh(ctx, task.ItemID, createdPaths) {
					sum.EpisodeFiles = 0 // Already notified/scanned targeted show
				}
			}
		}
		return nil, sum

	case "reconcile_movie":
		mst, err := s.database.GetMovieState(task.ItemID)
		if err != nil || mst == nil {
			return nil, sum
		}
		variants, _ := s.database.GetMovieStreamVariants(task.ItemID)
		created, migrated, wErr := s.WriteMovieFilesDetailed(mst, variants, false)
		if wErr != nil {
			return wErr, nil
		}
		sum.Shard = mst.Shard
		if created > 0 {
			sum.Pass1Files = 1
			if !migrated {
				sum.Sample = &batchSample{
					itemType:   "movie",
					shard:      mst.Shard,
					tmdbID:     mst.TMDBID,
					imdbID:     mst.IMDBID,
					title:      mst.Title,
					folderName: mst.FolderName,
				}
			}
		}
		return nil, sum

	case "reconcile_series":
		st, err := s.database.GetSeriesState(task.ItemID)
		if err != nil || st == nil {
			return nil, sum
		}
		if !st.IsActivated {
			created, migrated, wErr := s.WriteSeriesShellDetailed(st)
			if wErr != nil {
				return wErr, nil
			}
			sum.Shard = st.Shard
			if created > 0 {
				sum.Pass1Files = 1
				if !migrated {
					sum.Sample = &batchSample{
						itemType:   "series",
						shard:      st.Shard,
						tmdbID:     st.TMDBID,
						imdbID:     st.IMDBID,
						title:      st.Title,
						folderName: st.FolderName,
					}
				}
			}
		} else {
			newEps, pErr := s.PopulateActivatedSeries(ctx, st.SeriesID, false)
			if pErr != nil {
				return pErr, nil
			}
			sum.Shard = st.Shard
			sum.EpisodeFiles = newEps
			sum.ActivatedSeries = &activatedSeriesRef{SeriesID: st.SeriesID, ForceS01E01: false}
			if newEps > 0 {
				sum.EpisodeSample = &batchSample{
					itemType:   "series",
					shard:      st.Shard,
					tmdbID:     st.TMDBID,
					imdbID:     st.IMDBID,
					title:      st.Title,
					folderName: st.FolderName,
				}
			}
		}
		return nil, sum

	case "delete":
		cleanedOutputDir := filepath.Clean(s.cfg.OutputDir)
		dirRemoved := false
		removeSafe := func(abs string) {
			if removed, err := safeRemoveUnderDir(cleanedOutputDir, abs); err == nil && removed {
				dirRemoved = true
			}
		}

		var folderName, shard, legacyPath string
		if task.ItemType == "series" {
			st, err := s.database.GetSeriesState(task.ItemID)
			if err != nil || st == nil || st.DeletedAt == nil {
				return nil, sum
			}
			folderName, shard, legacyPath = st.FolderName, st.Shard, st.LegacyPath
			if folderName != "" {
				removeSafe(models.ItemFolderDir(s.cfg.OutputDir, "series", shard, folderName))
			}
			if legacyPath != "" && !filepath.IsAbs(legacyPath) {
				removeSafe(filepath.Join(cleanedOutputDir, legacyPath))
			}
			_ = s.database.DeleteSeriesWithCleanup(st.SeriesID)
		} else {
			mst, err := s.database.GetMovieState(task.ItemID)
			if err != nil || mst == nil || mst.DeletedAt == nil {
				return nil, sum
			}
			folderName, shard, legacyPath = mst.FolderName, mst.Shard, mst.LegacyPath
			if folderName != "" {
				removeSafe(models.ItemFolderDir(s.cfg.OutputDir, "movie", shard, folderName))
			}
			if legacyPath != "" && !filepath.IsAbs(legacyPath) {
				removeSafe(filepath.Join(cleanedOutputDir, legacyPath))
			}
			_ = s.database.DeleteMovieWithCleanup(mst.MovieID)
		}

		sum.Shard = shard
		if sum.Shard == "" {
			sum.Shard = task.Shard
		}
		if dirRemoved {
			sum.DeletedFiles = 1
			if s.embyClient != nil && s.embyClient.IsConfigured() && folderName != "" {
				if embyRoot := s.embyClient.GetItemEmbyRootPath(task.ItemType, sum.Shard); embyRoot != "" {
					sum.DeletedEmbyPath = filepath.Join(embyRoot, folderName)
				}
			}
		}
		return nil, sum
	}

	return nil, sum
}

func (s *Syncer) flushMaintenanceBatch(ctx context.Context, tasks []*models.QueueItem, elapsed time.Duration) {
	if len(tasks) == 0 {
		return
	}
	ids := make([]int, len(tasks))
	for i, t := range tasks {
		ids[i] = t.ID
	}
	_ = s.database.MarkTasksComplete(ids)
	s.progressMu.Lock()
	s.completedTasks += int64(len(tasks))
	s.progressMu.Unlock()

	summary := s.GetQueueProgressSummary()
	rate := 0
	if elapsed.Seconds() > 0 {
		rate = int(float64(len(tasks)) / elapsed.Seconds())
	}
	log.Printf("[Maintenance] Verified %d item(s) in %s | Progress: %s | Rate: %d items/s | %d remaining",
		len(tasks), formatDuration(elapsed), summary.ProgressString(), rate, summary.RemainingTasks)
}

func (s *Syncer) flushEmbyBatch(
	ctx context.Context,
	batchType string,
	batchShard string,
	tasks []*models.QueueItem,
	pass1Count, episodeCount, deleteCount int,
	beforeCount int,
	samples []batchSample,
	episodeSample *batchSample,
	activatedSeries []activatedSeriesRef,
	deletedEmbyPaths []string,
	hadAutoActivate bool,
	waitCooldown bool,
) {
	if len(tasks) == 0 {
		return
	}

	var mAdds, mRec, mDel int
	var sAdds, sUpd, sRec, sAct, sDel int
	ids := make([]int, 0, len(tasks))
	for _, t := range tasks {
		if t.ItemType == "movie" {
			switch {
			case t.Action == "write_movie":
				mAdds++
			case strings.HasPrefix(t.Action, "reconcile"):
				mRec++
			case t.Action == "delete":
				mDel++
			}
		} else {
			switch {
			case t.Action == "write_series_shell":
				sAdds++
			case t.Action == "update_episodes":
				sUpd++
			case strings.HasPrefix(t.Action, "reconcile"):
				sRec++
			case t.Action == "activate":
				sAct++
			case t.Action == "delete":
				sDel++
			}
		}
		ids = append(ids, t.ID)
	}
	_ = s.database.MarkTasksComplete(ids)

	s.progressMu.Lock()
	s.completedTasks += int64(len(tasks))
	s.progressMu.Unlock()

	if pass1Count == 0 && episodeCount == 0 && deleteCount == 0 {
		return
	}

	var sections []string
	if mStr := formatActionBreakdown(mAdds+mRec+mDel, "Movies", mAdds, 0, mRec, 0, mDel); mStr != "" {
		sections = append(sections, mStr)
	}
	if sStr := formatActionBreakdown(sAdds+sUpd+sRec+sAct+sDel, "Series", sAdds, sUpd, sRec, sAct, sDel); sStr != "" {
		sections = append(sections, sStr)
	}

	shardTag := ""
	if batchShard != "" {
		shardTag = fmt.Sprintf(" | Shard: %s", batchShard)
	}
	delTag := ""
	if deleteCount > 0 {
		delTag = fmt.Sprintf(", %d deletion(s)", deleteCount)
	}

	if s.embyConfigured() {
		s.WaitForVIPActivations(ctx)

		targetType := batchType
		if targetType == "" {
			if sAdds+sUpd+sRec+sAct+sDel > mAdds+mRec+mDel {
				targetType = "series"
			} else {
				targetType = "movie"
			}
		}

		var sampleCheckFn func(context.Context) bool
		if pass1Count > 0 && len(samples) > 0 {
			lastSample := samples[len(samples)-1]
			sampleCheckFn = func(cctx context.Context) bool {
				if lastSample.shard != "" {
					return s.embyClient.HasItemAtShardPath(cctx, lastSample.itemType, lastSample.shard, lastSample.tmdbID, lastSample.imdbID, lastSample.title, lastSample.folderName)
				}
				return s.embyClient.HasItemAtFolder(cctx, lastSample.itemType, lastSample.tmdbID, lastSample.imdbID, lastSample.title, lastSample.folderName)
			}
		} else if pass1Count == 0 && episodeCount > 0 && episodeSample != nil {
			epSample := *episodeSample
			sampleCheckFn = func(cctx context.Context) bool {
				id, _ := s.embyClient.FindSeriesItemID(cctx, epSample.tmdbID, epSample.imdbID, epSample.title, epSample.folderName)
				if id == "" {
					return false
				}
				eps, err := s.embyClient.GetSeriesEpisodes(cctx, id)
				return err == nil && len(eps) >= 2
			}
		}

		modeAction := "Triggering targeted Emby shard refresh..."
		if s.embyClient.HasRealtimeMonitor(targetType) {
			modeAction = "Waiting for Emby Real-Time Monitor..."
			if len(deletedEmbyPaths) > 0 && len(deletedEmbyPaths) <= 500 {
				for i := 0; i < len(deletedEmbyPaths); i += 100 {
					end := i + 100
					if end > len(deletedEmbyPaths) {
						end = len(deletedEmbyPaths)
					}
					_ = s.embyClient.NotifyPathsUpdated(ctx, deletedEmbyPaths[i:end], "Deleted")
				}
			}
		}

		summaryBefore := s.GetQueueProgressSummary()
		log.Printf("[Ingest] Batch ready (%d item(s), %d episode file(s)%s [%s]%s). %s | %s | %s",
			pass1Count, episodeCount, delTag, strings.Join(sections, " | "), shardTag, modeAction, summaryBefore.ProgressString(), summaryBefore.EstimateString())

		expectedDelta := pass1Count - deleteCount
		res := s.embyClient.WaitForLibraryBatchSyncForShard(ctx, targetType, batchShard, beforeCount, expectedDelta, sampleCheckFn, s.IsVIPActivationInProgress)
		if res.InterruptedByVIP {
			after := s.GetQueueProgressSummary()
			log.Printf("[Ingest] Emby %s scan paused for VIP activation after %s. | %s | %s",
				targetType, formatDuration(res.Duration), after.ProgressString(), after.RemainingString())
		} else {
			s.recordEmbyScanDuration(res.Duration)
			after := s.GetQueueProgressSummary()
			libLabel := "Movies"
			if targetType == "series" {
				libLabel = "TV"
			}
			countDelta := ""
			if res.HasAfterCount {
				if beforeCount >= 0 {
					diff := res.AfterCount - beforeCount
					sign := ""
					if diff >= 0 {
						sign = "+"
					}
					countDelta = fmt.Sprintf(" | Emby %s: %d -> %d (%s%d)", libLabel, beforeCount, res.AfterCount, sign, diff)
				} else {
					countDelta = fmt.Sprintf(" | Emby %s: %d", libLabel, res.AfterCount)
				}
			}
			log.Printf("[Ingest] Emby %s sync completed in %s (avg %s/batch)%s. | %s | %s",
				targetType, formatDuration(res.Duration), formatDuration(after.AvgScanDuration), countDelta, after.ProgressString(), after.RemainingString())
		}

		for {
			s.WaitForVIPActivations(ctx)
			if ctx.Err() != nil {
				return
			}
			schedRunning := s.embyClient.IsLibraryScanRunning(ctx)
			_, _, _, vfActive := s.embyClient.GetAnyLibraryRefreshProgress(ctx)
			if !schedRunning && !vfActive {
				break
			}
			recallStart := time.Now()
			if schedRunning {
				if s.embyClient.WaitForScanCompletion(ctx, 24*time.Hour) && !s.IsVIPActivationInProgress() {
					s.recordEmbyScanDuration(time.Since(recallStart))
				}
			} else {
				_ = s.embyClient.WaitForAnyRefreshIdle(ctx)
			}
		}

		if len(activatedSeries) > 0 {
			s.refreshActivatedSeriesPlaceholders(ctx, activatedSeries)
		}
	} else {
		after := s.GetQueueProgressSummary()
		log.Printf("[Ingest] Wrote batch (%d item(s), %d episode file(s)%s [%s]%s). | %s | %s",
			pass1Count, episodeCount, delTag, strings.Join(sections, " | "), shardTag, after.ProgressString(), after.RemainingString())
	}

	if waitCooldown {
		cooldown := s.cfg.EmbyBatchCooldown
		if hadAutoActivate && s.cfg.AutoActivateCooldown > cooldown {
			cooldown = s.cfg.AutoActivateCooldown
		}
		if cooldown > 0 {
			if cooldown >= 5*time.Second {
				log.Printf("[Ingest] Resting %s before next batch...", formatDuration(cooldown))
			}
			t := time.NewTimer(cooldown)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
			s.WaitForVIPActivations(ctx)
		}
	}
}
