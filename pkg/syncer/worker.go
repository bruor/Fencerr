package syncer

import (
	"context"
	"log"
	"strings"
	"time"

	"dp2strm/pkg/models"
)

type taskSummary struct {
	Pass1Files     int
	EpisodeFiles   int
	IsAutoActivate bool
}

func (s *Syncer) embyWorkerLoop(ctx context.Context) {
	defer s.workerWg.Done()
	log.Println("[Queue] Coordinated Emby ingestion worker online.")

	preferredType := "series"
	var batchTasks []*models.QueueItem
	var batchPass1 int
	var batchEpisodes int
	var batchHadAutoActivate bool
	lastMaintenanceFlush := time.Now()
	loggedEmpty := false

	itemBatchLimit := s.embyItemBatchSize()
	epBatchLimit := s.embyEpisodeBatchSize()
	var lastScanCheck time.Time

	for {
		select {
		case <-ctx.Done():
			log.Println("[Queue] Emby ingestion worker shutting down.")
			return
		default:
		}

		if s.database == nil {
			time.Sleep(1 * time.Second)
			continue
		}

		s.WaitForVIPActivations(ctx)

		if s.embyClient != nil && s.embyClient.IsConfigured() && time.Since(lastScanCheck) >= 5*time.Second {
			lastScanCheck = time.Now()
			if s.embyClient.IsLibraryScanRunning(ctx) {
				log.Println("[Ingest] Emby library scan running; pausing worker until Idle...")
				scanStart := time.Now()
				if s.embyClient.WaitForScanCompletion(ctx, 24*time.Hour) {
					dur := time.Since(scanStart)
					s.recordEmbyScanDuration(dur)
					log.Printf("[Ingest] Emby library scan completed in %s. Resuming worker.", formatDuration(dur))
				}
				lastScanCheck = time.Now()
			}
		}

		s.WaitForVIPActivations(ctx)

		task, err := s.database.PopNextTask(preferredType)
		if err != nil {
			log.Printf("[Queue] Error polling queue: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		if task == nil {
			if len(batchTasks) > 0 {
				if batchPass1 > 0 || batchEpisodes > 0 {
					s.flushEmbyBatch(ctx, batchTasks, batchPass1, batchEpisodes, batchHadAutoActivate)
				} else {
					s.flushMaintenanceBatch(ctx, batchTasks, time.Since(lastMaintenanceFlush))
				}
				batchTasks = nil
				batchPass1 = 0
				batchEpisodes = 0
				batchHadAutoActivate = false
				lastMaintenanceFlush = time.Now()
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
		if task.ItemType == "series" {
			preferredType = "movie"
		} else {
			preferredType = "series"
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

		pErr, sum := s.processQueueTask(ctx, task)
		if pErr != nil {
			log.Printf("[Queue] Task %d failed (%s %d: %s): %v", task.ID, task.ItemType, task.ItemID, task.Action, pErr)
			_ = s.database.MarkTaskFailed(task.ID, pErr.Error())
		} else {
			batchTasks = append(batchTasks, task)
			if sum != nil {
				batchPass1 += sum.Pass1Files
				batchEpisodes += sum.EpisodeFiles
				if sum.IsAutoActivate {
					batchHadAutoActivate = true
				}
			}
		}

		if batchPass1 >= itemBatchLimit || batchEpisodes >= epBatchLimit {
			s.flushEmbyBatch(ctx, batchTasks, batchPass1, batchEpisodes, batchHadAutoActivate)
			batchTasks = nil
			batchPass1 = 0
			batchEpisodes = 0
			batchHadAutoActivate = false
			lastMaintenanceFlush = time.Now()
		} else if batchPass1 == 0 && batchEpisodes == 0 && (time.Since(lastMaintenanceFlush) >= 10*time.Second || len(batchTasks) >= 1000) {
			s.flushMaintenanceBatch(ctx, batchTasks, time.Since(lastMaintenanceFlush))
			batchTasks = nil
			lastMaintenanceFlush = time.Now()
		}
	}
}

func (s *Syncer) waitAutoActivatePace(ctx context.Context) {
	delay := s.cfg.AutoActivatePaceDelay
	if delay <= 0 {
		return
	}
	s.paceMu.Lock()
	since := time.Since(s.lastAutoActivatePace)
	wait := delay - since
	s.paceMu.Unlock()

	if wait > 0 {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}

	s.paceMu.Lock()
	s.lastAutoActivatePace = time.Now()
	s.paceMu.Unlock()
}

func (s *Syncer) processQueueTask(ctx context.Context, task *models.QueueItem) (error, *taskSummary) {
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
		created, wErr := s.WriteMovieFiles(mst, variants, false)
		if wErr != nil {
			return wErr, nil
		}
		if created > 0 {
			sum.Pass1Files = 1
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
			sum.EpisodeFiles = created
			return nil, sum
		}
		created, wErr := s.WriteSeriesShell(st)
		if wErr != nil {
			return wErr, nil
		}
		if created > 0 {
			sum.Pass1Files = 1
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
		if task.Priority < models.PriorityVIP {
			sum.IsAutoActivate = true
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
		newEps, err := s.PopulateActivatedSeries(ctx, task.ItemID, true)
		if err != nil {
			return err, nil
		}
		sum.EpisodeFiles = newEps
		if newEps > 0 {
			log.Printf("[Worker] Series ID %d updated with %d new episode .strm file(s).", task.ItemID, newEps)
			// Targeted single-show refresh is fast for normal episode drops
			if newEps < s.embyEpisodeBatchSize() {
				s.TriggerTargetedEmbySeriesRefresh(ctx, task.ItemID)
				sum.EpisodeFiles = 0 // Already refreshed targeted show
			}
		}
		return nil, sum

	case "reconcile_movie":
		mst, err := s.database.GetMovieState(task.ItemID)
		if err != nil || mst == nil {
			return nil, sum
		}
		variants, _ := s.database.GetMovieStreamVariants(task.ItemID)
		created, wErr := s.WriteMovieFiles(mst, variants, false)
		if wErr != nil {
			return wErr, nil
		}
		if created > 0 {
			sum.Pass1Files = 1
			if s.embyClient != nil && s.embyClient.IsConfigured() {
				_ = s.embyClient.NotifyMediaUpdated(ctx, "movie", mst.FolderName, "Created")
			}
		}
		return nil, sum

	case "reconcile_series":
		st, err := s.database.GetSeriesState(task.ItemID)
		if err != nil || st == nil {
			return nil, sum
		}
		if !st.IsActivated {
			created, wErr := s.WriteSeriesShell(st)
			if wErr != nil {
				return wErr, nil
			}
			if created > 0 {
				sum.Pass1Files = 1
			}
		} else {
			newEps, pErr := s.PopulateActivatedSeries(ctx, st.SeriesID, false)
			if pErr != nil {
				return pErr, nil
			}
			sum.EpisodeFiles = newEps
		}
		if (sum.Pass1Files > 0 || sum.EpisodeFiles > 0) && s.embyClient != nil && s.embyClient.IsConfigured() {
			_ = s.embyClient.NotifyMediaUpdated(ctx, "series", st.FolderName, "Created")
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

func (s *Syncer) flushEmbyBatch(ctx context.Context, tasks []*models.QueueItem, pass1Count, episodeCount int, hadAutoActivate bool) {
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

	if s.embyClient == nil || !s.embyClient.IsConfigured() || (pass1Count == 0 && episodeCount == 0) {
		return
	}

	s.WaitForVIPActivations(ctx)

	var sections []string
	if mStr := formatActionBreakdown(mAdds+mRec+mDel, "Movies", mAdds, 0, mRec, 0, mDel); mStr != "" {
		sections = append(sections, mStr)
	}
	if sStr := formatActionBreakdown(sAdds+sUpd+sRec+sAct+sDel, "Series", sAdds, sUpd, sRec, sAct, sDel); sStr != "" {
		sections = append(sections, sStr)
	}
	summaryBefore := s.GetQueueProgressSummary()
	log.Printf("[Ingest] Batch ready (%d item(s), %d episode file(s) [%s]). Triggering Emby library scan... | %s | %s",
		pass1Count, episodeCount, strings.Join(sections, " | "), summaryBefore.ProgressString(), summaryBefore.EstimateString())

	scanStart := time.Now()
	_ = s.embyClient.TriggerGlobalRefresh(ctx)
	time.Sleep(2 * time.Second)

	if s.embyClient.WaitForScanCompletion(ctx, 24*time.Hour) {
		dur := time.Since(scanStart)
		s.recordEmbyScanDuration(dur)
		after := s.GetQueueProgressSummary()
		log.Printf("[Ingest] Emby scan completed in %s (avg %s/batch). | %s | %s",
			formatDuration(dur), formatDuration(after.AvgScanDuration), after.ProgressString(), after.RemainingString())
	}

	s.WaitForVIPActivations(ctx)
	if s.embyClient.IsLibraryScanRunning(ctx) {
		_ = s.embyClient.WaitForScanCompletion(ctx, 24*time.Hour)
	}

	if hadAutoActivate && s.cfg.AutoActivateCooldown > 0 {
		select {
		case <-ctx.Done():
		case <-time.After(s.cfg.AutoActivateCooldown):
		}
	}
}
