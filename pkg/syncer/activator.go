package syncer

import (
	"context"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/emby"
	"dp2strm/pkg/models"
	"dp2strm/pkg/sanitizer"
	"dp2strm/pkg/source/xc"
)

// ResolveSeriesStreamVariants fetches episodes from the XC source, saves episode stream_variants
// into SQLite, records which episodes changed, and updates series activation/refresh metadata.
func (s *Syncer) ResolveSeriesStreamVariants(
	ctx context.Context,
	seriesID int,
	isUpdate bool,
) (episodes []models.Episode, changedEpKeys map[string]bool, st *db.SeriesState, err error) {
	if s.source == nil || !s.source.IsConfigured() {
		return nil, nil, nil, fmt.Errorf("XC source not configured")
	}

	if s.database != nil {
		st, _ = s.database.GetSeriesState(seriesID)
	}

	var prevLastRefreshed *time.Time
	var prevEpCount int
	if st != nil {
		prevLastRefreshed = st.LastRefreshedAt
		prevEpCount = st.LastEpisodeCount
	}

	info, err := s.source.GetSeriesInfo(ctx, seriesID)
	if err != nil {
		if errors.Is(err, xc.ErrRateLimited) && s.cfg.CircuitBreakerEnabled {
			s.tripCircuitBreaker()
		}
		return nil, nil, st, fmt.Errorf("failed to fetch XC series info for ID %d: %w", seriesID, err)
	}

	if st == nil {
		cleanTitle := sanitizer.CleanTitle(info.Series.Name)
		if cleanTitle == "" {
			cleanTitle = fmt.Sprintf("Series %d", seriesID)
		}
		folderName := sanitizer.BuildFolderName(cleanTitle, info.Series.Year, info.Series.TMDBID, info.Series.IMDBID)
		if s.database != nil {
			_, _, _, _, _ = s.database.UpsertSeriesFromSync(db.SeriesState{
				SeriesID:     seriesID,
				TMDBID:       info.Series.TMDBID,
				IMDBID:       info.Series.IMDBID,
				Title:        cleanTitle,
				Year:         info.Series.Year,
				FolderName:   folderName,
				LastModified: info.Series.LastModified,
			}, time.Now())
			st, _ = s.database.GetSeriesState(seriesID)
		}
		if st == nil {
			st = &db.SeriesState{
				SeriesID:   seriesID,
				TMDBID:     info.Series.TMDBID,
				IMDBID:     info.Series.IMDBID,
				Title:      cleanTitle,
				Year:       info.Series.Year,
				FolderName: folderName,
			}
		}
	}

	episodes = info.Episodes
	if len(episodes) == 0 {
		log.Printf("[Activation] Series %q (ID %d) returned 0 episodes upstream. Applying 7-day backoff and preserving placeholder.", st.Title, seriesID)
		_, _ = s.WriteSeriesShell(st)
		if s.database != nil {
			retryAt := time.Now().Add(7 * 24 * time.Hour)
			_ = s.database.SetSeriesUnactivated(seriesID, &retryAt)
		}
		return nil, nil, st, fmt.Errorf("series %d has 0 episodes upstream", seriesID)
	}

	playbackBase := s.cfg.GetPlaybackBaseURL()
	changedEpKeys = make(map[string]bool)
	keepEpKeys := make(map[string]bool, len(episodes))

	for _, ep := range episodes {
		epKey := fmt.Sprintf("%d:%d", ep.SeasonNumber, ep.EpisodeNumber)
		keepEpKeys[epKey] = true
		targetURL := xc.BuildEpisodeURL(playbackBase, s.cfg.XCUser, s.cfg.XCPassword, ep.ID, ep.ContainerExtension)
		if s.database != nil {
			changed, vErr := s.database.SaveStreamVariant(&db.StreamVariant{
				ItemID:             seriesID,
				ItemType:           "series",
				SeasonNum:          ep.SeasonNumber,
				EpisodeNum:         ep.EpisodeNumber,
				VariantKey:         "base",
				TargetURL:          targetURL,
				Quality:            "1080p",
				StreamID:           strconv.Itoa(ep.ID),
				ContainerExtension: ep.ContainerExtension,
			})
			if vErr == nil && changed {
				changedEpKeys[epKey] = true
			}
		}
	}

	if s.database != nil {
		_ = s.database.DeleteSeriesEpisodeVariantsNotIn(seriesID, keepEpKeys)
		_ = s.database.SetSeriesActivated(seriesID, st.TMDBID, st.Title)
	}
	st.IsActivated = true

	// Determine effective last_modified & 24h Dispatcharr TTL recheck guard
	pendingMod := s.consumePendingSeriesLastMod(seriesID)
	effectiveMod := st.LastModified
	if info.Series.LastModified > effectiveMod {
		effectiveMod = info.Series.LastModified
	}
	if pendingMod > effectiveMod {
		effectiveMod = pendingMod
	}

	var recheckAfter *time.Time
	if isUpdate && len(changedEpKeys) == 0 && len(episodes) <= prevEpCount &&
		prevLastRefreshed != nil && time.Since(*prevLastRefreshed) < 24*time.Hour {
		// Upstream bumped last_modified inside Dispatcharr's 24h episode-refresh cache window;
		// record effectiveMod so intermediate sync passes stay quiet, and schedule an automatic
		// recheck once the 24h window expires (preserving prevLastRefreshed in SQLite).
		t := prevLastRefreshed.Add(24 * time.Hour)
		recheckAfter = &t
	}

	if s.database != nil {
		_ = s.database.MarkSeriesRefreshed(seriesID, len(episodes), effectiveMod, recheckAfter)
		st.LastModified = effectiveMod
		st.LastEpisodeCount = len(episodes)
	}

	// Layer 1 proactive Emby invalidation when an existing activated episode's backing stream shifted
	if isUpdate && len(changedEpKeys) > 0 && s.healer != nil && st.FolderName != "" {
		safeShow := sanitizer.SanitizeFileName(sanitizer.CleanTitle(st.Title))
		seriesDir := models.ItemFolderDir(s.cfg.OutputDir, "series", st.Shard, st.FolderName)
		for _, ep := range episodes {
			k := fmt.Sprintf("%d:%d", ep.SeasonNumber, ep.EpisodeNumber)
			if changedEpKeys[k] {
				strmPath := filepath.Join(
					seriesDir,
					fmt.Sprintf("Season %02d", ep.SeasonNumber),
					fmt.Sprintf("%s - S%02dE%02d.strm", safeShow, ep.SeasonNumber, ep.EpisodeNumber),
				)
				_ = s.healer.InvalidateItemInShard(ctx, "series", st.Shard, st.TMDBID, st.IMDBID, st.Title, st.FolderName, ep.SeasonNumber, ep.EpisodeNumber, strmPath)
			}
		}
	}

	return episodes, changedEpKeys, st, nil
}

// PopulateActivatedSeriesDetailed resolves episodes and writes all episode .strm files for a series,
// returning both the created count and relative Season/episode paths for targeted RTM notification.
func (s *Syncer) PopulateActivatedSeriesDetailed(ctx context.Context, seriesID int, isUpdate bool) (newEpisodes int, createdRelPaths []string, err error) {
	episodes, changedKeys, st, err := s.ResolveSeriesStreamVariants(ctx, seriesID, isUpdate)
	if err != nil {
		return 0, nil, err
	}
	return s.WriteActivatedSeriesFilesDetailed(st, episodes, changedKeys)
}

// PopulateActivatedSeries resolves episodes and writes all episode .strm files for a series.
func (s *Syncer) PopulateActivatedSeries(ctx context.Context, seriesID int, isUpdate bool) (newEpisodes int, err error) {
	newEpisodes, _, err = s.PopulateActivatedSeriesDetailed(ctx, seriesID, isUpdate)
	return newEpisodes, err
}

func (s *Syncer) loadSeriesEmbyLookup(ctx context.Context, seriesID int) (tmdbID, imdbID, title, folderName, shard, embyItemID string, lastEpisodeCount int) {
	if s.database != nil {
		if st, _ := s.database.GetSeriesState(seriesID); st != nil {
			tmdbID = st.TMDBID
			imdbID = st.IMDBID
			title = st.Title
			folderName = st.FolderName
			shard = st.Shard
			lastEpisodeCount = st.LastEpisodeCount
		}
	}
	if s.embyClient != nil && s.embyClient.IsConfigured() {
		var err error
		embyItemID, err = s.embyClient.FindSeriesItemID(ctx, tmdbID, imdbID, title, folderName)
		if err != nil {
			log.Printf("[Emby] Error finding series Item ID for %q: %v", title, err)
		}
	}
	return tmdbID, imdbID, title, folderName, shard, embyItemID, lastEpisodeCount
}

// TriggerTargetedEmbySeriesRefresh pauses background scans, waits briefly for Emby playback session,
// notifies Emby via /Library/Media/Updated (required for RTM episode discovery), scans the targeted
// series folder and refreshes S01E01 placeholder metadata, waits for episode indexing (holding the VIP
// lock behind any active blocking library scan), and verifies no residual placeholder metadata remains.
func (s *Syncer) TriggerTargetedEmbySeriesRefresh(ctx context.Context, seriesID int) {
	if s.embyClient == nil || !s.embyClient.IsConfigured() {
		return
	}

	_, _ = s.embyClient.CancelRunningLibraryScan(ctx)

	tmdbID, imdbID, title, folderName, shard, embyItemID, lastEpCount := s.loadSeriesEmbyLookup(ctx, seriesID)

	if s.cfg.ActivationRefreshDelay > 0 {
		s.embyClient.WaitForPlaybackSessionTarget(ctx, embyItemID, tmdbID, imdbID, title, folderName, s.cfg.ActivationRefreshDelay)
	}

	if folderName != "" {
		_ = s.embyClient.NotifyMediaUpdatedInShard(ctx, "series", shard, folderName, "Created")
	}

	if embyItemID != "" {
		startTime := time.Now()
		_ = s.embyClient.ScanItemByID(ctx, embyItemID)
		_ = s.embyClient.RefreshSeriesEpisodes(ctx, embyItemID)
		log.Printf("[Emby] Triggered targeted series refresh for %q (Emby ID: %s, Folder: %q)", title, embyItemID, folderName)

		minEpisodes := 2
		if lastEpCount == 1 {
			minEpisodes = 1
		}
		epCount, confirmed := s.embyClient.WaitForSeriesEpisodesIndexed(ctx, embyItemID, minEpisodes, 5*time.Minute)
		elapsed := time.Since(startTime).Round(100 * time.Millisecond)
		if confirmed {
			log.Printf("[Emby] Verified series %q indexed in Emby (%d episodes in %s).", title, epCount, elapsed)
		} else {
			log.Printf("[Emby] Timed out waiting for Emby episode index on %q after %s (%d visible).", title, elapsed, epCount)
		}

		if s.healer != nil {
			s.healer.VerifyActivationMetadata(ctx, embyItemID)
		}
		return
	}

	if !s.embyClient.HasRealtimeMonitor("series") {
		_ = s.embyClient.TriggerShardRefresh(ctx, "series", shard)
	}
}

// TriggerEmbyEpisodeUpdateRefresh notifies or scans Emby for newly added episode .strm files
// on an already-activated series without triggering ActivationRefreshDelay or FullRefresh metadata replacement.
func (s *Syncer) TriggerEmbyEpisodeUpdateRefresh(ctx context.Context, seriesID int, createdRelPaths []string) bool {
	if s.embyClient == nil || !s.embyClient.IsConfigured() {
		return false
	}

	_, _, title, folderName, shard, embyItemID, _ := s.loadSeriesEmbyLookup(ctx, seriesID)
	if s.embyClient.HasRealtimeMonitor("series") && folderName != "" && len(createdRelPaths) > 0 {
		_ = s.embyClient.NotifySeriesSubpathsUpdatedInShard(ctx, shard, folderName, createdRelPaths, "Created")
		log.Printf("[Emby] Notified Emby of %d new episode file(s) for %q (Folder: %q; RTM active)", len(createdRelPaths), title, folderName)
		return true
	}
	if embyItemID == "" {
		return false
	}

	_ = s.embyClient.ScanItemByID(ctx, embyItemID)
	log.Printf("[Emby] Triggered lightweight episode scan for %q (Emby ID: %s, Folder: %q)", title, embyItemID, folderName)
	return true
}

type activatedSeriesRef struct {
	SeriesID    int
	ForceS01E01 bool
}

func (s *Syncer) refreshActivatedSeriesPlaceholders(ctx context.Context, refs []activatedSeriesRef) {
	if s.embyClient == nil || !s.embyClient.IsConfigured() || len(refs) == 0 {
		return
	}

	idxByID := make(map[int]int, len(refs))
	deduped := make([]activatedSeriesRef, 0, len(refs))
	for _, ref := range refs {
		if idx, exists := idxByID[ref.SeriesID]; exists {
			if ref.ForceS01E01 {
				deduped[idx].ForceS01E01 = true
			}
			continue
		}
		idxByID[ref.SeriesID] = len(deduped)
		deduped = append(deduped, ref)
	}

	for _, ref := range deduped {
		if ctx.Err() != nil {
			return
		}
		s.WaitForVIPActivations(ctx)
		_, _, title, _, _, embyItemID, _ := s.loadSeriesEmbyLookup(ctx, ref.SeriesID)
		if embyItemID == "" {
			continue
		}
		refreshed, err := s.embyClient.RefreshStaleActivationPlaceholders(ctx, embyItemID, ref.ForceS01E01)
		if err == nil && refreshed > 0 {
			log.Printf("[Emby] Refreshed S01E01 placeholder metadata for activated series %q (Emby ID: %s).", title, embyItemID)
		}
	}
}

// dripActivatorLoop periodically enqueues batches of unactivated series for gradual library growth.
func (s *Syncer) dripActivatorLoop(ctx context.Context) {
	defer s.workerWg.Done()

	interval := s.cfg.AutoActivateInterval
	if interval <= 0 {
		interval = 1 * time.Hour
	}
	orderLabel := s.cfg.EffectiveAutoActivateOrder()
	if orderLabel == "" {
		orderLabel = "provider"
	}
	log.Printf("[Drip] Background series auto-activation active (daily limit: %d, batch: %d, order: %s, interval: %v).",
		s.cfg.AutoActivateDailyLimit, s.cfg.AutoActivateBatchSize, orderLabel, interval)

	// Short initial delay so initial sync/reconciler settle cleanly
	select {
	case <-ctx.Done():
		return
	case <-time.After(30 * time.Second):
	}
	s.EnqueueDripBatch(ctx)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.EnqueueDripBatch(ctx)
		}
	}
}

// EnqueueDripBatch checks queue idle state, daily limits, VIP locks, and active Emby viewers,
// then enqueues eligible unactivated series at PriorityAutoActivate (5).
func (s *Syncer) EnqueueDripBatch(ctx context.Context) int {
	if s.database == nil || s.cfg.AutoActivateDailyLimit <= 0 {
		return 0
	}
	if s.IsVIPActivationInProgress() || s.isCircuitTripped() {
		return 0
	}
	if s.IsStagingInProgress() {
		log.Println("[Drip] Catalog staging in progress; deferring drip auto-activation batch.")
		return 0
	}
	higher, queuedDrip, qErr := s.database.CountActiveTasksByTier()
	if qErr != nil {
		log.Printf("[Drip] Error checking queue state: %v", qErr)
		return 0
	}
	if higher > 0 {
		log.Printf("[Drip] Deferring drip auto-activation batch: %d higher-priority task(s) still queued.", higher)
		return 0
	}
	if queuedDrip > 0 {
		log.Printf("[Drip] Deferring drip auto-activation batch: %d drip activation task(s) already queued.", queuedDrip)
		return 0
	}
	if s.cfg.AutoActivatePauseOnPlayback && s.embyClient != nil && s.embyClient.IsConfigured() && s.embyClient.HasActivePlayback(ctx) {
		log.Println("[Drip] Active Emby playback detected; deferring drip auto-activation batch.")
		return 0
	}

	usedToday, err := s.database.GetRecentAutoActivationCount(24 * time.Hour)
	if err != nil {
		log.Printf("[Drip] Error checking 24h auto-activation count: %v", err)
		return 0
	}
	remaining := s.cfg.AutoActivateDailyLimit - usedToday
	if remaining <= 0 {
		return 0
	}

	batchLimit := s.cfg.AutoActivateBatchSize
	if batchLimit <= 0 {
		batchLimit = 5
	}
	if remaining < batchLimit {
		batchLimit = remaining
	}

	order := s.cfg.EffectiveAutoActivateOrder()
	var anchorShard string
	var candidates []*db.SeriesState
	var shardingTV bool
	if s.IsShardingEnabledFor("series") {
		shardingTV = true
		anchorShard, candidates, err = s.database.GetDripActivationCandidatesSingleShard(order, batchLimit)
	} else {
		candidates, err = s.database.GetDripActivationCandidates(order, batchLimit)
	}
	if err != nil || len(candidates) == 0 {
		return 0
	}

	autoTokens := models.ParseAutoActivateOrder(order)
	hasAlpha := false
	for _, tok := range autoTokens {
		if tok == "alphabetical" {
			hasAlpha = true
			break
		}
	}
	var sortFields []string
	if !hasAlpha {
		sortFields = models.ParseIngestOrder(order)
	}

	enqueued := 0
	for _, cand := range candidates {
		var err error
		if len(sortFields) > 0 {
			sk := models.ComputeSortKey(sortFields, cand.LastModified, cand.Year, cand.Rating)
			err = s.database.EnqueueTaskWithSortKeyAndShard("series", cand.SeriesID, "activate", models.PriorityAutoActivate, sk, cand.Shard)
		} else {
			err = s.database.EnqueueTaskWithSortKeyAndShard("series", cand.SeriesID, "activate", models.PriorityAutoActivate, 0, cand.Shard)
		}
		if err == nil {
			enqueued++
		}
	}
	if enqueued > 0 {
		orderLabel := order
		if orderLabel == "" {
			orderLabel = "provider"
		}
		shardInfo := ""
		if shardingTV {
			label := anchorShard
			if label == "" {
				label = "legacy"
			}
			shardInfo = fmt.Sprintf(", shard: %s", label)
		}
		log.Printf("[Drip] Enqueued %d series for gradual auto-activation (order: %s%s, daily usage: %d/%d).",
			enqueued, orderLabel, shardInfo, usedToday, s.cfg.AutoActivateDailyLimit)
	}
	return enqueued
}

// RediscoverMovie checks XC catalog when a soft-deleted movie is played, recovering it if still available.
func (s *Syncer) RediscoverMovie(ctx context.Context, movieID int) (int, string, error) {
	if s.source == nil || !s.source.IsConfigured() || s.database == nil {
		return 0, "", fmt.Errorf("XC source and database required for rediscovery")
	}

	stored, _ := s.database.GetMovieState(movieID)
	movies, err := s.source.GetVodStreams(ctx, "")
	if err != nil {
		return 0, "", err
	}

	var matched *models.Movie
	for i := range movies {
		mv := movies[i]
		if mv.StreamID == movieID {
			matched = &mv
			break
		}
		if stored != nil && matchesMovieFingerprint(stored, mv) {
			matched = &mv
		}
	}

	if matched == nil {
		return 0, "", fmt.Errorf("movie %d is currently unavailable upstream", movieID)
	}

	cleanTitle := sanitizer.CleanTitle(matched.Name)
	folderName := sanitizer.BuildFolderName(cleanTitle, matched.Year, matched.TMDBID, matched.IMDBID)
	candShard := ""
	if stored != nil && stored.Shard != "" {
		candShard = stored.Shard
	} else {
		candShard = s.targetShardForItem("movie", matched.StreamID, matched.TMDBID, matched.IMDBID, cleanTitle, matched.Year)
	}
	_, _, effShard, _, _, _ := s.database.UpsertMovieFromSyncDetailed(db.MovieState{
		MovieID:     matched.StreamID,
		TMDBID:      matched.TMDBID,
		IMDBID:      matched.IMDBID,
		Title:       cleanTitle,
		Year:        matched.Year,
		FolderName:  folderName,
		Rating:      matched.Rating,
		AddedAt:     matched.Added,
		IsActivated: true,
		Shard:       candShard,
	}, time.Now())

	targetURL := xc.BuildMovieURL(s.cfg.GetPlaybackBaseURL(), s.cfg.XCUser, s.cfg.XCPassword, matched.StreamID, matched.ContainerExtension)
	_, _ = s.database.SaveStreamVariant(&db.StreamVariant{
		ItemID:             matched.StreamID,
		ItemType:           "movie",
		VariantKey:         "base",
		TargetURL:          targetURL,
		Quality:            "Base",
		StreamID:           strconv.Itoa(matched.StreamID),
		ContainerExtension: matched.ContainerExtension,
	})
	orderFields := models.ParseIngestOrder(s.cfg.IngestOrder)
	sortKey := models.ComputeSortKey(orderFields, matched.Added, matched.Year, matched.Rating)
	_ = s.database.EnqueueTaskWithSortKeyAndShard("movie", matched.StreamID, "reconcile_movie", models.PriorityReconcile, sortKey, effShard)

	log.Printf("[Rediscovery] Recovered soft-deleted movie %q (ID %d -> %d).", cleanTitle, movieID, matched.StreamID)
	return matched.StreamID, targetURL, nil
}

// RediscoverSeries checks XC get_series_info / get_series when a soft-deleted series is played.
func (s *Syncer) RediscoverSeries(ctx context.Context, seriesID int) (int, error) {
	if s.source == nil || !s.source.IsConfigured() || s.database == nil {
		return 0, fmt.Errorf("XC source and database required for rediscovery")
	}

	stored, _ := s.database.GetSeriesState(seriesID)
	if info, err := s.source.GetSeriesInfo(ctx, seriesID); err == nil && len(info.Episodes) > 0 {
		_ = s.database.ClearSeriesDeleted(seriesID)
		_, _, st, _ := s.ResolveSeriesStreamVariants(ctx, seriesID, false)
		var sortKey int64
		shard := ""
		orderFields := models.ParseIngestOrder(s.cfg.IngestOrder)
		if len(orderFields) > 0 {
			if st != nil {
				sortKey = models.ComputeSortKey(orderFields, st.LastModified, st.Year, st.Rating)
			} else {
				sortKey = models.ComputeSortKey(orderFields, info.Series.LastModified, info.Series.Year, info.Series.Rating)
			}
		}
		if st != nil {
			shard = st.Shard
		}
		_ = s.database.EnqueueTaskWithSortKeyAndShard("series", seriesID, "reconcile_series", models.PriorityReconcile, sortKey, shard)
		return seriesID, nil
	}

	if stored == nil {
		return 0, fmt.Errorf("series %d unavailable upstream", seriesID)
	}

	seriesList, err := s.source.GetSeries(ctx, "")
	if err != nil {
		return 0, err
	}
	for _, srs := range seriesList {
		if matchesSeriesFingerprint(stored, srs) {
			cleanTitle := sanitizer.CleanTitle(srs.Name)
			folderName := sanitizer.BuildFolderName(cleanTitle, srs.Year, srs.TMDBID, srs.IMDBID)
			candShard := stored.Shard
			if candShard == "" {
				candShard = s.targetShardForItem("series", srs.SeriesID, srs.TMDBID, srs.IMDBID, cleanTitle, srs.Year)
			}
			_, _, _, effShard, _, _, _ := s.database.UpsertSeriesFromSyncDetailed(db.SeriesState{
				SeriesID:     srs.SeriesID,
				TMDBID:       srs.TMDBID,
				IMDBID:       srs.IMDBID,
				Title:        cleanTitle,
				Year:         srs.Year,
				FolderName:   folderName,
				LastModified: srs.LastModified,
				Shard:        candShard,
			}, time.Now())
			if _, _, _, rErr := s.ResolveSeriesStreamVariants(ctx, srs.SeriesID, false); rErr == nil {
				orderFields := models.ParseIngestOrder(s.cfg.IngestOrder)
				sortKey := models.ComputeSortKey(orderFields, srs.LastModified, srs.Year, srs.Rating)
				_ = s.database.EnqueueTaskWithSortKeyAndShard("series", srs.SeriesID, "reconcile_series", models.PriorityReconcile, sortKey, effShard)
				log.Printf("[Rediscovery] Recovered soft-deleted series %q (ID %d -> %d).", cleanTitle, seriesID, srs.SeriesID)
				return srs.SeriesID, nil
			}
		}
	}

	return 0, fmt.Errorf("series %d is currently unavailable upstream", seriesID)
}

func (s *Syncer) refreshUpstreamOnPlaybackHeal(ctx context.Context, ev emby.PlaybackEvent) (bool, error) {
	if s.source == nil || !s.source.IsConfigured() || s.database == nil {
		return false, nil
	}
	if ev.ItemType == "series" && ev.ItemID > 0 {
		episodes, changed, st, err := s.ResolveSeriesStreamVariants(ctx, ev.ItemID, true)
		if err != nil {
			return false, err
		}
		if st != nil && len(episodes) > 0 {
			_, _ = s.WriteActivatedSeriesFiles(st, episodes, changed)
		}
		return len(changed) > 0, nil
	}
	return false, nil
}

func matchesMovieFingerprint(st *db.MovieState, mv models.Movie) bool {
	if st.TMDBID != "" && st.TMDBID != "0" && mv.TMDBID == st.TMDBID {
		return true
	}
	if st.IMDBID != "" && mv.IMDBID != "" && strings.EqualFold(st.IMDBID, mv.IMDBID) {
		return true
	}
	stClean := sanitizer.StripYearFromTitle(st.Title, st.Year)
	mvClean := sanitizer.StripYearFromTitle(mv.Name, mv.Year)
	if stClean != "" && strings.EqualFold(stClean, mvClean) {
		return st.Year <= 0 || mv.Year <= 0 || st.Year == mv.Year
	}
	return false
}

func matchesSeriesFingerprint(st *db.SeriesState, srs models.Series) bool {
	if st.TMDBID != "" && st.TMDBID != "0" && srs.TMDBID == st.TMDBID {
		return true
	}
	if st.IMDBID != "" && srs.IMDBID != "" && strings.EqualFold(st.IMDBID, srs.IMDBID) {
		return true
	}
	stClean := sanitizer.StripYearFromTitle(st.Title, st.Year)
	srsClean := sanitizer.StripYearFromTitle(srs.Name, srs.Year)
	if stClean != "" && strings.EqualFold(stClean, srsClean) {
		return st.Year <= 0 || srs.Year <= 0 || st.Year == srs.Year
	}
	return false
}
