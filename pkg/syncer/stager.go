package syncer

import (
	"context"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/models"
	"dp2strm/pkg/sanitizer"
	"dp2strm/pkg/source/xc"
	"dp2strm/pkg/versioning"
)

// ErrStagingInProgress is returned when StageCatalog is called while another pass is already running.
var ErrStagingInProgress = errors.New("catalog staging already in progress")

// StageCatalog fetches categories, movies, and series from the XC source, filters adult content,
// detects changes/multi-version movies/last_modified episode drops, and enqueues work cleanly.
func (s *Syncer) StageCatalog(ctx context.Context) error {
	if s.source == nil || !s.source.IsConfigured() {
		return fmt.Errorf("XC source is not configured (set XC_URL, XC_USER, XC_PASSWORD)")
	}
	if s.database == nil {
		return fmt.Errorf("database required for staging")
	}

	if !s.stagingActive.CompareAndSwap(false, true) {
		return ErrStagingInProgress
	}
	defer s.stagingActive.Store(false)

	log.Println("[Stager] Starting XC catalog ingest & delta staging pass...")
	start := time.Now()
	s.resetCircuitBreaker()
	s.resetCompletedTasks()

	vodCats, seriesCats, excludedVodCats, excludedSrsCats := s.fetchCategoriesAndFilters(ctx)

	movies, movieFetchComplete := s.fetchMovies(ctx, vodCats, excludedVodCats)
	stagedMovies, seenMovieIDs := s.stageMovies(ctx, movies, excludedVodCats)

	seriesList, seriesFetchComplete := s.fetchSeries(ctx, seriesCats, excludedSrsCats)
	stagedSeries, seenSeriesIDs := s.stageSeries(ctx, seriesList, excludedSrsCats, start)

	// Optional rolling fallback refresh for unmodified Dispatcharr servers
	if s.cfg.SeriesFallbackRefreshInterval > 0 && !s.isCircuitTripped() {
		fallbackBatch := s.cfg.SeriesFallbackRefreshBatch
		if fallbackBatch <= 0 {
			fallbackBatch = 25
		}
		if dueIDs, err := s.database.GetSeriesDueForFallbackRefresh(s.cfg.SeriesFallbackRefreshInterval, fallbackBatch); err == nil && len(dueIDs) > 0 {
			orderFields := models.ParseIngestOrder(s.cfg.IngestOrder)
			for _, sid := range dueIDs {
				var sortKey int64
				if len(orderFields) > 0 {
					if st, sErr := s.database.GetSeriesState(sid); sErr == nil && st != nil {
						sortKey = models.ComputeSortKey(orderFields, st.LastModified, st.Year, st.Rating)
					}
				}
				_ = s.database.EnqueueTaskWithSortKey("series", sid, "update_episodes", models.PriorityAiring, sortKey)
			}
			log.Printf("[Stager] Queued %d activated series for rolling fallback refresh (interval: %v).", len(dueIDs), s.cfg.SeriesFallbackRefreshInterval)
		}
	}

	// Disappeared content detection (strictly gated on complete fetch + no 429 trip)
	if !s.isCircuitTripped() {
		if movieFetchComplete {
			s.detectDisappearedMovies(start, seenMovieIDs)
		} else {
			log.Println("[Stager] Movie fetch incomplete; skipped stale movie detection to prevent false deletions.")
		}
		if seriesFetchComplete {
			s.detectDisappearedSeries(start, seenSeriesIDs)
		} else {
			log.Println("[Stager] Series fetch incomplete; skipped stale series detection to prevent false deletions.")
		}
	}

	summary := s.GetQueueProgressSummary()
	log.Printf("[Stager] Catalog pass staged in %v. Active catalog: %d movie group(s), %d series. Queue -> %s | %s | %s",
		time.Since(start).Round(time.Millisecond), stagedMovies, stagedSeries,
		summary.ProgressString(), summary.RemainingString(), summary.EstimateString())
	return nil
}

// DryRunCatalog fetches the XC catalog and logs summary counts without writing to SQLite or disk.
func (s *Syncer) DryRunCatalog(ctx context.Context) error {
	if s.source == nil || !s.source.IsConfigured() {
		return fmt.Errorf("XC source is not configured")
	}
	vodCats, seriesCats, excludedVodCats, excludedSrsCats := s.fetchCategoriesAndFilters(ctx)
	movies, _ := s.fetchMovies(ctx, vodCats, excludedVodCats)
	seriesList, _ := s.fetchSeries(ctx, seriesCats, excludedSrsCats)

	keptMovies := 0
	for _, m := range movies {
		if !s.isAdultMovie(m, excludedVodCats) {
			keptMovies++
		}
	}
	keptSeries := 0
	for _, srs := range seriesList {
		if !s.isAdultSeries(srs, excludedSrsCats) {
			keptSeries++
		}
	}
	log.Printf("[DRY-RUN] XC catalog preview: %d movies (%d included), %d series (%d included).",
		len(movies), keptMovies, len(seriesList), keptSeries)
	return nil
}

func (s *Syncer) fetchCategoriesAndFilters(ctx context.Context) (vodCatNames, srsCatNames map[string]string, excludedVod, excludedSrs map[string]bool) {
	vodCatNames = make(map[string]string)
	srsCatNames = make(map[string]string)
	excludedVod = make(map[string]bool)
	excludedSrs = make(map[string]bool)

	if cats, err := s.source.GetVodCategories(ctx); err == nil {
		for _, c := range cats {
			vodCatNames[c.ID] = c.Name
			if s.cfg.IsAdultContentDisabled() && s.isExcludedCategoryName(c.Name) {
				excludedVod[c.ID] = true
			}
		}
	} else {
		if errors.Is(err, xc.ErrRateLimited) && s.cfg.CircuitBreakerEnabled {
			s.tripCircuitBreaker()
		}
		log.Printf("[Stager] Warning: Could not fetch VOD categories: %v", err)
	}

	if cats, err := s.source.GetSeriesCategories(ctx); err == nil {
		for _, c := range cats {
			srsCatNames[c.ID] = c.Name
			if s.cfg.IsAdultContentDisabled() && s.isExcludedCategoryName(c.Name) {
				excludedSrs[c.ID] = true
			}
		}
	} else {
		if errors.Is(err, xc.ErrRateLimited) && s.cfg.CircuitBreakerEnabled {
			s.tripCircuitBreaker()
		}
		log.Printf("[Stager] Warning: Could not fetch series categories: %v", err)
	}

	return vodCatNames, srsCatNames, excludedVod, excludedSrs
}

func (s *Syncer) fetchMovies(ctx context.Context, vodCatNames map[string]string, excludedVod map[string]bool) ([]models.Movie, bool) {
	if s.isCircuitTripped() {
		return nil, false
	}

	if !s.cfg.XCFetchByCategory || len(vodCatNames) == 0 {
		list, err := s.source.GetVodStreams(ctx, "")
		if err != nil {
			if errors.Is(err, xc.ErrRateLimited) && s.cfg.CircuitBreakerEnabled {
				s.tripCircuitBreaker()
			}
			log.Printf("[Stager] Error fetching XC movies: %v", err)
			return nil, false
		}
		for i := range list {
			if list[i].CategoryName == "" {
				list[i].CategoryName = vodCatNames[list[i].CategoryID]
			}
		}
		return list, true
	}

	var all []models.Movie
	complete := true
	seen := make(map[int]bool)
	for catID, catName := range vodCatNames {
		if excludedVod[catID] {
			continue
		}
		if s.isCircuitTripped() || ctx.Err() != nil {
			complete = false
			break
		}
		items, err := s.source.GetVodStreams(ctx, catID)
		if err != nil {
			if errors.Is(err, xc.ErrRateLimited) && s.cfg.CircuitBreakerEnabled {
				s.tripCircuitBreaker()
			}
			log.Printf("[Stager] Error fetching movies for category %q (%s): %v", catName, catID, err)
			complete = false
			continue
		}
		for i := range items {
			if items[i].CategoryName == "" {
				items[i].CategoryName = catName
			}
			if !seen[items[i].StreamID] {
				seen[items[i].StreamID] = true
				all = append(all, items[i])
			}
		}
	}
	return all, complete
}

func (s *Syncer) fetchSeries(ctx context.Context, srsCatNames map[string]string, excludedSrs map[string]bool) ([]models.Series, bool) {
	if s.isCircuitTripped() {
		return nil, false
	}

	if !s.cfg.XCFetchByCategory || len(srsCatNames) == 0 {
		list, err := s.source.GetSeries(ctx, "")
		if err != nil {
			if errors.Is(err, xc.ErrRateLimited) && s.cfg.CircuitBreakerEnabled {
				s.tripCircuitBreaker()
			}
			log.Printf("[Stager] Error fetching XC series: %v", err)
			return nil, false
		}
		for i := range list {
			if list[i].CategoryName == "" {
				list[i].CategoryName = srsCatNames[list[i].CategoryID]
			}
		}
		return list, true
	}

	var all []models.Series
	complete := true
	seen := make(map[int]bool)
	for catID, catName := range srsCatNames {
		if excludedSrs[catID] {
			continue
		}
		if s.isCircuitTripped() || ctx.Err() != nil {
			complete = false
			break
		}
		items, err := s.source.GetSeries(ctx, catID)
		if err != nil {
			if errors.Is(err, xc.ErrRateLimited) && s.cfg.CircuitBreakerEnabled {
				s.tripCircuitBreaker()
			}
			log.Printf("[Stager] Error fetching series for category %q (%s): %v", catName, catID, err)
			complete = false
			continue
		}
		for i := range items {
			if items[i].CategoryName == "" {
				items[i].CategoryName = catName
			}
			if !seen[items[i].SeriesID] {
				seen[items[i].SeriesID] = true
				all = append(all, items[i])
			}
		}
	}
	return all, complete
}

const stageTxChunkSize = 500

func (s *Syncer) stageMovies(ctx context.Context, movies []models.Movie, excludedVod map[string]bool) (int, map[int]bool) {
	now := time.Now()
	seenIDs := make(map[int]bool)

	type movieGroup struct {
		key        string
		cleanTitle string
		year       int
		tmdbID     string
		imdbID     string
		catName    string
		rating     string
		added      int64
		sortKey    int64
		items      []models.Movie
	}

	groupsMap := make(map[string]*movieGroup)
	var groupOrder []string

	for _, mv := range movies {
		if s.isAdultMovie(mv, excludedVod) {
			s.purgeAdultMovie(mv.StreamID)
			continue
		}
		cleanTitle := sanitizer.CleanTitle(mv.Name)
		key := canonicalMovieGroupKey(mv, cleanTitle)

		grp, exists := groupsMap[key]
		if !exists {
			grp = &movieGroup{
				key:        key,
				cleanTitle: cleanTitle,
				year:       mv.Year,
				tmdbID:     mv.TMDBID,
				imdbID:     mv.IMDBID,
				catName:    mv.CategoryName,
				rating:     mv.Rating,
				added:      mv.Added,
			}
			groupsMap[key] = grp
			groupOrder = append(groupOrder, key)
		} else {
			if grp.tmdbID == "" && mv.TMDBID != "" {
				grp.tmdbID = mv.TMDBID
			}
			if grp.imdbID == "" && mv.IMDBID != "" {
				grp.imdbID = mv.IMDBID
			}
			if grp.year == 0 && mv.Year > 0 {
				grp.year = mv.Year
			}
			if (grp.rating == "" || grp.rating == "0") && mv.Rating != "" && mv.Rating != "0" {
				grp.rating = mv.Rating
			}
			if mv.Added > grp.added {
				grp.added = mv.Added
			}
		}
		grp.items = append(grp.items, mv)
	}

	orderFields := models.ParseIngestOrder(s.cfg.IngestOrder)
	if len(orderFields) > 0 {
		for _, gk := range groupOrder {
			grp := groupsMap[gk]
			grp.sortKey = models.ComputeSortKey(orderFields, grp.added, grp.year, grp.rating)
		}
		sort.SliceStable(groupOrder, func(i, j int) bool {
			return groupsMap[groupOrder[i]].sortKey > groupsMap[groupOrder[j]].sortKey
		})
	}

	playbackBase := s.cfg.GetPlaybackBaseURL()
	movieSharding := s.IsShardingEnabledFor("movie")
	var legacyMovieFolders map[string]bool
	if movieSharding {
		legacyMovieFolders = readFolderSet(filepath.Join(s.cfg.OutputDir, models.LegacyMoviesDir))
	}

	type pendingMoviePurge struct {
		oldDir       string
		oldFolder    string
		folderName   string
		supersededID int
		canonicalID  int
	}
	type pendingMovieInvalidation struct {
		shard      string
		tmdbID     string
		imdbID     string
		title      string
		folderName string
		strmPath   string
	}

	for start := 0; start < len(groupOrder); start += stageTxChunkSize {
		end := start + stageTxChunkSize
		if end > len(groupOrder) {
			end = len(groupOrder)
		}
		var chunkSeen []int
		var purges []pendingMoviePurge
		var invalidations []pendingMovieInvalidation

		txErr := s.database.WithStageTx(func(tx *db.StageTx) error {
			for _, gk := range groupOrder[start:end] {
				grp := groupsMap[gk]
				versions := versioning.ClassifyMovieVersions(grp.items, grp.cleanTitle, grp.year)
				if len(versions) == 0 {
					continue
				}
				canonicalID := versions[0].StreamID
				chunkSeen = append(chunkSeen, canonicalID)

				folderName := sanitizer.BuildFolderName(grp.cleanTitle, grp.year, grp.tmdbID, grp.imdbID)

				existingBefore, _ := tx.GetMovieState(canonicalID)
				existingVariantsBefore, _ := tx.GetMovieStreamVariants(canonicalID)
				isNew := existingBefore == nil

				candidateShard := ""
				if isNew && movieSharding && !folderExistsInSet(legacyMovieFolders, folderName, grp.cleanTitle, grp.year) {
					candidateShard = s.targetShardForItem("movie", canonicalID, grp.tmdbID, grp.imdbID, grp.cleanTitle, grp.year)
				}

				oldFolder, oldShard, effectiveShard, supersededID, folderChanged, err := tx.UpsertMovieFromSyncDetailed(db.MovieState{
					MovieID:      canonicalID,
					TMDBID:       grp.tmdbID,
					IMDBID:       grp.imdbID,
					Title:        grp.cleanTitle,
					Year:         grp.year,
					FolderName:   folderName,
					CategoryName: grp.catName,
					Rating:       grp.rating,
					AddedAt:      grp.added,
					IsActivated:  true,
					Shard:        candidateShard,
				}, now)
				if err != nil {
					log.Printf("[Stager] Error staging movie %q (ID %d): %v", grp.cleanTitle, canonicalID, err)
					continue
				}

				if supersededID > 0 && oldFolder != "" && oldFolder != folderName {
					purges = append(purges, pendingMoviePurge{
						oldDir:       models.ItemFolderDir(s.cfg.OutputDir, "movie", oldShard, oldFolder),
						oldFolder:    oldFolder,
						folderName:   folderName,
						supersededID: supersededID,
						canonicalID:  canonicalID,
					})
				}

				keepKeys := make(map[string]bool, len(versions))
				anyStreamChanged := false
				movieDir := models.ItemFolderDir(s.cfg.OutputDir, "movie", effectiveShard, folderName)
				var changedStrmPaths []string
				for _, v := range versions {
					keepKeys[v.VariantKey] = true
					targetURL := xc.BuildMovieURL(playbackBase, s.cfg.XCUser, s.cfg.XCPassword, v.StreamID, v.Container)
					changed, vErr := tx.SaveStreamVariant(&db.StreamVariant{
						ItemID:             canonicalID,
						ItemType:           "movie",
						VariantKey:         v.VariantKey,
						TargetURL:          targetURL,
						Quality:            string(v.Quality),
						StreamID:           strconv.Itoa(v.StreamID),
						ContainerExtension: v.Container,
					})
					if vErr == nil && changed {
						anyStreamChanged = true
						changedStrmPaths = append(changedStrmPaths, filepath.Join(movieDir, MovieVariantFilename(grp.cleanTitle, grp.year, v.VariantKey, string(v.Quality))))
					}
				}
				_ = tx.DeleteMovieVariantsNotIn(canonicalID, keepKeys)

				variantCountChanged := len(existingVariantsBefore) != len(versions)

				if anyStreamChanged && !isNew && s.healer != nil {
					for _, strmPath := range changedStrmPaths {
						invalidations = append(invalidations, pendingMovieInvalidation{
							shard:      effectiveShard,
							tmdbID:     grp.tmdbID,
							imdbID:     grp.imdbID,
							title:      grp.cleanTitle,
							folderName: folderName,
							strmPath:   strmPath,
						})
					}
				}

				if isNew || folderChanged || variantCountChanged || anyStreamChanged {
					prio := models.PriorityBatch
					if folderChanged {
						prio = models.PriorityReconcile
					}
					_ = tx.EnqueueTaskWithSortKeyAndShard("movie", canonicalID, "write_movie", prio, grp.sortKey, effectiveShard)
				}
			}
			return nil
		})
		if txErr != nil {
			log.Printf("[Stager] Error committing movie staging chunk [%d:%d]: %v", start, end, txErr)
			continue
		}

		for _, id := range chunkSeen {
			seenIDs[id] = true
		}
		for _, p := range purges {
			if removed, rErr := safeRemoveUnderDir(s.cfg.OutputDir, p.oldDir); rErr == nil && removed {
				log.Printf("[Stager] Fingerprint Healing: Purged superseded Movie directory %q -> %q (ID %d -> %d)", p.oldFolder, p.folderName, p.supersededID, p.canonicalID)
			}
		}
		if s.healer != nil {
			for _, inv := range invalidations {
				_ = s.healer.InvalidateItemInShard(ctx, "movie", inv.shard, inv.tmdbID, inv.imdbID, inv.title, inv.folderName, 0, 0, inv.strmPath)
			}
		}
	}

	return len(groupOrder), seenIDs
}

func (s *Syncer) stageSeries(ctx context.Context, seriesList []models.Series, excludedSrs map[string]bool, passStart time.Time) (int, map[int]bool) {
	now := time.Now()
	seenIDs := make(map[int]bool)
	stagedCount := 0

	type stagedSeriesEntry struct {
		series  models.Series
		sortKey int64
	}
	orderFields := models.ParseIngestOrder(s.cfg.IngestOrder)
	entries := make([]stagedSeriesEntry, 0, len(seriesList))
	for _, srs := range seriesList {
		if s.isAdultSeries(srs, excludedSrs) {
			s.purgeAdultSeries(srs.SeriesID)
			continue
		}
		var sortKey int64
		if len(orderFields) > 0 {
			sortKey = models.ComputeSortKey(orderFields, srs.LastModified, srs.Year, srs.Rating)
		}
		entries = append(entries, stagedSeriesEntry{series: srs, sortKey: sortKey})
	}
	if len(orderFields) > 0 {
		sort.SliceStable(entries, func(i, j int) bool {
			return entries[i].sortKey > entries[j].sortKey
		})
	}

	tvSharding := s.IsShardingEnabledFor("series")
	var legacyTVFolders map[string]bool
	if tvSharding {
		legacyTVFolders = readFolderSet(filepath.Join(s.cfg.OutputDir, models.LegacyTVDir))
	}

	type pendingSeriesPurge struct {
		oldDir       string
		oldFolder    string
		folderName   string
		supersededID int
		seriesID     int
	}
	type pendingSeriesMod struct {
		seriesID int
		lastMod  int64
	}

	for start := 0; start < len(entries); start += stageTxChunkSize {
		end := start + stageTxChunkSize
		if end > len(entries) {
			end = len(entries)
		}
		var chunkSeen []int
		chunkStaged := 0
		var purges []pendingSeriesPurge
		var pendingMods []pendingSeriesMod

		txErr := s.database.WithStageTx(func(tx *db.StageTx) error {
			for _, entry := range entries[start:end] {
				srs := entry.series
				chunkStaged++
				chunkSeen = append(chunkSeen, srs.SeriesID)

				cleanTitle := sanitizer.CleanTitle(srs.Name)
				folderName := sanitizer.BuildFolderName(cleanTitle, srs.Year, srs.TMDBID, srs.IMDBID)

				candidateShard := ""
				if tvSharding {
					existingQuick, _ := tx.GetSeriesState(srs.SeriesID)
					if existingQuick == nil && !folderExistsInSet(legacyTVFolders, folderName, cleanTitle, srs.Year) {
						candidateShard = s.targetShardForItem("series", srs.SeriesID, srs.TMDBID, srs.IMDBID, cleanTitle, srs.Year)
					}
				}

				existing, oldFolder, oldShard, effectiveShard, supersededID, isNew, err := tx.UpsertSeriesFromSyncDetailed(db.SeriesState{
					SeriesID:     srs.SeriesID,
					TMDBID:       srs.TMDBID,
					IMDBID:       srs.IMDBID,
					Title:        cleanTitle,
					Year:         srs.Year,
					FolderName:   folderName,
					CategoryName: srs.CategoryName,
					Rating:       srs.Rating,
					LastModified: srs.LastModified,
					Shard:        candidateShard,
				}, now)
				if err != nil {
					log.Printf("[Stager] Error staging series %q (ID %d): %v", cleanTitle, srs.SeriesID, err)
					continue
				}

				if supersededID > 0 && oldFolder != "" && oldFolder != folderName {
					purges = append(purges, pendingSeriesPurge{
						oldDir:       models.ItemFolderDir(s.cfg.OutputDir, "series", oldShard, oldFolder),
						oldFolder:    oldFolder,
						folderName:   folderName,
						supersededID: supersededID,
						seriesID:     srs.SeriesID,
					})
				}

				folderChanged := oldFolder != "" && oldFolder != folderName

				if isNew {
					_ = tx.EnqueueTaskWithSortKeyAndShard("series", srs.SeriesID, "write_series_shell", models.PriorityBatch, entry.sortKey, effectiveShard)
					continue
				}

				if existing != nil && existing.IsActivated {
					hasNewerMod := srs.LastModified > existing.LastModified
					inRecheckCooldown := existing.PendingRecheckAfter != nil && passStart.Before(*existing.PendingRecheckAfter)
					recheckDue := existing.PendingRecheckAfter != nil && !passStart.Before(*existing.PendingRecheckAfter)
					if (hasNewerMod && !inRecheckCooldown) || recheckDue {
						if hasNewerMod {
							pendingMods = append(pendingMods, pendingSeriesMod{seriesID: srs.SeriesID, lastMod: srs.LastModified})
							log.Printf("[Stager] Active Series %q (ID %d) last_modified bumped (%d -> %d); queueing episode sync.",
								cleanTitle, srs.SeriesID, existing.LastModified, srs.LastModified)
						} else {
							log.Printf("[Stager] Active Series %q (ID %d) 24h TTL recheck due; queueing episode sync.", cleanTitle, srs.SeriesID)
						}
						_ = tx.EnqueueTaskWithSortKeyAndShard("series", srs.SeriesID, "update_episodes", models.PriorityAiring, entry.sortKey, effectiveShard)
					}
					if folderChanged {
						_ = tx.EnqueueTaskWithSortKeyAndShard("series", srs.SeriesID, "reconcile_series", models.PriorityReconcile, entry.sortKey, effectiveShard)
					}
				} else if folderChanged {
					_ = tx.EnqueueTaskWithSortKeyAndShard("series", srs.SeriesID, "reconcile_series", models.PriorityReconcile, entry.sortKey, effectiveShard)
				}
			}
			return nil
		})
		if txErr != nil {
			log.Printf("[Stager] Error committing series staging chunk [%d:%d]: %v", start, end, txErr)
			continue
		}

		stagedCount += chunkStaged
		for _, id := range chunkSeen {
			seenIDs[id] = true
		}
		for _, pm := range pendingMods {
			s.setPendingSeriesLastMod(pm.seriesID, pm.lastMod)
		}
		for _, p := range purges {
			if removed, rErr := safeRemoveUnderDir(s.cfg.OutputDir, p.oldDir); rErr == nil && removed {
				log.Printf("[Stager] Fingerprint Healing: Purged superseded Series directory %q -> %q (ID %d -> %d)", p.oldFolder, p.folderName, p.supersededID, p.seriesID)
			}
		}
	}

	return stagedCount, seenIDs
}

func (s *Syncer) detectDisappearedMovies(passStart time.Time, seenIDs map[int]bool) {
	stale, err := s.database.GetStaleMovies(passStart)
	if err != nil || len(stale) == 0 {
		return
	}
	var missing []*db.MovieState
	for _, m := range stale {
		if !seenIDs[m.MovieID] {
			missing = append(missing, m)
		}
	}
	if len(missing) == 0 {
		return
	}

	totalMovies, _ := s.database.GetMovieCount()
	pendingDel, _ := s.database.GetPendingDeletedMovieCount()
	if s.massDeleteGuardrailTripped("movies", len(missing), pendingDel, totalMovies) {
		return
	}

	now := time.Now()
	for _, m := range missing {
		if err := s.database.MarkMovieDeleted(m.MovieID, now); err != nil {
			continue
		}
		if s.cfg.RetentionGraceDays <= 0 {
			if qErr := s.database.EnqueueTaskWithSortKeyAndShard("movie", m.MovieID, "delete", models.PriorityBatch, 0, m.Shard); qErr == nil {
				log.Printf("[Stager] Queued disappeared movie %q (ID %d) for per-shard deletion (grace=0).", m.Title, m.MovieID)
			}
		} else {
			log.Printf("[Stager] Disappeared movie %q (ID %d) marked soft-deleted (%d-day grace).", m.Title, m.MovieID, s.cfg.RetentionGraceDays)
		}
	}
}

func (s *Syncer) detectDisappearedSeries(passStart time.Time, seenIDs map[int]bool) {
	stale, err := s.database.GetStaleSeries(passStart)
	if err != nil || len(stale) == 0 {
		return
	}
	var missing []*db.SeriesState
	for _, srs := range stale {
		if !seenIDs[srs.SeriesID] {
			missing = append(missing, srs)
		}
	}
	if len(missing) == 0 {
		return
	}

	totalSeries, _ := s.database.GetSeriesCount()
	pendingDel, _ := s.database.GetPendingDeletedSeriesCount()
	if s.massDeleteGuardrailTripped("series", len(missing), pendingDel, totalSeries) {
		return
	}

	now := time.Now()
	for _, srs := range missing {
		if err := s.database.MarkSeriesDeleted(srs.SeriesID, now); err != nil {
			continue
		}
		if s.cfg.RetentionGraceDays <= 0 {
			if qErr := s.database.EnqueueTaskWithSortKeyAndShard("series", srs.SeriesID, "delete", models.PriorityBatch, 0, srs.Shard); qErr == nil {
				log.Printf("[Stager] Queued disappeared series %q (ID %d) for per-shard deletion (grace=0).", srs.Title, srs.SeriesID)
			}
		} else {
			log.Printf("[Stager] Disappeared series %q (ID %d) marked soft-deleted (%d-day grace).", srs.Title, srs.SeriesID, s.cfg.RetentionGraceDays)
		}
	}
}

func (s *Syncer) massDeleteGuardrailTripped(label string, newlyMissing, alreadyPending, totalTracked int) bool {
	totalMissing := newlyMissing + alreadyPending
	if totalTracked <= 100 {
		if totalTracked >= 5 && newlyMissing > 0 && totalMissing >= totalTracked {
			log.Printf("[Stager] Safety guardrail tripped: all %d tracked %s missing (empty upstream response guard)! Aborting soft-deletions.",
				totalTracked, label)
			return true
		}
		return false
	}
	pct := s.cfg.MassDeleteGuardrailPct
	if pct <= 0 {
		pct = 5.0
	}
	if float64(totalMissing) > float64(totalTracked)*(pct/100.0) {
		log.Printf("[Stager] Safety guardrail tripped: %d of %d %s (%.1f%% > %.1f%%) missing! Aborting soft-deletions.",
			totalMissing, totalTracked, label, float64(totalMissing)/float64(totalTracked)*100.0, pct)
		return true
	}
	return false
}

func canonicalMovieGroupKey(mv models.Movie, cleanTitle string) string {
	if mv.TMDBID != "" && mv.TMDBID != "0" {
		return "tmdb:" + mv.TMDBID
	}
	if mv.IMDBID != "" {
		return "imdb:" + strings.ToLower(mv.IMDBID)
	}
	bare := strings.ToLower(sanitizer.StripYearFromTitle(cleanTitle, mv.Year))
	if bare != "" && mv.Year > 0 {
		return fmt.Sprintf("title:%s:%d", bare, mv.Year)
	}
	return fmt.Sprintf("stream:%d", mv.StreamID)
}

func (s *Syncer) isExcludedCategoryName(catName string) bool {
	if catName == "" || !s.cfg.IsAdultContentDisabled() {
		return false
	}
	lower := strings.ToLower(catName)
	for _, f := range s.cfg.AdultGroupFilter {
		if f != "" && strings.Contains(lower, f) {
			return true
		}
	}
	return false
}

func (s *Syncer) isAdultMovie(mv models.Movie, excludedVod map[string]bool) bool {
	if !s.cfg.IsAdultContentDisabled() {
		return false
	}
	return mv.IsAdult || excludedVod[mv.CategoryID] || s.isExcludedCategoryName(mv.CategoryName)
}

func (s *Syncer) isAdultSeries(srs models.Series, excludedSrs map[string]bool) bool {
	if !s.cfg.IsAdultContentDisabled() {
		return false
	}
	return excludedSrs[srs.CategoryID] || s.isExcludedCategoryName(srs.CategoryName)
}

func (s *Syncer) purgeAdultMovie(movieID int) {
	if s.database == nil {
		return
	}
	st, _ := s.database.GetMovieState(movieID)
	if st == nil {
		return
	}
	if st.FolderName != "" {
		_, _ = safeRemoveUnderDir(s.cfg.OutputDir, models.ItemFolderDir(s.cfg.OutputDir, "movie", st.Shard, st.FolderName))
	}
	if st.LegacyPath != "" && !filepath.IsAbs(st.LegacyPath) {
		_, _ = safeRemoveUnderDir(s.cfg.OutputDir, filepath.Join(s.cfg.OutputDir, st.LegacyPath))
	}
	_ = s.database.DeleteMovieWithCleanup(movieID)
	log.Printf("[Stager] Purged adult movie %q (ID %d).", st.Title, movieID)
}

func (s *Syncer) purgeAdultSeries(seriesID int) {
	if s.database == nil {
		return
	}
	st, _ := s.database.GetSeriesState(seriesID)
	if st == nil {
		return
	}
	if st.FolderName != "" {
		_, _ = safeRemoveUnderDir(s.cfg.OutputDir, models.ItemFolderDir(s.cfg.OutputDir, "series", st.Shard, st.FolderName))
	}
	if st.LegacyPath != "" && !filepath.IsAbs(st.LegacyPath) {
		_, _ = safeRemoveUnderDir(s.cfg.OutputDir, filepath.Join(s.cfg.OutputDir, st.LegacyPath))
	}
	_ = s.database.DeleteSeriesWithCleanup(seriesID)
	log.Printf("[Stager] Purged adult series %q (ID %d).", st.Title, seriesID)
}

func folderExistsInSet(folders map[string]bool, canonicalFolder, cleanTitle string, year int) bool {
	return sanitizer.FolderExistsInSet(folders, canonicalFolder, "", cleanTitle, year)
}
