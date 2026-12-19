package syncer

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"dp2strm/pkg/db"
	"dp2strm/pkg/models"
	"dp2strm/pkg/sanitizer"
	"dp2strm/pkg/strm"
)

func (s *Syncer) reconcilerLoop(ctx context.Context) {
	defer s.workerWg.Done()

	if s.shouldWaitInitialStage() {
		select {
		case <-ctx.Done():
			return
		case <-s.initialStageDone:
		}
	}

	// Delay initial startup reconciliation briefly so proxy and queue workers start immediately.
	select {
	case <-ctx.Done():
		return
	case <-time.After(5 * time.Second):
	}
	if !s.waitForStagingIdle(ctx) {
		return
	}
	_ = s.ReconcileDiskState(ctx)

	if s.cfg.ReconcileCron != "" {
		loc, err := time.LoadLocation(s.cfg.TZ)
		if err != nil {
			loc = time.UTC
		}
		cronRunner := cron.New(cron.WithLocation(loc))
		_, addErr := cronRunner.AddFunc(s.cfg.ReconcileCron, func() {
			_ = s.ReconcileDiskState(ctx)
		})
		if addErr == nil {
			cronRunner.Start()
			defer cronRunner.Stop()
			log.Printf("[Reconciler] Scheduled cron active: %q (Timezone: %s)", s.cfg.ReconcileCron, loc.String())
			<-ctx.Done()
			return
		}
		log.Printf("[Reconciler] Warning: Invalid RECONCILE_CRON %q (%v); falling back to interval ticker.", s.cfg.ReconcileCron, addErr)
	}

	interval := s.cfg.ReconcileInterval
	if interval <= 0 {
		interval = 24 * time.Hour
	}
	log.Printf("[Reconciler] Scheduled disk reconciler active every: %v", interval)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = s.ReconcileDiskState(ctx)
		}
	}
}

// ReconcileDiskState purges expired soft-deleted media and verifies on-disk folders/STRMs against SQLite.
func (s *Syncer) ReconcileDiskState(ctx context.Context) error {
	if s.database == nil {
		return nil
	}

	log.Println("[Reconciler] Starting disk reconciliation audit...")
	start := time.Now()
	reconcileCount := 0

	// 1. Queue expired soft-deleted items for per-shard deletion (guarded against mass-purge spikes)
	if s.cfg.RetentionGraceDays > 0 {
		if expiredMovies, err := s.database.GetExpiredDeletedMovies(s.cfg.RetentionGraceDays); err == nil && len(expiredMovies) > 0 {
			totalMovies, _ := s.database.GetMovieCount()
			if !s.massDeleteGuardrailTripped("expired movies", len(expiredMovies), 0, totalMovies) {
				queued := 0
				for _, m := range expiredMovies {
					if err := s.database.EnqueueTaskWithSortKeyAndShard("movie", m.MovieID, "delete", models.PriorityBatch, 0, m.Shard); err == nil {
						queued++
					}
				}
				if queued > 0 {
					log.Printf("[Retention] Queued %d expired movie(s) beyond %d-day grace for per-shard deletion.", queued, s.cfg.RetentionGraceDays)
				}
			}
		}

		if expiredSeries, err := s.database.GetExpiredDeletedSeries(s.cfg.RetentionGraceDays); err == nil && len(expiredSeries) > 0 {
			totalSeries, _ := s.database.GetSeriesCount()
			if !s.massDeleteGuardrailTripped("expired series", len(expiredSeries), 0, totalSeries) {
				queued := 0
				for _, srs := range expiredSeries {
					if err := s.database.EnqueueTaskWithSortKeyAndShard("series", srs.SeriesID, "delete", models.PriorityBatch, 0, srs.Shard); err == nil {
						queued++
					}
				}
				if queued > 0 {
					log.Printf("[Retention] Queued %d expired series beyond %d-day grace for per-shard deletion.", queued, s.cfg.RetentionGraceDays)
				}
			}
		}
	}

	queuedSeriesMap, _ := s.database.GetQueuedItemIDsMap("series")
	queuedMoviesMap, _ := s.database.GetQueuedItemIDsMap("movie")

	type reconcileCandidate struct {
		id      int
		sortKey int64
		shard   string
	}
	orderFields := models.ParseIngestOrder(s.cfg.IngestOrder)
	var seriesToReconcile []reconcileCandidate
	var moviesToReconcile []reconcileCandidate
	currentBase := strm.BaseProxyURL(s.cfg)
	urlMismatchMap := make(map[urlMigrateLocation]bool)

	// 2. Audit TV Shows (legacy root or assigned shard)
	var activatedSeries []*db.SeriesState
	if allSeries, err := s.database.GetAllSeriesStates(); err == nil {
		for _, st := range allSeries {
			if st.DeletedAt != nil {
				continue
			}

			tvRoot := models.ItemRootDir(s.cfg.OutputDir, "series", st.Shard)
			cleanTitle := sanitizer.CleanTitle(st.Title)
			canonicalFolder := sanitizer.BuildFolderName(cleanTitle, st.Year, st.TMDBID, st.IMDBID)
			currentFolder := st.FolderName
			if currentFolder == "" {
				currentFolder = canonicalFolder
			}
			seriesDir := filepath.Join(tvRoot, currentFolder)
			canonicalDir := filepath.Join(tvRoot, canonicalFolder)

			isQueued := queuedSeriesMap != nil && queuedSeriesMap[st.SeriesID]
			if isQueued {
				if st.IsActivated {
					checkDir := seriesDir
					if _, cErr := os.Stat(canonicalDir); cErr == nil {
						checkDir = canonicalDir
					}
					cleanActivatedSeriesStrayNFOs(checkDir, st)
				}
				continue
			}

			needsReconcile := false
			if _, cErr := os.Stat(canonicalDir); cErr == nil {
				if st.FolderName != canonicalFolder {
					_ = s.database.UpdateSeriesFolderName(st.SeriesID, canonicalFolder)
					st.FolderName = canonicalFolder
				}
				seriesDir = canonicalDir
			} else if st.FolderName != canonicalFolder {
				needsReconcile = true
			}

			if !st.IsActivated {
				safeShow := sanitizer.SanitizeFileName(cleanTitle)
				season1Dir := filepath.Join(seriesDir, "Season 01")
				actStrm := filepath.Join(season1Dir, fmt.Sprintf("%s - S01E01.strm", safeShow))
				actNFO := filepath.Join(season1Dir, fmt.Sprintf("%s - S01E01.nfo", safeShow))

				expectedIdent := strm.FormatSeriesIdentifier(st.TMDBID, st.IMDBID, st.SeriesID)
				expectedActURL := strm.GenerateSeriesProxyURL(s.cfg, expectedIdent, models.ActivationSeasonNumber, models.ActivationEpisodeNumber, "base")

				if b, rErr := os.ReadFile(actStrm); rErr != nil {
					needsReconcile = true
				} else if strings.TrimSpace(string(b)) != strings.TrimSpace(expectedActURL) {
					if strm.IsOnlyBaseURLMismatch(string(b), expectedActURL) {
						urlMismatchMap[urlMigrateLocation{itemType: "series", shard: st.Shard}] = true
					} else {
						needsReconcile = true
					}
				}
				if _, nErr := os.Stat(actNFO); os.IsNotExist(nErr) {
					needsReconcile = true
				}
				if _, spErr := os.Stat(filepath.Join(seriesDir, "Specials")); spErr == nil {
					needsReconcile = true
				}
			} else {
				hasContent := false
				checkedFirstSTRM := false
				if entries, dErr := os.ReadDir(seriesDir); dErr == nil {
					for _, ent := range entries {
						if ent.IsDir() && strings.HasPrefix(ent.Name(), "Season ") {
							if eps, eErr := os.ReadDir(filepath.Join(seriesDir, ent.Name())); eErr == nil && len(eps) > 0 {
								hasContent = true
								if !checkedFirstSTRM && currentBase != "" {
									for _, ep := range eps {
										if !ep.IsDir() && strings.HasSuffix(strings.ToLower(ep.Name()), ".strm") {
											checkedFirstSTRM = true
											epPath := filepath.Join(seriesDir, ent.Name(), ep.Name())
											if b, rErr := os.ReadFile(epPath); rErr == nil {
												if _, needed := strm.NeedsBaseURLRewrite(string(b), currentBase); needed {
													urlMismatchMap[urlMigrateLocation{itemType: "series", shard: st.Shard}] = true
													if st.LegacyPath != "" {
														urlMismatchMap[urlMigrateLocation{itemType: "series", shard: shardForLegacyRel("series", st.LegacyPath)}] = true
													}
												}
											}
											break
										}
									}
								}
								if checkedFirstSTRM || currentBase == "" {
									break
								}
							}
						}
					}
				}
				if !hasContent {
					log.Printf("[Reconciler] Healing empty activated series %q (ID %d): resetting to placeholder.", st.Title, st.SeriesID)
					_ = s.database.SetSeriesUnactivated(st.SeriesID, nil)
					needsReconcile = true
				} else {
					cleanActivatedSeriesStrayNFOs(seriesDir, st)
					if st.LegacyPath != "" && !filepath.IsAbs(st.LegacyPath) {
						cleanActivatedSeriesStrayNFOs(filepath.Join(s.cfg.OutputDir, st.LegacyPath), st)
					}
					activatedSeries = append(activatedSeries, st)
				}
			}

			if needsReconcile {
				var sk int64
				if len(orderFields) > 0 {
					sk = models.ComputeSortKey(orderFields, st.LastModified, st.Year, st.Rating)
				}
				seriesToReconcile = append(seriesToReconcile, reconcileCandidate{id: st.SeriesID, sortKey: sk, shard: st.Shard})
			}
		}
	}

	// 3. Audit Movies (legacy root or assigned shard)
	if allMovies, err := s.database.GetAllMovieStates(); err == nil {
		for _, mst := range allMovies {
			if mst.DeletedAt != nil || (queuedMoviesMap != nil && queuedMoviesMap[mst.MovieID]) {
				continue
			}

			moviesRoot := models.ItemRootDir(s.cfg.OutputDir, "movie", mst.Shard)
			cleanTitle := sanitizer.CleanTitle(mst.Title)
			canonicalFolder := sanitizer.BuildFolderName(cleanTitle, mst.Year, mst.TMDBID, mst.IMDBID)
			currentFolder := mst.FolderName
			if currentFolder == "" {
				currentFolder = canonicalFolder
			}
			movieDir := filepath.Join(moviesRoot, currentFolder)
			canonicalDir := filepath.Join(moviesRoot, canonicalFolder)

			needsReconcile := false
			if _, cErr := os.Stat(canonicalDir); cErr == nil {
				if mst.FolderName != canonicalFolder {
					_ = s.database.UpdateMovieFolderName(mst.MovieID, canonicalFolder)
					mst.FolderName = canonicalFolder
				}
				movieDir = canonicalDir
			} else {
				needsReconcile = true
			}

			expectedIdent := strm.FormatMovieIdentifier(mst.TMDBID, mst.IMDBID, mst.MovieID)
			variants, vErr := s.database.GetMovieStreamVariants(mst.MovieID)
			if vErr != nil {
				needsReconcile = true
			} else {
				if len(variants) == 0 {
					variants = []*db.StreamVariant{{VariantKey: "base", Quality: string(models.QualityBase)}}
				}
				for _, v := range variants {
					expectedURL := strm.GenerateMovieProxyURL(s.cfg, expectedIdent, v.VariantKey)
					strmFilename := MovieVariantFilename(cleanTitle, mst.Year, v.VariantKey, v.Quality)
					strmPath := filepath.Join(movieDir, strmFilename)
					if b, rErr := os.ReadFile(strmPath); rErr != nil {
						needsReconcile = true
						break
					} else if strings.TrimSpace(string(b)) != strings.TrimSpace(expectedURL) {
						if strm.IsOnlyBaseURLMismatch(string(b), expectedURL) {
							urlMismatchMap[urlMigrateLocation{itemType: "movie", shard: mst.Shard}] = true
						} else {
							needsReconcile = true
							break
						}
					}
				}
			}

			if needsReconcile {
				var sk int64
				if len(orderFields) > 0 {
					sk = models.ComputeSortKey(orderFields, mst.AddedAt, mst.Year, mst.Rating)
				}
				moviesToReconcile = append(moviesToReconcile, reconcileCandidate{id: mst.MovieID, sortKey: sk, shard: mst.Shard})
			}
		}
	}

	if len(orderFields) > 0 {
		sort.SliceStable(seriesToReconcile, func(i, j int) bool {
			return seriesToReconcile[i].sortKey > seriesToReconcile[j].sortKey
		})
		sort.SliceStable(moviesToReconcile, func(i, j int) bool {
			return moviesToReconcile[i].sortKey > moviesToReconcile[j].sortKey
		})
	}

	maxLen := len(seriesToReconcile)
	if len(moviesToReconcile) > maxLen {
		maxLen = len(moviesToReconcile)
	}
	for i := 0; i < maxLen; i++ {
		if i < len(seriesToReconcile) {
			c := seriesToReconcile[i]
			_ = s.database.EnqueueTaskWithSortKeyAndShard("series", c.id, "reconcile_series", models.PriorityReconcile, c.sortKey, c.shard)
			reconcileCount++
		}
		if i < len(moviesToReconcile) {
			c := moviesToReconcile[i]
			_ = s.database.EnqueueTaskWithSortKeyAndShard("movie", c.id, "reconcile_movie", models.PriorityReconcile, c.sortKey, c.shard)
			reconcileCount++
		}
	}

	if len(urlMismatchMap) > 0 {
		locs := make([]urlMigrateLocation, 0, len(urlMismatchMap))
		for loc := range urlMismatchMap {
			locs = append(locs, loc)
		}
		s.scheduleShardURLMigration(locs)
		log.Printf("[Reconciler] Detected stale .strm base URLs across %d library location(s); scheduled shard-scoped zero-XC URL rewrite.", len(locs))
	}

	log.Printf("[Reconciler] Disk audit completed in %v. Enqueued %d reconcile task(s).", time.Since(start).Round(time.Millisecond), reconcileCount)
	s.reconcileActivatedEmbyPlaceholders(ctx, activatedSeries)
	return nil
}

func cleanActivatedSeriesStrayNFOs(seriesDir string, st *db.SeriesState) {
	_ = os.Remove(filepath.Join(seriesDir, "tvshow.nfo"))
	season1Dir := filepath.Join(seriesDir, "Season 01")
	s1Entries, err := os.ReadDir(season1Dir)
	if err != nil {
		return
	}
	for _, entry := range s1Entries {
		if !entry.IsDir() && strings.HasSuffix(strings.ToLower(entry.Name()), ".nfo") {
			nfoPath := filepath.Join(season1Dir, entry.Name())
			if rmErr := os.Remove(nfoPath); rmErr == nil {
				log.Printf("[Reconciler] Removed stray activation NFO %q for activated series %q (ID %d).", entry.Name(), st.Title, st.SeriesID)
			}
		}
	}
}

func (s *Syncer) waitForStagingIdle(ctx context.Context) bool {
	if !s.IsStagingInProgress() {
		return true
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for s.IsStagingInProgress() {
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
	return true
}

func (s *Syncer) reconcileActivatedEmbyPlaceholders(ctx context.Context, activated []*db.SeriesState) {
	if s.embyClient == nil || !s.embyClient.IsConfigured() || len(activated) == 0 {
		return
	}
	checked, refreshedTotal := 0, 0
	pace := s.effectiveReconcileRefreshPace()
	for _, st := range activated {
		if ctx.Err() != nil {
			break
		}
		if st.PlaceholderVerifiedAt != nil {
			continue
		}
		s.WaitForVIPActivations(ctx)
		if s.IsSeriesVIPActivationInProgress(st.SeriesID) {
			continue
		}
		embySeriesID, err := s.embyClient.FindSeriesItemID(ctx, st.TMDBID, st.IMDBID, st.Title, st.FolderName)
		if err != nil || embySeriesID == "" {
			continue
		}
		checked++
		refreshed, err := s.embyClient.RefreshStaleActivationPlaceholders(ctx, embySeriesID, false)
		if err == nil && refreshed == 0 {
			if s.database != nil {
				_ = s.database.MarkSeriesPlaceholderVerified(st.SeriesID, time.Now())
			}
			continue
		}
		if err == nil && refreshed > 0 {
			refreshedTotal += refreshed
			log.Printf("[Reconciler] Refreshed stale S01E01 placeholder metadata in Emby for activated series %q (Emby ID: %s).", st.Title, embySeriesID)
			if pace > 0 {
				t := time.NewTimer(pace)
				select {
				case <-ctx.Done():
					t.Stop()
					return
				case <-t.C:
				}
			}
		}
	}
	if refreshedTotal > 0 {
		log.Printf("[Reconciler] Emby placeholder audit checked %d activated series and refreshed %d stale S01E01 episode(s).", checked, refreshedTotal)
	}
}
