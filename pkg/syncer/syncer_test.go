package syncer

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/emby"
	"dp2strm/pkg/models"
	"dp2strm/pkg/nfo"
	"dp2strm/pkg/source/xc"
)

func TestUnifiedPass1MultiVersionAdultFilterAndZeroNFOArtwork(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("action") {
		case "get_vod_categories":
			_, _ = w.Write([]byte(`[
				{"category_id": "10", "category_name": "Horror"},
				{"category_id": "11", "category_name": "4K Movies"},
				{"category_id": "12", "category_name": "18+ XXX"}
			]`))
		case "get_series_categories":
			_, _ = w.Write([]byte(`[
				{"category_id": "20", "category_name": "Drama"},
				{"category_id": "21", "category_name": "Adult Series"}
			]`))
		case "get_vod_streams":
			_, _ = w.Write([]byte(`[
				{"stream_id": 1001, "name": "The Thing (1982) [EN]", "year": 1982, "tmdb_id": "1091", "category_id": "10", "container_extension": "mkv"},
				{"stream_id": 1002, "name": "4K: The Thing (1982)", "year": 1982, "tmdb_id": "1091", "category_id": "11", "container_extension": "mp4"},
				{"stream_id": 1003, "name": "Adult Flick", "year": 2024, "tmdb_id": "9999", "category_id": "12", "is_adult": 1}
			]`))
		case "get_series":
			_, _ = w.Write([]byte(`[
				{"series_id": 2001, "name": "Breaking Bad [EN]", "year": 2008, "tmdb_id": "1396", "category_id": "20", "last_modified": "1700000100"},
				{"series_id": 2002, "name": "Adult Show", "year": 2024, "tmdb_id": "8888", "category_id": "21", "last_modified": "1700000100"}
			]`))
		}
	}))
	defer mockXC.Close()

	cfg := &models.Config{
		XCURL:                  mockXC.URL,
		XCUser:                 "alice",
		XCPassword:             "secret",
		XCStripLanguageTags:    true,
		OutputDir:              tempDir,
		URL:                    "http://fencerr:8080",
		AdultContent:           "disabled",
		AdultGroupFilter:       []string{"18+", "adult", "xxx"},
		EmbyBatchSize:          25,
		EmbyEpisodeBatchSize:   150,
		RetentionGraceDays:     7,
		MassDeleteGuardrailPct: 25.0,
		CircuitBreakerEnabled:  true,
	}

	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, cfg.XCUser, cfg.XCPassword, true), database)
	if err := s.RunOnce(context.Background(), false, 0); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}

	// Verify multi-version movie STRMs (1080p + 4K) with distinct StreamIDs
	movieDir := filepath.Join(tempDir, "Movies", "The Thing (1982) [tmdbid=1091]")
	if _, err := os.Stat(filepath.Join(movieDir, "The Thing (1982).strm")); err != nil {
		t.Errorf("missing base movie STRM: %v", err)
	}
	if _, err := os.Stat(filepath.Join(movieDir, "The Thing (1982) - 4K.strm")); err != nil {
		t.Errorf("missing 4K movie STRM: %v", err)
	}
	// Verify NO content NFOs or artwork files written
	if entries, _ := os.ReadDir(movieDir); len(entries) != 2 {
		t.Errorf("expected strictly 2 .strm files in movie dir (no NFO/artwork), got %d", len(entries))
	}

	baseURL, _ := database.GetMovieTargetURL(1001, "base")
	fourKURL, _ := database.GetMovieTargetURL(1001, "4k")
	if baseURL != mockXC.URL+"/movie/alice/secret/1001.mkv" || fourKURL != mockXC.URL+"/movie/alice/secret/1002.mp4" {
		t.Errorf("expected distinct multi-version XC URLs, got base=%q 4k=%q", baseURL, fourKURL)
	}

	// Verify Adult movie and Adult series were skipped completely
	if m, _ := database.GetMovieState(1003); m != nil {
		t.Errorf("adult movie 1003 should not be staged")
	}
	if srs, _ := database.GetSeriesState(2002); srs != nil {
		t.Errorf("adult series 2002 should not be staged")
	}

	// Verify Pass 1 series placeholder uses friendly non-technical NFO copy
	srsDir := filepath.Join(tempDir, "TV Shows", "Breaking Bad (2008) [tmdbid=1396]")
	actNFO := filepath.Join(srsDir, "Season 01", "Breaking Bad - S01E01.nfo")
	nfoBytes, err := os.ReadFile(actNFO)
	if err != nil {
		t.Fatalf("missing activation NFO: %v", err)
	}
	if !strings.Contains(string(nfoBytes), nfo.ActivationPlaceholderTitle) {
		t.Errorf("expected friendly activation title, got:\n%s", string(nfoBytes))
	}
}

func TestLastModifiedEpisodeDiffAnd24hTTLGuard(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	var seriesLastMod atomic.Int64
	seriesLastMod.Store(1700000100)
	var epCount atomic.Int32
	epCount.Store(2)

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("action") {
		case "get_vod_categories", "get_vod_streams":
			_, _ = w.Write([]byte(`[]`))
		case "get_series_categories":
			_, _ = w.Write([]byte(`[{"category_id": "20", "category_name": "Drama"}]`))
		case "get_series":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"series_id":     2001,
					"name":          "NCIS",
					"year":          2003,
					"tmdb_id":       "4614",
					"category_id":   "20",
					"last_modified": seriesLastMod.Load(),
				},
			})
		case "get_series_info":
			eps := []map[string]any{
				{"id": 501, "season": 1, "episode_num": 1, "title": "Ep 1", "container_extension": "mkv"},
				{"id": 502, "season": 1, "episode_num": 2, "title": "Ep 2", "container_extension": "mkv"},
			}
			if epCount.Load() >= 3 {
				eps = append(eps, map[string]any{"id": 503, "season": 1, "episode_num": 3, "title": "Ep 3", "container_extension": "mkv"})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"info":     map[string]any{"name": "NCIS", "tmdb": "4614"},
				"episodes": map[string]any{"1": eps},
			})
		}
	}))
	defer mockXC.Close()

	cfg := &models.Config{
		XCURL:                mockXC.URL,
		XCUser:               "u",
		XCPassword:           "p",
		OutputDir:            tempDir,
		URL:                  "http://fencerr:8080",
		AdultContent:         "disabled",
		EmbyBatchSize:        25,
		EmbyEpisodeBatchSize: 150,
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, "u", "p", true), database)
	ctx := context.Background()

	// 1. Initial sync & activate NCIS with 2 episodes
	if err := s.StageCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PopulateActivatedSeries(ctx, 2001, false); err != nil {
		t.Fatal(err)
	}

	// 2. Same last_modified -> NO update_episodes queued
	if err := s.StageCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	tasks, _ := database.GetRecentQueueTasks(10, "pending")
	for _, tk := range tasks {
		if tk.Action == "update_episodes" {
			t.Fatalf("did not expect update_episodes when last_modified unchanged")
		}
	}

	// 3. Upstream bumps last_modified inside Dispatcharr's 24h TTL while episode list stays stale (2 eps) ->
	//    update_episodes runs, records LastModified=1700000999, sets PendingRecheckAfter, and preserves LastRefreshedAt!
	seriesLastMod.Store(1700000999)
	if err := s.StageCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	stBeforeUpdate, _ := database.GetSeriesState(2001)
	if _, err := s.PopulateActivatedSeries(ctx, 2001, true); err != nil {
		t.Fatal(err)
	}
	stAfterStale, _ := database.GetSeriesState(2001)
	if stAfterStale.LastModified != 1700000999 || stAfterStale.PendingRecheckAfter == nil {
		t.Fatalf("expected 24h TTL guard to record LastModified=1700000999 and set PendingRecheckAfter, got %+v", stAfterStale)
	}
	if stBeforeUpdate.LastRefreshedAt == nil || stAfterStale.LastRefreshedAt == nil || !stAfterStale.LastRefreshedAt.Equal(*stBeforeUpdate.LastRefreshedAt) {
		t.Fatalf("expected LastRefreshedAt to be preserved while Dispatcharr cache is stale (%v vs %v)", stBeforeUpdate.LastRefreshedAt, stAfterStale.LastRefreshedAt)
	}

	// Drain existing tasks before testing cooldown StageCatalog behavior
	for {
		tk, _ := database.PopNextTask("")
		if tk == nil {
			break
		}
		_ = database.MarkTaskComplete(tk.ID)
	}
	if err := s.StageCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	if tasksAfterCooldown, _ := database.GetRecentQueueTasks(10, "pending"); len(tasksAfterCooldown) > 0 {
		for _, tk := range tasksAfterCooldown {
			if tk.Action == "update_episodes" {
				t.Fatalf("did not expect duplicate update_episodes inside PendingRecheckAfter cooldown")
			}
		}
	}

	// 4. When Dispatcharr returns the new 3rd episode -> ingested to disk, LastModified stays 1700000999, and PendingRecheckAfter clears!
	epCount.Store(3)
	created, err := s.PopulateActivatedSeries(ctx, 2001, true)
	if err != nil || created != 1 {
		t.Fatalf("expected 1 new episode written, got created=%d err=%v", created, err)
	}
	stFinal, _ := database.GetSeriesState(2001)
	if stFinal.LastModified != 1700000999 || stFinal.PendingRecheckAfter != nil {
		t.Errorf("expected LastModified=1700000999 and PendingRecheckAfter=nil, got %+v", stFinal)
	}
}

func TestDripAutoActivationDailyCapActivePlaybackPauseAndEpisodeBatchFlush(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	var embyScanCount atomic.Int32
	var embyActiveSession atomic.Bool

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/Sessions":
			if embyActiveSession.Load() {
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{"Id": "1", "NowPlayingItem": map[string]any{"Name": "Something"}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode([]any{})
		case "/Library/Refresh":
			embyScanCount.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[]`))
		}
	}))
	defer mockEmby.Close()

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("action") {
		case "get_vod_categories", "get_vod_streams":
			_, _ = w.Write([]byte(`[]`))
		case "get_series_categories":
			_, _ = w.Write([]byte(`[{"category_id": "20", "category_name": "Drama"}]`))
		case "get_series":
			_, _ = w.Write([]byte(`[
				{"series_id": 1, "name": "Show One", "year": 2021, "category_id": "20", "last_modified": 1000},
				{"series_id": 2, "name": "Show Two", "year": 2022, "category_id": "20", "last_modified": 2000},
				{"series_id": 3, "name": "Show Three", "year": 2023, "category_id": "20", "last_modified": 3000}
			]`))
		case "get_series_info":
			sid := r.URL.Query().Get("series_id")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"info": map[string]any{"name": "Show " + sid},
				"episodes": map[string]any{
					"1": []map[string]any{
						{"id": 9001, "season": 1, "episode_num": 1, "title": "E1"},
						{"id": 9002, "season": 1, "episode_num": 2, "title": "E2"},
					},
				},
			})
		}
	}))
	defer mockXC.Close()

	cfg := &models.Config{
		XCURL:                       mockXC.URL,
		XCUser:                      "u",
		XCPassword:                  "p",
		OutputDir:                   tempDir,
		URL:                         "http://fencerr:8080",
		AdultContent:                "disabled",
		EmbyURL:                     mockEmby.URL,
		EmbyAPIKey:                  "emby-key",
		EmbyBatchSize:               25,
		EmbyEpisodeBatchSize:        10,
		AutoActivateDailyLimit:      2,
		AutoActivateBatchSize:       2,
		AutoActivateOrder:           "recent",
		AutoActivatePaceDelay:       0,
		AutoActivateCooldown:        0,
		AutoActivatePauseOnPlayback: true,
	}

	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, "u", "p", true), database)
	ctx := context.Background()

	if err := s.StageCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	// 0. Higher-priority catalog ingestion tasks pending -> drip defers (0 enqueued)
	if n := s.EnqueueDripBatch(ctx); n != 0 {
		t.Fatalf("expected 0 drip tasks while catalog ingestion tasks are queued, got %d", n)
	}

	// Clear initial write_series_shell queue items so we isolate drip activation behavior
	for {
		tk, _ := database.PopNextTask("")
		if tk == nil {
			break
		}
		_ = database.MarkTaskComplete(tk.ID)
	}

	// 1. Active human viewer -> drip pauses (0 enqueued)
	embyActiveSession.Store(true)
	if n := s.EnqueueDripBatch(ctx); n != 0 {
		t.Fatalf("expected 0 drip tasks while playback active, got %d", n)
	}

	// 2. Viewer stops -> enqueues top 2 most recent (Series 3 and Series 2), and skips stacking another batch while pending
	embyActiveSession.Store(false)
	if n := s.EnqueueDripBatch(ctx); n != 2 {
		t.Fatalf("expected 2 drip tasks, got %d", n)
	}
	if n := s.EnqueueDripBatch(ctx); n != 0 {
		t.Fatalf("expected 0 additional drip tasks while drip batch already queued, got %d", n)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.workerWg.Add(1)
	go s.embyWorkerLoop(workerCtx)

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		cnt, _ := database.GetRecentAutoActivationCount(24 * time.Hour)
		if cnt == 2 && embyScanCount.Load() >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	s.workerWg.Wait()

	s3, _ := database.GetSeriesState(3)
	s2, _ := database.GetSeriesState(2)
	s1, _ := database.GetSeriesState(1)
	if !s3.IsActivated || !s2.IsActivated || s1.IsActivated {
		t.Errorf("expected Series 3 & 2 activated and Series 1 unactivated, got s3=%v s2=%v s1=%v",
			s3.IsActivated, s2.IsActivated, s1.IsActivated)
	}

	// 3. Daily limit = 2 already reached -> next EnqueueDripBatch enqueues 0!
	if n := s.EnqueueDripBatch(context.Background()); n != 0 {
		t.Errorf("expected 0 drip tasks after reaching daily limit, got %d", n)
	}
}

func TestMassDeleteGuardrailPerTypeIsolationAndReconcilerPurgeGuard(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	oldChecked := time.Now().Add(-2 * time.Hour)
	for i := 1; i <= 200; i++ {
		folder := fmt.Sprintf("Movie %d (2024)", i)
		if _, _, _, err := database.UpsertMovieFromSync(db.MovieState{
			MovieID:    i,
			Title:      fmt.Sprintf("Movie %d", i),
			Year:       2024,
			FolderName: folder,
		}, oldChecked); err != nil {
			t.Fatal(err)
		}
		movieDir := filepath.Join(tempDir, "Movies", folder)
		if err := os.MkdirAll(movieDir, 0777); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(movieDir, folder+".strm"), []byte("http://localhost:8080/play/movie/"+fmt.Sprint(i)), 0666); err != nil {
			t.Fatal(err)
		}

		sFolder := fmt.Sprintf("Series %d (2024)", i)
		if _, _, _, _, err := database.UpsertSeriesFromSync(db.SeriesState{
			SeriesID:   i,
			Title:      fmt.Sprintf("Series %d", i),
			Year:       2024,
			FolderName: sFolder,
		}, oldChecked); err != nil {
			t.Fatal(err)
		}
		sDir := filepath.Join(tempDir, "TV Shows", sFolder, "Season 01")
		if err := os.MkdirAll(sDir, 0777); err != nil {
			t.Fatal(err)
		}
	}

	cfg := &models.Config{
		OutputDir:              tempDir,
		URL:                    "http://fencerr:8080",
		RetentionGraceDays:     3,
		MassDeleteGuardrailPct: 5.0,
	}
	s := NewSyncer(cfg, nil, database)
	passStart := time.Now().Add(-1 * time.Minute)

	// 1. 15 pending soft-deleted movies (7.5% of movies) must NOT block 1 missing series (0.5% of series).
	for i := 1; i <= 15; i++ {
		_ = database.MarkMovieDeleted(i, time.Now().Add(-1*time.Hour))
	}
	seenSeries := make(map[int]bool, 199)
	for i := 2; i <= 200; i++ {
		seenSeries[i] = true
	}
	s.detectDisappearedSeries(passStart, seenSeries)
	s1, _ := database.GetSeriesState(1)
	if s1 == nil || s1.DeletedAt == nil {
		t.Fatalf("expected series 1 to enter soft-delete grace despite 15 pending-deleted movies, got %+v", s1)
	}

	// 2. Restore movies 1..15 with oldChecked timestamp (0 pending deletes), then drop 11 movies (5.5% > 5.0%)
	//    -> movie guardrail MUST trip and abort soft-deletion.
	for i := 1; i <= 15; i++ {
		if _, _, _, uErr := database.UpsertMovieFromSync(db.MovieState{
			MovieID:    i,
			Title:      fmt.Sprintf("Movie %d", i),
			Year:       2024,
			FolderName: fmt.Sprintf("Movie %d (2024)", i),
		}, oldChecked); uErr != nil {
			t.Fatal(uErr)
		}
	}
	staleMovies, err := database.GetStaleMovies(passStart)
	if err != nil || len(staleMovies) != 200 {
		t.Fatalf("expected 200 stale movies before Scenario 2, got %d (err=%v)", len(staleMovies), err)
	}
	seenMovies := make(map[int]bool, 189)
	for i := 12; i <= 200; i++ {
		seenMovies[i] = true
	}
	s.detectDisappearedMovies(passStart, seenMovies)
	for i := 1; i <= 11; i++ {
		m, _ := database.GetMovieState(i)
		if m != nil && m.DeletedAt != nil {
			t.Fatalf("expected movie guardrail (5.0%%) to abort soft-delete for movie %d", i)
		}
	}

	// 3. 12 expired soft-deleted movies (6.0% > 5.0%) must trip ReconcileDiskState purge guard and keep disk folders.
	expiredAt := time.Now().Add(-5 * 24 * time.Hour)
	for i := 1; i <= 12; i++ {
		_ = database.MarkMovieDeleted(i, expiredAt)
	}
	if err := s.ReconcileDiskState(context.Background()); err != nil {
		t.Fatal(err)
	}
	cnt, err := database.GetMovieCount()
	if err != nil || cnt != 200 {
		t.Fatalf("expected reconciler purge guardrail to preserve all 200 movies, got count=%d err=%v", cnt, err)
	}
	if _, statErr := os.Stat(filepath.Join(tempDir, "Movies", "Movie 1 (2024)")); statErr != nil {
		t.Fatalf("expected Movie 1 folder preserved on disk after purge guardrail trip: %v", statErr)
	}
}

func TestGlobalIngestOrderStagingAndProviderOrder(t *testing.T) {
	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("action") {
		case "get_vod_categories":
			_, _ = w.Write([]byte(`[{"category_id": "10", "category_name": "Movies"}]`))
		case "get_series_categories":
			_, _ = w.Write([]byte(`[{"category_id": "20", "category_name": "Shows"}]`))
		case "get_vod_streams":
			// Deliberately unsorted XC response:
			// 101: ts=1000, year=2024, rating=9.0
			// 102: ts=2000, year=2021, rating=6.0
			// 103: ts=1000, year=2025, rating=7.0
			// 104: ts=1000, year=2025, rating=8.5
			_, _ = w.Write([]byte(`[
				{"stream_id": 101, "name": "Old Year", "year": 2024, "rating": "9.0", "added": 1000, "category_id": "10", "container_extension": "mkv"},
				{"stream_id": 102, "name": "Newest Added", "year": 2021, "rating": "6.0", "added": 2000, "category_id": "10", "container_extension": "mkv"},
				{"stream_id": 103, "name": "Tie Lower Rating", "year": 2025, "rating": "7.0", "added": 1000, "category_id": "10", "container_extension": "mkv"},
				{"stream_id": 104, "name": "Tie Higher Rating", "year": 2025, "rating": "8.5", "added": 1000, "category_id": "10", "container_extension": "mkv"}
			]`))
		case "get_series":
			// Deliberately unsorted XC response:
			// 201: ts=1000, year=2020, rating=9.5
			// 202: ts=3000, year=2018, rating=6.0
			// 203: ts=1000, year=2026, rating=7.0
			// 204: ts=1000, year=2026, rating=8.8
			_, _ = w.Write([]byte(`[
				{"series_id": 201, "name": "Show Old", "year": 2020, "rating": "9.5", "last_modified": 1000, "category_id": "20"},
				{"series_id": 202, "name": "Show Recent", "year": 2018, "rating": "6.0", "last_modified": 3000, "category_id": "20"},
				{"series_id": 203, "name": "Show Tie Low", "year": 2026, "rating": "7.0", "last_modified": 1000, "category_id": "20"},
				{"series_id": 204, "name": "Show Tie High", "year": 2026, "rating": "8.8", "last_modified": 1000, "category_id": "20"}
			]`))
		}
	}))
	defer mockXC.Close()

	// 1. Default global order (recent,year,rating): movies [102, 104, 103, 101], series [202, 204, 203, 201]
	tempDir1 := t.TempDir()
	db1, err := db.Open(filepath.Join(tempDir1, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()

	cfg1 := &models.Config{
		XCURL:                 mockXC.URL,
		XCUser:                "u",
		XCPassword:            "p",
		OutputDir:             tempDir1,
		URL:                   "http://fencerr:8080",
		AdultContent:          "disabled",
		IngestOrder:           models.DefaultIngestOrder,
		CircuitBreakerEnabled: true,
	}
	s1 := NewSyncer(cfg1, xc.NewClient(cfg1.XCURL, "u", "p", true), db1)
	if err := s1.StageCatalog(context.Background()); err != nil {
		t.Fatal(err)
	}

	var gotSeries, gotMovies []int
	pref := "series"
	for {
		tk, pErr := db1.PopNextTask(pref)
		if pErr != nil {
			t.Fatal(pErr)
		}
		if tk == nil {
			break
		}
		if tk.ItemType == "series" {
			gotSeries = append(gotSeries, tk.ItemID)
			pref = "movie"
		} else {
			gotMovies = append(gotMovies, tk.ItemID)
			pref = "series"
		}
		_ = db1.MarkTaskComplete(tk.ID)
	}
	wantSeries := []int{202, 204, 203, 201}
	wantMovies := []int{102, 104, 103, 101}
	if fmt.Sprint(gotSeries) != fmt.Sprint(wantSeries) {
		t.Errorf("series pop order = %v; want %v", gotSeries, wantSeries)
	}
	if fmt.Sprint(gotMovies) != fmt.Sprint(wantMovies) {
		t.Errorf("movies pop order = %v; want %v", gotMovies, wantMovies)
	}

	// 2. Empty IngestOrder ("") -> preserves XC provider listing order [101, 102, 103, 104] & [201, 202, 203, 204]
	tempDir2 := t.TempDir()
	db2, err := db.Open(filepath.Join(tempDir2, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	cfg2 := &models.Config{
		XCURL:                 mockXC.URL,
		XCUser:                "u",
		XCPassword:            "p",
		OutputDir:             tempDir2,
		URL:                   "http://fencerr:8080",
		AdultContent:          "disabled",
		IngestOrder:           "",
		CircuitBreakerEnabled: true,
	}
	s2 := NewSyncer(cfg2, xc.NewClient(cfg2.XCURL, "u", "p", true), db2)
	if err := s2.StageCatalog(context.Background()); err != nil {
		t.Fatal(err)
	}

	var provSeries, provMovies []int
	pref = "series"
	for {
		tk, _ := db2.PopNextTask(pref)
		if tk == nil {
			break
		}
		if tk.SortKey != 0 {
			t.Fatalf("expected sort_key=0 for provider order, got %d", tk.SortKey)
		}
		if tk.ItemType == "series" {
			provSeries = append(provSeries, tk.ItemID)
			pref = "movie"
		} else {
			provMovies = append(provMovies, tk.ItemID)
			pref = "series"
		}
		_ = db2.MarkTaskComplete(tk.ID)
	}
	if fmt.Sprint(provSeries) != "[201 202 203 204]" {
		t.Errorf("provider series order = %v; want [201 202 203 204]", provSeries)
	}
	if fmt.Sprint(provMovies) != "[101 102 103 104]" {
		t.Errorf("provider movies order = %v; want [101 102 103 104]", provMovies)
	}
}

func TestReconcileDiskStatePrioritizesEmptyFoldersAndAlternates(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	now := time.Now()
	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{MovieID: 1, Title: "Older Movie", Year: 2019, Rating: "8.0", AddedAt: 1000, FolderName: "Older Movie (2019)"}, now)
	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{MovieID: 2, Title: "Newer Movie", Year: 2025, Rating: "7.5", AddedAt: 3000, FolderName: "Newer Movie (2025)"}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{SeriesID: 10, Title: "Older Show", Year: 2018, Rating: "9.0", LastModified: 1000, FolderName: "Older Show (2018)"}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{SeriesID: 20, Title: "Newer Show", Year: 2026, Rating: "7.0", LastModified: 4000, FolderName: "Newer Show (2026)"}, now)

	cfg := &models.Config{
		OutputDir:   tempDir,
		URL:         "http://fencerr:8080",
		IngestOrder: models.DefaultIngestOrder,
	}
	s := NewSyncer(cfg, nil, database)
	if err := s.ReconcileDiskState(context.Background()); err != nil {
		t.Fatal(err)
	}

	var popOrder []string
	pref := "series"
	for {
		tk, pErr := database.PopNextTask(pref)
		if pErr != nil {
			t.Fatal(pErr)
		}
		if tk == nil {
			break
		}
		popOrder = append(popOrder, fmt.Sprintf("%s:%d", tk.ItemType, tk.ItemID))
		if tk.ItemType == "series" {
			pref = "movie"
		} else {
			pref = "series"
		}
		if pErr, _ := s.processQueueTask(context.Background(), tk); pErr != nil {
			t.Fatalf("processQueueTask failed: %v", pErr)
		}
		_ = database.MarkTaskComplete(tk.ID)
	}

	wantOrder := []string{"series:20", "movie:2", "series:10", "movie:1"}
	if fmt.Sprint(popOrder) != fmt.Sprint(wantOrder) {
		t.Fatalf("reconcile pop order = %v; want %v", popOrder, wantOrder)
	}
	if _, err := os.Stat(filepath.Join(tempDir, "Movies", "Newer Movie (2025)", "Newer Movie (2025).strm")); err != nil {
		t.Errorf("expected reconciled movie STRM on disk: %v", err)
	}
	if _, err := os.Stat(filepath.Join(tempDir, "TV Shows", "Newer Show (2026)", "Season 01", "Newer Show - S01E01.strm")); err != nil {
		t.Errorf("expected reconciled series STRM on disk: %v", err)
	}
}

func TestDripActivationInheritsGlobalIngestOrder(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	now := time.Now()
	// Series 1 has newer last_modified (5000) but older year (2015); Series 2 has year 2026
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{SeriesID: 1, Title: "Old Premiere", Year: 2015, Rating: "9.0", LastModified: 5000}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{SeriesID: 2, Title: "New Premiere", Year: 2026, Rating: "7.0", LastModified: 1000}, now)

	cfg := &models.Config{
		OutputDir:              tempDir,
		URL:                    "http://fencerr:8080",
		IngestOrder:            "year,rating",
		AutoActivateDailyLimit: 5,
		AutoActivateBatchSize:  1,
		AutoActivateOrder:      "", // inherits IngestOrder ("year,rating")
	}
	s := NewSyncer(cfg, nil, database)
	if n := s.EnqueueDripBatch(context.Background()); n != 1 {
		t.Fatalf("expected 1 drip task enqueued, got %d", n)
	}

	tk, err := database.PopNextTask("series")
	if err != nil || tk == nil || tk.ItemID != 2 || tk.SortKey == 0 {
		t.Fatalf("expected Series 2 (year 2026) inherited from IngestOrder='year,rating', got %+v err=%v", tk, err)
	}
}

func TestVIPTargetedRefreshVsLightweightEpisodeUpdateAndSingleHealFetch(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	var getSeriesInfoCount atomic.Int32
	var notifyUpdatedCount atomic.Int32
	var lastNotifiedPath atomic.Value
	var tvRealtime atomic.Bool
	tvRealtime.Store(true)
	var seriesScanCalls atomic.Int32
	var seriesFullRefreshCalls atomic.Int32
	var epPlaceholderRefreshCalls atomic.Int32
	var indexedEps atomic.Int32
	indexedEps.Store(1)

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("action") == "get_series_info" {
			getSeriesInfoCount.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"info": map[string]any{"name": "Bad Monkey (2024)", "tmdb": "130853", "last_modified": "1700000100"},
				"episodes": map[string]any{
					"1": []map[string]any{
						{"id": 934962, "season": 1, "episode_num": 1, "title": "Ep 1", "container_extension": "mkv"},
						{"id": 934963, "season": 1, "episode_num": 2, "title": "Ep 2", "container_extension": "mkv"},
					},
				},
			})
		}
	}))
	defer mockXC.Close()

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations":      []string{"/media/strm/TV Shows"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": tvRealtime.Load()},
				},
			})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.130853":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "1213552", "Name": "Bad Monkey", "Path": "/media/strm/TV Shows/Bad Monkey (2024) [tmdbid=130853]"},
				},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("IncludeItemTypes") == "Series":
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 1})
		case r.URL.Path == "/Items" && r.URL.Query().Get("IncludeItemTypes") == "Movie":
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0})
		case r.URL.Path == "/Library/Media/Updated":
			var body struct {
				Updates []struct {
					Path string `json:"Path"`
				} `json:"Updates"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if len(body.Updates) > 0 {
				lastNotifiedPath.Store(body.Updates[0].Path)
			}
			notifyUpdatedCount.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Sessions":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Id": "sess-1",
					"NowPlayingItem": map[string]any{
						"Id":                "1999550",
						"SeriesId":          "1213552",
						"SeriesName":        "Bad Monkey",
						"Path":              "/media/strm/TV Shows/Bad Monkey (2024) [tmdbid=130853]/Season 01/Bad Monkey (2024) - S01E01.strm",
						"ParentIndexNumber": 1,
						"IndexNumber":       1,
					},
				},
			})
		case r.URL.Path == "/Items/1213552/Refresh":
			if r.URL.Query().Get("MetadataRefreshMode") == "Default" && r.URL.Query().Get("ReplaceAllMetadata") == "false" {
				seriesScanCalls.Add(1)
				indexedEps.Store(2)
			} else {
				seriesFullRefreshCalls.Add(1)
			}
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/1999550/Refresh":
			if r.URL.Query().Get("Recursive") == "false" && r.URL.Query().Get("ReplaceAllMetadata") == "true" {
				epPlaceholderRefreshCalls.Add(1)
			}
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Shows/1213552/Episodes":
			if indexedEps.Load() == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 1,
					"Items": []map[string]any{
						{"Id": "1999550", "IndexNumber": 1, "ParentIndexNumber": 1, "Name": "▶ Play Episode 1 to Load Full Series"},
					},
				})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 2,
					"Items": []map[string]any{
						{"Id": "1999550", "IndexNumber": 1, "ParentIndexNumber": 1, "Name": "Pilot"},
						{"Id": "1999551", "IndexNumber": 2, "ParentIndexNumber": 1, "Name": "Episode 2"},
					},
				})
			}
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[]`))
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		XCURL:                  mockXC.URL,
		XCUser:                 "u",
		XCPassword:             "p",
		OutputDir:              tempDir,
		URL:                    "http://fencerr:8080",
		EmbyURL:                mockEmby.URL,
		EmbyAPIKey:             "key",
		ActivationRefreshDelay: 2 * time.Second,
	}
	now := time.Now()
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID:         62570,
		TMDBID:           "130853",
		Title:            "Bad Monkey (2024)",
		Year:             2024,
		FolderName:       "Bad Monkey (2024) [tmdbid=130853]",
		LastEpisodeCount: 2,
	}, now)

	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, "u", "p", true), database)
	ctx := context.Background()
	s.EmbyClient().SetTestTimings(15*time.Millisecond, 20*time.Millisecond, 200*time.Millisecond)
	if err := s.EmbyClient().DiscoverLibraries(ctx); err != nil {
		t.Fatalf("DiscoverLibraries failed: %v", err)
	}

	// 1. Per-series VIP lock tracking
	if s.IsSeriesVIPActivationInProgress(62570) {
		t.Fatalf("expected VIP not active before BeginVIPActivation")
	}
	unlock := s.BeginVIPActivation(ctx, 62570)
	if !s.IsSeriesVIPActivationInProgress(62570) {
		t.Fatalf("expected IsSeriesVIPActivationInProgress(62570)=true while locked")
	}
	unlock()
	if s.IsSeriesVIPActivationInProgress(62570) {
		t.Fatalf("expected IsSeriesVIPActivationInProgress(62570)=false after unlock")
	}

	// 2. Targeted VIP refresh sends NotifyMediaUpdated + ScanItemByID + single-item S01E01 refresh, and returns quickly via WaitForPlaybackSessionTarget
	start := time.Now()
	s.TriggerTargetedEmbySeriesRefresh(ctx, 62570)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("expected WaitForPlaybackSessionTarget to return immediately when session active, took %v", elapsed)
	}
	if notifyUpdatedCount.Load() != 1 {
		t.Errorf("expected 1 NotifyMediaUpdated call for RTM-compatible VIP discovery, got %d", notifyUpdatedCount.Load())
	}
	if seriesScanCalls.Load() != 1 || seriesFullRefreshCalls.Load() != 0 || epPlaceholderRefreshCalls.Load() != 1 {
		t.Errorf("expected scan=1 fullSeries=0 epRefresh=1, got scan=%d fullSeries=%d epRefresh=%d",
			seriesScanCalls.Load(), seriesFullRefreshCalls.Load(), epPlaceholderRefreshCalls.Load())
	}

	// 3a. Lightweight episode update with RTM ON -> sends NotifySeriesSubpathsUpdated scoped to the new episode file (no FullRefresh, no ActivationRefreshDelay)
	relPath := filepath.Join("Season 02", "Bad Monkey (2024) - S02E01.strm")
	startUpd := time.Now()
	if !s.TriggerEmbyEpisodeUpdateRefresh(ctx, 62570, []string{relPath}) {
		t.Fatalf("expected TriggerEmbyEpisodeUpdateRefresh (RTM on) to return true")
	}
	if elapsed := time.Since(startUpd); elapsed > 500*time.Millisecond {
		t.Fatalf("expected TriggerEmbyEpisodeUpdateRefresh to skip ActivationRefreshDelay, took %v", elapsed)
	}
	if notifyUpdatedCount.Load() != 2 {
		t.Errorf("expected 2nd NotifyMediaUpdated for episode subpath, got %d", notifyUpdatedCount.Load())
	}
	if gotPath, _ := lastNotifiedPath.Load().(string); !strings.HasSuffix(gotPath, relPath) {
		t.Errorf("expected subpath notification ending with %q, got %q", relPath, gotPath)
	}
	if seriesFullRefreshCalls.Load() != 0 || epPlaceholderRefreshCalls.Load() != 1 {
		t.Errorf("expected fullSeries=0 epRefresh=1 after episode update, got fullSeries=%d epRefresh=%d",
			seriesFullRefreshCalls.Load(), epPlaceholderRefreshCalls.Load())
	}

	// 3b. Lightweight episode update with RTM OFF -> uses ScanItemByID (Default) instead of NotifyMediaUpdated
	tvRealtime.Store(false)
	_ = s.EmbyClient().DiscoverLibraries(ctx)
	if !s.TriggerEmbyEpisodeUpdateRefresh(ctx, 62570, []string{relPath}) {
		t.Fatalf("expected TriggerEmbyEpisodeUpdateRefresh (RTM off) to return true")
	}
	if seriesScanCalls.Load() != 2 || notifyUpdatedCount.Load() != 2 {
		t.Errorf("expected ScanItemByID when RTM off (scan=2, notify=2), got scan=%d notify=%d",
			seriesScanCalls.Load(), notifyUpdatedCount.Load())
	}

	// 4. refreshUpstreamOnPlaybackHeal calls get_series_info only once and detects changed upstream stream
	_, _ = database.SaveStreamVariant(&db.StreamVariant{
		ItemID:             62570,
		ItemType:           "series",
		SeasonNum:          1,
		EpisodeNum:         1,
		VariantKey:         "base",
		TargetURL:          mockXC.URL + "/series/u/p/900001.mkv",
		Quality:            "1080p",
		StreamID:           "900001",
		ContainerExtension: "mkv",
	})
	getSeriesInfoCount.Store(0)
	changed, err := s.refreshUpstreamOnPlaybackHeal(ctx, emby.PlaybackEvent{
		ItemType:   "series",
		ItemID:     62570,
		TMDBID:     "130853",
		Title:      "Bad Monkey (2024)",
		FolderName: "Bad Monkey (2024) [tmdbid=130853]",
		Season:     1,
		Episode:    1,
	})
	if err != nil {
		t.Fatalf("refreshUpstreamOnPlaybackHeal failed: %v", err)
	}
	if !changed {
		t.Errorf("expected changed=true on initial stream variant save")
	}
	if getSeriesInfoCount.Load() != 1 {
		t.Errorf("expected exactly 1 get_series_info call in refreshUpstreamOnPlaybackHeal, got %d", getSeriesInfoCount.Load())
	}
}

func TestSingleLibraryAlternatingBatchesAndAdaptiveFlush(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	var globalRefreshCalls atomic.Int32
	var tvRefreshCalls atomic.Int32
	var movieRefreshCalls atomic.Int32
	var moviesDiskCount func() int
	var tvDiskCount func() int

	moviesDiskCount = func() int {
		entries, err := os.ReadDir(filepath.Join(tempDir, "Movies"))
		if err != nil {
			return 0
		}
		return len(entries)
	}
	tvDiskCount = func() int {
		entries, err := os.ReadDir(filepath.Join(tempDir, "TV Shows"))
		if err != nil {
			return 0
		}
		return len(entries)
	}

	// Track library sync sequence and verify Movies & TV disk counts never both mutate inside the same batch!
	var eventsMu sync.Mutex
	var events []string
	var activeBatchMoviesStart, activeBatchTVStart int
	var lastMoviesRecorded, lastTVRecorded int

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			// Movies has RTM=true (auto-indexes immediately in mock); TV has RTM=false (targeted TV refresh)
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
					"Locations":      []string{"/media/strm/Movies"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations":      []string{"/media/strm/TV Shows"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": false},
				},
			})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Items" && r.URL.Query().Get("Limit") == "0":
			mCur := moviesDiskCount()
			tCur := tvDiskCount()
			eventsMu.Lock()
			if r.URL.Query().Get("ParentId") == "45715" {
				if mCur == lastMoviesRecorded {
					// Pre-batch snapshot for a Movies batch: TV must not have mutated since its start
					activeBatchTVStart = tCur
				} else {
					// Post-batch verification for a Movies batch: TV count must remain frozen
					if tCur != activeBatchTVStart {
						t.Errorf("TV Shows mutated (%d -> %d) during a Movies batch!", activeBatchTVStart, tCur)
					}
					lastMoviesRecorded = mCur
					events = append(events, fmt.Sprintf("movie:%d", mCur))
				}
				eventsMu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": mCur})
				return
			}
			if tCur == lastTVRecorded {
				activeBatchMoviesStart = mCur
			}
			eventsMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": tCur})
		case r.URL.Path == "/Items/70525/Refresh":
			eventsMu.Lock()
			mCur := moviesDiskCount()
			tCur := tvDiskCount()
			if mCur != activeBatchMoviesStart {
				t.Errorf("Movies mutated (%d -> %d) during a TV Shows batch!", activeBatchMoviesStart, mCur)
			}
			lastTVRecorded = tCur
			events = append(events, fmt.Sprintf("tv:%d", tCur))
			eventsMu.Unlock()
			tvRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/45715/Refresh":
			movieRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Library/Refresh":
			globalRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") != "":
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []map[string]any{{"Id": "idx-1"}}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("action") {
		case "get_vod_categories":
			_, _ = w.Write([]byte(`[{"category_id": "10", "category_name": "Movies"}]`))
		case "get_series_categories":
			_, _ = w.Write([]byte(`[{"category_id": "20", "category_name": "Shows"}]`))
		case "get_vod_streams":
			_, _ = w.Write([]byte(`[
				{"stream_id": 101, "name": "Movie A", "year": 2025, "tmdb_id": "1001", "category_id": "10", "added": 5000, "container_extension": "mkv"},
				{"stream_id": 102, "name": "Movie B", "year": 2025, "tmdb_id": "1002", "category_id": "10", "added": 4000, "container_extension": "mkv"},
				{"stream_id": 103, "name": "Movie C", "year": 2025, "tmdb_id": "1003", "category_id": "10", "added": 3000, "container_extension": "mkv"},
				{"stream_id": 104, "name": "Movie D", "year": 2025, "tmdb_id": "1004", "category_id": "10", "added": 2000, "container_extension": "mkv"},
				{"stream_id": 105, "name": "Movie E", "year": 2025, "tmdb_id": "1005", "category_id": "10", "added": 1000, "container_extension": "mkv"}
			]`))
		case "get_series":
			_, _ = w.Write([]byte(`[
				{"series_id": 201, "name": "Show A", "year": 2025, "tmdb_id": "2001", "category_id": "20", "last_modified": 5000},
				{"series_id": 202, "name": "Show B", "year": 2025, "tmdb_id": "2002", "category_id": "20", "last_modified": 4000},
				{"series_id": 203, "name": "Show C", "year": 2025, "tmdb_id": "2003", "category_id": "20", "last_modified": 3000},
				{"series_id": 204, "name": "Show D", "year": 2025, "tmdb_id": "2004", "category_id": "20", "last_modified": 2000},
				{"series_id": 205, "name": "Show E", "year": 2025, "tmdb_id": "2005", "category_id": "20", "last_modified": 1000}
			]`))
		}
	}))
	defer mockXC.Close()

	cfg := &models.Config{
		XCURL:                  mockXC.URL,
		XCUser:                 "u",
		XCPassword:             "p",
		OutputDir:              tempDir,
		URL:                    "http://fencerr:8080",
		AdultContent:           "disabled",
		EmbyURL:                mockEmby.URL,
		EmbyAPIKey:             "key",
		EmbyBatchSize:          2,
		EmbyEpisodeBatchSize:   150,
		EmbyBatchCooldown:      25 * time.Millisecond,
		MassDeleteGuardrailPct: 25.0,
	}

	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, "u", "p", true), database)
	s.EmbyClient().SetTestTimings(10*time.Millisecond, 25*time.Millisecond, 200*time.Millisecond)
	s.EmbyClient().SetTestMonitorDelay(0)

	start := time.Now()
	if err := s.RunOnce(context.Background(), false, 0); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}
	elapsed := time.Since(start)

	if globalRefreshCalls.Load() != 0 {
		t.Errorf("expected 0 global /Library/Refresh calls in adaptive mode, got %d", globalRefreshCalls.Load())
	}
	// Movies has RTM=true and item counts update cleanly, so 0 /Items/45715/Refresh calls are needed
	if movieRefreshCalls.Load() != 0 {
		t.Errorf("expected 0 movie library refresh calls when RTM active and counts update, got %d", movieRefreshCalls.Load())
	}
	// 5 series at batch size 2 -> 3 single-library TV flushes (2, 4, 5)
	if tvRefreshCalls.Load() != 3 {
		t.Errorf("expected 3 TV library refresh calls (5 shows / batch size 2), got %d (events=%v)", tvRefreshCalls.Load(), events)
	}
	eventsMu.Lock()
	wantEvents := "[tv:2 movie:2 tv:4 movie:4 tv:5 movie:5]"
	if fmt.Sprint(events) != wantEvents {
		t.Errorf("expected strict alternating single-library counts %s, got %v", wantEvents, events)
	}
	eventsMu.Unlock()

	if moviesDiskCount() != 5 || tvDiskCount() != 5 {
		t.Errorf("expected all 5 movies & 5 shows on disk, got movies=%d tv=%d", moviesDiskCount(), tvDiskCount())
	}
	// 5 batches in loop (5*25ms) -> elapsed should reflect cooldown pacing cleanly
	if elapsed < 100*time.Millisecond {
		t.Errorf("expected cooldown windows between batches to take >=100ms, took %v", elapsed)
	}
}

func TestDripAutoActivationRefreshesS01E01PlaceholderAndRTMCompletes(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	var tvLibRefreshCalls, globalRefreshCalls atomic.Int32
	var series10RefreshCalls, series20RefreshCalls atomic.Int32
	var ep10RefreshCalls, ep20RefreshCalls atomic.Int32
	var tvEpsIndexed atomic.Bool

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("action") == "get_series_info" {
			switch r.URL.Query().Get("series_id") {
			case "10":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"info": map[string]any{"name": "Only Murders in the Building (2021)", "tmdb": "107113", "last_modified": "1700000100"},
					"episodes": map[string]any{
						"1": []map[string]any{
							{"id": 1001, "season": 1, "episode_num": 1, "title": "Ep 1", "container_extension": "mkv"},
							{"id": 1002, "season": 1, "episode_num": 2, "title": "Ep 2", "container_extension": "mkv"},
							{"id": 1003, "season": 1, "episode_num": 3, "title": "Ep 3", "container_extension": "mkv"},
						},
					},
				})
			case "20":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"info": map[string]any{"name": "One Episode Wonder (2025)", "tmdb": "202020", "last_modified": "1700000050"},
					"episodes": map[string]any{
						"1": []map[string]any{
							{"id": 2001, "season": 1, "episode_num": 1, "title": "Only Episode", "container_extension": "mkv"},
						},
					},
				})
			}
		}
	}))
	defer mockXC.Close()

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations":      []string{filepath.Join(tempDir, "TV Shows")},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
			})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Items" && r.URL.Query().Get("Limit") == "0":
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 2})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.107113":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "emby-10", "Path": filepath.Join(tempDir, "TV Shows", "Only Murders in the Building (2021) [tmdbid=107113]")},
				},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.202020":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "emby-20", "Path": filepath.Join(tempDir, "TV Shows", "One Episode Wonder (2025) [tmdbid=202020]")},
				},
			})
		case r.URL.Path == "/Shows/emby-10/Episodes":
			eps := []map[string]any{
				{"Id": "ep-10-1", "ParentIndexNumber": 1, "IndexNumber": 1, "Name": "▶ Play Episode 1 to Load Full Series"},
			}
			if tvEpsIndexed.Load() {
				eps = append(eps,
					map[string]any{"Id": "ep-10-2", "ParentIndexNumber": 1, "IndexNumber": 2, "Name": "Who Is Tim Kono?"},
					map[string]any{"Id": "ep-10-3", "ParentIndexNumber": 1, "IndexNumber": 3, "Name": "How Well Do You Know Your Neighbors?"},
				)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": eps})
		case r.URL.Path == "/Shows/emby-20/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "ep-20-1", "ParentIndexNumber": 1, "IndexNumber": 1, "Name": "▶ Play Episode 1 to Load Full Series"},
				},
			})
		case r.URL.Path == "/Items/emby-10/Refresh":
			series10RefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/emby-20/Refresh":
			series20RefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/ep-10-1/Refresh":
			if r.URL.Query().Get("Recursive") == "false" && r.URL.Query().Get("ReplaceAllMetadata") == "true" {
				ep10RefreshCalls.Add(1)
			}
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/ep-20-1/Refresh":
			if r.URL.Query().Get("Recursive") == "false" && r.URL.Query().Get("ReplaceAllMetadata") == "true" {
				ep20RefreshCalls.Add(1)
			}
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/70525/Refresh":
			tvLibRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Library/Refresh":
			globalRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		XCURL:                  mockXC.URL,
		XCUser:                 "u",
		XCPassword:             "p",
		OutputDir:              tempDir,
		URL:                    "http://fencerr:8080",
		EmbyURL:                mockEmby.URL,
		EmbyAPIKey:             "key",
		EmbyBatchSize:          25,
		EmbyEpisodeBatchSize:   150,
		EmbyBatchCooldown:      0,
		AutoActivateDailyLimit: 10,
		AutoActivateBatchSize:  5,
		AutoActivateOrder:      "recent",
	}
	now := time.Now()
	st1 := &db.SeriesState{SeriesID: 10, TMDBID: "107113", Title: "Only Murders in the Building (2021)", Year: 2021, LastModified: 1700000100}
	st2 := &db.SeriesState{SeriesID: 20, TMDBID: "202020", Title: "One Episode Wonder (2025)", Year: 2025, LastModified: 1700000050}
	_, _, _, _, _ = database.UpsertSeriesFromSync(*st1, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(*st2, now)
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, "u", "p", true), database)
	s.EmbyClient().SetTestTimings(10*time.Millisecond, 100*time.Millisecond, 500*time.Millisecond)
	s.EmbyClient().SetTestMonitorDelay(30 * time.Millisecond)

	ctx := context.Background()
	if err := s.EmbyClient().DiscoverLibraries(ctx); err != nil {
		t.Fatalf("DiscoverLibraries failed: %v", err)
	}
	if _, err := s.WriteSeriesShell(st1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteSeriesShell(st2); err != nil {
		t.Fatal(err)
	}

	// (a) Multi-episode drip activation under RTM ON
	if err := database.EnqueueTask("series", 10, "activate", models.PriorityAutoActivate); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(35 * time.Millisecond)
		tvEpsIndexed.Store(true)
	}()

	workerCtx, cancel := context.WithCancel(ctx)
	s.workerWg.Add(1)
	go s.embyWorkerLoop(workerCtx)

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if ep10RefreshCalls.Load() >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	s.workerWg.Wait()

	if ep10RefreshCalls.Load() != 1 || series10RefreshCalls.Load() != 0 {
		t.Fatalf("expected non-recursive FullRefresh on S01E01 ep-10-1 (ep=%d series=%d)",
			ep10RefreshCalls.Load(), series10RefreshCalls.Load())
	}
	if tvLibRefreshCalls.Load() != 0 || globalRefreshCalls.Load() != 0 {
		t.Fatalf("expected RTM episode batch completion without full TV/global refresh (tv=%d global=%d)",
			tvLibRefreshCalls.Load(), globalRefreshCalls.Load())
	}
	nfo1Path := filepath.Join(tempDir, "TV Shows", "Only Murders in the Building (2021) [tmdbid=107113]", "Season 01", "Only Murders in the Building - S01E01.nfo")
	if _, err := os.Stat(nfo1Path); !os.IsNotExist(err) {
		t.Errorf("expected S01E01 activation NFO deleted for Series 10")
	}

	// (b) Single-episode drip activation (newEps == 0, maintenance flush branch) STILL deletes NFO & refreshes S01E01
	if err := database.EnqueueTask("series", 20, "activate", models.PriorityAutoActivate); err != nil {
		t.Fatal(err)
	}
	workerCtx2, cancel2 := context.WithCancel(ctx)
	s.workerWg.Add(1)
	go s.embyWorkerLoop(workerCtx2)

	deadline2 := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline2) {
		if ep20RefreshCalls.Load() >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel2()
	s.workerWg.Wait()

	if ep20RefreshCalls.Load() != 1 || series20RefreshCalls.Load() != 0 {
		t.Fatalf("expected 1-episode auto-activation to refresh ep-20-1 via maintenance flush (ep=%d series=%d)",
			ep20RefreshCalls.Load(), series20RefreshCalls.Load())
	}
	nfo2Path := filepath.Join(tempDir, "TV Shows", "One Episode Wonder (2025) [tmdbid=202020]", "Season 01", "One Episode Wonder - S01E01.nfo")
	if _, err := os.Stat(nfo2Path); !os.IsNotExist(err) {
		t.Errorf("expected S01E01 activation NFO deleted for 1-episode Series 20")
	}
}

func TestReconcileDiskStateHealsStaleActivatedPlaceholders(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	var staleEpRefreshCalls, healthyEpRefreshCalls atomic.Int32
	tvRoot := filepath.Join(tempDir, "TV Shows")

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations":      []string{tvRoot},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("Limit") == "0":
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 2})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.111":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{"Id": "emby-s1", "Path": filepath.Join(tvRoot, "Stale Show (2022) [tmdbid=111]")}},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.222":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{"Id": "emby-s2", "Path": filepath.Join(tvRoot, "Healthy Show (2023) [tmdbid=222]")}},
			})
		case r.URL.Path == "/Shows/emby-s1/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "ep-s1-1", "ParentIndexNumber": 1, "IndexNumber": 1, "Name": "▶ Play Episode 1 to Load Full Series"},
					{"Id": "ep-s1-2", "ParentIndexNumber": 1, "IndexNumber": 2, "Name": "Episode 2"},
				},
			})
		case r.URL.Path == "/Shows/emby-s2/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "ep-s2-1", "ParentIndexNumber": 1, "IndexNumber": 1, "Name": "Activated", "Overview": "Normal real overview"},
					{"Id": "ep-s2-2", "ParentIndexNumber": 1, "IndexNumber": 2, "Name": "Episode 2"},
				},
			})
		case r.URL.Path == "/Items/ep-s1-1/Refresh":
			if r.URL.Query().Get("Recursive") == "false" && r.URL.Query().Get("ReplaceAllMetadata") == "true" {
				staleEpRefreshCalls.Add(1)
			}
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/ep-s2-1/Refresh":
			healthyEpRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	now := time.Now()
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 1, TMDBID: "111", Title: "Stale Show (2022)", Year: 2022,
		FolderName: "Stale Show (2022) [tmdbid=111]", IsActivated: true,
	}, now)
	_ = database.SetSeriesActivated(1, "111", "Stale Show (2022)")
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 2, TMDBID: "222", Title: "Healthy Show (2023)", Year: 2023,
		FolderName: "Healthy Show (2023) [tmdbid=222]", IsActivated: true,
	}, now)
	_ = database.SetSeriesActivated(2, "222", "Healthy Show (2023)")

	s1Dir := filepath.Join(tvRoot, "Stale Show (2022) [tmdbid=111]", "Season 01")
	_ = os.MkdirAll(s1Dir, 0777)
	_ = os.WriteFile(filepath.Join(s1Dir, "Stale Show - S01E01.strm"), []byte("http://fencerr:8080/play/series/tmdb:111/1/1"), 0666)
	_ = os.WriteFile(filepath.Join(s1Dir, "Stale Show - S01E02.strm"), []byte("http://fencerr:8080/play/series/tmdb:111/1/2"), 0666)
	strayNFO := filepath.Join(s1Dir, "Stale Show - S01E01.nfo")
	_ = os.WriteFile(strayNFO, []byte("<episodedetails><title>▶ Play Episode 1 to Load Full Series</title></episodedetails>"), 0666)
	tvshowNFO := filepath.Join(tvRoot, "Stale Show (2022) [tmdbid=111]", "tvshow.nfo")
	_ = os.WriteFile(tvshowNFO, []byte("<tvshow/>"), 0666)

	s2Dir := filepath.Join(tvRoot, "Healthy Show (2023) [tmdbid=222]", "Season 01")
	_ = os.MkdirAll(s2Dir, 0777)
	_ = os.WriteFile(filepath.Join(s2Dir, "Healthy Show - S01E01.strm"), []byte("http://fencerr:8080/play/series/tmdb:222/1/1"), 0666)
	_ = os.WriteFile(filepath.Join(s2Dir, "Healthy Show - S01E02.strm"), []byte("http://fencerr:8080/play/series/tmdb:222/1/2"), 0666)

	cfg := &models.Config{
		OutputDir:  tempDir,
		URL:        "http://fencerr:8080",
		EmbyURL:    mockEmby.URL,
		EmbyAPIKey: "key",
	}
	s := NewSyncer(cfg, nil, database)
	s.SetTestReconcileRefreshPace(0)
	ctx := context.Background()
	if err := s.EmbyClient().DiscoverLibraries(ctx); err != nil {
		t.Fatalf("DiscoverLibraries failed: %v", err)
	}

	if err := s.ReconcileDiskState(ctx); err != nil {
		t.Fatalf("ReconcileDiskState failed: %v", err)
	}

	if _, err := os.Stat(strayNFO); !os.IsNotExist(err) {
		t.Errorf("expected stray S01E01.nfo removed from disk")
	}
	if _, err := os.Stat(tvshowNFO); !os.IsNotExist(err) {
		t.Errorf("expected stray tvshow.nfo removed from disk")
	}
	if staleEpRefreshCalls.Load() != 1 {
		t.Fatalf("expected 1 RefreshItemByID call for stale S01E01 ep-s1-1, got %d", staleEpRefreshCalls.Load())
	}
	if healthyEpRefreshCalls.Load() != 0 {
		t.Fatalf("expected 0 RefreshItemByID calls for healthy 'Activated' episode, got %d", healthyEpRefreshCalls.Load())
	}
}

func TestMigratedMovieFolderDoesNotTriggerZeroSecondBatchExit(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	moviesRoot := filepath.Join(tempDir, "Movies")
	legacyDir := filepath.Join(moviesRoot, "Paradise Records (2025)")
	if err := os.MkdirAll(legacyDir, 0777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyDir, "Paradise Records (2025).strm"), []byte("http://fencerr:8080/play/movie/tmdb:1323010"), 0666); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{
		MovieID:    1323010,
		TMDBID:     "1323010",
		Title:      "Paradise Records (2025)",
		Year:       2025,
		FolderName: "Paradise Records (2025)",
	}, now)
	_ = database.EnqueueTask("movie", 1323010, "write_movie", models.PriorityBatch)

	var rtmScanActive atomic.Bool
	var movieFallbackCalls atomic.Int32
	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			var mProg any = nil
			if rtmScanActive.Load() {
				mProg = 50.0
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
					"Locations":       []string{moviesRoot},
					"LibraryOptions":  map[string]any{"EnableRealtimeMonitor": true},
					"RefreshProgress": mProg,
				},
			})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Items" && r.URL.Query().Get("Limit") == "0":
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 82203})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.1323010":
			// Emby still indexes legacy folder path without [tmdbid=...]
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "emby-legacy", "Path": filepath.Join(moviesRoot, "Paradise Records (2025)")},
				},
			})
		case r.URL.Path == "/Items/45715/Refresh":
			movieFallbackCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		OutputDir:            tempDir,
		URL:                  "http://fencerr:8080",
		EmbyURL:              mockEmby.URL,
		EmbyAPIKey:           "key",
		EmbyBatchSize:        50,
		EmbyEpisodeBatchSize: 150,
		EmbyBatchCooldown:    0,
	}
	s := NewSyncer(cfg, nil, database)
	s.EmbyClient().SetTestTimings(10*time.Millisecond, 100*time.Millisecond, 500*time.Millisecond)
	s.EmbyClient().SetTestMonitorDelay(70 * time.Millisecond)

	ctx := context.Background()
	if err := s.EmbyClient().DiscoverLibraries(ctx); err != nil {
		t.Fatalf("DiscoverLibraries failed: %v", err)
	}

	task, err := database.PopNextTask("movie")
	if err != nil || task == nil {
		t.Fatalf("expected queued write_movie task, got %+v err=%v", task, err)
	}
	pErr, sum := s.processQueueTask(ctx, task)
	if pErr != nil {
		t.Fatalf("processQueueTask failed: %v", pErr)
	}
	if sum.Pass1Files != 1 {
		t.Fatalf("expected Pass1Files=1 for migrated movie folder, got %d", sum.Pass1Files)
	}
	if sum.Sample != nil {
		t.Fatalf("expected Sample=nil for migrated movie folder, got %+v", sum.Sample)
	}

	batch := newIngestBatch()
	batch.maybeSnapshotBeforeCount(ctx, s.EmbyClient(), task)
	batch.addSuccess(task, sum)

	go func() {
		time.Sleep(35 * time.Millisecond)
		rtmScanActive.Store(true)
		time.Sleep(55 * time.Millisecond)
		rtmScanActive.Store(false)
	}()

	start := time.Now()
	pref := "movie"
	lastMaint := time.Now()
	batch.flush(ctx, s, &pref, &lastMaint, false)
	elapsed := time.Since(start)

	if elapsed < 80*time.Millisecond {
		t.Fatalf("expected migrated batch flush to wait for real Emby RTM scan (>=80ms), returned early in %v", elapsed)
	}
	if movieFallbackCalls.Load() != 0 {
		t.Fatalf("expected 0 fallback movie refreshes, got %d", movieFallbackCalls.Load())
	}
}
