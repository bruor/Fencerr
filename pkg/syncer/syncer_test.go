package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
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
	"dp2strm/pkg/proxy"
	"dp2strm/pkg/sanitizer"
	"dp2strm/pkg/source/xc"
	"dp2strm/pkg/strm"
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

func TestInitializeShardingAutoPersistAndFallback(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	var failAdd atomic.Bool
	var vMu sync.Mutex
	mLocs := []string{filepath.Join(tempDir, "Movies")}
	tLocs := []string{filepath.Join(tempDir, "TV Shows")}
	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			vMu.Lock()
			ml := append([]string(nil), mLocs...)
			tl := append([]string(nil), tLocs...)
			vMu.Unlock()
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
					"Locations": ml, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations": tl, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
			})
		case r.URL.Path == "/Library/VirtualFolders/Paths" && r.Method == http.MethodPost:
			if failAdd.Load() {
				http.Error(w, "directory does not exist", http.StatusNotFound)
				return
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["Id"].(string)
			p, _ := body["Path"].(string)
			vMu.Lock()
			if id == "45715" {
				mLocs = append(mLocs, p)
			} else if id == "70525" {
				tLocs = append(tLocs, p)
			}
			vMu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	// 0. SHARD_COUNT=auto without Emby API configured stays disabled and does not persist active_shard_count
	cfgNoEmby := &models.Config{
		OutputDir:          tempDir,
		URL:                "http://fencerr:8080",
		ShardCount:         models.ShardCountAuto,
		ShardMigrateWindow: models.DefaultShardMigrateWindow,
	}
	s0 := NewSyncer(cfgNoEmby, nil, database)
	s0.SetTestInotifyReader(func() (int, bool) { return 512, true })
	ctx := context.Background()
	s0.InitializeSharding(ctx)
	if s0.EffectiveShardCount() != 0 || s0.IsShardingEnabledFor("movie") || s0.IsShardingEnabledFor("series") {
		t.Fatalf("expected SHARD_COUNT=auto disabled without Emby API, got count=%d", s0.EffectiveShardCount())
	}
	if _, ok, _ := database.GetSchemaMeta("active_shard_count"); ok {
		t.Fatalf("did not expect active_shard_count persisted when SHARD_COUNT=auto skipped for unconfigured Emby")
	}

	// 1. Auto with 128 inotify instances -> resolves & persists 16 shards, and Emby rejection safely falls back to legacy
	failAdd.Store(true)
	cfg1 := &models.Config{
		OutputDir:          tempDir,
		URL:                "http://fencerr:8080",
		EmbyURL:            mockEmby.URL,
		EmbyAPIKey:         "key",
		ShardCount:         models.ShardCountAuto,
		ShardMigrateWindow: models.DefaultShardMigrateWindow,
	}
	s1 := NewSyncer(cfg1, nil, database)
	s1.SetTestInotifyReader(func() (int, bool) { return 128, true })
	s1.EmbyClient().SetTestShardRetryDelays([]time.Duration{5 * time.Millisecond, 5 * time.Millisecond})
	_ = s1.EmbyClient().DiscoverLibraries(ctx)
	s1.InitializeSharding(ctx)

	if s1.EffectiveShardCount() != 16 {
		t.Fatalf("expected 16 shards for 128 instances, got %d", s1.EffectiveShardCount())
	}
	if s1.IsShardingEnabledFor("movie") || s1.IsShardingEnabledFor("series") {
		t.Fatalf("expected sharding disabled for both libraries when Emby AddLibraryPath fails")
	}

	// 2. Reboot with fixed Emby mount & host max_user_instances=512 on 'auto': keeps persisted 16 (logs upgrade hint) & registers locations
	failAdd.Store(false)
	s2 := NewSyncer(cfg1, nil, database)
	s2.SetTestInotifyReader(func() (int, bool) { return 512, true })
	s2.EmbyClient().SetTestShardRetryDelays([]time.Duration{5 * time.Millisecond, 5 * time.Millisecond})
	_ = s2.EmbyClient().DiscoverLibraries(ctx)
	s2.InitializeSharding(ctx)
	if s2.EffectiveShardCount() != 16 || !s2.IsShardingEnabledFor("movie") || !s2.IsShardingEnabledFor("series") {
		t.Fatalf("expected persisted 16 shards active across reboot under auto, got count=%d m=%v tv=%v",
			s2.EffectiveShardCount(), s2.IsShardingEnabledFor("movie"), s2.IsShardingEnabledFor("series"))
	}

	// 3. Explicit SHARD_COUNT=32 overrides persisted value and persists 32
	cfg32 := &models.Config{
		OutputDir:          tempDir,
		URL:                "http://fencerr:8080",
		ShardCount:         32,
		ShardMigrateWindow: models.DefaultShardMigrateWindow,
	}
	s3 := NewSyncer(cfg32, nil, database)
	s3.SetTestInotifyReader(func() (int, bool) { return 128, true })
	s3.InitializeSharding(ctx)
	if s3.EffectiveShardCount() != 32 || !s3.IsShardingEnabledFor("movie") || !s3.IsShardingEnabledFor("series") {
		t.Fatalf("expected explicit SHARD_COUNT=32 active without Emby, got count=%d", s3.EffectiveShardCount())
	}
	if _, err := os.Stat(filepath.Join(tempDir, "TV Shards", "31")); err != nil {
		t.Fatalf("expected TV Shards/31 created on disk: %v", err)
	}
}

func TestAnchorFirstSingleShardBatchingAndInPlaceLegacyActivation(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// Seed 1 existing legacy unactivated series in TV Shows/ (must stay in-place on activation!)
	legacyShowDir := filepath.Join(tempDir, "TV Shows", "Legacy Show (2020) [tmdbid=999]", "Season 01")
	_ = os.MkdirAll(legacyShowDir, 0777)
	_ = os.WriteFile(filepath.Join(legacyShowDir, "Legacy Show - S01E01.strm"), []byte("http://fencerr:8080/play/series/tmdb:999/1/1"), 0666)
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 999, TMDBID: "999", Title: "Legacy Show", Year: 2020, FolderName: "Legacy Show (2020) [tmdbid=999]",
	}, time.Now())

	// Mock XC returning 4 new movies + 4 new series + get_series_info for 999
	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		action := r.URL.Query().Get("action")
		w.Header().Set("Content-Type", "application/json")
		switch action {
		case "get_vod_categories", "get_series_categories":
			_, _ = w.Write([]byte(`[]`))
		case "get_vod_streams":
			_, _ = w.Write([]byte(`[
				{"stream_id": 1, "name": "Movie Alpha", "year": "2026", "tmdb_id": "10001", "added": "1700001000", "container_extension": "mkv"},
				{"stream_id": 2, "name": "Movie Beta",  "year": "2026", "tmdb_id": "10002", "added": "1700002000", "container_extension": "mkv"},
				{"stream_id": 3, "name": "Movie Gamma", "year": "2026", "tmdb_id": "10003", "added": "1700003000", "container_extension": "mkv"},
				{"stream_id": 4, "name": "Movie Delta", "year": "2026", "tmdb_id": "10004", "added": "1700004000", "container_extension": "mkv"}
			]`))
		case "get_series":
			_, _ = w.Write([]byte(`[
				{"series_id": 999, "name": "Legacy Show", "year": "2020", "tmdb_id": "999", "last_modified": "1700000000"},
				{"series_id": 11,  "name": "Show One",    "year": "2026", "tmdb_id": "20001", "last_modified": "1700001000"},
				{"series_id": 12,  "name": "Show Two",    "year": "2026", "tmdb_id": "20002", "last_modified": "1700002000"},
				{"series_id": 13,  "name": "Show Three",  "year": "2026", "tmdb_id": "20003", "last_modified": "1700003000"},
				{"series_id": 14,  "name": "Show Four",   "year": "2026", "tmdb_id": "20004", "last_modified": "1700004000"}
			]`))
		case "get_series_info":
			_, _ = w.Write([]byte(`{
				"info": {"name": "Legacy Show", "year": "2020", "tmdb_id": "999", "last_modified": "1700000000"},
				"episodes": {"1": [
					{"id": "5001", "episode_num": 1, "season": 1, "container_extension": "mkv"},
					{"id": "5002", "episode_num": 2, "season": 1, "container_extension": "mkv"}
				]}
			}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer mockXC.Close()

	var mu sync.Mutex
	var movieRefreshes, tvRefreshes int
	mLocs := []string{filepath.Join(tempDir, "Movies")}
	tLocs := []string{filepath.Join(tempDir, "TV Shows")}
	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			mu.Lock()
			ml := append([]string(nil), mLocs...)
			tl := append([]string(nil), tLocs...)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
					"Locations": ml, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": false},
				},
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations": tl, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": false},
				},
			})
		case r.URL.Path == "/Library/VirtualFolders/Paths" && r.Method == http.MethodPost:
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["Id"].(string)
			p, _ := body["Path"].(string)
			mu.Lock()
			if id == "45715" {
				mLocs = append(mLocs, p)
			} else if id == "70525" {
				tLocs = append(tLocs, p)
			}
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Items/45715/Refresh":
			mu.Lock()
			movieRefreshes++
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/70525/Refresh":
			mu.Lock()
			tvRefreshes++
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		OutputDir:          tempDir,
		URL:                "http://fencerr:8080",
		XCURL:              mockXC.URL,
		XCUser:             "u",
		XCPassword:         "p",
		EmbyURL:            mockEmby.URL,
		EmbyAPIKey:         "key",
		EmbyBatchSize:      50,
		EmbyBatchCooldown:  0,
		IngestOrder:        models.DefaultIngestOrder,
		ShardCount:         4,
		ShardMigrateWindow: models.DefaultShardMigrateWindow,
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, "u", "p", true), database)
	s.EmbyClient().SetTestTimings(5*time.Millisecond, 20*time.Millisecond, 200*time.Millisecond)
	s.EmbyClient().SetTestMonitorDelay(0)

	ctx := context.Background()
	if err := s.RunOnce(ctx, false, 0); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}

	// Verify brand-new shows were written to TV Shards/<shard>/ and NOT to legacy TV Shows/
	distinctSeriesShards := make(map[string]bool)
	for _, id := range []int{11, 12, 13, 14} {
		st, _ := database.GetSeriesState(id)
		if st == nil || st.Shard == "" {
			t.Fatalf("expected series %d assigned a shard, got %+v", id, st)
		}
		distinctSeriesShards[st.Shard] = true
		shardFolder := models.ItemFolderDir(tempDir, "series", st.Shard, st.FolderName)
		if _, err := os.Stat(shardFolder); err != nil {
			t.Fatalf("expected series %d written inside shard %q: %v", id, shardFolder, err)
		}
		legacyDup := filepath.Join(tempDir, "TV Shows", st.FolderName)
		if _, err := os.Stat(legacyDup); err == nil {
			t.Fatalf("did not expect brand-new series %d inside legacy TV Shows/", id)
		}
	}
	distinctMovieShards := make(map[string]bool)
	for _, id := range []int{1, 2, 3, 4} {
		mst, _ := database.GetMovieState(id)
		if mst == nil || mst.Shard == "" {
			t.Fatalf("expected movie %d assigned a shard, got %+v", id, mst)
		}
		distinctMovieShards[mst.Shard] = true
	}
	mu.Lock()
	gotMRefreshes, gotTVRefreshes := movieRefreshes, tvRefreshes
	mu.Unlock()
	if gotMRefreshes != len(distinctMovieShards) || gotTVRefreshes != len(distinctSeriesShards) {
		t.Fatalf("expected 1 Emby refresh per distinct shard (movies %d vs shards %d, series %d vs shards %d)",
			gotMRefreshes, len(distinctMovieShards), gotTVRefreshes, len(distinctSeriesShards))
	}

	// Verify existing legacy unactivated show stays in-place in TV Shows/ upon episode activation
	if _, err := s.PopulateActivatedSeries(ctx, 999, false); err != nil {
		t.Fatalf("PopulateActivatedSeries failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(legacyShowDir, "Legacy Show - S01E02.strm")); err != nil {
		t.Fatalf("expected legacy show S01E02 written in-place in TV Shows/: %v", err)
	}
}

func TestOvernightPlaybackGatedCopyFirstReshardAndPostWindowCleanup(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// Seed 1 legacy movie and 1 legacy activated series (with stray S01E01.nfo that must NOT be copied!)
	mLegacyDir := filepath.Join(tempDir, "Movies", "Old Film (2015) [tmdbid=101]")
	_ = os.MkdirAll(mLegacyDir, 0777)
	_ = os.WriteFile(filepath.Join(mLegacyDir, "Old Film (2015).strm"), []byte("http://fencerr:8080/play/movie/tmdb:101"), 0666)

	sLegacyDir := filepath.Join(tempDir, "TV Shows", "Old Show (2018) [tmdbid=202]", "Season 01")
	_ = os.MkdirAll(sLegacyDir, 0777)
	_ = os.WriteFile(filepath.Join(sLegacyDir, "Old Show - S01E01.strm"), []byte("http://fencerr:8080/play/series/tmdb:202/1/1"), 0666)
	_ = os.WriteFile(filepath.Join(sLegacyDir, "Old Show - S01E01.nfo"), []byte("<episodedetails/>"), 0666)

	now := time.Now()
	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{
		MovieID: 101, TMDBID: "101", Title: "Old Film", Year: 2015, FolderName: "Old Film (2015) [tmdbid=101]", IsActivated: true,
	}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 202, TMDBID: "202", Title: "Old Show", Year: 2018, FolderName: "Old Show (2018) [tmdbid=202]", IsActivated: true, LastEpisodeCount: 1,
	}, now)
	_ = database.SetSeriesActivated(202, "202", "Old Show")

	mTargetShard := models.ComputeShard("movie", 101, "101", "", "Old Film", 2015, 4)
	sTargetShard := models.ComputeShard("series", 202, "202", "", "Old Show", 2018, 4)
	mShardPath := filepath.Join(tempDir, "Movie Shards", mTargetShard, "Old Film (2015) [tmdbid=101]")
	sShardEpPath := filepath.Join(tempDir, "TV Shards", sTargetShard, "Old Show (2018) [tmdbid=202]", "Season 01", "Old Show - S01E01.strm")

	var activePlayback atomic.Bool
	var sessionsCalls, unverifiedMovieLookups atomic.Int32
	var vMu sync.Mutex
	mLocs := []string{filepath.Join(tempDir, "Movies")}
	tLocs := []string{filepath.Join(tempDir, "TV Shows")}
	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			vMu.Lock()
			ml := append([]string(nil), mLocs...)
			tl := append([]string(nil), tLocs...)
			vMu.Unlock()
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
					"Locations": ml, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": false},
				},
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations": tl, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": false},
				},
			})
		case r.URL.Path == "/Library/VirtualFolders/Paths" && r.Method == http.MethodPost:
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["Id"].(string)
			p, _ := body["Path"].(string)
			vMu.Lock()
			if id == "45715" {
				mLocs = append(mLocs, p)
			} else if id == "70525" {
				tLocs = append(tLocs, p)
			}
			vMu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Sessions":
			sessionsCalls.Add(1)
			if activePlayback.Load() {
				_ = json.NewEncoder(w).Encode([]map[string]any{{"Id": "s1", "NowPlayingItem": map[string]any{"Id": "playing-1"}}})
				return
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.101":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{
					"Id":           "emby-m-101",
					"Path":         mLegacyDir,
					"MediaSources": []map[string]any{{"Path": filepath.Join(mShardPath, "Old Film (2015).strm")}},
				}},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.102":
			unverifiedMovieLookups.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.202":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{"Id": "emby-s-202", "Path": filepath.Join(tempDir, "TV Shows", "Old Show (2018) [tmdbid=202]")}},
			})
		case r.URL.Path == "/Shows/emby-s-202/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{
					"Id":                "ep-202-1",
					"ParentIndexNumber": 1,
					"IndexNumber":       1,
					"Path":              filepath.Join(sLegacyDir, "Old Show - S01E01.strm"),
					"MediaSources":      []map[string]any{{"Path": sShardEpPath}},
				}},
			})
		case r.URL.Path == "/Items/45715/Refresh" || r.URL.Path == "/Items/70525/Refresh":
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 1, "Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		OutputDir:          tempDir,
		URL:                "http://fencerr:8080",
		EmbyURL:            mockEmby.URL,
		EmbyAPIKey:         "key",
		EmbyBatchSize:      50,
		EmbyBatchCooldown:  0,
		TZ:                 "UTC",
		ShardCount:         4,
		ShardMigrateWindow: "02:00-05:00",
	}
	s := NewSyncer(cfg, nil, database)
	s.EmbyClient().SetTestTimings(5*time.Millisecond, 20*time.Millisecond, 200*time.Millisecond)
	s.EmbyClient().SetTestMonitorDelay(0)

	var fakeClock time.Time
	s.SetTestClock(func() time.Time { return fakeClock })

	ctx := context.Background()
	_ = s.EmbyClient().DiscoverLibraries(ctx)
	s.InitializeSharding(ctx)

	pref := "series"

	// Verify embyPathForLegacyRel resolves both legacy and expansion shard paths
	wantLegacyMovieEmby := filepath.Join(tempDir, "Movies", "Old Film (2015) [tmdbid=101]")
	if got := s.embyPathForLegacyRel("movie", "Movies/Old Film (2015) [tmdbid=101]"); got != wantLegacyMovieEmby {
		t.Fatalf("embyPathForLegacyRel legacy movie = %q; want %q", got, wantLegacyMovieEmby)
	}
	wantExpMovieEmby := filepath.Join(tempDir, "Movie Shards", "01", "Old Film (2015) [tmdbid=101]")
	if got := s.embyPathForLegacyRel("movie", "Movie Shards/01/Old Film (2015) [tmdbid=101]"); got != wantExpMovieEmby {
		t.Fatalf("embyPathForLegacyRel expansion movie = %q; want %q", got, wantExpMovieEmby)
	}
	wantExpSeriesEmby := filepath.Join(tempDir, "TV Shards", "02", "Old Show (2018) [tmdbid=202]")
	if got := s.embyPathForLegacyRel("series", "TV Shards/02/Old Show (2018) [tmdbid=202]"); got != wantExpSeriesEmby {
		t.Fatalf("embyPathForLegacyRel expansion series = %q; want %q", got, wantExpSeriesEmby)
	}

	// 1. Daytime (14:00): does nothing
	fakeClock = time.Date(2026, 12, 18, 14, 0, 0, 0, time.UTC)
	if s.maybeRunReshardStep(ctx, &pref) {
		t.Fatalf("expected resharding inactive outside window at 14:00")
	}

	// 2. Inside window (02:30) WITH active playback: hard-gated & /Sessions check throttled for 15s
	fakeClock = time.Date(2026, 12, 18, 2, 30, 0, 0, time.UTC)
	activePlayback.Store(true)
	if s.maybeRunReshardStep(ctx, &pref) {
		t.Fatalf("expected resharding paused while Emby playback active")
	}
	fakeClock = time.Date(2026, 12, 18, 2, 30, 5, 0, time.UTC)
	if s.maybeRunReshardStep(ctx, &pref) {
		t.Fatalf("expected resharding still paused inside 15s throttle window")
	}
	if sessionsCalls.Load() != 1 {
		t.Fatalf("expected /Sessions polled once inside 15s throttle window, got %d", sessionsCalls.Load())
	}

	// 3. Inside window (03:00) idle: re-checks /Sessions, copies series first (no stray NFO!), legacy folder intact until post-window
	fakeClock = time.Date(2026, 12, 18, 3, 0, 0, 0, time.UTC)
	activePlayback.Store(false)
	if !s.maybeRunReshardStep(ctx, &pref) {
		t.Fatalf("expected first reshard copy step (series) to run")
	}
	if sessionsCalls.Load() != 2 {
		t.Fatalf("expected /Sessions re-checked after advancing clock to 03:00, got %d", sessionsCalls.Load())
	}
	if _, err := os.Stat(sShardEpPath); err != nil {
		t.Fatalf("expected copied episode STRM at %q: %v", sShardEpPath, err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(sShardEpPath), "Old Show - S01E01.nfo")); !os.IsNotExist(err) {
		t.Fatalf("expected stray S01E01.nfo skipped during activated series reshard copy")
	}
	if _, err := os.Stat(sLegacyDir); err != nil {
		t.Fatalf("expected legacy folder retained before bulk cleanup: %v", err)
	}

	// 4. Inside window (03:05) idle: copies movie batch
	fakeClock = time.Date(2026, 12, 18, 3, 5, 0, 0, time.UTC)
	if !s.maybeRunReshardStep(ctx, &pref) {
		t.Fatalf("expected second reshard copy step (movie) to run")
	}
	if _, err := os.Stat(filepath.Join(mShardPath, "Old Film (2015).strm")); err != nil {
		t.Fatalf("expected copied movie STRM at shard path: %v", err)
	}

	// 5. Post-window (05:05) WITH active playback: cleanup sweep must STILL wait for viewer!
	fakeClock = time.Date(2026, 12, 18, 5, 5, 0, 0, time.UTC)
	activePlayback.Store(true)
	if s.maybeRunReshardStep(ctx, &pref) {
		t.Fatalf("expected post-window legacy cleanup paused while Emby playback active")
	}

	// 6. Post-window (05:10) idle: runs bulk legacy cleanup once playback finishes
	fakeClock = time.Date(2026, 12, 18, 5, 10, 0, 0, time.UTC)
	activePlayback.Store(false)
	if !s.maybeRunReshardStep(ctx, &pref) {
		t.Fatalf("expected post-window bulk legacy cleanup to run once idle")
	}
	if _, err := os.Stat(mLegacyDir); !os.IsNotExist(err) {
		t.Errorf("expected legacy movie folder removed after bulk cleanup")
	}
	if _, err := os.Stat(filepath.Join(tempDir, "TV Shows", "Old Show (2018) [tmdbid=202]")); !os.IsNotExist(err) {
		t.Errorf("expected legacy series folder removed after bulk cleanup")
	}
	stats, _ := database.GetShardStats()
	if stats.LegacyMovies != 0 || stats.LegacySeries != 0 || stats.PendingCleanupMovies != 0 || stats.PendingCleanupSeries != 0 || stats.ShardedMovies != 1 || stats.ShardedSeries != 1 {
		t.Fatalf("unexpected final ShardStats after bulk cleanup: %+v", stats)
	}

	// 7. Unverified movie in Emby must be deferred (2h) so subsequent reshard steps do not loop endlessly
	mUnverifiedDir := filepath.Join(tempDir, "Movies", "Slow Index Film (2020) [tmdbid=102]")
	_ = os.MkdirAll(mUnverifiedDir, 0777)
	_ = os.WriteFile(filepath.Join(mUnverifiedDir, "Slow Index Film (2020).strm"), []byte("http://fencerr:8080/play/movie/tmdb:102"), 0666)
	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{
		MovieID: 102, TMDBID: "102", Title: "Slow Index Film", Year: 2020, FolderName: "Slow Index Film (2020) [tmdbid=102]", IsActivated: true,
	}, now)

	fakeClock = time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
	if s.maybeRunReshardStep(ctx, &pref) {
		t.Fatalf("expected unverified movie copy step to return false and defer retry")
	}
	firstLookups := unverifiedMovieLookups.Load()
	if firstLookups == 0 {
		t.Fatalf("expected mock Emby lookup for unverified movie tmdb.102")
	}
	fakeClock = time.Date(2026, 12, 19, 3, 1, 0, 0, time.UTC)
	if s.maybeRunReshardStep(ctx, &pref) {
		t.Fatalf("expected deferred movie to remain skipped on immediate next step")
	}
	if unverifiedMovieLookups.Load() != firstLookups {
		t.Fatalf("expected no repeated Emby lookups while movie 102 is deferred (%d -> %d)", firstLookups, unverifiedMovieLookups.Load())
	}
	if _, err := os.Stat(mUnverifiedDir); err != nil {
		t.Fatalf("expected legacy folder for unverified movie preserved: %v", err)
	}
}

func TestUnifiedPerShardPassCoalescesReconcileAddAndSafeDelete(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// Seed pre-existing movies on disk in shard 01: M1 (missing STRM -> reconcile), M3 (deleted -> delete), M4 (resurrected -> safe skip)
	m1Dir := filepath.Join(tempDir, "Movie Shards", "01", "Reconcile Film (2024) [tmdbid=101]")
	m3Dir := filepath.Join(tempDir, "Movie Shards", "01", "Expired Film (2022) [tmdbid=103]")
	m4Dir := filepath.Join(tempDir, "Movie Shards", "01", "Resurrected Film (2023) [tmdbid=104]")
	_ = os.MkdirAll(m1Dir, 0777)
	_ = os.MkdirAll(m3Dir, 0777)
	_ = os.WriteFile(filepath.Join(m3Dir, "Expired Film (2022).strm"), []byte("http://fencerr:8080/play/movie/tmdb:103"), 0666)
	_ = os.MkdirAll(m4Dir, 0777)
	_ = os.WriteFile(filepath.Join(m4Dir, "Resurrected Film (2023).strm"), []byte("http://fencerr:8080/play/movie/tmdb:104"), 0666)

	now := time.Now()
	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{
		MovieID: 101, TMDBID: "101", Title: "Reconcile Film", Year: 2024, FolderName: "Reconcile Film (2024) [tmdbid=101]", Shard: "01", IsActivated: true,
	}, now)
	_, _ = database.SaveStreamVariant(&db.StreamVariant{ItemID: 101, ItemType: "movie", VariantKey: "base", TargetURL: "http://xc/101.mkv", StreamID: "101"})

	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{
		MovieID: 102, TMDBID: "102", Title: "Added Film", Year: 2025, FolderName: "Added Film (2025) [tmdbid=102]", Shard: "01", IsActivated: true,
	}, now)
	_, _ = database.SaveStreamVariant(&db.StreamVariant{ItemID: 102, ItemType: "movie", VariantKey: "base", TargetURL: "http://xc/102.mkv", StreamID: "102"})

	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{
		MovieID: 103, TMDBID: "103", Title: "Expired Film", Year: 2022, FolderName: "Expired Film (2022) [tmdbid=103]", Shard: "01", IsActivated: true,
	}, now)
	_ = database.MarkMovieDeleted(103, now.Add(-10*24*time.Hour))

	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{
		MovieID: 104, TMDBID: "104", Title: "Resurrected Film", Year: 2023, FolderName: "Resurrected Film (2023) [tmdbid=104]", Shard: "01", IsActivated: true,
	}, now)

	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 201, TMDBID: "201", Title: "Next Shard Show", Year: 2025, FolderName: "Next Shard Show (2025) [tmdbid=201]", Shard: "02",
	}, now)

	// Queue across tiers inside shard 01 + another task in series shard 02
	_ = database.EnqueueTaskWithSortKeyAndShard("movie", 101, "reconcile_movie", models.PriorityReconcile, 100, "01")
	_ = database.EnqueueTaskWithSortKeyAndShard("movie", 102, "write_movie", models.PriorityBatch, 200, "01")
	_ = database.EnqueueTaskWithSortKeyAndShard("movie", 103, "delete", models.PriorityBatch, 50, "01")
	_ = database.EnqueueTaskWithSortKeyAndShard("movie", 104, "delete", models.PriorityBatch, 25, "01") // stale delete, DeletedAt==nil
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 201, "write_series_shell", models.PriorityBatch, 900, "02")

	var mu sync.Mutex
	var refreshedIDs []string
	var deletedNotifications []string
	var moviesLocs = []string{filepath.Join(tempDir, "Movies"), filepath.Join(tempDir, "Movie Shards", "01")}
	var tvLocs = []string{filepath.Join(tempDir, "TV Shows"), filepath.Join(tempDir, "TV Shards", "02")}

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"Name": "Movies", "CollectionType": "movies", "ItemId": "45715", "Locations": moviesLocs, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": true}},
				{"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525", "Locations": tvLocs, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": true}},
			})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Items" && r.URL.Query().Get("ParentId") == "1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "fld-m01", "Path": filepath.Join(tempDir, "Movie Shards", "01"), "Type": "Folder"},
					{"Id": "fld-t02", "Path": filepath.Join(tempDir, "TV Shards", "02"), "Type": "Folder"},
				},
			})
		case r.URL.Path == "/Library/Media/Updated" && r.Method == http.MethodPost:
			var body struct {
				Updates []struct {
					Path       string `json:"Path"`
					UpdateType string `json:"UpdateType"`
				} `json:"Updates"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			for _, u := range body.Updates {
				if u.UpdateType == "Deleted" {
					deletedNotifications = append(deletedNotifications, u.Path)
				}
			}
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case strings.HasPrefix(r.URL.Path, "/Items/") && strings.HasSuffix(r.URL.Path, "/Refresh"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/Items/"), "/Refresh")
			mu.Lock()
			refreshedIDs = append(refreshedIDs, id)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 1, "Items": []any{}})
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
	s.EmbyClient().SetTestTimings(5*time.Millisecond, 15*time.Millisecond, 200*time.Millisecond)
	s.EmbyClient().SetTestMonitorDelay(0)

	ctx := context.Background()
	if err := s.EmbyClient().DiscoverLibraries(ctx); err != nil {
		t.Fatal(err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	s.workerWg.Add(1)
	go s.embyWorkerLoop(workerCtx)

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		summary := s.GetQueueProgressSummary()
		mu.Lock()
		refCnt := len(refreshedIDs)
		mu.Unlock()
		if summary.RemainingTasks == 0 && refCnt >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	s.workerWg.Wait()

	mu.Lock()
	gotRefreshes := append([]string(nil), refreshedIDs...)
	gotDeleted := append([]string(nil), deletedNotifications...)
	mu.Unlock()

	if fmt.Sprint(gotRefreshes) != "[fld-m01 fld-t02]" {
		t.Fatalf("expected 2 coalesced shard refreshes [fld-m01 fld-t02], got %v", gotRefreshes)
	}
	if len(gotDeleted) != 1 || gotDeleted[0] != m3Dir {
		t.Fatalf("expected Emby Deleted notify strictly for %q, got %v", m3Dir, gotDeleted)
	}
	if _, err := os.Stat(filepath.Join(m1Dir, "Reconcile Film (2024).strm")); err != nil {
		t.Errorf("expected reconciled movie 101 STRM on disk: %v", err)
	}
	if _, err := os.Stat(filepath.Join(tempDir, "Movie Shards", "01", "Added Film (2025) [tmdbid=102]", "Added Film (2025).strm")); err != nil {
		t.Errorf("expected added movie 102 STRM on disk: %v", err)
	}
	if _, err := os.Stat(m3Dir); !os.IsNotExist(err) {
		t.Errorf("expected expired movie 103 folder removed from disk")
	}
	if m103, _ := database.GetMovieState(103); m103 != nil {
		t.Errorf("expected expired movie 103 deleted from DB, got %+v", m103)
	}
	if _, err := os.Stat(filepath.Join(m4Dir, "Resurrected Film (2023).strm")); err != nil {
		t.Errorf("expected resurrected movie 104 preserved on disk: %v", err)
	}
	if m104, _ := database.GetMovieState(104); m104 == nil || m104.DeletedAt != nil {
		t.Errorf("expected resurrected movie 104 preserved active in DB, got %+v", m104)
	}
}

func TestInlineDirectActivationRespectsHeadroomCapsAndFallsBackToPlaceholder(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("action") == "get_series_info" {
			sid := r.URL.Query().Get("series_id")
			if sid == "104" {
				// 0 episodes upstream -> triggers clean fallback to placeholder + 7-day backoff
				_ = json.NewEncoder(w).Encode(map[string]any{
					"info":     map[string]any{"name": "Empty Show"},
					"episodes": map[string]any{},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"info": map[string]any{"name": "Show " + sid},
				"episodes": map[string]any{
					"1": []map[string]any{
						{"id": 9101, "season": 1, "episode_num": 1, "title": "E1", "container_extension": "mkv"},
						{"id": 9102, "season": 1, "episode_num": 2, "title": "E2", "container_extension": "mkv"},
					},
				},
			})
		}
	}))
	defer mockXC.Close()

	var tvShardRefreshes atomic.Int32
	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
				"Locations":      []string{filepath.Join(tempDir, "TV Shows"), filepath.Join(tempDir, "TV Shards", "01")},
				"LibraryOptions": map[string]any{"EnableRealtimeMonitor": false},
			}})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Items" && r.URL.Query().Get("ParentId") == "1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "fld-t01", "Path": filepath.Join(tempDir, "TV Shards", "01"), "Type": "Folder"},
				},
			})
		case r.URL.Path == "/Items/fld-t01/Refresh":
			tvShardRefreshes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	now := time.Now()
	shows := []struct {
		id      int
		title   string
		sortKey int64
	}{
		{101, "Alpha Direct", 400},
		{102, "Beta Overfill", 300},
		{103, "Gamma Capped", 200},
	}
	for _, sh := range shows {
		_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
			SeriesID: sh.id, Title: sh.title, Year: 2025, FolderName: sh.title + " (2025)", Shard: "01",
		}, now)
		_ = database.EnqueueTaskWithSortKeyAndShard("series", sh.id, "write_series_shell", models.PriorityBatch, sh.sortKey, "01")
	}

	cfg := &models.Config{
		XCURL:                  mockXC.URL,
		XCUser:                 "u",
		XCPassword:             "p",
		OutputDir:              tempDir,
		URL:                    "http://fencerr:8080",
		EmbyURL:                mockEmby.URL,
		EmbyAPIKey:             "key",
		EmbyBatchSize:          50,
		EmbyEpisodeBatchSize:   3, // 101 (2 eps) -> 2 < 3; 102 (2 eps) -> 4 >= 3 forces flush!
		EmbyBatchCooldown:      0,
		AutoActivateDailyLimit: 5,
		AutoActivateBatchSize:  2, // Hourly cap = 2 -> 103 falls back cleanly to placeholder shell!
		AutoActivateInterval:   1 * time.Hour,
		AutoActivatePaceDelay:  0,
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, "u", "p", true), database)
	s.EmbyClient().SetTestTimings(5*time.Millisecond, 15*time.Millisecond, 200*time.Millisecond)
	s.EmbyClient().SetTestMonitorDelay(0)

	ctx := context.Background()
	if err := s.EmbyClient().DiscoverLibraries(ctx); err != nil {
		t.Fatal(err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	s.workerWg.Add(1)
	go s.embyWorkerLoop(workerCtx)

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		summary := s.GetQueueProgressSummary()
		if summary.RemainingTasks == 0 && tvShardRefreshes.Load() >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	s.workerWg.Wait()

	// 101 & 102 inline direct-activated: E1 & E2 written directly to shard 01 with ZERO S01E01.nfo
	for _, sh := range shows[:2] {
		st, _ := database.GetSeriesState(sh.id)
		if st == nil || !st.IsActivated {
			t.Fatalf("expected show %d direct-activated inline, got %+v", sh.id, st)
		}
		s1Dir := filepath.Join(tempDir, "TV Shards", "01", sh.title+" (2025)", "Season 01")
		if _, err := os.Stat(filepath.Join(s1Dir, sh.title+" - S01E02.strm")); err != nil {
			t.Errorf("expected direct-activated S01E02.strm for show %d: %v", sh.id, err)
		}
		if _, err := os.Stat(filepath.Join(s1Dir, sh.title+" - S01E01.nfo")); !os.IsNotExist(err) {
			t.Errorf("expected zero placeholder NFO for direct-activated show %d", sh.id)
		}
	}

	// 103 fell back cleanly to Pass-1 placeholder when hourly cap reached
	st103, _ := database.GetSeriesState(103)
	if st103 == nil || st103.IsActivated {
		t.Fatalf("expected show 103 capped to Pass-1 placeholder, got %+v", st103)
	}
	s1Dir103 := filepath.Join(tempDir, "TV Shards", "01", "Gamma Capped (2025)", "Season 01")
	if _, err := os.Stat(filepath.Join(s1Dir103, "Gamma Capped - S01E01.strm")); err != nil {
		t.Errorf("expected placeholder S01E01.strm for capped show 103: %v", err)
	}
	if _, err := os.Stat(filepath.Join(s1Dir103, "Gamma Capped - S01E01.nfo")); err != nil {
		t.Errorf("expected placeholder S01E01.nfo for capped show 103: %v", err)
	}
	if _, err := os.Stat(filepath.Join(s1Dir103, "Gamma Capped - S01E02.strm")); !os.IsNotExist(err) {
		t.Errorf("did not expect S01E02.strm for capped show 103")
	}

	// Re-running write_series_shell on unchanged existing placeholder when canInlineAutoActivate is false must be a no-op (Pass1Files == 0)
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 103, "write_series_shell", models.PriorityBatch, 100, "01")
	tk103Noop, _ := database.PopNextTaskForBatchMode("series", "series", "01", true, false)
	if tk103Noop == nil || tk103Noop.ItemID != 103 {
		t.Fatalf("expected queued show 103 maintenance task, got %+v", tk103Noop)
	}
	noopErr, noopSum := s.processQueueTaskInBatch(ctx, tk103Noop, 0, 10)
	if noopErr != nil || noopSum == nil || noopSum.Pass1Files != 0 {
		t.Fatalf("expected unchanged existing placeholder to return Pass1Files=0 when inline auto-activate is skipped (err=%v sum=%+v)", noopErr, noopSum)
	}
	_ = database.MarkTaskComplete(tk103Noop.ID)

	// Verify 0-episode fallback inside write_series_shell when budget has headroom
	cfg.AutoActivateBatchSize = 5
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 104, Title: "Empty Show", Year: 2025, FolderName: "Empty Show (2025)", Shard: "01",
	}, now)
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 104, "write_series_shell", models.PriorityBatch, 100, "01")
	tk104, _ := database.PopNextTaskForBatchMode("series", "series", "01", true, false)
	if tk104 == nil || tk104.ItemID != 104 {
		t.Fatalf("expected queued show 104 task, got %+v", tk104)
	}
	pErr, sum := s.processQueueTaskInBatch(ctx, tk104, 0, 10)
	if pErr != nil || sum == nil || sum.Pass1Files != 1 {
		t.Fatalf("expected 0-episode show 104 to fall back cleanly to Pass-1 placeholder (err=%v sum=%+v)", pErr, sum)
	}
	st104, _ := database.GetSeriesState(104)
	if st104 == nil || st104.IsActivated || st104.ActivationRetryAfter == nil {
		t.Fatalf("expected 0-episode fallback to stay unactivated with retry backoff, got %+v", st104)
	}
	if _, err := os.Stat(filepath.Join(tempDir, "TV Shards", "01", "Empty Show (2025)", "Season 01", "Empty Show - S01E01.nfo")); err != nil {
		t.Errorf("expected placeholder NFO preserved for 0-episode fallback: %v", err)
	}
}

func TestSingleShardDripActivationWithWholeSeriesOverfill(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("action") == "get_series_info" {
			sid := r.URL.Query().Get("series_id")
			epCnt := 2
			if sid == "3" {
				epCnt = 5 // exceeds EmbyEpisodeBatchSize=4 -> tests whole-series overfill!
			}
			eps := make([]map[string]any, 0, epCnt)
			for i := 1; i <= epCnt; i++ {
				eps = append(eps, map[string]any{
					"id": 9000 + i, "season": 1, "episode_num": i, "title": fmt.Sprintf("E%d", i), "container_extension": "mkv",
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"info":     map[string]any{"name": "Show " + sid},
				"episodes": map[string]any{"1": eps},
			})
		}
	}))
	defer mockXC.Close()

	var vMu sync.Mutex
	tvLocs := []string{filepath.Join(tempDir, "TV Shows")}
	var shard01Refreshes, tvRootRefreshes atomic.Int32
	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			vMu.Lock()
			tl := append([]string(nil), tvLocs...)
			vMu.Unlock()
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
				"Locations": tl, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": false},
			}})
		case r.URL.Path == "/Library/VirtualFolders/Paths" && r.Method == http.MethodPost:
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			p, _ := body["Path"].(string)
			vMu.Lock()
			tvLocs = append(tvLocs, p)
			vMu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Items" && r.URL.Query().Get("ParentId") == "1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "fld-t01", "Path": filepath.Join(tempDir, "TV Shards", "01"), "Type": "Folder"},
				},
			})
		case r.URL.Path == "/Items/fld-t01/Refresh":
			shard01Refreshes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/70525/Refresh":
			tvRootRefreshes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})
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
		EmbyEpisodeBatchSize:   4,
		EmbyBatchCooldown:      0,
		AutoActivateDailyLimit: 10,
		AutoActivateBatchSize:  5,
		AutoActivateOrder:      "recent",
		AutoActivatePaceDelay:  0,
		AutoActivateCooldown:   0,
		ShardCount:             4,
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, "u", "p", true), database)
	s.EmbyClient().SetTestTimings(5*time.Millisecond, 15*time.Millisecond, 200*time.Millisecond)
	s.EmbyClient().SetTestShardRetryDelays([]time.Duration{5 * time.Millisecond})
	s.EmbyClient().SetTestMonitorDelay(0)

	ctx := context.Background()
	if err := s.EmbyClient().DiscoverLibraries(ctx); err != nil {
		t.Fatal(err)
	}
	s.InitializeSharding(ctx)

	now := time.Now()
	seed := []db.SeriesState{
		{SeriesID: 1, Title: "Rank1 Shard01", Year: 2025, FolderName: "Rank1 Shard01 (2025)", LastModified: 4000, Shard: "01"},
		{SeriesID: 2, Title: "Rank2 Shard02", Year: 2025, FolderName: "Rank2 Shard02 (2025)", LastModified: 3500, Shard: "02"},
		{SeriesID: 3, Title: "Rank3 Big Shard01", Year: 2025, FolderName: "Rank3 Big Shard01 (2025)", LastModified: 3000, Shard: "01"},
		{SeriesID: 4, Title: "Rank4 Shard01", Year: 2025, FolderName: "Rank4 Shard01 (2025)", LastModified: 2000, Shard: "01"},
	}
	for i := range seed {
		st := seed[i]
		_, _, _, _, _ = database.UpsertSeriesFromSync(st, now)
		if _, err := s.WriteSeriesShell(&st); err != nil {
			t.Fatal(err)
		}
	}

	// Single-shard drip must anchor on Show 1 (shard 01) and enqueue ONLY Shows 1, 3, 4 (skipping Show 2 in shard 02)
	if n := s.EnqueueDripBatch(ctx); n != 3 {
		t.Fatalf("expected 3 single-shard drip candidates in shard 01, got %d", n)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	s.workerWg.Add(1)
	go s.embyWorkerLoop(workerCtx)

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		cnt, _ := database.GetRecentAutoActivationCount(24 * time.Hour)
		if cnt == 3 && shard01Refreshes.Load() >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	s.workerWg.Wait()

	// Whole-series overfill: Show 3 (5 eps) + Show 1 (2 eps) -> flush #1 at 7 >= 4, then Show 4 (2 eps) -> flush #2
	if shard01Refreshes.Load() != 2 || tvRootRefreshes.Load() != 0 {
		t.Fatalf("expected 2 flushes targeting shard fld-t01 (and 0 full TV scans), got fld-t01=%d root=%d",
			shard01Refreshes.Load(), tvRootRefreshes.Load())
	}
	for i := 1; i <= 5; i++ {
		epPath := filepath.Join(tempDir, "TV Shards", "01", "Rank3 Big Shard01 (2025)", "Season 01", fmt.Sprintf("Rank3 Big Shard01 - S01E%02d.strm", i))
		if _, err := os.Stat(epPath); err != nil {
			t.Errorf("expected whole-series overfill episode %d on disk: %v", i, err)
		}
	}
	st2, _ := database.GetSeriesState(2)
	if st2 == nil || st2.IsActivated {
		t.Fatalf("expected Show 2 in shard 02 untouched by shard 01 drip batch, got %+v", st2)
	}
}

func TestShardScopedURLMigrationCoversActivatedEpisodesAndRTMSettle(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	oldBase := "http://old-fencerr:8080"
	newBase := "http://new-fencerr:9199"
	past := time.Now().Add(-3 * time.Hour).Truncate(time.Second)

	// Seed 2 movie shards (including 4K variant), 1 unactivated TV shell, and 1 activated multi-episode TV series
	m1Dir := filepath.Join(tempDir, "Movie Shards", "01", "Film One (2024) [tmdbid=101]")
	m2Dir := filepath.Join(tempDir, "Movie Shards", "02", "Film Two (2025) [tmdbid=102]")
	sShellDir := filepath.Join(tempDir, "TV Shards", "01", "Shell Show (2025) [tmdbid=201]", "Season 01")
	sActDir := filepath.Join(tempDir, "TV Shards", "03", "Active Show (2024) [tmdbid=202]", "Season 01")
	for _, d := range []string{m1Dir, m2Dir, sShellDir, sActDir} {
		if err := os.MkdirAll(d, 0777); err != nil {
			t.Fatal(err)
		}
	}

	m1Base := filepath.Join(m1Dir, "Film One (2024).strm")
	m1FourK := filepath.Join(m1Dir, "Film One (2024) - 4K.strm")
	m2Base := filepath.Join(m2Dir, "Film Two (2025).strm")
	shellStrm := filepath.Join(sShellDir, "Shell Show - S01E01.strm")
	shellNFO := filepath.Join(sShellDir, "Shell Show - S01E01.nfo")
	ep1Strm := filepath.Join(sActDir, "Active Show - S01E01.strm")
	ep2Strm := filepath.Join(sActDir, "Active Show - S01E02.strm")
	ep3Strm := filepath.Join(sActDir, "Active Show - S01E03.strm")

	files := map[string]string{
		m1Base:    oldBase + "/play/movie/tmdb:101",
		m1FourK:   oldBase + "/play/movie/tmdb:101/4k",
		m2Base:    oldBase + "/play/movie/tmdb:102",
		shellStrm: oldBase + "/play/series/tmdb:201/1/1",
		ep1Strm:   oldBase + "/play/series/tmdb:202/1/1",
		ep2Strm:   oldBase + "/play/series/tmdb:202/1/2",
		ep3Strm:   oldBase + "/play/series/tmdb:202/1/3",
	}
	for p, c := range files {
		if err := os.WriteFile(p, []byte(c), 0666); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(p, past, past)
	}
	_ = os.WriteFile(shellNFO, []byte("<episodedetails/>"), 0666)

	now := time.Now()
	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{MovieID: 101, TMDBID: "101", Title: "Film One", Year: 2024, FolderName: "Film One (2024) [tmdbid=101]", Shard: "01", IsActivated: true}, now)
	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{MovieID: 102, TMDBID: "102", Title: "Film Two", Year: 2025, FolderName: "Film Two (2025) [tmdbid=102]", Shard: "02", IsActivated: true}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{SeriesID: 201, TMDBID: "201", Title: "Shell Show", Year: 2025, FolderName: "Shell Show (2025) [tmdbid=201]", Shard: "01"}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{SeriesID: 202, TMDBID: "202", Title: "Active Show", Year: 2024, FolderName: "Active Show (2024) [tmdbid=202]", Shard: "03", LastEpisodeCount: 3}, now)
	_ = database.SetSeriesActivated(202, "202", "Active Show")

	var xcSeriesInfoCalls, embyRefreshCalls, vfPolls atomic.Int32
	var rtmEnabled atomic.Bool
	rtmEnabled.Store(true)

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("action") == "get_series_info" {
			xcSeriesInfoCalls.Add(1)
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer mockXC.Close()

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			vfPolls.Add(1)
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"Name": "Movies", "CollectionType": "movies", "ItemId": "45715", "Locations": []string{filepath.Join(tempDir, "Movies")}, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": rtmEnabled.Load()}},
				{"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525", "Locations": []string{filepath.Join(tempDir, "TV Shows")}, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": rtmEnabled.Load()}},
			})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case strings.Contains(r.URL.Path, "Refresh"):
			embyRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		XCURL:      mockXC.URL,
		XCUser:     "u",
		XCPassword: "p",
		OutputDir:  tempDir,
		URL:        newBase,
		EmbyURL:    mockEmby.URL,
		EmbyAPIKey: "k",
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, "u", "p", true), database)
	s.EmbyClient().SetTestTimings(5*time.Millisecond, 10*time.Millisecond, 200*time.Millisecond)
	s.EmbyClient().SetTestMonitorDelay(5 * time.Millisecond)
	s.SetTestURLRewriteChunkLimit(2) // forces mid-shard settle inside Active Show (3 eps)

	ctx := context.Background()
	if err := s.EmbyClient().DiscoverLibraries(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. ReconcileDiskState intercepts pure base-URL mismatches (including activated episodes!) with 0 reconcile_* tasks
	if err := s.ReconcileDiskState(ctx); err != nil {
		t.Fatal(err)
	}
	if sum := s.GetQueueProgressSummary(); sum.RemainingTasks != 0 {
		t.Fatalf("expected 0 reconcile tasks queued for pure base-URL mismatch, got %d", sum.RemainingTasks)
	}
	if !s.hasPendingURLMigration() {
		t.Fatalf("expected ReconcileDiskState to schedule shard-scoped URL migration")
	}

	// 2. Execute shard-scoped RTM-paced migration: rewrites all files, preserves mtimes, 0 XC calls, 0 Emby /Refresh calls
	vfBefore := vfPolls.Load()
	if ran := s.runPendingURLMigration(ctx); !ran {
		t.Fatalf("expected runPendingURLMigration to execute pending shards")
	}
	if vfPolls.Load() <= vfBefore {
		t.Fatalf("expected WaitForRTMSettle polling when RTM is ON")
	}
	for p, oldContent := range files {
		want := strings.Replace(oldContent, oldBase, newBase, 1)
		gotBytes, rErr := os.ReadFile(p)
		if rErr != nil || string(gotBytes) != want {
			t.Fatalf("file %q = %q (err=%v); want %q", p, string(gotBytes), rErr, want)
		}
		info, _ := os.Stat(p)
		if info.ModTime().Unix() != past.Unix() {
			t.Errorf("expected mtime preserved for %q: got %v want %v", p, info.ModTime(), past)
		}
	}
	if xcSeriesInfoCalls.Load() != 0 || embyRefreshCalls.Load() != 0 {
		t.Fatalf("expected 0 XC get_series_info and 0 Emby Refresh calls, got xc=%d refresh=%d",
			xcSeriesInfoCalls.Load(), embyRefreshCalls.Load())
	}

	// 3. Upgrade case (last_proxy_base_url unset in DB, stale .strm on disk) -> initURLMigrationCheck auto-schedules & persists on completion
	for p, oldContent := range files {
		_ = os.WriteFile(p, []byte(oldContent), 0666)
		_ = os.Chtimes(p, past, past)
	}
	rtmEnabled.Store(false)
	_ = s.EmbyClient().DiscoverLibraries(ctx)
	s.initURLMigrationCheck()
	if !s.hasPendingURLMigration() {
		t.Fatalf("expected initURLMigrationCheck to detect stale .strm files on upgrade")
	}
	vfBeforeFast := vfPolls.Load()
	if ran := s.runPendingURLMigration(ctx); !ran {
		t.Fatalf("expected fast RTM-OFF migration to run")
	}
	if vfPolls.Load() != vfBeforeFast {
		t.Fatalf("expected 0 WaitForRTMSettle polls when RTM is OFF, got delta=%d", vfPolls.Load()-vfBeforeFast)
	}
	savedBase, ok, _ := database.GetSchemaMeta(lastProxyBaseURLMetaKey)
	if !ok || savedBase != newBase {
		t.Fatalf("expected schema_meta.%s = %q, got %q (ok=%v)", lastProxyBaseURLMetaKey, newBase, savedBase, ok)
	}

	// 4. Subsequent URL change (newBase -> newerBase) detected via schema_meta without disk sampling
	cfg.URL = "http://newer-fencerr:7777"
	s.initURLMigrationCheck()
	if !s.hasPendingURLMigration() {
		t.Fatalf("expected initURLMigrationCheck to detect URL change via schema_meta")
	}
	s.runPendingURLMigration(ctx)
	gotEp, _ := os.ReadFile(ep2Strm)
	if string(gotEp) != "http://newer-fencerr:7777/play/series/tmdb:202/1/2" {
		t.Fatalf("expected activated episode rewritten to newer base, got %q", string(gotEp))
	}
	savedBase2, _, _ := database.GetSchemaMeta(lastProxyBaseURLMetaKey)
	if savedBase2 != "http://newer-fencerr:7777" {
		t.Fatalf("expected updated schema_meta.%s, got %q", lastProxyBaseURLMetaKey, savedBase2)
	}
}

func TestDeleteOnlyShardBatchExitsEarlyWithoutFallbackRefresh(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	mDir := filepath.Join(tempDir, "Movie Shards", "19", "Expired Film (2024) [tmdbid=501]")
	if err := os.MkdirAll(mDir, 0777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mDir, "Expired Film (2024).strm"), []byte("http://fencerr:8080/play/movie/tmdb:501"), 0666); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	expiredAt := now.Add(-5 * 24 * time.Hour)
	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{
		MovieID: 501, TMDBID: "501", Title: "Expired Film", Year: 2024,
		FolderName: "Expired Film (2024) [tmdbid=501]", Shard: "19", IsActivated: true,
	}, now)
	if err := database.MarkMovieDeleted(501, expiredAt); err != nil {
		t.Fatal(err)
	}
	if err := database.EnqueueTaskWithSortKeyAndShard("movie", 501, "delete", models.PriorityBatch, 100, "19"); err != nil {
		t.Fatal(err)
	}

	var moviesCount atomic.Int32
	var refreshCalls, deletedNotifyCalls, sawPostDropPoll atomic.Int32
	moviesCount.Store(100)

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
				"Locations":      []string{filepath.Join(tempDir, "Movies"), filepath.Join(tempDir, "Movie Shards", "19")},
				"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
			}})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Items" && r.URL.Query().Get("ParentId") == "1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "fld-m19", "Path": filepath.Join(tempDir, "Movie Shards", "19"), "Type": "Folder"},
				},
			})
		case r.URL.Path == "/Library/Media/Updated" && r.Method == http.MethodPost:
			deletedNotifyCalls.Add(1)
			go func() {
				time.Sleep(15 * time.Millisecond)
				moviesCount.Store(99)
			}()
			w.WriteHeader(http.StatusNoContent)
		case strings.HasSuffix(r.URL.Path, "/Refresh"):
			refreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			cnt := moviesCount.Load()
			if cnt == 99 && r.URL.Path == "/Items" && r.URL.Query().Get("IncludeItemTypes") == "Movie" {
				sawPostDropPoll.Store(1)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": cnt, "Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		OutputDir:         tempDir,
		URL:               "http://fencerr:8080",
		EmbyURL:           mockEmby.URL,
		EmbyAPIKey:        "k",
		EmbyBatchSize:     50,
		EmbyBatchCooldown: 0,
	}
	s := NewSyncer(cfg, nil, database)
	s.EmbyClient().SetTestTimings(5*time.Millisecond, 200*time.Millisecond, 500*time.Millisecond)
	s.EmbyClient().SetTestMonitorDelay(10 * time.Millisecond)

	ctx := context.Background()
	if err := s.EmbyClient().DiscoverLibraries(ctx); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	workerCtx, cancel := context.WithCancel(ctx)
	s.workerWg.Add(1)
	go s.embyWorkerLoop(workerCtx)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if m, _ := database.GetMovieState(501); m == nil &&
			s.GetQueueProgressSummary().RemainingTasks == 0 &&
			deletedNotifyCalls.Load() >= 1 &&
			sawPostDropPoll.Load() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	elapsed := time.Since(start)
	cancel()
	s.workerWg.Wait()

	if _, err := os.Stat(mDir); !os.IsNotExist(err) {
		t.Fatalf("expected expired movie folder removed from disk")
	}
	if m, _ := database.GetMovieState(501); m != nil {
		t.Fatalf("expected movie 501 deleted from DB, got %+v", m)
	}
	if deletedNotifyCalls.Load() != 1 {
		t.Fatalf("expected 1 Emby Deleted notification, got %d", deletedNotifyCalls.Load())
	}
	if refreshCalls.Load() != 0 {
		t.Fatalf("expected 0 fallback /Refresh calls on delete-only RTM early exit, got %d", refreshCalls.Load())
	}
	if elapsed >= 200*time.Millisecond {
		t.Fatalf("expected delete-only batch to exit early before 200ms pickupDeadline, got %v", elapsed)
	}
}

func TestSafeRemoveUnderDirRejectsTraversalAndBase(t *testing.T) {
	base := t.TempDir()
	child := filepath.Join(base, "Movies", "Sample (2025) [tmdbid=1]")
	if err := os.MkdirAll(child, 0o755); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()

	// Refuse base directory itself
	if removed, err := safeRemoveUnderDir(base, base); err == nil || removed {
		t.Fatalf("expected refusal deleting base dir, got removed=%v err=%v", removed, err)
	}
	// Refuse ".." traversal out of base
	if removed, err := safeRemoveUnderDir(base, filepath.Join(base, "Movies", "..", "..")); err == nil || removed {
		t.Fatalf("expected refusal on traversal, got removed=%v err=%v", removed, err)
	}
	// Refuse sibling outside base
	if removed, err := safeRemoveUnderDir(base, outside); err == nil || removed {
		t.Fatalf("expected refusal on outside dir, got removed=%v err=%v", removed, err)
	}
	if _, err := os.Stat(child); err != nil {
		t.Fatalf("child folder should still exist after refused deletes: %v", err)
	}

	// Allow deleting valid child folder
	if removed, err := safeRemoveUnderDir(base, child); err != nil || !removed {
		t.Fatalf("expected valid child delete to succeed, got removed=%v err=%v", removed, err)
	}
	if _, err := os.Stat(child); !os.IsNotExist(err) {
		t.Fatalf("expected child folder removed")
	}
}

func TestWaitForVIPActivationsUnblocksOnContextCancelAndRejectsConcurrentStage(t *testing.T) {
	dir := t.TempDir()
	database, err := db.Open(filepath.Join(dir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	cfg := &models.Config{
		XCURL:      "http://127.0.0.1:1",
		XCUser:     "u",
		XCPassword: "p",
		OutputDir:  dir,
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, cfg.XCUser, cfg.XCPassword, true), database)

	// 1. WaitForVIPActivations unblocks immediately on ctx cancel
	s.vip.mu.Lock()
	s.vip.active = 1
	s.vip.mu.Unlock()

	waitCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.WaitForVIPActivations(waitCtx)
		close(done)
	}()
	time.Sleep(15 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("WaitForVIPActivations hung after context cancellation")
	}

	// 2. Concurrent StageCatalog returns ErrStagingInProgress
	s.stagingActive.Store(true)
	defer s.stagingActive.Store(false)
	if err := s.StageCatalog(context.Background()); !errors.Is(err, ErrStagingInProgress) {
		t.Fatalf("expected ErrStagingInProgress, got %v", err)
	}
}

func TestInlineActivationZeroNewFilesMulti4KReconcileAndSmallLibGuardrail(t *testing.T) {
	dir := t.TempDir()
	database, err := db.Open(filepath.Join(dir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("action") == "get_series_info" {
			_, _ = w.Write([]byte(`{
				"info": {"name": "Already Present Show", "tmdb_id": "5555", "release_date": "2024-01-01"},
				"episodes": {
					"1": [{"id": 9001, "season": 1, "episode_num": 1, "title": "Pilot", "container_extension": "mkv"}]
				}
			}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer mockXC.Close()

	cfg := &models.Config{
		XCURL:                  mockXC.URL,
		XCUser:                 "u",
		XCPassword:             "p",
		URL:                    "http://fencerr:8080",
		OutputDir:              dir,
		AutoActivateDailyLimit: 5,
		AutoActivateBatchSize:  5,
		AutoActivateInterval:   time.Hour,
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, cfg.XCUser, cfg.XCPassword, true), database)
	ctx := context.Background()

	// 1. Inline activation returning (0, nil) with IsActivated=true must NOT write placeholder S01E01.nfo
	folder := sanitizer.BuildFolderName("Already Present Show", 2024, "5555", "")
	_, _, _, _, err = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID:     77,
		TMDBID:       "5555",
		Title:        "Already Present Show",
		Year:         2024,
		FolderName:   folder,
		LastModified: 1700000000,
	}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	epDir := filepath.Join(models.ItemFolderDir(dir, "series", "", folder), "Season 01")
	if err := os.MkdirAll(epDir, 0777); err != nil {
		t.Fatal(err)
	}
	epURL := strm.GenerateSeriesProxyURL(cfg, strm.FormatSeriesIdentifier("5555", "", 77), 1, 1, "base")
	epStrm := filepath.Join(epDir, "Already Present Show - S01E01.strm")
	if _, err := strm.WriteSTRMFileDetailed(epStrm, epURL); err != nil {
		t.Fatal(err)
	}

	taskErr, _ := s.processQueueTaskInBatch(ctx, &models.QueueItem{ItemType: "series", ItemID: 77, Action: "write_series_shell"}, 0, 50)
	if taskErr != nil {
		t.Fatalf("write_series_shell failed: %v", taskErr)
	}
	placeholderNFO := filepath.Join(epDir, "Already Present Show - S01E01.nfo")
	if _, statErr := os.Stat(placeholderNFO); !os.IsNotExist(statErr) {
		t.Fatalf("expected no placeholder S01E01.nfo when inline activation left series activated, statErr=%v", statErr)
	}
	stAfter, err := database.GetSeriesState(77)
	if err != nil || stAfter == nil || !stAfter.IsActivated {
		t.Fatalf("expected series 77 activated, got %+v err=%v", stAfter, err)
	}

	// 2. Multi-4K-only movie (variants 4k and 4k-2, no base) must reconcile cleanly with 0 queued tasks
	mvFolder := sanitizer.BuildFolderName("Dune", 2021, "438631", "")
	_, _, _, err = database.UpsertMovieFromSync(db.MovieState{
		MovieID:     88,
		TMDBID:      "438631",
		Title:       "Dune",
		Year:        2021,
		FolderName:  mvFolder,
		IsActivated: true,
	}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	mvDir := models.ItemFolderDir(dir, "movie", "", mvFolder)
	if err := os.MkdirAll(mvDir, 0777); err != nil {
		t.Fatal(err)
	}
	ident := strm.FormatMovieIdentifier("438631", "", 88)
	for _, v := range []db.StreamVariant{
		{ItemID: 88, ItemType: "movie", VariantKey: "4k", Quality: "4K", StreamID: "8801", ContainerExtension: "mkv", TargetURL: xc.BuildMovieURL(mockXC.URL, "u", "p", 8801, "mkv")},
		{ItemID: 88, ItemType: "movie", VariantKey: "4k-2", Quality: "4K", StreamID: "8802", ContainerExtension: "mkv", TargetURL: xc.BuildMovieURL(mockXC.URL, "u", "p", 8802, "mkv")},
	} {
		vv := v
		if _, err := database.SaveStreamVariant(&vv); err != nil {
			t.Fatal(err)
		}
		fname := MovieVariantFilename("Dune", 2021, vv.VariantKey, vv.Quality)
		pURL := strm.GenerateMovieProxyURL(cfg, ident, vv.VariantKey)
		if _, err := strm.WriteSTRMFileDetailed(filepath.Join(mvDir, fname), pURL); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.ReconcileDiskState(ctx); err != nil {
		t.Fatalf("ReconcileDiskState error: %v", err)
	}
	queuedMovies, err := database.GetQueuedItemIDsMap("movie")
	if err != nil {
		t.Fatal(err)
	}
	if queuedMovies[88] {
		t.Fatalf("expected multi-4K-only movie 88 not to be re-queued by ReconcileDiskState")
	}

	// 3. Small-library empty-response wipe guardrail
	if !s.massDeleteGuardrailTripped("movies", 5, 0, 5) {
		t.Errorf("expected guardrail to trip when 5/5 tracked movies vanish")
	}
	if s.massDeleteGuardrailTripped("movies", 4, 0, 5) {
		t.Errorf("expected guardrail not to trip when 4/5 tracked movies vanish")
	}
	if s.massDeleteGuardrailTripped("movies", 4, 0, 4) {
		t.Errorf("expected guardrail not to trip for <5 tracked movies")
	}
}

func TestPlaceholderVerifiedChunkedStagingAndDeferredReconcile(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// 1. ReconcileDiskState persists placeholder_verified_at only on healthy series (0 refreshes)
	var staleLookups, healthyLookups atomic.Int32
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
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.111":
			staleLookups.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{"Id": "emby-s1", "Path": filepath.Join(tvRoot, "Stale Show (2022) [tmdbid=111]")}},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.222":
			healthyLookups.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{"Id": "emby-s2", "Path": filepath.Join(tvRoot, "Healthy Show (2023) [tmdbid=222]")}},
			})
		case r.URL.Path == "/Shows/emby-s1/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{"Id": "ep-s1-1", "ParentIndexNumber": 1, "IndexNumber": 1, "Name": "▶ Play Episode 1 to Load Full Series"}},
			})
		case r.URL.Path == "/Shows/emby-s2/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{"Id": "ep-s2-1", "ParentIndexNumber": 1, "IndexNumber": 1, "Name": "Pilot", "Overview": "Real"}},
			})
		case strings.HasSuffix(r.URL.Path, "/Refresh"):
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	// 2. Mock XC returning 550 movies (> 500 chunk size)
	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("action") {
		case "get_vod_categories", "get_series_categories", "get_series":
			_, _ = w.Write([]byte(`[]`))
		case "get_vod_streams":
			items := make([]map[string]any, 0, 550)
			for i := 1; i <= 550; i++ {
				items = append(items, map[string]any{
					"stream_id":           i,
					"name":                fmt.Sprintf("ChunkMovie %d (2024)", i),
					"year":                2024,
					"tmdb_id":             fmt.Sprintf("%d", 10000+i),
					"container_extension": "mkv",
				})
			}
			_ = json.NewEncoder(w).Encode(items)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mockXC.Close()

	now := time.Now()
	for _, item := range []struct {
		id     int
		tmdb   string
		title  string
		year   int
		folder string
	}{
		{1, "111", "Stale Show (2022)", 2022, "Stale Show (2022) [tmdbid=111]"},
		{2, "222", "Healthy Show (2023)", 2023, "Healthy Show (2023) [tmdbid=222]"},
	} {
		_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
			SeriesID: item.id, TMDBID: item.tmdb, Title: item.title, Year: item.year,
			FolderName: item.folder, IsActivated: true,
		}, now)
		_ = database.SetSeriesActivated(item.id, item.tmdb, item.title)
		sDir := filepath.Join(tvRoot, item.folder, "Season 01")
		_ = os.MkdirAll(sDir, 0777)
		_ = os.WriteFile(filepath.Join(sDir, "Ep - S01E01.strm"), []byte("http://fencerr:8080/play/series/tmdb:"+item.tmdb+"/1/1"), 0666)
		_ = os.WriteFile(filepath.Join(sDir, "Ep - S01E02.strm"), []byte("http://fencerr:8080/play/series/tmdb:"+item.tmdb+"/1/2"), 0666)
	}

	cfg := &models.Config{
		XCURL:      mockXC.URL,
		XCUser:     "u",
		XCPassword: "p",
		OutputDir:  tempDir,
		URL:        "http://fencerr:8080",
		EmbyURL:    mockEmby.URL,
		EmbyAPIKey: "key",
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, cfg.XCUser, cfg.XCPassword, true), database)
	s.SetTestReconcileRefreshPace(0)
	ctx := context.Background()
	if err := s.EmbyClient().DiscoverLibraries(ctx); err != nil {
		t.Fatal(err)
	}

	if err := s.ReconcileDiskState(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.ReconcileDiskState(ctx); err != nil {
		t.Fatal(err)
	}
	if healthyLookups.Load() != 1 {
		t.Fatalf("expected Healthy Show looked up once and skipped on 2nd reconcile, got %d", healthyLookups.Load())
	}
	if staleLookups.Load() != 2 {
		t.Fatalf("expected Stale Show re-checked on 2nd reconcile, got %d", staleLookups.Load())
	}

	// Stage 550 movies across 2 chunks (500 + 50)
	if err := s.StageCatalog(ctx); err != nil {
		t.Fatalf("StageCatalog(550 movies) failed: %v", err)
	}
	if cnt, err := database.GetMovieCount(); err != nil || cnt != 550 {
		t.Fatalf("GetMovieCount = %d, err=%v; want 550", cnt, err)
	}

	// DeferStartupReconcile blocks until SignalInitialStageComplete
	s.DeferStartupReconcile()
	if !s.shouldWaitInitialStage() {
		t.Fatalf("expected shouldWaitInitialStage() == true")
	}
	select {
	case <-s.initialStageDone:
		t.Fatalf("initialStageDone must remain open before SignalInitialStageComplete")
	default:
	}
	s.SignalInitialStageComplete()
	select {
	case <-s.initialStageDone:
	default:
		t.Fatalf("initialStageDone must be closed after SignalInitialStageComplete")
	}
}

func TestCircuitBreaker429PartialCategoryAndRetentionGraceZero(t *testing.T) {
	dir := t.TempDir()
	database, err := db.Open(filepath.Join(dir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	var mode atomic.Int32 // 0=429, 1=partial category 500, 2=missing 1 of 5 movies
	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		q := r.URL.Query()
		switch mode.Load() {
		case 0:
			w.WriteHeader(http.StatusTooManyRequests)
		case 1:
			switch q.Get("action") {
			case "get_vod_categories":
				_, _ = w.Write([]byte(`[{"category_id":"1","category_name":"Action"},{"category_id":"2","category_name":"Drama"}]`))
			case "get_series_categories":
				_, _ = w.Write([]byte(`[]`))
			case "get_vod_streams":
				if q.Get("category_id") == "1" {
					_, _ = w.Write([]byte(`[{"stream_id":99,"name":"Kept Cat1 Movie (2024)","year":2024,"tmdb_id":"99099","category_id":"1","container_extension":"mkv"}]`))
					return
				}
				w.WriteHeader(http.StatusInternalServerError)
			case "get_series":
				_, _ = w.Write([]byte(`[]`))
			}
		case 2:
			switch q.Get("action") {
			case "get_vod_categories", "get_series_categories", "get_series":
				_, _ = w.Write([]byte(`[]`))
			case "get_vod_streams":
				items := make([]map[string]any, 0, 4)
				for i := 1; i <= 4; i++ {
					items = append(items, map[string]any{
						"stream_id": i, "name": fmt.Sprintf("Movie %d (2024)", i),
						"year": 2024, "tmdb_id": fmt.Sprintf("%d", 1000+i), "container_extension": "mkv",
					})
				}
				_ = json.NewEncoder(w).Encode(items)
			}
		}
	}))
	defer mockXC.Close()

	// Seed 5 movies + 1 series with disk folder for Movie 5
	past := time.Now().Add(-2 * time.Hour)
	for i := 1; i <= 5; i++ {
		folder := sanitizer.BuildFolderName(fmt.Sprintf("Movie %d", i), 2024, fmt.Sprintf("%d", 1000+i), "")
		_, _, _, err := database.UpsertMovieFromSync(db.MovieState{
			MovieID: i, TMDBID: fmt.Sprintf("%d", 1000+i), Title: fmt.Sprintf("Movie %d", i), Year: 2024, FolderName: folder, IsActivated: true,
		}, past)
		if err != nil {
			t.Fatal(err)
		}
		if i == 5 {
			mDir := models.ItemFolderDir(dir, "movie", "", folder)
			if err := os.MkdirAll(mDir, 0777); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(mDir, "Movie 5 (2024).strm"), []byte("http://fencerr:8080/play/movie/tmdb:1005"), 0666); err != nil {
				t.Fatal(err)
			}
		}
	}
	_, _, _, _, err = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 10, TMDBID: "2010", Title: "Safe Show", Year: 2024, FolderName: "Safe Show (2024) [tmdbid=2010]",
	}, past)
	if err != nil {
		t.Fatal(err)
	}

	cfg := &models.Config{
		XCURL:                 mockXC.URL,
		XCUser:                "u",
		XCPassword:            "p",
		OutputDir:             dir,
		URL:                   "http://fencerr:8080",
		CircuitBreakerEnabled: true,
		RetentionGraceDays:    0,
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, cfg.XCUser, cfg.XCPassword, true), database)
	ctx := context.Background()

	// 1. HTTP 429 trips circuit breaker and marks 0 items deleted
	mode.Store(0)
	_ = s.StageCatalog(ctx)
	if !s.isCircuitTripped() {
		t.Fatalf("expected circuit breaker tripped on HTTP 429")
	}
	if delCnt, _ := database.GetPendingDeletedCount(); delCnt != 0 {
		t.Fatalf("expected 0 soft-deletes when HTTP 429 trips circuit breaker, got %d", delCnt)
	}

	// 2. XCFetchByCategory partial failure stages cat 1 but skips disappearance detection
	cfg.XCFetchByCategory = true
	mode.Store(1)
	if err := s.StageCatalog(ctx); err != nil {
		t.Fatalf("StageCatalog(partial category) returned unexpected error: %v", err)
	}
	if mv99, _ := database.GetMovieState(99); mv99 == nil {
		t.Fatalf("expected movie 99 from healthy category 1 to be staged")
	}
	if mv5, _ := database.GetMovieState(5); mv5 == nil || mv5.DeletedAt != nil {
		t.Fatalf("expected movie 5 NOT deleted on partial category fetch, got %+v", mv5)
	}

	// 3. RETENTION_GRACE_DAYS=0 immediately enqueues delete task and worker purges disk folder
	cfg.XCFetchByCategory = false
	mode.Store(2)
	if err := s.StageCatalog(ctx); err != nil {
		t.Fatalf("StageCatalog(grace=0) error: %v", err)
	}
	mv5, _ := database.GetMovieState(5)
	if mv5 == nil || mv5.DeletedAt == nil {
		t.Fatalf("expected disappeared movie 5 soft-deleted immediately, got %+v", mv5)
	}
	// Drain queued delete task for movie 5
	foundDel := false
	for i := 0; i < 20; i++ {
		task, _ := database.PopNextTask("movie")
		if task == nil {
			break
		}
		if task.ItemType == "movie" && task.ItemID == 5 && task.Action == "delete" {
			foundDel = true
			pErr, _ := s.processQueueTask(ctx, task)
			if pErr != nil {
				t.Fatalf("delete task failed: %v", pErr)
			}
			_ = database.MarkTaskComplete(task.ID)
			break
		}
		_ = database.MarkTaskComplete(task.ID)
	}
	if !foundDel {
		t.Fatalf("expected delete task enqueued for disappeared movie 5 under grace=0")
	}
	m5Dir := models.ItemFolderDir(dir, "movie", "", mv5.FolderName)
	if _, statErr := os.Stat(m5Dir); !os.IsNotExist(statErr) {
		t.Fatalf("expected movie 5 folder removed by delete task, statErr=%v", statErr)
	}
}

func TestRediscoverMovieAndSeriesDirectAndFingerprint(t *testing.T) {
	dir := t.TempDir()
	database, err := db.Open(filepath.Join(dir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		q := r.URL.Query()
		switch q.Get("action") {
		case "get_vod_streams":
			_, _ = w.Write([]byte(`[{"stream_id":502,"name":"Rotated Film (2022)","year":2022,"tmdb_id":"7701","container_extension":"mkv"}]`))
		case "get_series_info":
			switch q.Get("series_id") {
			case "601":
				_, _ = w.Write([]byte(`{"info":{"name":"Direct Show","tmdb_id":"8801","year":2023},"episodes":{"1":[{"id":6011,"season":1,"episode_num":1,"title":"Pilot","container_extension":"mkv"}]}}`))
			case "603":
				_, _ = w.Write([]byte(`{"info":{"name":"Rotated Show","tmdb_id":"8802","year":2024},"episodes":{"1":[{"id":6031,"season":1,"episode_num":1,"title":"Ep1","container_extension":"mkv"}]}}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		case "get_series":
			_, _ = w.Write([]byte(`[{"series_id":603,"name":"Rotated Show (2024)","year":2024,"tmdb_id":"8802","last_modified":1700000200}]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mockXC.Close()

	now := time.Now()
	_, _, _, _ = database.UpsertMovieFromSync(db.MovieState{
		MovieID: 501, TMDBID: "7701", Title: "Rotated Film", Year: 2022, FolderName: "Rotated Film (2022) [tmdbid=7701]", IsActivated: true,
	}, now)
	_ = database.MarkMovieDeleted(501, now)

	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 601, TMDBID: "8801", Title: "Direct Show", Year: 2023, FolderName: "Direct Show (2023) [tmdbid=8801]",
	}, now)
	_ = database.MarkSeriesDeleted(601, now)

	_, _, _, _, _ = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 602, TMDBID: "8802", Title: "Rotated Show", Year: 2024, FolderName: "Rotated Show (2024) [tmdbid=8802]",
	}, now)
	_ = database.MarkSeriesDeleted(602, now)

	cfg := &models.Config{
		XCURL:      mockXC.URL,
		XCUser:     "u",
		XCPassword: "p",
		OutputDir:  dir,
		URL:        "http://fencerr:8080",
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, cfg.XCUser, cfg.XCPassword, true), database)
	ctx := context.Background()

	// Movie fingerprint recovery (501 -> 502)
	recMovieID, targetURL, err := s.RediscoverMovie(ctx, 501)
	if err != nil || recMovieID != 502 || !strings.Contains(targetURL, "/502.mkv") {
		t.Fatalf("RediscoverMovie(501) = (%d, %q, %v); want (502, .../502.mkv, nil)", recMovieID, targetURL, err)
	}
	if mv502, _ := database.GetMovieState(502); mv502 == nil || mv502.DeletedAt != nil {
		t.Fatalf("expected recovered movie 502 active, got %+v", mv502)
	}

	// Series direct ID recovery (601)
	recS1, err := s.RediscoverSeries(ctx, 601)
	if err != nil || recS1 != 601 {
		t.Fatalf("RediscoverSeries(601) = (%d, %v); want (601, nil)", recS1, err)
	}
	if st601, _ := database.GetSeriesState(601); st601 == nil || st601.DeletedAt != nil {
		t.Fatalf("expected recovered series 601 active, got %+v", st601)
	}

	// Series rotated fingerprint recovery (602 -> 603)
	recS2, err := s.RediscoverSeries(ctx, 602)
	if err != nil || recS2 != 603 {
		t.Fatalf("RediscoverSeries(602) = (%d, %v); want (603, nil)", recS2, err)
	}
	if st603, _ := database.GetSeriesState(603); st603 == nil || st603.DeletedAt != nil {
		t.Fatalf("expected recovered series 603 active, got %+v", st603)
	}
	queuedMovies, _ := database.GetQueuedItemIDsMap("movie")
	queuedSeries, _ := database.GetQueuedItemIDsMap("series")
	if !queuedMovies[502] || !queuedSeries[601] || !queuedSeries[603] {
		t.Fatalf("expected reconcile tasks queued for 502/601/603, got movies=%v series=%v", queuedMovies, queuedSeries)
	}
}

func TestConcurrentStageWorkerReconcileProxyAndHealerRace(t *testing.T) {
	dir := t.TempDir()
	database, err := db.Open(filepath.Join(dir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("action") {
		case "get_vod_categories", "get_series_categories":
			_, _ = w.Write([]byte(`[]`))
		case "get_vod_streams":
			_, _ = w.Write([]byte(`[{"stream_id":1,"name":"Race Movie (2024)","year":2024,"tmdb_id":"9001","container_extension":"mkv"}]`))
		case "get_series":
			_, _ = w.Write([]byte(`[{"series_id":2,"name":"Race Show (2024)","year":2024,"tmdb_id":"9002","last_modified":1700000100}]`))
		case "get_series_info":
			_, _ = w.Write([]byte(`{"info":{"name":"Race Show","tmdb_id":"9002","year":2024},"episodes":{"1":[{"id":2001,"season":1,"episode_num":1,"title":"Pilot","container_extension":"mkv"}]}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mockXC.Close()

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{})
		case "/Sessions":
			_ = json.NewEncoder(w).Encode([]map[string]any{})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		XCURL:            mockXC.URL,
		XCUser:           "u",
		XCPassword:       "p",
		OutputDir:        dir,
		URL:              "http://fencerr:8080",
		EmbyURL:          mockEmby.URL,
		EmbyAPIKey:       "k",
		EmbyPlaybackHeal: true,
		EmbyHealCooldown: 100 * time.Millisecond,
	}
	s := NewSyncer(cfg, xc.NewClient(cfg.XCURL, cfg.XCUser, cfg.XCPassword, true), database)
	s.EmbyClient().SetTestTimings(5*time.Millisecond, 10*time.Millisecond, 100*time.Millisecond)
	s.EmbyClient().SetTestMonitorDelay(0)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Seed initial movie + series so /play/* resolves immediately
	if err := s.StageCatalog(ctx); err != nil {
		t.Fatal(err)
	}

	proxySrv := proxy.NewServer(cfg, database, func(seriesID int) error {
		unlock := s.BeginVIPActivation(ctx, seriesID)
		defer unlock()
		_, _, _, err := s.ResolveSeriesStreamVariants(ctx, seriesID, false)
		return err
	})
	proxySrv.SetPlaybackCallback(s.Healer().ObservePlayback)
	proxySrv.SetSyncCallback(func() error { return s.StageCatalog(ctx) })
	proxySrv.SetEmbyStatusCallback(s.EmbyClient().StatusSnapshot)
	proxySrv.SetShardStatusCallback(s.ShardStatusSnapshot)

	ts := httptest.NewServer(proxySrv.Handler())
	defer ts.Close()

	noRedirect := &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	s.StartWorkers(ctx)
	var wg sync.WaitGroup
	var server500s atomic.Int32

	// Concurrent staging
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 4; i++ {
			_ = s.StageCatalog(ctx)
		}
	}()
	// Concurrent reconciliation
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 4; i++ {
			_ = s.ReconcileDiskState(ctx)
		}
	}()
	// Concurrent proxy traffic (/play/*, /status, /healthz) + direct Healer events
	wg.Add(1)
	go func() {
		defer wg.Done()
		paths := []string{"/play/movie/tmdb:9001", "/play/series/tmdb:9002/1/1", "/status", "/healthz"}
		for i := 0; i < 20; i++ {
			p := paths[i%len(paths)]
			resp, err := noRedirect.Get(ts.URL + p)
			if err != nil {
				continue
			}
			if resp.StatusCode >= 500 {
				server500s.Add(1)
			}
			resp.Body.Close()
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			s.Healer().ObservePlayback(emby.PlaybackEvent{
				ItemType: "movie", ItemID: 1, TMDBID: "9001", Title: "Race Movie",
			})
		}
	}()

	wg.Wait()
	cancel()
	s.StopWorkers()
	s.Healer().WaitIdle()

	if server500s.Load() != 0 {
		t.Fatalf("expected 0 HTTP 5xx responses under concurrent stress, got %d", server500s.Load())
	}
}

func TestNoEmbyBatchFlushLogsAndHonorsCooldown(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	cfg := &models.Config{
		OutputDir:            tempDir,
		EmbyBatchSize:        1,
		EmbyEpisodeBatchSize: 10,
		EmbyBatchCooldown:    40 * time.Millisecond,
		AutoActivateCooldown: 70 * time.Millisecond,
	}
	s := NewSyncer(cfg, nil, database)

	var buf bytes.Buffer
	origWriter := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(origWriter)

	tasks := []*models.QueueItem{{ID: 1, ItemType: "movie", ItemID: 10, Action: "write_movie"}}

	start := time.Now()
	s.flushEmbyBatch(context.Background(), "movie", "01", tasks, 1, 0, 0, -1, nil, nil, nil, nil, false, true)
	elapsed := time.Since(start)
	if elapsed < 35*time.Millisecond {
		t.Fatalf("expected EmbyBatchCooldown wait >= 35ms without Emby, got %v", elapsed)
	}

	start = time.Now()
	s.flushEmbyBatch(context.Background(), "series", "02", []*models.QueueItem{{ID: 2, ItemType: "series", ItemID: 20, Action: "activate"}}, 0, 3, 0, -1, nil, nil, nil, nil, true, true)
	elapsed = time.Since(start)
	if elapsed < 65*time.Millisecond {
		t.Fatalf("expected AutoActivateCooldown wait >= 65ms without Emby, got %v", elapsed)
	}

	cfg.EmbyBatchCooldown = 0
	cfg.AutoActivateCooldown = 0
	start = time.Now()
	s.flushEmbyBatch(context.Background(), "movie", "01", tasks, 1, 0, 0, -1, nil, nil, nil, nil, false, true)
	elapsed = time.Since(start)
	if elapsed >= 30*time.Millisecond {
		t.Fatalf("expected zero cooldown to finish quickly (<30ms), got %v", elapsed)
	}

	out := buf.String()
	if !strings.Contains(out, "[Ingest] Wrote batch") {
		t.Fatalf("expected standalone batch progress log, got:\n%s", out)
	}
	if strings.Contains(out, "Emby") {
		t.Fatalf("expected no Emby wording in standalone batch flush logs, got:\n%s", out)
	}
}

func TestNoEmbyReshardLogsDoNotMentionEmbyWait(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	movieFolder := "Standalone Movie (2024) [tmdbid=5001]"
	legacyMovieDir := filepath.Join(tempDir, models.LegacyMoviesDir, movieFolder)
	if err := os.MkdirAll(legacyMovieDir, 0777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyMovieDir, movieFolder+".strm"), []byte("http://localhost:8080/play/movie/tmdb:5001\n"), 0666); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := database.UpsertMovieFromSync(db.MovieState{
		MovieID: 5001, TMDBID: "5001", Title: "Standalone Movie", Year: 2024, FolderName: movieFolder, IsActivated: true,
	}, time.Now()); err != nil {
		t.Fatal(err)
	}

	seriesFolder := "Standalone Show (2024) [tmdbid=6001]"
	legacySeriesDir := filepath.Join(tempDir, models.LegacyTVDir, seriesFolder, "Season 01")
	if err := os.MkdirAll(legacySeriesDir, 0777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacySeriesDir, "Standalone Show - S01E01.strm"), []byte("http://localhost:8080/play/series/tmdb:6001/1/1\n"), 0666); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 6001, TMDBID: "6001", Title: "Standalone Show", Year: 2024, FolderName: seriesFolder, IsActivated: true,
	}, time.Now()); err != nil {
		t.Fatal(err)
	}

	cfg := &models.Config{
		OutputDir:            tempDir,
		URL:                  "http://localhost:8080",
		EmbyBatchSize:        50,
		EmbyEpisodeBatchSize: 150,
		EmbyBatchCooldown:    0,
		ShardCount:           16,
		ShardCountExplicit:   true,
		ShardMigrateWindow:   "00:00-23:59",
		TZ:                   "UTC",
	}
	s := NewSyncer(cfg, nil, database)

	var buf bytes.Buffer
	origWriter := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(origWriter)

	s.InitializeSharding(context.Background())
	if !s.runMovieReshardCopyBatch(context.Background()) {
		t.Fatal("expected movie reshard batch to copy 1 movie")
	}
	if !s.runSeriesReshardCopyBatch(context.Background()) {
		t.Fatal("expected series reshard batch to copy 1 series")
	}
	s.flushPendingLegacyCleanup(context.Background())

	mst, err := database.GetMovieState(5001)
	if err != nil || mst == nil || mst.Shard == "" || mst.LegacyPath != "" {
		t.Fatalf("expected movie resharded and legacy cleared, got %+v (err=%v)", mst, err)
	}
	st, err := database.GetSeriesState(6001)
	if err != nil || st == nil || st.Shard == "" || st.LegacyPath != "" {
		t.Fatalf("expected series resharded and legacy cleared, got %+v (err=%v)", st, err)
	}
	if _, err := os.Stat(filepath.Join(tempDir, models.LegacyMoviesDir, movieFolder)); !os.IsNotExist(err) {
		t.Fatalf("expected legacy movie dir removed, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(tempDir, models.LegacyTVDir, seriesFolder)); !os.IsNotExist(err) {
		t.Fatalf("expected legacy series dir removed, stat err=%v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "[Reshard] Copied 1 movie(s) into shard") || !strings.Contains(out, "[Reshard] Copied 1 series") {
		t.Fatalf("expected standalone reshard copy logs, got:\n%s", out)
	}
	if !strings.Contains(out, "[Reshard] Bulk legacy cleanup removed 1 verified movie folder(s).") || !strings.Contains(out, "[Reshard] Bulk legacy cleanup removed 1 verified series folder(s).") {
		t.Fatalf("expected standalone legacy cleanup logs, got:\n%s", out)
	}
	if strings.Contains(strings.ToLower(out), "waiting for emby") {
		t.Fatalf("expected no Emby wait message in standalone reshard logs, got:\n%s", out)
	}
}

func TestNoEmbyWorkerStartupLogsAreEmbyNeutral(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	if err := database.EnqueueTaskWithSortKeyAndShard("movie", 7001, "write_movie", models.PriorityBatch, 0, ""); err != nil {
		t.Fatal(err)
	}

	cfg := &models.Config{
		OutputDir:            tempDir,
		EmbyBatchSize:        50,
		EmbyEpisodeBatchSize: 150,
		EmbyBatchCooldown:    0,
		ShardCount:           models.ShardCountDisabled,
		TZ:                   "UTC",
	}
	s := NewSyncer(cfg, nil, database)

	var buf bytes.Buffer
	origWriter := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(origWriter)

	ctx, cancel := context.WithCancel(context.Background())
	s.StartWorkers(ctx)
	time.Sleep(25 * time.Millisecond)
	cancel()
	s.StopWorkers()

	out := buf.String()
	if !strings.Contains(out, "Starting standalone disk ingestion worker") {
		t.Fatalf("expected standalone startup log, got:\n%s", out)
	}
	if !strings.Contains(out, "Standalone disk ingestion worker online") {
		t.Fatalf("expected standalone worker online log, got:\n%s", out)
	}
	if strings.Contains(out, "Coordinated Emby") || strings.Contains(out, "calculating after first scan") {
		t.Fatalf("expected no Emby wording or scan ETA placeholder, got:\n%s", out)
	}
}
