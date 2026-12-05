package syncer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"dp2strm/pkg/db"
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

	// 2. Viewer stops -> enqueues top 2 most recent (Series 3 and Series 2)
	embyActiveSession.Store(false)
	if n := s.EnqueueDripBatch(ctx); n != 2 {
		t.Fatalf("expected 2 drip tasks, got %d", n)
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
