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
	"testing"
	"time"

	"dp2strm/pkg/client"
	"dp2strm/pkg/db"
	"dp2strm/pkg/models"
)

func TestSyncerPass1AndActivation(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	// Mock Dispatcharr Server
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/vod/movies/"):
			if r.URL.Path == "/api/vod/movies/" {
				_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 1058902, "name": "Avatar (2009)", "year": 2009, "tmdb_id": "19995"}]}`))
			} else if strings.Contains(r.URL.Path, "/providers/") {
				_, _ = w.Write([]byte(`[{"id": 1, "stream_id": "1058902", "container_extension": "mkv", "category": {"id": 1, "name": "Action"}}]`))
			} else {
				_, _ = w.Write([]byte(`{"id": 1058902, "name": "Avatar (2009)", "year": 2009, "tmdb_id": "19995"}`))
			}
		case strings.HasPrefix(r.URL.Path, "/api/vod/series/"):
			if r.URL.Path == "/api/vod/series/" {
				_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 30998, "name": "Breaking Bad (2008)", "year": 2008, "tmdb_id": "1396"}]}`))
			} else if strings.Contains(r.URL.Path, "/episodes/") {
				_, _ = w.Write([]byte(`[{"id": 438365, "name": "Pilot", "season_number": 1, "episode_number": 1, "container_extension": "mkv"}]`))
			} else {
				_, _ = w.Write([]byte(`{"id": 30998, "name": "Breaking Bad (2008)", "year": 2008, "tmdb_id": "1396"}`))
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	cfg := &models.Config{
		DispatcharrURL:        ts.URL,
		APIKey:                "test-api-key",
		XCUser:                "testuser",
		XCPassword:            "testpass",
		OutputDir:             tempDir,
		URL:                   "http://localhost:8080",
		PageSize:              100,
		PageWorkers:           2,
		MaxProbeConcurrency:   2,
		CircuitBreakerEnabled: true,
	}

	c := client.NewClient(ts.URL, "test-api-key")
	s := NewSyncer(cfg, c, database)

	// 1. Run Movie Sync Pass 1
	if err := s.SyncMovies(context.Background(), false); err != nil {
		t.Fatalf("SyncMovies failed: %v", err)
	}

	movieFolder := filepath.Join(tempDir, "Movies", "Avatar (2009) [tmdbid=19995]")
	movieSTRM := filepath.Join(movieFolder, "Avatar (2009).strm")
	if _, err := os.Stat(movieSTRM); os.IsNotExist(err) {
		t.Errorf("Expected movie STRM file to exist at %s", movieSTRM)
	}

	// With EnableNFO=false: movie.nfo and tvshow.nfo should not exist
	movieNFO := filepath.Join(movieFolder, "Avatar (2009).nfo")
	if _, err := os.Stat(movieNFO); !os.IsNotExist(err) {
		t.Errorf("Expected movie NFO to not exist when EnableNFO=false")
	}

	// 2. Run Series Sync Pass 1
	if err := s.SyncSeries(context.Background(), false); err != nil {
		t.Fatalf("SyncSeries failed: %v", err)
	}

	seriesFolder := filepath.Join(tempDir, "TV Shows", "Breaking Bad (2008) [tmdbid=1396]")
	tvshowNFO := filepath.Join(seriesFolder, "tvshow.nfo")
	if _, err := os.Stat(tvshowNFO); !os.IsNotExist(err) {
		t.Errorf("Expected tvshow.nfo to not exist when EnableNFO=false")
	}

	activationSTRM := filepath.Join(seriesFolder, "Season 01", "Breaking Bad (2008) - S01E01.strm")
	activationNFO := filepath.Join(seriesFolder, "Season 01", "Breaking Bad (2008) - S01E01.nfo")

	if _, err := os.Stat(activationSTRM); os.IsNotExist(err) {
		t.Errorf("Expected Season 01 S01E01 STRM file to exist at %s", activationSTRM)
	}
	if _, err := os.Stat(activationNFO); os.IsNotExist(err) {
		t.Errorf("Expected Season 01 S01E01 NFO file to exist at %s (even when EnableNFO=false)", activationNFO)
	}

	// 3. Test Series Activation with empty directory string (should auto-resolve from SQLite state)
	_, _, err = s.PopulateActivatedSeries(context.Background(), 30998, "", "")
	if err != nil {
		t.Fatalf("PopulateActivatedSeries failed: %v", err)
	}

	episode1STRM := filepath.Join(seriesFolder, "Season 01", "Breaking Bad (2008) - S01E01.strm")
	// S01E01 STRM must exist after activation
	if _, err := os.Stat(episode1STRM); os.IsNotExist(err) {
		t.Errorf("Expected real S01E01 STRM file to exist on disk after activation")
	}

	// S01E01 activation placeholder NFO must be deleted upon activation when EnableNFO=false!
	if _, err := os.Stat(activationNFO); !os.IsNotExist(err) {
		t.Errorf("Expected Season 01 S01E01 activation placeholder NFO to be deleted upon activation when EnableNFO=false")
	}

	// 4. Test Movie Activation with empty directory string (should auto-resolve from SQLite state)
	_, _, baseTarget, err := s.PopulateActivatedMovie(context.Background(), 1058902, "", "", 0, "")
	if err != nil {
		t.Fatalf("PopulateActivatedMovie failed: %v", err)
	}
	if baseTarget == "" {
		t.Errorf("Expected valid baseTargetURL from movie activation")
	}

	// 5. Test EnableNFO=true behavior
	cfg.EnableNFO = true
	sNFO := NewSyncer(cfg, c, database)
	if err := sNFO.SyncMovies(context.Background(), false); err != nil {
		t.Fatalf("SyncMovies with EnableNFO=true failed: %v", err)
	}
	if _, err := os.Stat(movieNFO); os.IsNotExist(err) {
		t.Errorf("Expected movie NFO to exist when EnableNFO=true")
	}

	if err := sNFO.SyncSeries(context.Background(), false); err != nil {
		t.Fatalf("SyncSeries with EnableNFO=true failed: %v", err)
	}
	if _, err := os.Stat(tvshowNFO); os.IsNotExist(err) {
		t.Errorf("Expected tvshow.nfo to exist when EnableNFO=true")
	}
}

func TestSyncerCircuitBreaker(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	// Mock Server returning 429 Too Many Requests
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer ts.Close()

	cfg := &models.Config{
		DispatcharrURL:        ts.URL,
		APIKey:                "test-api-key",
		OutputDir:             tempDir,
		CircuitBreakerEnabled: true,
		PageSize:              100,
	}

	c := client.NewClient(ts.URL, "test-api-key")
	s := NewSyncer(cfg, c, database)

	_ = s.SyncMovies(context.Background(), false)
	if !s.isCircuitTripped() {
		t.Errorf("Expected circuit breaker to be tripped on 429 rate limit")
	}
}

func TestSyncSharedPassRollover(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	// Mock Server with 1 Movie and 5 Series
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if strings.HasPrefix(r.URL.Path, "/api/vod/movies/") {
			_, _ = w.Write([]byte(`{"count": 1, "results": [
				{"id": 1, "name": "Movie 1", "year": 2024, "tmdb_id": "1001"}
			]}`))
		} else if strings.HasPrefix(r.URL.Path, "/api/vod/series/") {
			_, _ = w.Write([]byte(`{"count": 5, "results": [
				{"id": 1, "name": "Series 1", "year": 2024, "tmdb_id": "2001"},
				{"id": 2, "name": "Series 2", "year": 2024, "tmdb_id": "2002"},
				{"id": 3, "name": "Series 3", "year": 2024, "tmdb_id": "2003"},
				{"id": 4, "name": "Series 4", "year": 2024, "tmdb_id": "2004"},
				{"id": 5, "name": "Series 5", "year": 2024, "tmdb_id": "2005"}
			]}`))
		}
	}))
	defer ts.Close()

	cfg := &models.Config{
		DispatcharrURL: ts.URL,
		APIKey:         "test-api-key",
		OutputDir:      tempDir,
		URL:            "http://localhost:8080",
		PageSize:       10,
		PageWorkers:    2,
		BatchSize:      4, // Total shared budget = 4 (Initial: 2 Movies, 2 Series)
	}

	c := client.NewClient(ts.URL, "test-api-key")
	s := NewSyncer(cfg, c, database)

	// Execute Shared Sync Pass:
	// Movie only has 1 available (quota is 2), so 1 unused budget rolls over to Series (Series budget = 2 + 1 = 3).
	// Total created should be 1 movie + 3 series = 4.
	if err := s.SyncSharedPass(context.Background(), false); err != nil {
		t.Fatalf("SyncSharedPass failed: %v", err)
	}

	// Verify Movie 1 was created
	movie1STRM := filepath.Join(tempDir, "Movies", "Movie 1 (2024) [tmdbid=1001]", "Movie 1 (2024).strm")
	if _, err := os.Stat(movie1STRM); os.IsNotExist(err) {
		t.Errorf("Expected Movie 1 to exist at %s", movie1STRM)
	}

	// Verify Series 1, 2, 3 were created (3 series total created due to rollover)
	for i := 1; i <= 3; i++ {
		sDir := filepath.Join(tempDir, "TV Shows", fmt.Sprintf("Series %d (2024) [tmdbid=200%d]", i, i))
		if _, err := os.Stat(sDir); os.IsNotExist(err) {
			t.Errorf("Expected Series %d to exist at %s", i, sDir)
		}
	}
}

func TestFormatDuration(t *testing.T) {
	tests := []struct {
		d        time.Duration
		expected string
	}{
		{0, "0s"},
		{-5 * time.Second, "0s"},
		{45 * time.Second, "45s"},
		{90 * time.Second, "1m 30s"},
		{2 * time.Minute, "2m"},
		{12*time.Minute + 5*time.Second, "12m 05s"},
		{1*time.Hour + 23*time.Minute + 10*time.Second, "1h 23m"},
		{2 * time.Hour, "2h"},
	}

	for _, tt := range tests {
		actual := formatDuration(tt.d)
		if actual != tt.expected {
			t.Errorf("formatDuration(%v) = %q, expected %q", tt.d, actual, tt.expected)
		}
	}
}

func TestQueueProgressSummaryAndEstimation(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	cfg := &models.Config{
		EmbyBatchSize: 30,
	}
	s := NewSyncer(cfg, nil, database)

	// 1. Initial empty state
	summary := s.GetQueueProgressSummary()
	if summary.CompletedTasks != 0 || summary.RemainingTasks != 0 || summary.TotalTasks != 0 {
		t.Errorf("Unexpected initial summary: %+v", summary)
	}
	if summary.RemainingString() != "0 tasks left" {
		t.Errorf("Expected '0 tasks left', got %q", summary.RemainingString())
	}
	if summary.EstimateString() != "Sync complete" {
		t.Errorf("Expected 'Sync complete', got %q", summary.EstimateString())
	}

	// 2. Enqueue 90 tasks (pass1 = Adds)
	for i := 1; i <= 90; i++ {
		_ = database.EnqueueTask("movie", i, "pass1", models.PriorityBatch)
	}

	summary = s.GetQueueProgressSummary()
	if summary.PendingTasks != 90 || summary.RemainingTasks != 90 || summary.TotalTasks != 90 {
		t.Errorf("Expected 90 pending tasks, got %+v", summary)
	}
	if summary.MovieAdds != 90 {
		t.Errorf("Expected 90 MovieAdds, got %d", summary.MovieAdds)
	}
	if summary.TotalMovies() != 90 {
		t.Errorf("Expected 90 TotalMovies, got %d", summary.TotalMovies())
	}
	if summary.RemainingBatches != 3 {
		t.Errorf("Expected 3 remaining batches (90 / 30), got %d", summary.RemainingBatches)
	}
	if summary.HasScanHistory {
		t.Errorf("Expected HasScanHistory to be false before any scan")
	}
	if summary.ProgressString() != "0/90 (0.0%)" {
		t.Errorf("Expected '0/90 (0.0%%%%)', got %q", summary.ProgressString())
	}
	if summary.RemainingString() != "90 task(s) remaining [90 Movies: 90 Adds] (~3 batches)" {
		t.Errorf("Expected '90 task(s) remaining [90 Movies: 90 Adds] (~3 batches)', got %q", summary.RemainingString())
	}
	if summary.EstimateString() != "Est. remaining: calculating after first scan..." {
		t.Errorf("Expected 'Est. remaining: calculating after first scan...', got %q", summary.EstimateString())
	}

	// 3. Record 1st Emby scan (30s) and 30 completed tasks
	s.recordEmbyScanDuration(30 * time.Second)
	s.progressMu.Lock()
	s.completedTasks = 30
	s.progressMu.Unlock()

	// Simulate 30 tasks popped and completed (60 remaining in DB)
	for i := 1; i <= 30; i++ {
		_ = database.MarkTaskComplete(i)
	}

	summary = s.GetQueueProgressSummary()
	if summary.CompletedTasks != 30 || summary.RemainingTasks != 60 || summary.TotalTasks != 90 {
		t.Errorf("Expected 30 completed, 60 remaining, 90 total; got %+v", summary)
	}
	if summary.ProgressPct < 33.3 || summary.ProgressPct > 33.4 {
		t.Errorf("Expected ~33.3%% progress, got %.2f%%", summary.ProgressPct)
	}
	if summary.RemainingBatches != 2 {
		t.Errorf("Expected 2 remaining batches, got %d", summary.RemainingBatches)
	}
	if !summary.HasScanHistory {
		t.Errorf("Expected HasScanHistory to be true")
	}
	if summary.AvgScanDuration != 30*time.Second {
		t.Errorf("Expected AvgScanDuration 30s, got %v", summary.AvgScanDuration)
	}
	// 2 remaining batches * 30s avg = 60s (1m)
	if summary.EstimatedDuration != 60*time.Second {
		t.Errorf("Expected EstimatedDuration 60s, got %v", summary.EstimatedDuration)
	}
	if summary.EstimateString() != "Est. remaining: ~1m (avg 30s/batch)" {
		t.Errorf("Expected 'Est. remaining: ~1m (avg 30s/batch)', got %q", summary.EstimateString())
	}

	// 4. Record 2nd Emby scan (40s) and 30 more completed tasks
	s.recordEmbyScanDuration(40 * time.Second)
	s.progressMu.Lock()
	s.completedTasks = 60
	s.progressMu.Unlock()

	for i := 31; i <= 60; i++ {
		_ = database.MarkTaskComplete(i)
	}

	summary = s.GetQueueProgressSummary()
	if summary.CompletedTasks != 60 || summary.RemainingTasks != 30 || summary.TotalTasks != 90 {
		t.Errorf("Expected 60 completed, 30 remaining, 90 total; got %+v", summary)
	}
	// Avg scan: (30s + 40s)/2 = 35s
	if summary.AvgScanDuration != 35*time.Second {
		t.Errorf("Expected AvgScanDuration 35s, got %v", summary.AvgScanDuration)
	}
	// 1 remaining batch * 35s avg = 35s
	if summary.EstimatedDuration != 35*time.Second {
		t.Errorf("Expected EstimatedDuration 35s, got %v", summary.EstimatedDuration)
	}
	if summary.EstimateString() != "Est. remaining: ~35s (avg 35s/batch)" {
		t.Errorf("Expected 'Est. remaining: ~35s (avg 35s/batch)', got %q", summary.EstimateString())
	}

	// 5. Test resetCompletedTasks (retains scan duration history for future passes)
	s.resetCompletedTasks()
	summary = s.GetQueueProgressSummary()
	if summary.CompletedTasks != 0 {
		t.Errorf("Expected CompletedTasks reset to 0, got %d", summary.CompletedTasks)
	}
	if !summary.HasScanHistory || summary.AvgScanDuration != 35*time.Second {
		t.Errorf("Expected scan history preserved after task count reset, got avg %v", summary.AvgScanDuration)
	}
}

func TestVIPActivationPauseCoordination(t *testing.T) {
	cfg := &models.Config{
		EmbyBatchSize: 30,
	}
	s := NewSyncer(cfg, nil, nil)

	if s.IsVIPActivationInProgress() {
		t.Errorf("Expected IsVIPActivationInProgress to be false initially")
	}

	ctx := context.Background()

	// 1. Acquire VIP lock for Show A
	unlockA := s.BeginVIPActivation(ctx, 1001)
	if !s.IsVIPActivationInProgress() {
		t.Errorf("Expected IsVIPActivationInProgress to be true after Show A lock")
	}

	// 2. Acquire VIP lock for Show B (concurrent activation)
	unlockB := s.BeginVIPActivation(ctx, 1002)
	if !s.IsVIPActivationInProgress() {
		t.Errorf("Expected IsVIPActivationInProgress to be true with 2 locks")
	}

	// 3. Worker trying to wait should block while activations are active
	workerUnblocked := make(chan struct{})
	go func() {
		s.WaitForVIPActivations(ctx)
		close(workerUnblocked)
	}()

	// Verify worker is still blocked
	select {
	case <-workerUnblocked:
		t.Fatalf("Worker unblocked prematurely while Show A and B are active!")
	case <-time.After(50 * time.Millisecond):
		// Expected to remain blocked
	}

	// 4. Show A finishes (Show B still in progress)
	unlockA()
	if !s.IsVIPActivationInProgress() {
		t.Errorf("Expected IsVIPActivationInProgress to be true while Show B is still active")
	}

	// Verify worker is STILL blocked
	select {
	case <-workerUnblocked:
		t.Fatalf("Worker unblocked prematurely while Show B is still active!")
	case <-time.After(50 * time.Millisecond):
		// Expected to remain blocked
	}

	// 5. Show B finishes (all activations complete)
	unlockB()
	if s.IsVIPActivationInProgress() {
		t.Errorf("Expected IsVIPActivationInProgress to be false after all locks released")
	}

	// Verify worker unblocks cleanly
	select {
	case <-workerUnblocked:
		// Success!
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("Worker failed to unblock after all VIP activation locks were released")
	}
}

func TestVIPActivationRecallsInterruptedScan(t *testing.T) {
	scanState := "Running"
	refreshTriggered := false
	var mu sync.Mutex

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch r.URL.Path {
		case "/ScheduledTasks":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Id":    "task123",
					"Key":   "RefreshLibrary",
					"Name":  "Scan media library",
					"State": scanState,
				},
			})
		case "/ScheduledTasks/Running/task123":
			if r.Method == http.MethodDelete {
				scanState = "Idle"
				w.WriteHeader(http.StatusNoContent)
			}
		case "/Library/Refresh":
			refreshTriggered = true
			scanState = "Running"
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer mockServer.Close()

	cfg := &models.Config{
		EmbyURL:    mockServer.URL,
		EmbyAPIKey: "test_key",
	}
	s := NewSyncer(cfg, nil, nil)
	ctx := context.Background()

	// 1. Acquire VIP lock while a scan is running
	unlock := s.BeginVIPActivation(ctx, 5001)

	// Verify interruptedScan was recorded
	s.activationMu.Lock()
	if !s.interruptedScan {
		t.Errorf("Expected interruptedScan to be true after stopping active scan")
	}
	s.activationMu.Unlock()

	// 2. Release VIP lock
	unlock()

	// 3. Verify scan was recalled (re-triggered) and flag was cleared
	mu.Lock()
	recalled := refreshTriggered
	mu.Unlock()

	if !recalled {
		t.Errorf("Expected global scan to be recalled after interrupted scan completed")
	}

	s.activationMu.Lock()
	if s.interruptedScan {
		t.Errorf("Expected interruptedScan to be reset to false after release")
	}
	s.activationMu.Unlock()
}

func TestReconcileDiskStateNoRedundantTasks(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "reconcile_test.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	cfg := &models.Config{
		OutputDir: tempDir,
		URL:       "http://localhost:9199",
	}
	s := NewSyncer(cfg, nil, database)

	// 1. Setup Movie in DB with legacy folder name (no TMDB ID in FolderName)
	movieID := 5001
	_ = database.UpsertInitialMovieState(movieID, "27205", "", "Inception", 2010, "Inception (2010)")

	// Create canonical directory and valid STRM on disk
	canonicalMovieFolder := filepath.Join(tempDir, "Movies", "Inception (2010) [tmdbid=27205]")
	if err := os.MkdirAll(canonicalMovieFolder, 0755); err != nil {
		t.Fatalf("Failed to create movie dir: %v", err)
	}
	movieSTRM := filepath.Join(canonicalMovieFolder, "Inception (2010).strm")
	movieURL := "http://localhost:9199/play/movie/tmdb:27205"
	if err := os.WriteFile(movieSTRM, []byte(movieURL), 0644); err != nil {
		t.Fatalf("Failed to write movie strm: %v", err)
	}

	// Create legacy duplicate movie folder without ID on disk and mark in soft delete
	legacyMovieFolder := filepath.Join(tempDir, "Movies", "Inception (2010)")
	if err := os.MkdirAll(legacyMovieFolder, 0755); err != nil {
		t.Fatalf("Failed to create legacy movie dir: %v", err)
	}
	_, _ = database.SoftDeleteItem(legacyMovieFolder, "movie")

	// 2. Setup Series in DB with legacy folder name
	seriesID := 9001
	_ = database.UpsertInitialSeriesState(seriesID, "4607", "", "Lost", 2004, "Lost (2004)")

	// Create canonical directory, Season 01, S01E01.strm, and S01E01.nfo on disk
	canonicalSeriesFolder := filepath.Join(tempDir, "TV Shows", "Lost (2004) [tmdbid=4607]")
	season1Dir := filepath.Join(canonicalSeriesFolder, "Season 01")
	if err := os.MkdirAll(season1Dir, 0755); err != nil {
		t.Fatalf("Failed to create series season1 dir: %v", err)
	}
	seriesSTRM := filepath.Join(season1Dir, "Lost - S01E01.strm")
	seriesURL := "http://localhost:9199/play/series/tmdb:4607/1/1"
	if err := os.WriteFile(seriesSTRM, []byte(seriesURL), 0644); err != nil {
		t.Fatalf("Failed to write series strm: %v", err)
	}
	seriesNFO := filepath.Join(season1Dir, "Lost - S01E01.nfo")
	nfoContent := `<episodedetails><title>⚡ Play to Activate Series</title><season>1</season><episode>1</episode><runtime>5</runtime><watched>false</watched></episodedetails>`
	if err := os.WriteFile(seriesNFO, []byte(nfoContent), 0644); err != nil {
		t.Fatalf("Failed to write series nfo: %v", err)
	}

	// Create legacy duplicate series folder without ID on disk
	legacySeriesFolder := filepath.Join(tempDir, "TV Shows", "Lost (2004)")
	if err := os.MkdirAll(legacySeriesFolder, 0755); err != nil {
		t.Fatalf("Failed to create legacy series dir: %v", err)
	}

	// 3. First Run of ReconcileDiskState:
	// Should recognize that canonical files already exist, update SQLite folder names,
	// prune legacy duplicate directories immediately from disk, and enqueue ZERO tasks!
	if err := s.ReconcileDiskState(context.Background()); err != nil {
		t.Fatalf("ReconcileDiskState failed: %v", err)
	}

	stats, err := database.GetDetailedQueueStats()
	if err != nil {
		t.Fatalf("GetDetailedQueueStats failed: %v", err)
	}
	if stats.Pending != 0 {
		t.Errorf("Expected 0 pending tasks for already valid items, got %d", stats.Pending)
	}

	// Verify database records were upgraded to canonical folder names
	mst, _ := database.GetMovieState(movieID)
	if mst.FolderName != "Inception (2010) [tmdbid=27205]" {
		t.Errorf("Expected movie folder_name to be upgraded to canonical, got %q", mst.FolderName)
	}
	sst, _ := database.GetSeriesState(seriesID)
	if sst.FolderName != "Lost (2004) [tmdbid=4607]" {
		t.Errorf("Expected series folder_name to be upgraded to canonical, got %q", sst.FolderName)
	}

	// Verify legacy duplicate folders were purged from disk immediately
	if _, err := os.Stat(legacyMovieFolder); !os.IsNotExist(err) {
		t.Errorf("Expected legacy movie folder %q to be purged from disk", legacyMovieFolder)
	}
	if _, err := os.Stat(legacySeriesFolder); !os.IsNotExist(err) {
		t.Errorf("Expected legacy series folder %q to be purged from disk", legacySeriesFolder)
	}

	// Verify soft deleted items count is 0
	pendingSoftDeletes, _ := database.GetPendingSoftDeletedCount()
	if pendingSoftDeletes != 0 {
		t.Errorf("Expected 0 pending soft deleted items, got %d", pendingSoftDeletes)
	}

	// 4. Second Run of ReconcileDiskState:
	// Should remain 0 tasks enqueued
	if err := s.ReconcileDiskState(context.Background()); err != nil {
		t.Fatalf("Second ReconcileDiskState failed: %v", err)
	}
	stats, _ = database.GetDetailedQueueStats()
	if stats.Pending != 0 {
		t.Errorf("Expected 0 pending tasks on second run, got %d", stats.Pending)
	}

	// 5. Test genuine missing file detection: Delete movie STRM and verify exactly 1 task is enqueued
	if err := os.Remove(movieSTRM); err != nil {
		t.Fatalf("Failed to remove movie STRM: %v", err)
	}
	if err := s.ReconcileDiskState(context.Background()); err != nil {
		t.Fatalf("Third ReconcileDiskState failed: %v", err)
	}
	stats, _ = database.GetDetailedQueueStats()
	if stats.Pending != 1 || stats.MovieReconciles != 1 {
		t.Errorf("Expected 1 pending MovieReconcile task after deleting STRM, got %+v", stats)
	}
}

func TestStageCatalogDeltaSafetyAndSoftDeleteLifecycle(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Failed to init DB: %v", err)
	}
	defer database.Close()

	// Seed 1 active movie in database
	movieID := 8888
	_ = database.UpsertInitialMovieState(movieID, "550", "", "Fight Club", 1999, "Fight Club (1999) [tmdbid=550]")

	// Mock server returning 502 Bad Gateway error for movies
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`<html><body>502 Bad Gateway</body></html>`))
	}))
	defer ts.Close()

	restClient := client.NewClient(ts.URL, "test-key")
	cfg := &models.Config{
		OutputDir:          tempDir,
		RetentionGraceDays: 7,
		URL:                "http://localhost:9199",
	}
	s := NewSyncer(cfg, restClient, database)

	// 1. Run StageCatalogDelta when upstream returns 502 error
	// Staging must fail safely: it must NOT mark existing movie 8888 as disappeared!
	_ = s.StageCatalogDelta(context.Background())

	softDeletedCount, _ := database.GetPendingSoftDeletedCount()
	if softDeletedCount != 0 {
		t.Fatalf("Expected 0 soft deleted items after failed fetch (safety guardrail), got %d", softDeletedCount)
	}

	// 2. Test Soft-Delete Lifecycle: Manually mark movie folder as soft deleted
	movieFolder := filepath.Join(tempDir, "Movies", "Fight Club (1999) [tmdbid=550]")
	inserted, err := database.SoftDeleteItem(movieFolder, "movie")
	if err != nil || !inserted {
		t.Fatalf("Expected movie to be newly soft-deleted: inserted=%v, err=%v", inserted, err)
	}

	// Verify ReconcileDiskState skips soft-deleted movie even if its folder/STRM does not exist on disk
	_ = s.ReconcileDiskState(context.Background())
	stats, _ := database.GetDetailedQueueStats()
	if stats.MovieReconciles != 0 {
		t.Errorf("Expected 0 MovieReconciles (soft-deleted movie must not be resurrected), got %d", stats.MovieReconciles)
	}

	// 3. Test Reappearance: When movie is re-staged by Dispatcharr, it must be removed from soft_deleted_items
	restagedMovies := []models.Movie{
		{ID: movieID, TMDBID: "550", Name: "Fight Club", Year: 1999},
	}
	if err := database.BatchStageMovies(restagedMovies); err != nil {
		t.Fatalf("BatchStageMovies failed: %v", err)
	}

	softDeletedAfterReappearance, _ := database.GetPendingSoftDeletedCount()
	if softDeletedAfterReappearance != 0 {
		t.Errorf("Expected 0 soft deleted items after movie reappeared in Dispatcharr, got %d", softDeletedAfterReappearance)
	}
}

func TestWorkerProcessUpdateEpisodesTask(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test_update_ep.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	seriesID := 5555
	// Seed active series state
	_ = database.UpsertInitialSeriesState(seriesID, "1396", "", "Breaking Bad", 2008, "Breaking Bad (2008) [tmdbid=1396]")
	_ = database.SetSeriesActivated(seriesID, "1396", "Breaking Bad")

	// Mock server returning multiple episodes for series 5555
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if strings.Contains(r.URL.Path, "/episodes/") {
			_, _ = w.Write([]byte(`[
				{"id": 1001, "name": "Pilot", "season_number": 1, "episode_number": 1, "container_extension": "mkv"},
				{"id": 1002, "name": "Cat's in the Bag...", "season_number": 1, "episode_number": 2, "container_extension": "mkv"}
			]`))
		} else {
			_, _ = w.Write([]byte(`{"id": 5555, "name": "Breaking Bad (2008)", "year": 2008, "tmdb_id": "1396"}`))
		}
	}))
	defer ts.Close()

	restClient := client.NewClient(ts.URL, "test-key")
	cfg := &models.Config{
		OutputDir: tempDir,
		URL:       "http://localhost:8080",
		XCUser:    "user",
		XCPassword: "pass",
	}
	s := NewSyncer(cfg, restClient, database)

	task := &models.QueueItem{
		ID:       1,
		ItemType: "series",
		ItemID:   seriesID,
		Action:   "update_episodes",
		Priority: models.PriorityAiring,
		Status:   "pending",
	}

	pErr, summary := s.processQueueTask(context.Background(), task)
	if pErr != nil {
		t.Fatalf("processQueueTask returned error: %v", pErr)
	}
	if summary == nil || !summary.STRMCreated {
		t.Errorf("Expected summary.STRMCreated=true for newly written episodes")
	}

	// Verify episodes exist on disk
	ep1Path := filepath.Join(tempDir, "TV Shows", "Breaking Bad (2008) [tmdbid=1396]", "Season 01", "Breaking Bad - S01E01.strm")
	ep2Path := filepath.Join(tempDir, "TV Shows", "Breaking Bad (2008) [tmdbid=1396]", "Season 01", "Breaking Bad - S01E02.strm")

	if _, err := os.Stat(ep1Path); err != nil {
		t.Errorf("Expected S01E01.strm to exist, stat err: %v", err)
	}
	if _, err := os.Stat(ep2Path); err != nil {
		t.Errorf("Expected S01E02.strm to exist, stat err: %v", err)
	}

	// Verify database was updated with refresh timestamp and count
	st, err := database.GetSeriesState(seriesID)
	if err != nil || st == nil {
		t.Fatalf("GetSeriesState failed: %v", err)
	}
	if st.LastEpisodeCount != 2 {
		t.Errorf("Expected LastEpisodeCount=2, got %d", st.LastEpisodeCount)
	}
	if st.LastRefreshedAt == nil {
		t.Errorf("Expected LastRefreshedAt to be set after update_episodes execution")
	}
}

func TestPopulateActivatedSeriesZeroEpisodesPreservesPlaceholder(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	// Mock Dispatcharr server that returns [] for /episodes/
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if strings.Contains(r.URL.Path, "/episodes/") {
			_, _ = w.Write([]byte(`[]`))
		} else {
			_, _ = w.Write([]byte(`{"id": 99999, "name": "Empty Show (2024)", "year": 2024, "tmdb_id": "99999", "episode_count": 0}`))
		}
	}))
	defer ts.Close()

	cfg := &models.Config{
		DispatcharrURL: ts.URL,
		APIKey:         "test-api-key",
		OutputDir:      tempDir,
		URL:            "http://localhost:8080",
	}

	c := client.NewClient(ts.URL, "test-api-key")
	s := NewSyncer(cfg, c, database)

	// Pre-create series state and on-disk Season 01 placeholder
	seriesID := 99999
	cleanTitle := "Empty Show"
	folderName := "Empty Show (2024) [tmdbid=99999]"
	seriesFolder := filepath.Join(tempDir, "TV Shows", folderName)
	season1Dir := filepath.Join(seriesFolder, "Season 01")
	if err := os.MkdirAll(season1Dir, 0755); err != nil {
		t.Fatalf("Failed to create season1Dir: %v", err)
	}
	placeholderSTRM := filepath.Join(season1Dir, "Empty Show - S01E01.strm")
	if err := os.WriteFile(placeholderSTRM, []byte("http://dummy"), 0644); err != nil {
		t.Fatalf("Failed to write placeholder STRM: %v", err)
	}

	_ = database.UpsertInitialSeriesState(seriesID, "99999", "", cleanTitle, 2024, folderName)

	// 1. Attempt to activate the series with 0 episodes
	_, _, err = s.PopulateActivatedSeries(context.Background(), seriesID, cleanTitle, seriesFolder)
	if err == nil {
		t.Fatalf("Expected PopulateActivatedSeries to return error for 0 episodes series")
	}

	// 2. Verify placeholder STRM still exists on disk! (Must NOT be erased)
	if _, err := os.Stat(placeholderSTRM); os.IsNotExist(err) {
		t.Errorf("Expected placeholder STRM to be preserved on disk when series has 0 episodes!")
	}
	if _, err := os.Stat(season1Dir); os.IsNotExist(err) {
		t.Errorf("Expected Season 01 directory to be preserved on disk!")
	}

	// 3. Verify SQLite is_activated is 0
	st, err := database.GetSeriesState(seriesID)
	if err != nil || st == nil {
		t.Fatalf("GetSeriesState failed: %v", err)
	}
	if st.IsActivated {
		t.Errorf("Expected series to remain unactivated in SQLite when 0 episodes upstream")
	}

	// 4. Test Self-Healing in ReconcileDiskState:
	// Simulate an empty activated series (e.g. wiped disk + is_activated=1)
	_ = database.SetSeriesActivated(seriesID, "99999", cleanTitle)
	_ = os.RemoveAll(season1Dir) // wipe season1Dir

	if err := s.ReconcileDiskState(context.Background()); err != nil {
		t.Fatalf("ReconcileDiskState failed: %v", err)
	}

	// Verify ReconcileDiskState reset is_activated to 0
	healedSt, _ := database.GetSeriesState(seriesID)
	if healedSt.IsActivated {
		t.Errorf("Expected ReconcileDiskState to reset is_activated to false for empty series")
	}

	// Execute pending reconciliation task
	task, _ := database.PopNextTask("")
	if task == nil {
		t.Fatalf("Expected reconcile_series task to be queued for empty series")
	}
	pErr, summary := s.processQueueTask(context.Background(), task)
	if pErr != nil {
		t.Fatalf("processQueueTask failed: %v", pErr)
	}
	if summary == nil || !summary.STRMCreated {
		t.Errorf("Expected summary.STRMCreated=true after healing placeholder")
	}

	// Verify placeholder was restored on disk!
	if _, err := os.Stat(placeholderSTRM); os.IsNotExist(err) {
		t.Errorf("Expected placeholder STRM to be restored on disk after reconciliation healing!")
	}
}

func TestResolveSeriesStreamVariantsFast(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test_resolve.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	// Mock Dispatcharr server that returns episodes for /episodes/
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if strings.Contains(r.URL.Path, "/episodes/") {
			_, _ = w.Write([]byte(`[
				{"id": 101, "name": "Episode One", "season_number": 1, "episode_number": 1, "container_extension": "mkv"},
				{"id": 102, "name": "Episode Two", "season_number": 1, "episode_number": 2, "container_extension": "mkv"}
			]`))
		} else {
			_, _ = w.Write([]byte(`{"id": 88888, "name": "Fast Show", "year": 2024, "tmdb_id": "88888", "episode_count": 2}`))
		}
	}))
	defer ts.Close()

	cfg := &models.Config{
		DispatcharrURL: ts.URL,
		APIKey:         "test-api-key",
		OutputDir:      tempDir,
		URL:            "http://localhost:8080",
		XCUser:         "testuser",
		XCPassword:     "testpass",
		EnableNFO:      false,
	}

	c := client.NewClient(ts.URL, "test-api-key")
	s := NewSyncer(cfg, c, database)

	seriesID := 88888
	cleanTitle := "Fast Show"
	folderName := "Fast Show (2024) [tmdbid=88888]"
	seriesFolder := filepath.Join(tempDir, "TV Shows", folderName)
	_ = database.UpsertInitialSeriesState(seriesID, "88888", "", cleanTitle, 2024, folderName)

	// 1. Run ResolveSeriesStreamVariants
	episodes, title, dir, err := s.ResolveSeriesStreamVariants(context.Background(), seriesID)
	if err != nil {
		t.Fatalf("ResolveSeriesStreamVariants failed: %v", err)
	}
	if len(episodes) != 2 {
		t.Fatalf("Expected 2 episodes, got %d", len(episodes))
	}
	if title != cleanTitle {
		t.Errorf("Expected title %q, got %q", cleanTitle, title)
	}
	if dir != seriesFolder {
		t.Errorf("Expected dir %q, got %q", seriesFolder, dir)
	}

	// 2. Verify stream variants are already in SQLite for immediate 302 redirect
	targetURL1, err := database.GetSeriesTargetURL(seriesID, 1, 1, "base")
	if err != nil || targetURL1 == "" {
		t.Errorf("Expected targetURL for S01E01 to be immediately available in DB, got %q (err: %v)", targetURL1, err)
	}
	targetURL2, err := database.GetSeriesTargetURL(seriesID, 1, 2, "base")
	if err != nil || targetURL2 == "" {
		t.Errorf("Expected targetURL for S01E02 to be immediately available in DB, got %q (err: %v)", targetURL2, err)
	}

	// 3. Verify series is marked as activated in DB
	st, err := database.GetSeriesState(seriesID)
	if err != nil || st == nil || !st.IsActivated {
		t.Errorf("Expected series to be marked as activated in DB after ResolveSeriesStreamVariants")
	}

	// 4. Verify disk files are written when PopulateActivatedSeriesDisk is called
	created, preserved, err := s.PopulateActivatedSeriesDisk(context.Background(), seriesID, title, dir, episodes)
	if err != nil {
		t.Fatalf("PopulateActivatedSeriesDisk failed: %v", err)
	}
	if created == 0 && preserved == 0 {
		t.Errorf("Expected created or preserved > 0 from PopulateActivatedSeriesDisk")
	}

	ep1STRM := filepath.Join(seriesFolder, "Season 01", "Fast Show - S01E01.strm")
	if _, err := os.Stat(ep1STRM); os.IsNotExist(err) {
		t.Errorf("Expected S01E01 STRM to exist on disk after PopulateActivatedSeriesDisk")
	}
	ep2STRM := filepath.Join(seriesFolder, "Season 01", "Fast Show - S01E02.strm")
	if _, err := os.Stat(ep2STRM); os.IsNotExist(err) {
		t.Errorf("Expected S01E02 STRM to exist on disk after PopulateActivatedSeriesDisk")
	}
}

func TestReconcileDiskStateSkipsAlreadyQueuedItems(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test_reconcile_queue.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Failed to open DB: %v", err)
	}
	defer database.Close()

	cfg := &models.Config{
		OutputDir: tempDir,
		URL:       "http://localhost:8080",
	}
	s := NewSyncer(cfg, nil, database)

	// 1. Setup movie 7001 and series 8001 in SQLite that are NOT yet written to disk and NOT in queue
	movieID := 7001
	seriesID := 8001
	_ = database.UpsertInitialMovieState(movieID, "7001", "tt7001", "Pending Movie", 2024, "Pending Movie (2024) [tmdbid=7001]")
	_ = database.UpsertInitialSeriesState(seriesID, "8001", "tt8001", "Pending Show", 2024, "Pending Show (2024) [tmdbid=8001]")

	// 2. Run ReconcileDiskState when items are not in sync_queue -> should enqueue reconcile tasks
	if err := s.ReconcileDiskState(context.Background()); err != nil {
		t.Fatalf("ReconcileDiskState failed: %v", err)
	}
	stats1, err := database.GetDetailedQueueStats()
	if err != nil {
		t.Fatalf("GetDetailedQueueStats failed: %v", err)
	}
	if stats1.MovieReconciles != 1 || stats1.SeriesReconciles != 1 {
		t.Errorf("Expected 1 movie reconcile and 1 series reconcile, got %+v", stats1)
	}

	// 3. Test DeduplicateQueue: enqueue lower-priority pass1 alongside the reconcile tasks
	_ = database.EnqueueTask("movie", movieID, "pass1", 10)
	_ = database.EnqueueTask("series", seriesID, "pass1", 10)
	pruned, err := database.DeduplicateQueue()
	if err != nil {
		t.Fatalf("DeduplicateQueue failed: %v", err)
	}
	if pruned != 2 {
		t.Errorf("Expected 2 pruned pass1 tasks, got %d", pruned)
	}

	// 4. Run ReconcileDiskState again while reconcile tasks are pending -> should NOT enqueue duplicates!
	if err := s.ReconcileDiskState(context.Background()); err != nil {
		t.Fatalf("ReconcileDiskState second run failed: %v", err)
	}
	stats2, err := database.GetDetailedQueueStats()
	if err != nil {
		t.Fatalf("GetDetailedQueueStats failed: %v", err)
	}
	if stats2.MovieReconciles != 1 || stats2.SeriesReconciles != 1 {
		t.Errorf("Expected reconcile counts to stay 1, got %+v", stats2)
	}

	// 5. Setup new movie 7002 and series 8002 that have ONLY pass1 queued
	movieID2 := 7002
	seriesID2 := 8002
	_ = database.UpsertInitialMovieState(movieID2, "7002", "tt7002", "Pass1 Movie", 2024, "Pass1 Movie (2024) [tmdbid=7002]")
	_ = database.UpsertInitialSeriesState(seriesID2, "8002", "tt8002", "Pass1 Show", 2024, "Pass1 Show (2024) [tmdbid=8002]")
	_ = database.EnqueueTask("movie", movieID2, "pass1", 10)
	_ = database.EnqueueTask("series", seriesID2, "pass1", 10)

	// 6. Run ReconcileDiskState -> should NOT enqueue reconcile tasks for items with pass1 already queued!
	if err := s.ReconcileDiskState(context.Background()); err != nil {
		t.Fatalf("ReconcileDiskState third run failed: %v", err)
	}
	stats3, err := database.GetDetailedQueueStats()
	if err != nil {
		t.Fatalf("GetDetailedQueueStats failed: %v", err)
	}
	if stats3.MovieReconciles != 1 || stats3.SeriesReconciles != 1 {
		t.Errorf("Expected reconcile counts to remain 1 (no reconcile tasks added for items with pass1), got %+v", stats3)
	}
}

func TestResolveSeriesStreamVariantsLazyUpstreamTrigger(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test_lazy.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	seriesID := 12345
	cleanTitle := "Helix"
	folderName := "Helix (2014) [tmdbid=58811]"
	_ = database.UpsertInitialSeriesState(seriesID, "58811", "", cleanTitle, 2014, folderName)

	providerInfoCalled := false
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		switch {
		case strings.Contains(r.URL.Path, "/providers/"):
			_, _ = w.Write([]byte(`[{"id": 55}]`))
		case strings.Contains(r.URL.Path, "/provider-info/"):
			providerInfoCalled = true
			_, _ = w.Write([]byte(`{"status": "ok"}`))
		case strings.Contains(r.URL.Path, "/episodes/"):
			if !providerInfoCalled {
				// Before provider-info is called, Dispatcharr has 0 episodes in local DB
				_, _ = w.Write([]byte(`[]`))
			} else {
				// After provider-info is called, Dispatcharr has synced episodes from upstream!
				_, _ = w.Write([]byte(`[
					{"id": 901, "name": "Pilot", "season_number": 1, "episode_number": 1, "container_extension": "mkv"},
					{"id": 902, "name": "Vector", "season_number": 1, "episode_number": 2, "container_extension": "mkv"}
				]`))
			}
		default:
			_, _ = w.Write([]byte(`{"id": 12345, "name": "Helix", "year": 2014, "tmdb_id": "58811"}`))
		}
	}))
	defer ts.Close()

	cfg := &models.Config{
		DispatcharrURL: ts.URL,
		APIKey:         "test-key",
		OutputDir:      tempDir,
		URL:            "http://localhost:8080",
		XCUser:         "testuser",
		XCPassword:     "testpass",
	}
	c := client.NewClient(ts.URL, "test-key")
	s := NewSyncer(cfg, c, database)

	episodes, title, dir, err := s.ResolveSeriesStreamVariants(context.Background(), seriesID)
	if err != nil {
		t.Fatalf("ResolveSeriesStreamVariants failed: %v", err)
	}

	if !providerInfoCalled {
		t.Errorf("Expected provider-info to be triggered when initial episodes list was empty!")
	}
	if len(episodes) != 2 {
		t.Fatalf("Expected 2 episodes after lazy fetch, got %d", len(episodes))
	}
	if title != cleanTitle {
		t.Errorf("Expected title %q, got %q", cleanTitle, title)
	}
	if dir != filepath.Join(tempDir, "TV Shows", folderName) {
		t.Errorf("Unexpected dir: %s", dir)
	}

	// Verify stream variants are saved in DB
	target1, _ := database.GetSeriesTargetURL(seriesID, 1, 1, "base")
	if target1 == "" {
		t.Errorf("Expected S01E01 stream target to be saved in DB!")
	}
	target2, _ := database.GetSeriesTargetURL(seriesID, 1, 2, "base")
	if target2 == "" {
		t.Errorf("Expected S01E02 stream target to be saved in DB!")
	}

	// Verify series is marked activated
	st, _ := database.GetSeriesState(seriesID)
	if st == nil || !st.IsActivated {
		t.Errorf("Expected series to be marked as activated in DB!")
	}
}

func TestRefreshSeriesUpstream(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test_refresh.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	seriesID := 9901
	cleanTitle := "Dark Matter"
	folderName := "Dark Matter (2024) [tmdbid=1234]"
	_ = database.UpsertInitialSeriesState(seriesID, "1234", "", cleanTitle, 2024, folderName)
	_ = database.SetSeriesActivated(seriesID, "1234", cleanTitle)

	providerInfoCalled := false
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		switch {
		case strings.Contains(r.URL.Path, "/providers/"):
			_, _ = w.Write([]byte(`[{"id": 42}]`))
		case strings.Contains(r.URL.Path, "/provider-info/"):
			providerInfoCalled = true
			if r.URL.Query().Get("include_episodes") != "true" {
				t.Errorf("Expected include_episodes=true query param")
			}
			_, _ = w.Write([]byte(`{"status": "ok"}`))
		case strings.Contains(r.URL.Path, "/episodes/"):
			_, _ = w.Write([]byte(`[
				{"id": 101, "name": "Episode 1", "season_number": 1, "episode_number": 1, "container_extension": "mkv"},
				{"id": 102, "name": "Episode 2", "season_number": 1, "episode_number": 2, "container_extension": "mkv"}
			]`))
		default:
			_, _ = w.Write([]byte(`{"id": 9901, "name": "Dark Matter", "year": 2024, "tmdb_id": "1234"}`))
		}
	}))
	defer ts.Close()

	cfg := &models.Config{
		DispatcharrURL:              ts.URL,
		APIKey:                      "test-key",
		OutputDir:                   tempDir,
		URL:                         "http://localhost:8080",
		ActiveSeriesRefreshInterval: 4 * time.Hour,
	}
	c := client.NewClient(ts.URL, "test-key")
	s := NewSyncer(cfg, c, database)

	created, err := s.RefreshSeriesUpstream(context.Background(), seriesID)
	if err != nil {
		t.Fatalf("RefreshSeriesUpstream failed: %v", err)
	}
	if !providerInfoCalled {
		t.Errorf("Expected provider-info to be called")
	}
	if created != 2 {
		t.Errorf("Expected 2 episodes created, got %d", created)
	}

	// Verify strm files on disk
	ep1 := filepath.Join(tempDir, "TV Shows", folderName, "Season 01", "Dark Matter - S01E01.strm")
	if _, err := os.Stat(ep1); os.IsNotExist(err) {
		t.Errorf("Expected S01E01 to exist on disk")
	}
	ep2 := filepath.Join(tempDir, "TV Shows", folderName, "Season 01", "Dark Matter - S01E02.strm")
	if _, err := os.Stat(ep2); os.IsNotExist(err) {
		t.Errorf("Expected S01E02 to exist on disk")
	}

	// Verify DB state updated
	st, _ := database.GetSeriesState(seriesID)
	if st == nil {
		t.Fatalf("Expected series state to exist in DB")
	}
	if st.LastEpisodeCount != 2 {
		t.Errorf("Expected LastEpisodeCount=2, got %d", st.LastEpisodeCount)
	}
	if st.LastRefreshedAt == nil {
		t.Errorf("Expected LastRefreshedAt to be set")
	}
}

func TestStageCatalogDeltaActiveSeriesSweep(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test_sweep.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	// Series 9901: Activated, last refreshed 5 hours ago -> DUE
	_ = database.UpsertInitialSeriesState(9901, "1234", "", "Dark Matter", 2024, "Dark Matter (2024) [tmdbid=1234]")
	_ = database.SetSeriesActivated(9901, "1234", "Dark Matter")
	fiveHoursAgo := time.Now().Add(-5 * time.Hour)
	_ = database.SetSeriesLastRefreshedForTest(9901, fiveHoursAgo)

	// Series 9902: Activated, last refreshed 10 minutes ago -> NOT DUE
	_ = database.UpsertInitialSeriesState(9902, "5678", "", "Recent Show", 2024, "Recent Show (2024) [tmdbid=5678]")
	_ = database.SetSeriesActivated(9902, "5678", "Recent Show")
	tenMinutesAgo := time.Now().Add(-10 * time.Minute)
	_ = database.SetSeriesLastRefreshedForTest(9902, tenMinutesAgo)

	// Series 9903: Not activated -> NOT DUE
	_ = database.UpsertInitialSeriesState(9903, "9012", "", "Unactivated Show", 2024, "Unactivated Show (2024) [tmdbid=9012]")

	probedSeriesIDs := make(map[string]bool)
	var mu sync.Mutex

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		mu.Lock()
		defer mu.Unlock()

		switch {
		case strings.Contains(r.URL.Path, "/providers/"):
			_, _ = w.Write([]byte(`[{"id": 1}]`))
		case strings.Contains(r.URL.Path, "/provider-info/"):
			for _, idStr := range []string{"9901", "9902", "9903"} {
				if strings.Contains(r.URL.Path, "/series/"+idStr+"/") {
					probedSeriesIDs[idStr] = true
				}
			}
			_, _ = w.Write([]byte(`{"status": "ok"}`))
		case strings.Contains(r.URL.Path, "/episodes/"):
			_, _ = w.Write([]byte(`[
				{"id": 1, "name": "Episode 1", "season_number": 1, "episode_number": 1, "container_extension": "mkv"}
			]`))
		case strings.Contains(r.URL.Path, "/movies/"):
			_, _ = w.Write([]byte(`{"count": 0, "next": null, "previous": null, "results": []}`))
		case strings.Contains(r.URL.Path, "/series/"):
			_, _ = w.Write([]byte(`{"count": 0, "next": null, "previous": null, "results": []}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer ts.Close()

	cfg := &models.Config{
		DispatcharrURL:              ts.URL,
		APIKey:                      "test-key",
		OutputDir:                   tempDir,
		URL:                         "http://localhost:8080",
		ActiveSeriesRefreshInterval: 4 * time.Hour,
	}
	c := client.NewClient(ts.URL, "test-key")
	s := NewSyncer(cfg, c, database)

	err = s.StageCatalogDelta(context.Background())
	if err != nil {
		t.Fatalf("StageCatalogDelta failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	if !probedSeriesIDs["9901"] {
		t.Errorf("Expected Series 9901 (due for refresh) to be probed")
	}
	if probedSeriesIDs["9902"] {
		t.Errorf("Series 9902 (recently refreshed) should NOT have been probed")
	}
	if probedSeriesIDs["9903"] {
		t.Errorf("Series 9903 (not activated) should NOT have been probed")
	}
}

func TestVODStreamProxyTargetURLNoAPIKey(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test_vod_url.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	episodeUUID := "ep-uuid-12345"
	movieUUID := "mov-uuid-67890"

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		switch {
		case strings.Contains(r.URL.Path, "/episodes/"):
			_, _ = w.Write([]byte(fmt.Sprintf(`[
				{"id": 501, "name": "Episode One", "season_number": 1, "episode_number": 1, "container_extension": "mkv", "uuid": "%s"}
			]`, episodeUUID)))
		case strings.HasPrefix(r.URL.Path, "/api/vod/series/"):
			_, _ = w.Write([]byte(`{"id": 5001, "name": "Test Series", "year": 2024, "tmdb_id": "5001", "episode_count": 1}`))
		case strings.Contains(r.URL.Path, "/providers/"):
			_, _ = w.Write([]byte(`[{"id": 1, "stream_id": "6001", "container_extension": "mkv", "category": {"id": 1, "name": "Action"}}]`))
		case strings.HasPrefix(r.URL.Path, "/api/vod/movies/"):
			_, _ = w.Write([]byte(fmt.Sprintf(`{"id": 6001, "name": "Test Movie", "year": 2024, "tmdb_id": "6001", "uuid": "%s"}`, movieUUID)))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	cfg := &models.Config{
		DispatcharrURL: ts.URL,
		APIKey:         "secret-api-key",
		XCUser:         "testuser",
		XCPassword:     "testpass",
		OutputDir:      tempDir,
		URL:            "http://localhost:8080",
	}

	c := client.NewClient(ts.URL, cfg.APIKey)
	s := NewSyncer(cfg, c, database)

	// 1. Test Series Episode Target URL
	seriesID := 5001
	_ = database.UpsertInitialSeriesState(seriesID, "5001", "", "Test Series", 2024, "Test Series (2024)")
	_, _, _, err = s.ResolveSeriesStreamVariants(context.Background(), seriesID)
	if err != nil {
		t.Fatalf("ResolveSeriesStreamVariants failed: %v", err)
	}

	targetSeriesURL, err := database.GetSeriesTargetURL(seriesID, 1, 1, "base")
	if err != nil {
		t.Fatalf("GetSeriesTargetURL failed: %v", err)
	}
	expectedSeriesURL := fmt.Sprintf("%s/proxy/vod/episode/%s", ts.URL, episodeUUID)
	if targetSeriesURL != expectedSeriesURL {
		t.Errorf("Expected series target URL %q, got %q", expectedSeriesURL, targetSeriesURL)
	}
	if strings.Contains(targetSeriesURL, "api_key=") {
		t.Errorf("Series target URL must not contain api_key: %s", targetSeriesURL)
	}

	// 2. Test Movie Target URL
	movieID := 6001
	_ = database.UpsertInitialMovieState(movieID, "6001", "", "Test Movie", 2024, "Test Movie (2024)")
	_, _, baseTarget, err := s.PopulateActivatedMovie(context.Background(), movieID, "Test Movie", "", 2024, "6001")
	if err != nil {
		t.Fatalf("PopulateActivatedMovie failed: %v", err)
	}
	expectedMovieURL := fmt.Sprintf("%s/proxy/vod/movie/%s", ts.URL, movieUUID)
	if baseTarget != expectedMovieURL {
		t.Errorf("Expected movie base target URL %q, got %q", expectedMovieURL, baseTarget)
	}
	if strings.Contains(baseTarget, "api_key=") {
		t.Errorf("Movie base target URL must not contain api_key: %s", baseTarget)
	}

	targetMovieURL, err := database.GetMovieTargetURL(movieID, "base")
	if err != nil {
		t.Fatalf("GetMovieTargetURL failed: %v", err)
	}
	if targetMovieURL != expectedMovieURL {
		t.Errorf("Expected movie target URL in DB %q, got %q", expectedMovieURL, targetMovieURL)
	}
	if strings.Contains(targetMovieURL, "api_key=") {
		t.Errorf("Movie target URL in DB must not contain api_key: %s", targetMovieURL)
	}
}

func TestAdultContentFilter(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	// Mock Dispatcharr Server
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		switch {
		case r.URL.Path == "/api/vod/categories/":
			// Returns categories including adult categories
			_, _ = w.Write([]byte(`[
				{"id": 1, "name": "Action Movies", "category_type": "movie"},
				{"id": 2, "name": "Adult 18+", "category_type": "movie"},
				{"id": 3, "name": "XXX Uncensored Shows", "category_type": "series"}
			]`))
		case r.URL.Path == "/api/vod/movies/":
			catQuery := r.URL.Query().Get("category")
			if catQuery == "Adult 18+" {
				// Category item IDs query from refreshExcludedContentGroups
				_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 999}]}`))
				return
			}
			// Regular movies page scan
			// Note: "XXX State of the Union" (ID 202) has "XXX" in title but belongs to normal Action group
			// so it must NOT be excluded by the group filter!
			_, _ = w.Write([]byte(`{"count": 4, "results": [
				{"id": 101, "name": "Family Adventure", "year": 2024, "tmdb_id": "101", "genre": "Family"},
				{"id": 202, "name": "XXX State of the Union", "year": 2024, "tmdb_id": "202", "genre": "Action"},
				{"id": 303, "name": "Flagged Adult Film", "year": 2024, "tmdb_id": "303", "genre": "Drama", "is_adult": true},
				{"id": 999, "name": "Adult Group Film", "year": 2024, "tmdb_id": "999", "genre": "Drama"}
			]}`))
		case r.URL.Path == "/api/vod/series/":
			catQuery := r.URL.Query().Get("category")
			if catQuery == "XXX Uncensored Shows" {
				// Category item IDs query from refreshExcludedContentGroups
				_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 602}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"count": 2, "results": [
				{"id": 501, "name": "Regular Drama Series", "year": 2024, "tmdb_id": "501", "genre": "Drama"},
				{"id": 602, "name": "Late Night Adult Series", "year": 2024, "tmdb_id": "602", "genre": "Drama"}
			]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	// Pre-create an adult group movie folder on disk and DB to verify purge
	prePurgeFolder := "Adult Group Film (2024) [tmdbid=999]"
	prePurgePath := filepath.Join(tempDir, "Movies", prePurgeFolder)
	if err := os.MkdirAll(prePurgePath, 0755); err != nil {
		t.Fatalf("Failed to create pre-existing adult dir: %v", err)
	}
	_ = os.WriteFile(filepath.Join(prePurgePath, "dummy.strm"), []byte("dummy"), 0644)
	_ = database.UpsertInitialMovieState(999, "999", "", "Adult Group Film", 2024, prePurgeFolder)

	// Also pre-create an adult series folder on disk and DB
	prePurgeSeriesFolder := "Late Night Adult Series (2024) [tmdbid=602]"
	prePurgeSeriesPath := filepath.Join(tempDir, "TV Shows", prePurgeSeriesFolder)
	if err := os.MkdirAll(prePurgeSeriesPath, 0755); err != nil {
		t.Fatalf("Failed to create pre-existing adult series dir: %v", err)
	}
	_ = os.WriteFile(filepath.Join(prePurgeSeriesPath, "dummy.strm"), []byte("dummy"), 0644)
	_ = database.UpsertInitialSeriesState(602, "602", "", "Late Night Adult Series", 2024, prePurgeSeriesFolder)

	// Config with default adult filtering (disabled)
	cfg := &models.Config{
		DispatcharrURL:        ts.URL,
		APIKey:                "test-api-key",
		OutputDir:             tempDir,
		URL:                   "http://localhost:8080",
		PageSize:              50,
		PageWorkers:           2,
		CircuitBreakerEnabled: true,
		AdultContent:          "disabled",
		AdultGroupFilter:      []string{"18+", "adult", "porn", "xxx", "nutflix"},
	}

	c := client.NewClient(ts.URL, "test-api-key")
	s := NewSyncer(cfg, c, database)

	// 1. Sync movies
	if err := s.SyncMovies(context.Background(), false); err != nil {
		t.Fatalf("SyncMovies failed: %v", err)
	}

	// Movie 101 should exist
	movie101Folder := filepath.Join(tempDir, "Movies", "Family Adventure (2024) [tmdbid=101]")
	if _, err := os.Stat(filepath.Join(movie101Folder, "Family Adventure (2024).strm")); os.IsNotExist(err) {
		t.Errorf("Expected allowed movie 101 STRM to exist")
	}

	// Movie 202 ("XXX State of the Union") must exist because its group is NOT adult!
	movie202Folder := filepath.Join(tempDir, "Movies", "XXX State of the Union (2024) [tmdbid=202]")
	if _, err := os.Stat(filepath.Join(movie202Folder, "XXX State of the Union (2024).strm")); os.IsNotExist(err) {
		t.Errorf("Expected movie 202 with 'XXX' in title to exist since it is in non-adult group")
	}

	// Adult movies (303 = is_adult flag, 999 = adult group) should NOT exist
	entries, err := os.ReadDir(filepath.Join(tempDir, "Movies"))
	if err != nil {
		t.Fatalf("Failed to read Movies dir: %v", err)
	}
	for _, entry := range entries {
		for _, adultTmdb := range []string{"303", "999"} {
			if strings.Contains(entry.Name(), fmt.Sprintf("[tmdbid=%s]", adultTmdb)) {
				t.Errorf("Expected adult movie with tmdbid %s to be skipped or purged, found: %s", adultTmdb, entry.Name())
			}
		}
	}

	// Pre-existing folder for 999 should be purged from disk and DB
	if _, err := os.Stat(prePurgePath); !os.IsNotExist(err) {
		t.Errorf("Expected pre-existing adult movie directory %s to be purged", prePurgePath)
	}
	if st, _ := database.GetMovieState(999); st != nil {
		t.Errorf("Expected adult movie 999 DB state to be removed, got: %+v", st)
	}

	// 2. Sync series
	if err := s.SyncSeries(context.Background(), false); err != nil {
		t.Fatalf("SyncSeries failed: %v", err)
	}

	// Series 501 should exist
	series501Folder := filepath.Join(tempDir, "TV Shows", "Regular Drama Series (2024) [tmdbid=501]")
	if _, err := os.Stat(filepath.Join(series501Folder, "Season 01", "Regular Drama Series - S01E01.strm")); os.IsNotExist(err) {
		t.Errorf("Expected allowed series 501 STRM to exist")
	}

	// Pre-existing adult group series 602 should be purged from disk and DB
	if _, err := os.Stat(prePurgeSeriesPath); !os.IsNotExist(err) {
		t.Errorf("Expected pre-existing adult series directory %s to be purged", prePurgeSeriesPath)
	}
	if st, _ := database.GetSeriesState(602); st != nil {
		t.Errorf("Expected adult series 602 DB state to be removed, got: %+v", st)
	}
}

func TestAdultContentEnabled(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := filepath.Join(tempDir, "test.db")
	database, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("Open DB failed: %v", err)
	}
	defer database.Close()

	// Mock Dispatcharr Server
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		switch {
		case r.URL.Path == "/api/vod/categories/":
			_, _ = w.Write([]byte(`[{"id": 1, "name": "Adult 18+", "category_type": "movie"}]`))
		case r.URL.Path == "/api/vod/movies/":
			_, _ = w.Write([]byte(`{"count": 2, "results": [
				{"id": 101, "name": "Family Adventure", "year": 2024, "tmdb_id": "101", "genre": "Family"},
				{"id": 999, "name": "Adult Group Film", "year": 2024, "tmdb_id": "999", "genre": "Drama", "is_adult": true}
			]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	// Config with AdultContent: "enabled"
	cfg := &models.Config{
		DispatcharrURL:        ts.URL,
		APIKey:                "test-api-key",
		OutputDir:             tempDir,
		URL:                   "http://localhost:8080",
		PageSize:              50,
		PageWorkers:           2,
		CircuitBreakerEnabled: true,
		AdultContent:          "enabled",
		AdultGroupFilter:      []string{"18+", "adult", "porn", "xxx", "nutflix"},
	}

	c := client.NewClient(ts.URL, "test-api-key")
	s := NewSyncer(cfg, c, database)

	if err := s.SyncMovies(context.Background(), false); err != nil {
		t.Fatalf("SyncMovies failed: %v", err)
	}

	// Both movies should exist when adult content is enabled
	movie101Folder := filepath.Join(tempDir, "Movies", "Family Adventure (2024) [tmdbid=101]")
	if _, err := os.Stat(filepath.Join(movie101Folder, "Family Adventure (2024).strm")); os.IsNotExist(err) {
		t.Errorf("Expected movie 101 STRM to exist")
	}

	movie999Folder := filepath.Join(tempDir, "Movies", "Adult Group Film (2024) [tmdbid=999]")
	if _, err := os.Stat(filepath.Join(movie999Folder, "Adult Group Film (2024).strm")); os.IsNotExist(err) {
		t.Errorf("Expected adult movie 999 STRM to exist when AdultContent is enabled")
	}
}

func TestStageCatalogDeltaActivatedMovieSoftDeleteAndRediscovery(t *testing.T) {
	tempDir := t.TempDir()
	database, err := db.Open(filepath.Join(tempDir, "test_rediscovery.db"))
	if err != nil {
		t.Fatalf("Failed to open DB: %v", err)
	}
	defer database.Close()

	// Seed activated movie 1447440 and activated series 9001
	_ = database.UpsertInitialMovieState(1447440, "1153576", "", "Street Fighter", 2026, "Street Fighter (2026) [tmdbid=1153576]")
	_ = database.SetMovieActivated(1447440, "1153576", "Street Fighter")
	_ = database.SaveStreamVariant(&db.StreamVariant{
		ItemID: 1447440, ItemType: "movie", VariantKey: "base", TargetURL: "http://dispatcharr/proxy/vod/movie/old-uuid", StreamID: "349525",
	})
	_ = database.UpsertInitialSeriesState(9001, "99001", "", "Missing Show", 2026, "Missing Show (2026) [tmdbid=99001]")
	_ = database.SetSeriesActivated(9001, "99001", "Missing Show")

	mode := "missing"
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/vod/movies/" && r.URL.Query().Get("search") != "":
			if mode == "missing" {
				_, _ = w.Write([]byte(`{"count": 0, "results": []}`))
				return
			}
			_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 1500000, "name": "Street Fighter", "year": 2026, "tmdb_id": "1153576", "uuid": "new-uuid"}]}`))
		case r.URL.Path == "/api/vod/movies/":
			_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 1, "name": "Other Film", "year": 2024, "tmdb_id": "1"}]}`))
		case r.URL.Path == "/api/vod/series/":
			_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 2, "name": "Other Show", "year": 2024, "tmdb_id": "2"}]}`))
		case r.URL.Path == "/api/vod/movies/1447440/":
			w.WriteHeader(http.StatusNotFound)
		case r.URL.Path == "/api/vod/movies/1500000/":
			_, _ = w.Write([]byte(`{"id": 1500000, "name": "Street Fighter", "year": 2026, "tmdb_id": "1153576", "uuid": "new-uuid"}`))
		case r.URL.Path == "/api/vod/movies/1500000/providers/":
			_, _ = w.Write([]byte(`[{"id": 10, "stream_id": "888", "container_extension": "mkv"}]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	cfg := &models.Config{
		DispatcharrURL:     ts.URL,
		APIKey:             "test-key",
		OutputDir:          tempDir,
		RetentionGraceDays: 7,
		URL:                "http://localhost:9199",
	}
	s := NewSyncer(cfg, client.NewClient(ts.URL, "test-key"), database)

	// 1. Catalog delta marks missing activated movie & series as soft-deleted while keeping is_activated=1
	if err := s.StageCatalogDelta(context.Background()); err != nil {
		t.Fatalf("StageCatalogDelta failed: %v", err)
	}
	if sd, _ := database.IsMovieSoftDeleted(1447440); !sd {
		t.Fatalf("Expected movie 1447440 to be soft-deleted")
	}
	if mst, _ := database.GetMovieState(1447440); mst == nil || !mst.IsActivated {
		t.Fatalf("Expected movie 1447440 to preserve is_activated=1 during grace window, got %+v", mst)
	}
	// Soft-deleted activated series must be excluded from upstream refresh sweeps
	due, _ := database.GetActivatedSeriesDueForRefresh(1 * time.Minute)
	for _, id := range due {
		if id == 9001 {
			t.Errorf("Soft-deleted series 9001 should not be returned by GetActivatedSeriesDueForRefresh")
		}
	}

	// 2. While still missing upstream, RediscoverAndActivateMovie fails cleanly and preserves soft_deleted_items
	if _, _, rErr := s.RediscoverAndActivateMovie(context.Background(), 1447440); rErr == nil {
		t.Errorf("Expected RediscoverAndActivateMovie to fail when movie is missing upstream")
	}
	if sd, _ := database.IsMovieSoftDeleted(1447440); !sd {
		t.Errorf("Expected movie 1447440 to remain in soft_deleted_items while missing")
	}

	// 3. Movie reappears in Dispatcharr under new ID 1500000 -> RediscoverAndActivateMovie migrates state, variants, and clears soft_deleted_items
	mode = "reappeared"
	newID, targetURL, rErr := s.RediscoverAndActivateMovie(context.Background(), 1447440)
	if rErr != nil {
		t.Fatalf("Expected RediscoverAndActivateMovie to succeed after reappearance, got err: %v", rErr)
	}
	if newID != 1500000 || !strings.Contains(targetURL, "new-uuid") {
		t.Errorf("Expected resolved ID 1500000 and new-uuid targetURL, got (%d, %q)", newID, targetURL)
	}
	if oldSt, _ := database.GetMovieState(1447440); oldSt != nil {
		t.Errorf("Expected old movie_state 1447440 to be superseded")
	}
	if newSt, _ := database.GetMovieState(1500000); newSt == nil || !newSt.IsActivated {
		t.Errorf("Expected new movie_state 1500000 to be activated, got %+v", newSt)
	}
	if sd, _ := database.IsMovieSoftDeleted(1500000); sd {
		t.Errorf("Expected rediscovered movie 1500000 to be cleared from soft_deleted_items")
	}
}

func TestTieredRemovalAtomicVsCooldown(t *testing.T) {
	// 1. Confirmed 404 on single missing movie -> Tier 1 immediate purge (bypasses cooldown)
	t.Run("AtomicConfirmed404BypassesCooldown", func(t *testing.T) {
		tempDir := t.TempDir()
		database, err := db.Open(filepath.Join(tempDir, "atomic_404.db"))
		if err != nil {
			t.Fatalf("Open DB failed: %v", err)
		}
		defer database.Close()

		movieFolder := filepath.Join(tempDir, "Movies", "Gone Film (2026) [tmdbid=111]")
		_ = os.MkdirAll(movieFolder, 0755)
		_ = os.WriteFile(filepath.Join(movieFolder, "Gone Film (2026).strm"), []byte("http://localhost:9199/play/movie/tmdb:111"), 0644)

		_ = database.UpsertInitialMovieState(101, "111", "", "Gone Film", 2026, "Gone Film (2026) [tmdbid=111]")
		_ = database.SetMovieActivated(101, "111", "Gone Film")
		_ = database.SaveStreamVariant(&db.StreamVariant{ItemID: 101, ItemType: "movie", VariantKey: "base", TargetURL: "http://dispatcharr/101"})

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/api/vod/movies/" && r.URL.Query().Get("search") != "":
				_, _ = w.Write([]byte(`{"count": 0, "results": []}`))
			case r.URL.Path == "/api/vod/movies/":
				_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 999, "name": "Keep Film", "year": 2026, "tmdb_id": "999"}]}`))
			case r.URL.Path == "/api/vod/series/":
				_, _ = w.Write([]byte(`{"count": 0, "results": []}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ts.Close()

		cfg := &models.Config{
			DispatcharrURL:       ts.URL,
			OutputDir:            tempDir,
			RetentionGraceDays:   7,
			AtomicDeleteMaxItems: 5,
			AtomicDeleteMaxPct:   1.0,
			AtomicDeleteDailyCap: 10,
		}
		s := NewSyncer(cfg, client.NewClient(ts.URL, "k"), database)
		if err := s.StageCatalogDelta(context.Background()); err != nil {
			t.Fatalf("StageCatalogDelta failed: %v", err)
		}

		if _, statErr := os.Stat(movieFolder); !os.IsNotExist(statErr) {
			t.Errorf("Expected movie folder to be hard-deleted immediately on confirmed 404")
		}
		if st, _ := database.GetMovieState(101); st != nil {
			t.Errorf("Expected movie_state 101 to be deleted, got %+v", st)
		}
		if vars, _ := database.GetMovieStreamVariants(101); len(vars) != 0 {
			t.Errorf("Expected stream_variants 101 to be deleted, got %d", len(vars))
		}
		if cnt, _ := database.GetPendingSoftDeletedCount(); cnt != 0 {
			t.Errorf("Expected 0 soft_deleted_items after confirmed atomic purge, got %d", cnt)
		}
		if auditCnt, _ := database.GetRecentAtomicRemovalCount(24 * time.Hour); auditCnt != 1 {
			t.Errorf("Expected 1 atomic removal recorded, got %d", auditCnt)
		}
	})

	// 2. Single missing movie returns 200 on FetchSingleMovie (pagination drift) -> healed, NOT deleted
	t.Run("PaginationDriftHealedOnSingleLookup", func(t *testing.T) {
		tempDir := t.TempDir()
		database, err := db.Open(filepath.Join(tempDir, "drift.db"))
		if err != nil {
			t.Fatalf("Open DB failed: %v", err)
		}
		defer database.Close()

		movieFolder := filepath.Join(tempDir, "Movies", "Drifted Film (2026) [tmdbid=222]")
		_ = os.MkdirAll(movieFolder, 0755)
		_ = database.UpsertInitialMovieState(201, "222", "", "Drifted Film", 2026, "Drifted Film (2026) [tmdbid=222]")
		_ = database.SetMovieActivated(201, "222", "Drifted Film")

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/vod/movies/":
				_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 999, "name": "Keep Film", "year": 2026, "tmdb_id": "999"}]}`))
			case "/api/vod/series/":
				_, _ = w.Write([]byte(`{"count": 0, "results": []}`))
			case "/api/vod/movies/201/":
				_, _ = w.Write([]byte(`{"id": 201, "name": "Drifted Film", "year": 2026, "tmdb_id": "222"}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ts.Close()

		cfg := &models.Config{
			DispatcharrURL:       ts.URL,
			OutputDir:            tempDir,
			RetentionGraceDays:   7,
			AtomicDeleteMaxItems: 5,
		}
		s := NewSyncer(cfg, client.NewClient(ts.URL, "k"), database)
		_ = s.StageCatalogDelta(context.Background())

		if _, statErr := os.Stat(movieFolder); os.IsNotExist(statErr) {
			t.Errorf("Expected movie folder to remain on disk after pagination drift heal")
		}
		if st, _ := database.GetMovieState(201); st == nil || !st.IsActivated {
			t.Errorf("Expected movie_state 201 to remain activated, got %+v", st)
		}
		if cnt, _ := database.GetPendingSoftDeletedCount(); cnt != 0 {
			t.Errorf("Expected 0 soft_deleted_items, got %d", cnt)
		}
	})

	// 3. Transient 502 error on FetchSingleMovie -> falls back to Tier 2 grace period
	t.Run("TransientAPIErrorFallsBackToGracePeriod", func(t *testing.T) {
		tempDir := t.TempDir()
		database, err := db.Open(filepath.Join(tempDir, "transient.db"))
		if err != nil {
			t.Fatalf("Open DB failed: %v", err)
		}
		defer database.Close()

		movieFolder := filepath.Join(tempDir, "Movies", "Glitch Film (2026) [tmdbid=333]")
		_ = os.MkdirAll(movieFolder, 0755)
		_ = database.UpsertInitialMovieState(301, "333", "", "Glitch Film", 2026, "Glitch Film (2026) [tmdbid=333]")

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/vod/movies/":
				_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 999, "name": "Keep Film", "year": 2026, "tmdb_id": "999"}]}`))
			case "/api/vod/series/":
				_, _ = w.Write([]byte(`{"count": 0, "results": []}`))
			case "/api/vod/movies/301/":
				w.WriteHeader(http.StatusBadGateway)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ts.Close()

		cfg := &models.Config{
			DispatcharrURL:       ts.URL,
			OutputDir:            tempDir,
			RetentionGraceDays:   7,
			AtomicDeleteMaxItems: 5,
		}
		s := NewSyncer(cfg, client.NewClient(ts.URL, "k"), database)
		_ = s.StageCatalogDelta(context.Background())

		if _, statErr := os.Stat(movieFolder); os.IsNotExist(statErr) {
			t.Errorf("Expected movie folder to remain on disk during grace fallback")
		}
		if cnt, _ := database.GetPendingSoftDeletedCount(); cnt != 1 {
			t.Errorf("Expected 1 soft_deleted_item on 502 fallback, got %d", cnt)
		}
	})

	// 4. Bulk removal exceeding AtomicDeleteMaxItems -> Tier 2 grace period without calling single-item probe
	t.Run("BulkRemovalRespectsGracePeriod", func(t *testing.T) {
		tempDir := t.TempDir()
		database, err := db.Open(filepath.Join(tempDir, "bulk.db"))
		if err != nil {
			t.Fatalf("Open DB failed: %v", err)
		}
		defer database.Close()

		for i := 1; i <= 3; i++ {
			_ = database.UpsertInitialMovieState(400+i, fmt.Sprintf("40%d", i), "", fmt.Sprintf("Bulk Film %d", i), 2026, fmt.Sprintf("Bulk Film %d (2026) [tmdbid=40%d]", i, i))
		}

		singleProbeCalls := 0
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/vod/movies/":
				_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 999, "name": "Keep Film", "year": 2026, "tmdb_id": "999"}]}`))
			case "/api/vod/series/":
				_, _ = w.Write([]byte(`{"count": 0, "results": []}`))
			default:
				singleProbeCalls++
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ts.Close()

		cfg := &models.Config{
			DispatcharrURL:       ts.URL,
			OutputDir:            tempDir,
			RetentionGraceDays:   7,
			AtomicDeleteMaxItems: 2, // 3 missing > 2
		}
		s := NewSyncer(cfg, client.NewClient(ts.URL, "k"), database)
		_ = s.StageCatalogDelta(context.Background())

		if singleProbeCalls != 0 {
			t.Errorf("Expected 0 single-item probes when bulk threshold exceeded, got %d", singleProbeCalls)
		}
		if cnt, _ := database.GetPendingSoftDeletedCount(); cnt != 3 {
			t.Errorf("Expected all 3 bulk-removed items in soft_deleted_items, got %d", cnt)
		}
	})

	// 5. Daily atomic cap exhausted -> falls back to Tier 2 grace period
	t.Run("DailyAtomicCapFallsBackToGracePeriod", func(t *testing.T) {
		tempDir := t.TempDir()
		database, err := db.Open(filepath.Join(tempDir, "cap.db"))
		if err != nil {
			t.Fatalf("Open DB failed: %v", err)
		}
		defer database.Close()

		_ = database.RecordAtomicRemoval("movie", 1)
		_ = database.RecordAtomicRemoval("movie", 2)
		_ = database.UpsertInitialMovieState(501, "501", "", "Capped Film", 2026, "Capped Film (2026) [tmdbid=501]")

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/vod/movies/":
				_, _ = w.Write([]byte(`{"count": 1, "results": [{"id": 999, "name": "Keep Film", "year": 2026, "tmdb_id": "999"}]}`))
			case "/api/vod/series/":
				_, _ = w.Write([]byte(`{"count": 0, "results": []}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ts.Close()

		cfg := &models.Config{
			DispatcharrURL:       ts.URL,
			OutputDir:            tempDir,
			RetentionGraceDays:   7,
			AtomicDeleteMaxItems: 5,
			AtomicDeleteDailyCap: 2, // Already reached
		}
		s := NewSyncer(cfg, client.NewClient(ts.URL, "k"), database)
		_ = s.StageCatalogDelta(context.Background())

		if cnt, _ := database.GetPendingSoftDeletedCount(); cnt != 1 {
			t.Errorf("Expected capped item to fall back to soft_deleted_items, got %d", cnt)
		}
		if st, _ := database.GetMovieState(501); st == nil {
			t.Errorf("Expected movie_state 501 to be kept during grace fallback")
		}
	})

	// 6. Catastrophic guardrail (> MassDeleteGuardrailPct with > 100 tracked items) -> aborts all removals
	t.Run("MassDeleteGuardrailAbortsAllRemovals", func(t *testing.T) {
		tempDir := t.TempDir()
		database, err := db.Open(filepath.Join(tempDir, "guardrail.db"))
		if err != nil {
			t.Fatalf("Open DB failed: %v", err)
		}
		defer database.Close()

		for i := 1; i <= 110; i++ {
			_ = database.UpsertInitialMovieState(600+i, fmt.Sprintf("6%03d", i), "", fmt.Sprintf("Movie %d", i), 2026, fmt.Sprintf("Movie %d (2026) [tmdbid=6%03d]", i, i))
		}

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/vod/movies/":
				// Return only 50 of 110 movies (> 50% missing > 25% guardrail)
				var results []string
				for i := 1; i <= 50; i++ {
					results = append(results, fmt.Sprintf(`{"id": %d, "name": "Movie %d", "year": 2026, "tmdb_id": "6%03d"}`, 600+i, i, i))
				}
				_, _ = w.Write([]byte(fmt.Sprintf(`{"count": 50, "results": [%s]}`, strings.Join(results, ","))))
			case "/api/vod/series/":
				_, _ = w.Write([]byte(`{"count": 0, "results": []}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ts.Close()

		cfg := &models.Config{
			DispatcharrURL:         ts.URL,
			OutputDir:              tempDir,
			RetentionGraceDays:     7,
			AtomicDeleteMaxItems:   25,
			MassDeleteGuardrailPct: 25.0,
		}
		s := NewSyncer(cfg, client.NewClient(ts.URL, "k"), database)
		_ = s.StageCatalogDelta(context.Background())

		if cnt, _ := database.GetPendingSoftDeletedCount(); cnt != 0 {
			t.Errorf("Expected 0 soft_deleted_items when mass delete guardrail trips, got %d", cnt)
		}
		if all, _ := database.GetAllMovieStates(); len(all) != 110 {
			t.Errorf("Expected all 110 movies preserved when guardrail trips, got %d", len(all))
		}
	})
}










