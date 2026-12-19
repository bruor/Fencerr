package proxy

import (
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/emby"
	"dp2strm/pkg/models"
)

func openTestProxyDB(t *testing.T) (*db.DB, string) {
	t.Helper()
	dir := t.TempDir()
	database, err := db.Open(filepath.Join(dir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	return database, dir
}

func TestMovieAndSeriesRedirectTopologiesAndCredentialRedaction(t *testing.T) {
	database, dir := openTestProxyDB(t)
	now := time.Now()

	_, _, _, err := database.UpsertMovieFromSync(db.MovieState{
		MovieID:    1001,
		TMDBID:     "603",
		Title:      "The Matrix",
		Year:       1999,
		FolderName: "The Matrix (1999) [tmdbid=603]",
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.SaveStreamVariant(&db.StreamVariant{
		ItemID:             1001,
		ItemType:           "movie",
		VariantKey:         "base",
		TargetURL:          "http://xc.example.com:8080/movie/alice/supersecret/1001.mkv",
		Quality:            "1080p",
		StreamID:           "1001",
		ContainerExtension: "mkv",
	}); err != nil {
		t.Fatal(err)
	}

	_, _, _, _, err = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID:    2001,
		TMDBID:      "1396",
		Title:       "Breaking Bad",
		Year:        2008,
		FolderName:  "Breaking Bad (2008) [tmdbid=1396]",
		IsActivated: true,
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	_ = database.SetSeriesActivated(2001, "1396", "Breaking Bad")
	for ep := 1; ep <= 3; ep++ {
		if _, err := database.SaveStreamVariant(&db.StreamVariant{
			ItemID:             2001,
			ItemType:           "series",
			SeasonNum:          1,
			EpisodeNum:         ep,
			VariantKey:         "base",
			TargetURL:          "http://xc.example.com:8080/series/alice/supersecret/" + string(rune('0'+ep)) + ".mp4",
			Quality:            "1080p",
			StreamID:           string(rune('0' + ep)),
			ContainerExtension: "mp4",
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Capture log output into GlobalLogBuffer
	prevWriter := log.Writer()
	log.SetOutput(GlobalLogBuffer)
	defer log.SetOutput(prevWriter)

	// Topology A: SkimmarrURL empty -> direct XC 302
	cfgA := &models.Config{
		XCURL:      "http://xc.example.com:8080",
		XCUser:     "alice",
		XCPassword: "supersecret",
		OutputDir:  dir,
	}
	srvA := NewServer(cfgA, database, nil)

	recA := httptest.NewRecorder()
	reqA := httptest.NewRequest(http.MethodGet, "/play/movie/tmdb:603", nil)
	srvA.Handler().ServeHTTP(recA, reqA)
	if recA.Code != http.StatusFound {
		t.Fatalf("Topology A movie status: want 302, got %d (%s)", recA.Code, recA.Body.String())
	}
	if got := recA.Header().Get("Location"); got != "http://xc.example.com:8080/movie/alice/supersecret/1001.mkv" {
		t.Fatalf("Topology A movie Location mismatch: got %q", got)
	}

	// Topology B: SkimmarrURL set -> /stream?url=...&user=...&next_url=... + metadata hints
	cfgB := &models.Config{
		XCURL:           "http://xc.example.com:8080",
		XCUser:          "alice",
		XCPassword:      "supersecret",
		SkimmarrURL:     "http://skimmarr:8080/",
		PrehydrateCount: 2,
		OutputDir:       dir,
	}
	srvB := NewServer(cfgB, database, nil)

	// Topology B Movie redirect includes movie metadata hints
	recBM := httptest.NewRecorder()
	reqBM := httptest.NewRequest(http.MethodGet, "/play/movie/tmdb:603", nil)
	srvB.Handler().ServeHTTP(recBM, reqBM)
	if recBM.Code != http.StatusFound {
		t.Fatalf("Topology B movie status: want 302, got %d", recBM.Code)
	}
	parsedMov, mErr := url.Parse(recBM.Header().Get("Location"))
	if mErr != nil {
		t.Fatalf("invalid movie redirect Location: %v", mErr)
	}
	mq := parsedMov.Query()
	if mq.Get("media_type") != "movie" || mq.Get("title") != "The Matrix" || mq.Get("year") != "1999" || mq.Get("quality") != "1080p" {
		t.Errorf("unexpected movie metadata params: %v", mq)
	}

	// Topology A Series redirect stays untouched (no Skimmarr wrapper/params)
	recAS := httptest.NewRecorder()
	reqAS := httptest.NewRequest(http.MethodGet, "/play/series/tmdb:1396/1/1", nil)
	srvA.Handler().ServeHTTP(recAS, reqAS)
	if recAS.Code != http.StatusFound {
		t.Fatalf("Topology A series status: want 302, got %d", recAS.Code)
	}
	if got := recAS.Header().Get("Location"); got != "http://xc.example.com:8080/series/alice/supersecret/1.mp4" {
		t.Fatalf("Topology A series Location mismatch: got %q", got)
	}

	recB := httptest.NewRecorder()
	reqB := httptest.NewRequest(http.MethodGet, "/play/series/tmdb:1396/1/1", nil)
	srvB.Handler().ServeHTTP(recB, reqB)
	if recB.Code != http.StatusFound {
		t.Fatalf("Topology B series status: want 302, got %d", recB.Code)
	}
	loc := recB.Header().Get("Location")
	parsedLoc, pErr := url.Parse(loc)
	if pErr != nil {
		t.Fatalf("invalid redirect Location %q: %v", loc, pErr)
	}
	if parsedLoc.Scheme != "http" || parsedLoc.Host != "skimmarr:8080" || parsedLoc.Path != "/stream" {
		t.Fatalf("unexpected Skimmarr redirect base: %s", loc)
	}
	q := parsedLoc.Query()
	if q.Get("user") != "alice" {
		t.Errorf("expected user=alice, got %q", q.Get("user"))
	}
	if !strings.HasSuffix(q.Get("url"), "/series/alice/supersecret/1.mp4") {
		t.Errorf("unexpected target url param: %q", q.Get("url"))
	}
	nextURLs := q["next_url"]
	if len(nextURLs) != 2 || !strings.HasSuffix(nextURLs[0], "/2.mp4") || !strings.HasSuffix(nextURLs[1], "/3.mp4") {
		t.Errorf("expected 2 sequential next_url params, got %v", nextURLs)
	}
	if q.Get("media_type") != "series" || q.Get("title") != "Breaking Bad" || q.Get("year") != "2008" ||
		q.Get("season") != "1" || q.Get("episode") != "1" || q.Get("series_id") != "tmdb:1396" || q.Get("quality") != "1080p" {
		t.Errorf("unexpected series metadata params: %v", q)
	}
	nextEps := q["next_ep"]
	if len(nextEps) != 2 || nextEps[0] != "1x2" || nextEps[1] != "1x3" {
		t.Errorf("expected aligned next_ep [1x2 1x3], got %v", nextEps)
	}

	// Verify credentials were never written to GlobalLogBuffer
	logs := strings.Join(GlobalLogBuffer.GetLogs(), "\n")
	if strings.Contains(logs, "supersecret") {
		t.Errorf("credential leaked into GlobalLogBuffer:\n%s", logs)
	}
}

func TestAdminAuthEnforcementAndPublicHealthz(t *testing.T) {
	database, dir := openTestProxyDB(t)
	cfg := &models.Config{
		OutputDir:  dir,
		AdminToken: "top-secret-admin-token",
	}
	srv := NewServer(cfg, database, nil)
	var synced atomic.Bool
	srv.SetSyncCallback(func() error {
		synced.Store(true)
		return nil
	})
	srv.SetEmbyStatusCallback(func() map[string]any {
		return map[string]any{
			"configured":            true,
			"movies_indexed_count":  82109,
			"tv_indexed_count":      27119,
			"monitor_delay_seconds": 10,
		}
	})
	h := srv.Handler()

	// /healthz remains public
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /healthz 200 without auth, got %d", rec.Code)
	}

	// Protected routes must reject missing/invalid token with 401
	protected := []string{"/status", "/sync", "/stage", "/debug/logs", "/debug/queue"}
	for _, ep := range protected {
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest(http.MethodGet, ep, nil))
		if r.Code != http.StatusUnauthorized {
			t.Errorf("%s without token: expected 401, got %d", ep, r.Code)
		}

		rBad := httptest.NewRecorder()
		reqBad := httptest.NewRequest(http.MethodGet, ep, nil)
		reqBad.Header.Set("Authorization", "Bearer wrong-token")
		h.ServeHTTP(rBad, reqBad)
		if rBad.Code != http.StatusUnauthorized {
			t.Errorf("%s with wrong token: expected 401, got %d", ep, rBad.Code)
		}
	}

	// Valid Bearer token works
	rBearer := httptest.NewRecorder()
	reqBearer := httptest.NewRequest(http.MethodGet, "/status", nil)
	reqBearer.Header.Set("Authorization", "Bearer top-secret-admin-token")
	h.ServeHTTP(rBearer, reqBearer)
	if rBearer.Code != http.StatusOK {
		t.Fatalf("/status with Bearer token: expected 200, got %d", rBearer.Code)
	}
	var payload map[string]any
	if err := json.Unmarshal(rBearer.Body.Bytes(), &payload); err != nil || payload["status"] != "ok" {
		t.Fatalf("unexpected /status payload: %s (%v)", rBearer.Body.String(), err)
	}
	embyMap, ok := payload["emby"].(map[string]any)
	if !ok || embyMap["monitor_delay_seconds"] != float64(10) || embyMap["movies_indexed_count"] != float64(82109) {
		t.Fatalf("expected emby status telemetry in /status payload, got %+v", payload["emby"])
	}

	// Valid X-Admin-Token works on /stage
	rHeader := httptest.NewRecorder()
	reqHeader := httptest.NewRequest(http.MethodPost, "/stage", nil)
	reqHeader.Header.Set("X-Admin-Token", "top-secret-admin-token")
	h.ServeHTTP(rHeader, reqHeader)
	if rHeader.Code != http.StatusAccepted {
		t.Fatalf("/stage with X-Admin-Token: expected 202, got %d", rHeader.Code)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !synced.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	if !synced.Load() {
		t.Errorf("expected onSync callback to run")
	}
}

func TestSingleFlightSeriesActivationAndSoftDeleteRediscovery(t *testing.T) {
	database, dir := openTestProxyDB(t)
	now := time.Now()

	// Seed unactivated series
	_, _, _, _, err := database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID:   3001,
		TMDBID:     "999",
		Title:      "Andor",
		Year:       2022,
		FolderName: "Andor (2022) [tmdbid=999]",
	}, now)
	if err != nil {
		t.Fatal(err)
	}

	var actCalls atomic.Int32
	srv := NewServer(&models.Config{OutputDir: dir}, database, func(seriesID int) error {
		actCalls.Add(1)
		time.Sleep(40 * time.Millisecond)
		_ = database.SetSeriesActivated(seriesID, "999", "Andor")
		_, _ = database.SaveStreamVariant(&db.StreamVariant{
			ItemID:             seriesID,
			ItemType:           "series",
			SeasonNum:          1,
			EpisodeNum:         1,
			VariantKey:         "base",
			TargetURL:          "http://xc.example.com/series/u/p/777.mkv",
			StreamID:           "777",
			ContainerExtension: "mkv",
		})
		return nil
	})

	// Launch 5 concurrent GET requests -> activation callback must run only ONCE
	var wg sync.WaitGroup
	codes := make([]int, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/play/series/tmdb:999/1/1", nil)
			srv.Handler().ServeHTTP(rec, req)
			codes[idx] = rec.Code
		}(i)
	}
	wg.Wait()

	if actCalls.Load() != 1 {
		t.Fatalf("expected single-flight activation to invoke callback once, got %d", actCalls.Load())
	}
	for i, c := range codes {
		if c != http.StatusFound {
			t.Errorf("concurrent req %d expected 302, got %d", i, c)
		}
	}

	// Test soft-delete movie rediscovery
	_, _, _, err = database.UpsertMovieFromSync(db.MovieState{
		MovieID:    4001,
		TMDBID:     "444",
		Title:      "Alien",
		Year:       1979,
		FolderName: "Alien (1979) [tmdbid=444]",
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	_ = database.MarkMovieDeleted(4001, now)
	var movieRediscCalled atomic.Bool
	srv.SetMovieRediscoveryCallback(func(movieID int) (int, string, error) {
		movieRediscCalled.Store(true)
		_ = database.ClearMovieDeleted(movieID)
		return movieID, "http://xc.example.com/movie/u/p/9001.mkv", nil
	})
	recM := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recM, httptest.NewRequest(http.MethodGet, "/play/movie/tmdb:444", nil))
	if recM.Code != http.StatusFound || !movieRediscCalled.Load() {
		t.Fatalf("expected movie rediscovery 302, got code=%d called=%v", recM.Code, movieRediscCalled.Load())
	}
	if loc := recM.Header().Get("Location"); loc != "http://xc.example.com/movie/u/p/9001.mkv" {
		t.Errorf("unexpected rediscovered movie URL %q", loc)
	}

	// Test soft-delete series rediscovery
	_ = database.MarkSeriesDeleted(3001, now)
	var srsRediscCalled atomic.Bool
	srv.SetSeriesRediscoveryCallback(func(seriesID int) (int, error) {
		srsRediscCalled.Store(true)
		_ = database.ClearSeriesDeleted(seriesID)
		return seriesID, nil
	})
	recS := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recS, httptest.NewRequest(http.MethodGet, "/play/series/tmdb:999/1/1", nil))
	if recS.Code != http.StatusFound || !srsRediscCalled.Load() {
		t.Fatalf("expected series rediscovery 302, got code=%d called=%v", recS.Code, srsRediscCalled.Load())
	}
}

func TestPlaybackCallbackFiresOnGETAndSkipsHEAD(t *testing.T) {
	database, dir := openTestProxyDB(t)
	now := time.Now()

	_, _, _, err := database.UpsertMovieFromSync(db.MovieState{
		MovieID:    5001,
		TMDBID:     "550",
		Title:      "Fight Club",
		Year:       1999,
		FolderName: "Fight Club (1999) [tmdbid=550]",
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = database.SaveStreamVariant(&db.StreamVariant{
		ItemID:             5001,
		ItemType:           "movie",
		VariantKey:         "base",
		TargetURL:          "http://xc.example.com/movie/u/p/5001.mp4",
		Quality:            "1080p",
		StreamID:           "5001",
		ContainerExtension: "mp4",
	})

	events := make(chan emby.PlaybackEvent, 4)
	srv := NewServer(&models.Config{OutputDir: dir}, database, nil)
	srv.SetPlaybackCallback(func(ev emby.PlaybackEvent) {
		events <- ev
	})
	h := srv.Handler()

	// HEAD must NOT emit playback callback
	recHead := httptest.NewRecorder()
	h.ServeHTTP(recHead, httptest.NewRequest(http.MethodHead, "/play/movie/tmdb:550", nil))
	if recHead.Code != http.StatusFound {
		t.Fatalf("HEAD expected 302, got %d", recHead.Code)
	}
	select {
	case ev := <-events:
		t.Fatalf("did not expect playback callback on HEAD, got %+v", ev)
	case <-time.After(60 * time.Millisecond):
	}

	// GET must emit playback callback with full STRMPath & ContainerExt
	recGet := httptest.NewRecorder()
	h.ServeHTTP(recGet, httptest.NewRequest(http.MethodGet, "/play/movie/tmdb:550", nil))
	if recGet.Code != http.StatusFound {
		t.Fatalf("GET expected 302, got %d", recGet.Code)
	}
	select {
	case ev := <-events:
		wantPath := filepath.Join(dir, "Movies", "Fight Club (1999) [tmdbid=550]", "Fight Club (1999).strm")
		if ev.ItemType != "movie" || ev.ItemID != 5001 || ev.ContainerExt != "mp4" || ev.STRMPath != wantPath {
			t.Fatalf("unexpected PlaybackEvent: got %+v (want STRMPath=%q)", ev, wantPath)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for PlaybackEvent on GET")
	}
}

func TestLegacyProxyVodSeriesTriggersImmediateRefreshAndDynamicConfigURL(t *testing.T) {
	database, dir := openTestProxyDB(t)
	now := time.Now()

	// Seed an activated migrated series whose stream_variants still holds a dead v1 /proxy/vod/ URL
	_, _, _, _, err := database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID:    2947,
		TMDBID:      "2947",
		Title:       "Migrated Show",
		Year:        2020,
		FolderName:  "Migrated Show (2020) [tmdbid=2947]",
		IsActivated: true,
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	_ = database.SetSeriesActivated(2947, "2947", "Migrated Show")
	_, err = database.SaveStreamVariant(&db.StreamVariant{
		ItemID:             2947,
		ItemType:           "series",
		SeasonNum:          3,
		EpisodeNum:         1,
		VariantKey:         "base",
		TargetURL:          "http://dispatcharr:9191/proxy/vod/episode/99",
		Quality:            "1080p",
		StreamID:           "",
		ContainerExtension: "mkv",
	})
	if err != nil {
		t.Fatal(err)
	}

	cfg := &models.Config{
		XCURL:         "https://dp.wizardsolutions.ca",
		XCPlaybackURL: "https://dp.wizardsolutions.ca",
		XCUser:        "alice",
		XCPassword:    "secret1",
		OutputDir:     dir,
	}

	var refreshed atomic.Int32
	srv := NewServer(cfg, database, func(seriesID int) error {
		refreshed.Add(1)
		_, _ = database.SaveStreamVariant(&db.StreamVariant{
			ItemID:             seriesID,
			ItemType:           "series",
			SeasonNum:          3,
			EpisodeNum:         1,
			VariantKey:         "base",
			TargetURL:          "http://old-host/series/alice/old/7777.mp4",
			Quality:            "1080p",
			StreamID:           "7777",
			ContainerExtension: "mp4",
		})
		return nil
	})
	h := srv.Handler()

	// First play must refuse /proxy/vod/, refresh via onActivation, and emit live config XC URL
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/play/series/tmdb:2947/3/1", nil))
	if rec1.Code != http.StatusFound || refreshed.Load() != 1 {
		t.Fatalf("expected 302 after legacy /proxy/vod/ refresh, got code=%d refreshed=%d (%s)", rec1.Code, refreshed.Load(), rec1.Body.String())
	}
	if loc := rec1.Header().Get("Location"); loc != "https://dp.wizardsolutions.ca/series/alice/secret1/7777.mp4" {
		t.Fatalf("unexpected first redirect location: %q", loc)
	}

	// Updating live config host/password reflects immediately on the next request without touching SQLite
	cfg.XCPlaybackURL = "http://localhost:9191"
	cfg.XCPassword = "secret2"
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/play/series/tmdb:2947/3/1", nil))
	if rec2.Code != http.StatusFound {
		t.Fatalf("expected 302 on second play, got %d", rec2.Code)
	}
	if loc := rec2.Header().Get("Location"); loc != "http://localhost:9191/series/alice/secret2/7777.mp4" {
		t.Fatalf("expected live config host/password in redirect location, got %q", loc)
	}
}

func TestShardedPlaybackEventPathsAndStatusCallback(t *testing.T) {
	database, dir := openTestProxyDB(t)
	now := time.Now()

	_, _, _, err := database.UpsertMovieFromSync(db.MovieState{
		MovieID:    7001,
		TMDBID:     "7001",
		Title:      "Sharded Film",
		Year:       2025,
		FolderName: "Sharded Film (2025) [tmdbid=7001]",
		Shard:      "05",
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = database.SaveStreamVariant(&db.StreamVariant{
		ItemID: 7001, ItemType: "movie", VariantKey: "base", TargetURL: "http://xc.local/movie/u/p/7001.mkv", ContainerExtension: "mkv",
	})

	_, _, _, _, err = database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID:    8001,
		TMDBID:      "8001",
		Title:       "Sharded Show",
		Year:        2026,
		FolderName:  "Sharded Show (2026) [tmdbid=8001]",
		Shard:       "11",
		IsActivated: true,
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	_ = database.SetSeriesActivated(8001, "8001", "Sharded Show")
	_, _ = database.SaveStreamVariant(&db.StreamVariant{
		ItemID: 8001, ItemType: "series", SeasonNum: 1, EpisodeNum: 2, VariantKey: "base", TargetURL: "http://xc.local/series/u/p/8001.mkv", ContainerExtension: "mkv",
	})

	events := make(chan emby.PlaybackEvent, 4)
	srv := NewServer(&models.Config{OutputDir: dir}, database, nil)
	srv.SetPlaybackCallback(func(ev emby.PlaybackEvent) {
		events <- ev
	})
	srv.SetShardStatusCallback(func() map[string]any {
		return map[string]any{"enabled": true, "shard_count": 16}
	})
	h := srv.Handler()

	recM := httptest.NewRecorder()
	h.ServeHTTP(recM, httptest.NewRequest(http.MethodGet, "/play/movie/tmdb:7001", nil))
	if recM.Code != http.StatusFound {
		t.Fatalf("movie GET failed: %d", recM.Code)
	}
	evM := <-events
	wantMoviePath := filepath.Join(dir, "Movie Shards", "05", "Sharded Film (2025) [tmdbid=7001]", "Sharded Film (2025).strm")
	if evM.Shard != "05" || evM.STRMPath != wantMoviePath {
		t.Fatalf("unexpected sharded movie PlaybackEvent: got shard=%q path=%q (want %q)", evM.Shard, evM.STRMPath, wantMoviePath)
	}

	recS := httptest.NewRecorder()
	h.ServeHTTP(recS, httptest.NewRequest(http.MethodGet, "/play/series/tmdb:8001/1/2", nil))
	if recS.Code != http.StatusFound {
		t.Fatalf("series GET failed: %d", recS.Code)
	}
	evS := <-events
	wantSeriesPath := filepath.Join(dir, "TV Shards", "11", "Sharded Show (2026) [tmdbid=8001]", "Season 01", "Sharded Show - S01E02.strm")
	if evS.Shard != "11" || evS.STRMPath != wantSeriesPath {
		t.Fatalf("unexpected sharded series PlaybackEvent: got shard=%q path=%q (want %q)", evS.Shard, evS.STRMPath, wantSeriesPath)
	}

	recSt := httptest.NewRecorder()
	h.ServeHTTP(recSt, httptest.NewRequest(http.MethodGet, "/status", nil))
	var statusPayload map[string]any
	if err := json.Unmarshal(recSt.Body.Bytes(), &statusPayload); err != nil {
		t.Fatal(err)
	}
	shardingMap, ok := statusPayload["sharding"].(map[string]any)
	if !ok || shardingMap["enabled"] != true || shardingMap["shard_count"] != float64(16) {
		t.Fatalf("expected sharding telemetry in /status, got %+v", statusPayload["sharding"])
	}
}

func TestProxySecurityHealthzLogsSeason2AndActivationPanic(t *testing.T) {
	database, dir := openTestProxyDB(t)
	now := time.Now()

	// 1. Unknown numeric movie ID returns 404 (no signed XC redirect leak)
	cfg := &models.Config{
		XCURL:         "http://old-xc.example.com:8080",
		XCPlaybackURL: "http://new-xc.example.com:9191",
		XCUser:        "alice",
		XCPassword:    "supersecret",
		AdminToken:    "tok123",
		OutputDir:     dir,
	}
	srv := NewServer(cfg, database, func(seriesID int) error {
		panic("boom")
	})
	h := srv.Handler()

	recUnknown := httptest.NewRecorder()
	h.ServeHTTP(recUnknown, httptest.NewRequest(http.MethodGet, "/play/movie/999999", nil))
	if recUnknown.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for uncatalogued numeric /play/movie/999999, got %d (loc=%q)", recUnknown.Code, recUnknown.Header().Get("Location"))
	}
	if strings.Contains(recUnknown.Header().Get("Location"), "supersecret") {
		t.Fatalf("leaked XC credentials on uncatalogued movie redirect")
	}

	// 2. GET /sync and GET /stage rejected with 405 Method Not Allowed
	for _, ep := range []string{"/sync", "/stage"} {
		req := httptest.NewRequest(http.MethodGet, ep, nil)
		req.Header.Set("X-Admin-Token", "tok123")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("GET %s expected 405, got %d", ep, rec.Code)
		}
	}

	// 3. Season 2+ fallback resolves live XC_PLAYBACK_URL/XC_PASSWORD via resolveVariantURL
	_, _, _, _, err := database.UpsertSeriesFromSync(db.SeriesState{
		SeriesID: 9001, TMDBID: "9001", Title: "Season 2 Show", Year: 2024,
		FolderName: "Season 2 Show (2024) [tmdbid=9001]", IsActivated: true,
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	_ = database.SetSeriesActivated(9001, "9001", "Season 2 Show")
	if _, err := database.SaveStreamVariant(&db.StreamVariant{
		ItemID: 9001, ItemType: "series", SeasonNum: 2, EpisodeNum: 1,
		VariantKey: "base", TargetURL: "http://old-xc.example.com:8080/series/old/old/7777.mp4",
		StreamID: "7777", ContainerExtension: "mp4",
	}); err != nil {
		t.Fatal(err)
	}
	recS2 := httptest.NewRecorder()
	h.ServeHTTP(recS2, httptest.NewRequest(http.MethodGet, "/play/series/tmdb:9001/1/1", nil))
	if recS2.Code != http.StatusFound {
		t.Fatalf("Season 2+ fallback expected 302, got %d", recS2.Code)
	}
	wantS2 := "http://new-xc.example.com:9191/series/alice/supersecret/7777.mp4"
	if got := recS2.Header().Get("Location"); got != wantS2 {
		t.Fatalf("Season 2+ fallback Location = %q; want %q", got, wantS2)
	}

	// 4. Panic inside onActivation cleans up activeSeries instead of deadlocking waiters
	if err := srv.waitForSeriesActivation(42); err == nil || !strings.Contains(err.Error(), "panic") {
		t.Fatalf("expected panic error from waitForSeriesActivation, got %v", err)
	}
	if err := srv.waitForSeriesActivation(42); err == nil {
		t.Fatalf("second waitForSeriesActivation should not hang or succeed after panic")
	}

	// 5. LogRingBuffer wraps cleanly without double newlines in /debug/logs
	buf := NewLogRingBuffer(3)
	_, _ = buf.Write([]byte("line1\n"))
	_, _ = buf.Write([]byte("line2\n"))
	_, _ = buf.Write([]byte("line3\n"))
	_, _ = buf.Write([]byte("line4\n"))
	gotLogs := buf.GetLogs()
	if strings.Join(gotLogs, ",") != "line2,line3,line4" {
		t.Fatalf("ring buffer wrap mismatch: got %v", gotLogs)
	}
	prevBuf := GlobalLogBuffer
	GlobalLogBuffer = buf
	defer func() { GlobalLogBuffer = prevBuf }()
	reqLogs := httptest.NewRequest(http.MethodGet, "/debug/logs", nil)
	reqLogs.Header.Set("X-Admin-Token", "tok123")
	recLogs := httptest.NewRecorder()
	h.ServeHTTP(recLogs, reqLogs)
	if recLogs.Code != http.StatusOK || strings.Contains(recLogs.Body.String(), "\n\n") {
		t.Fatalf("unexpected /debug/logs body (code=%d): %q", recLogs.Code, recLogs.Body.String())
	}

	// 6. /healthz returns 503 when database is closed
	_ = database.Close()
	recHealth := httptest.NewRecorder()
	h.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if recHealth.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 from /healthz on closed DB, got %d", recHealth.Code)
	}
}
