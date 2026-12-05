package db

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dp2strm/pkg/models"
	_ "modernc.org/sqlite"
)

func TestLegacyDBFileAndV1ToV2Migration(t *testing.T) {
	tempDir := t.TempDir()
	legacyPath := filepath.Join(tempDir, "dp2strm.db")
	targetPath := filepath.Join(tempDir, "fencerr.db")

	// Create a realistic v1 dp2strm.db with WAL mode & uncheckpointed frames
	v1Conn, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatalf("open v1 db: %v", err)
	}
	_, err = v1Conn.Exec(`
		PRAGMA journal_mode=WAL;
		CREATE TABLE series_state (
			series_id INTEGER PRIMARY KEY,
			tmdb_id TEXT NOT NULL DEFAULT '',
			imdb_id TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			year INTEGER DEFAULT 0,
			folder_name TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'Continuing',
			is_activated BOOLEAN NOT NULL DEFAULT 0,
			activated_at DATETIME,
			last_episode_count INTEGER DEFAULT 0,
			next_episode_air_date TEXT DEFAULT '',
			last_modified INTEGER DEFAULT 0,
			last_checked_at DATETIME,
			last_refreshed_at DATETIME,
			dispatcharr_updated_at DATETIME
		);
		CREATE INDEX idx_series_state_activated ON series_state(is_activated, status);

		CREATE TABLE movie_state (
			movie_id INTEGER PRIMARY KEY,
			tmdb_id TEXT NOT NULL DEFAULT '',
			imdb_id TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			year INTEGER DEFAULT 0,
			folder_name TEXT NOT NULL DEFAULT '',
			is_activated BOOLEAN NOT NULL DEFAULT 0,
			activated_at DATETIME,
			last_checked_at DATETIME
		);

		CREATE TABLE stream_variants (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			item_id INTEGER NOT NULL,
			item_type TEXT NOT NULL,
			season_num INTEGER DEFAULT 0,
			episode_num INTEGER DEFAULT 0,
			variant_key TEXT NOT NULL DEFAULT 'base',
			target_url TEXT NOT NULL,
			quality TEXT NOT NULL DEFAULT '',
			stream_id TEXT NOT NULL DEFAULT '',
			container_extension TEXT NOT NULL DEFAULT 'mkv',
			updated_at DATETIME NOT NULL,
			last_tapped_at DATETIME,
			UNIQUE(item_id, item_type, season_num, episode_num, variant_key)
		);

		CREATE TABLE soft_deleted_items (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			item_path TEXT UNIQUE NOT NULL,
			item_type TEXT NOT NULL,
			soft_deleted_at DATETIME NOT NULL
		);

		CREATE TABLE sync_queue (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			item_type TEXT NOT NULL,
			item_id INTEGER NOT NULL,
			action TEXT NOT NULL,
			priority INTEGER NOT NULL DEFAULT 10,
			status TEXT NOT NULL DEFAULT 'pending',
			attempts INTEGER NOT NULL DEFAULT 0,
			last_error TEXT DEFAULT '',
			created_at DATETIME NOT NULL,
			updated_at DATETIME NOT NULL,
			UNIQUE(item_type, item_id, action)
		);

		INSERT INTO series_state (series_id, tmdb_id, title, year, folder_name, is_activated, activated_at, last_episode_count, last_modified, last_checked_at)
		VALUES (100, '1396', 'Breaking Bad', 2008, 'Breaking Bad (2008) [tmdbid=1396]', 1, '2026-01-01 12:00:00', 62, 1700000000, '2026-01-01 12:00:00');

		INSERT INTO series_state (series_id, tmdb_id, title, year, folder_name, is_activated, last_checked_at)
		VALUES (101, '9999', 'Removed Show', 2020, 'Removed Show (2020) [tmdbid=9999]', 0, '2026-01-01 12:00:00');

		INSERT INTO movie_state (movie_id, tmdb_id, title, year, folder_name, is_activated, last_checked_at)
		VALUES (200, '1091', 'The Thing', 1982, 'The Thing (1982) [tmdbid=1091]', 1, '2026-01-01 12:00:00');

		INSERT INTO stream_variants (item_id, item_type, season_num, episode_num, variant_key, target_url, stream_id, container_extension, updated_at)
		VALUES (100, 'series', 1, 1, 'base', 'https://dp.example.com/proxy/vod/episode/abc-uuid', '5001', 'mkv', '2026-01-01 12:00:00');

		INSERT INTO stream_variants (item_id, item_type, season_num, episode_num, variant_key, target_url, stream_id, container_extension, updated_at)
		VALUES (200, 'movie', 0, 0, 'base', 'https://dp.example.com/proxy/vod/movie/def-uuid', '9001', 'mkv', '2026-01-01 12:00:00');

		INSERT INTO soft_deleted_items (item_path, item_type, soft_deleted_at)
		VALUES ('/data/strm/TV Shows/Removed Show (2020) [tmdbid=9999]', 'series', '2026-01-02 00:00:00');

		INSERT INTO sync_queue (item_type, item_id, action, priority, status, created_at, updated_at)
		VALUES ('movie', 200, 'pass1', 10, 'pending', '2026-01-01 12:00:00', '2026-01-01 12:00:00');
	`)
	if err != nil {
		t.Fatalf("seed v1 db: %v", err)
	}
	// Close intentionally without manual checkpoint to test MigrateLegacyDBFile's WAL checkpoint!
	_ = v1Conn.Close()

	// Open fencerr.db -> automatically checkpoints & renames dp2strm.db and upgrades v1 -> v2
	database, err := Open(targetPath)
	if err != nil {
		t.Fatalf("Open(fencerr.db) failed: %v", err)
	}
	defer database.Close()

	if _, err := os.Stat(legacyPath); !os.IsNotExist(err) {
		t.Errorf("expected dp2strm.db to be renamed away, still exists")
	}
	if _, err := os.Stat(targetPath); err != nil {
		t.Fatalf("expected fencerr.db to exist: %v", err)
	}

	// Verify activated series preserved & last_modified reset because it held /proxy/vod/ variant
	s100, err := database.GetSeriesState(100)
	if err != nil || s100 == nil {
		t.Fatalf("GetSeriesState(100) failed: %v", err)
	}
	if !s100.IsActivated || s100.Title != "Breaking Bad" || s100.DeletedAt != nil {
		t.Errorf("unexpected migrated s100: %+v", s100)
	}
	if s100.LastModified != 0 {
		t.Errorf("expected s100.LastModified reset to 0 for /proxy/vod/ variant refresh, got %d", s100.LastModified)
	}

	// Verify soft_deleted_items migrated into deleted_at and legacy table dropped
	s101, err := database.GetSeriesState(101)
	if err != nil || s101 == nil || s101.DeletedAt == nil {
		t.Fatalf("expected s101.DeletedAt migrated from soft_deleted_items, got %+v", s101)
	}
	var softTableCount int
	_ = database.conn.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='soft_deleted_items'`).Scan(&softTableCount)
	if softTableCount != 0 {
		t.Errorf("expected soft_deleted_items table to be dropped")
	}

	// Verify legacy movie /proxy/vod/ variant cleared
	mvURL, _ := database.GetMovieTargetURL(200, "base")
	if mvURL != "" {
		t.Errorf("expected legacy /proxy/vod/ movie variant to be cleared, got %q", mvURL)
	}

	// Verify legacy 'pass1' migrated to 'write_movie'
	tasks, err := database.GetRecentQueueTasks(10, "pending")
	if err != nil || len(tasks) != 1 || tasks[0].Action != "write_movie" {
		t.Errorf("expected migrated write_movie task, got %+v, err=%v", tasks, err)
	}
}

func TestStreamVariantChangeDetectionAndNextEpisodes(t *testing.T) {
	database, err := Open(filepath.Join(t.TempDir(), "fencerr.db"))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer database.Close()

	// 1. Initial insert -> changed=false (new entry)
	changed, err := database.SaveStreamVariant(&StreamVariant{
		ItemID:             10,
		ItemType:           "movie",
		VariantKey:         "base",
		TargetURL:          "http://xc.local/movie/u/p/10.mkv",
		Quality:            "Base",
		StreamID:           "10",
		ContainerExtension: "mkv",
	})
	if err != nil || changed {
		t.Fatalf("initial SaveStreamVariant changed=%v err=%v", changed, err)
	}

	// 2. Identical save -> changed=false
	changed, err = database.SaveStreamVariant(&StreamVariant{
		ItemID:             10,
		ItemType:           "movie",
		VariantKey:         "base",
		TargetURL:          "http://xc.local/movie/u/p/10.mkv",
		Quality:            "Base",
		StreamID:           "10",
		ContainerExtension: "mkv",
	})
	if err != nil || changed {
		t.Fatalf("identical SaveStreamVariant changed=%v err=%v", changed, err)
	}

	// 3. Backing stream changed -> changed=true!
	changed, err = database.SaveStreamVariant(&StreamVariant{
		ItemID:             10,
		ItemType:           "movie",
		VariantKey:         "base",
		TargetURL:          "http://xc.local/movie/u/p/99.mp4",
		Quality:            "Base",
		StreamID:           "99",
		ContainerExtension: "mp4",
	})
	if err != nil || !changed {
		t.Fatalf("modified SaveStreamVariant expected changed=true, got changed=%v err=%v", changed, err)
	}

	// 4. Series next episode rollover & finale clamping
	for _, ep := range []struct {
		s, e int
		url  string
	}{
		{1, 1, "http://xc.local/series/u/p/101.mkv"},
		{1, 2, "http://xc.local/series/u/p/102.mkv"},
		{2, 1, "http://xc.local/series/u/p/201.mkv"},
	} {
		_, _ = database.SaveStreamVariant(&StreamVariant{
			ItemID: 50, ItemType: "series", SeasonNum: ep.s, EpisodeNum: ep.e, VariantKey: "base", TargetURL: ep.url,
		})
	}
	next, err := database.GetNextSeriesEpisodes(50, 1, 1, "base", 2)
	if err != nil || len(next) != 2 || next[0].EpisodeNum != 2 || next[1].SeasonNum != 2 {
		t.Fatalf("unexpected GetNextSeriesEpisodes: %+v, err=%v", next, err)
	}
	endNext, _ := database.GetNextSeriesEpisodes(50, 2, 1, "base", 2)
	if len(endNext) != 0 {
		t.Errorf("expected 0 next episodes at finale, got %+v", endNext)
	}

	// 5. Legacy /proxy/vod/ URL -> XC URL upgrade saves cleanly with changed=false (no spurious Emby invalidation)
	_, err = database.SaveStreamVariant(&StreamVariant{
		ItemID: 77, ItemType: "movie", VariantKey: "base", TargetURL: "http://dispatcharr:9191/proxy/vod/movie/77",
		Quality: "Base", StreamID: "77", ContainerExtension: "mkv",
	})
	if err != nil {
		t.Fatal(err)
	}
	changed, err = database.SaveStreamVariant(&StreamVariant{
		ItemID: 77, ItemType: "movie", VariantKey: "base", TargetURL: "http://xc.local/movie/u/p/77.mkv",
		Quality: "Base", StreamID: "77", ContainerExtension: "mkv",
	})
	if err != nil || changed {
		t.Fatalf("expected /proxy/vod/ -> XC upgrade changed=false, got changed=%v err=%v", changed, err)
	}
	gotURL, _ := database.GetMovieTargetURL(77, "base")
	if gotURL != "http://xc.local/movie/u/p/77.mkv" {
		t.Fatalf("expected updated XC URL in DB, got %q", gotURL)
	}
}

func TestBatchMarkTasksCompleteAndQueueTypeIndex(t *testing.T) {
	database, err := Open(filepath.Join(t.TempDir(), "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// Verify EXPLAIN QUERY PLAN uses idx_sync_queue_type_poll for round-robin item_type polling
	rows, err := database.conn.Query(`
		EXPLAIN QUERY PLAN
		SELECT id, item_type, item_id, action, priority, status, attempts, last_error, created_at, updated_at
		FROM sync_queue
		WHERE status = 'pending'
		  AND priority = (SELECT MAX(priority) FROM sync_queue WHERE status = 'pending')
		  AND item_type = 'series'
		ORDER BY id ASC
		LIMIT 1
	`)
	if err != nil {
		t.Fatal(err)
	}
	var planText strings.Builder
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if sErr := rows.Scan(&id, &parent, &notused, &detail); sErr == nil {
			planText.WriteString(detail)
			planText.WriteByte('\n')
		}
	}
	rows.Close()
	if !strings.Contains(planText.String(), "idx_sync_queue_type_poll") {
		t.Fatalf("expected query plan to use idx_sync_queue_type_poll, got:\n%s", planText.String())
	}

	// Verify MarkTasksComplete removes a batch of tasks atomically
	for i := 1; i <= 5; i++ {
		if err := database.EnqueueTask("movie", i, "write_movie", models.PriorityBatch); err != nil {
			t.Fatal(err)
		}
	}
	var poppedIDs []int
	for i := 0; i < 3; i++ {
		tk, pErr := database.PopNextTask("movie")
		if pErr != nil || tk == nil {
			t.Fatalf("pop failed: %v", pErr)
		}
		poppedIDs = append(poppedIDs, tk.ID)
	}
	if err := database.MarkTasksComplete(poppedIDs); err != nil {
		t.Fatalf("MarkTasksComplete failed: %v", err)
	}
	pending, inProg, _, err := database.GetQueueStats()
	if err != nil || pending != 2 || inProg != 0 {
		t.Fatalf("expected pending=2, in_progress=0 after batch delete, got pending=%d inProg=%d err=%v", pending, inProg, err)
	}
}

func TestDripCandidatesBackoffOrderingAndQueuePriority(t *testing.T) {
	database, err := Open(filepath.Join(t.TempDir(), "fencerr.db"))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer database.Close()

	now := time.Now()
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{
		SeriesID: 1, Title: "Alpha Old", Rating: "7.0", LastModified: 1000,
	}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{
		SeriesID: 2, Title: "Zeta Recent", Rating: "8.0", LastModified: 3000,
	}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{
		SeriesID: 3, Title: "Beta Top Rated", Rating: "9.5", LastModified: 2000,
	}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{
		SeriesID: 4, Title: "Empty Backoff", Rating: "9.9", LastModified: 4000,
	}, now)
	future := now.Add(7 * 24 * time.Hour)
	_ = database.SetSeriesUnactivated(4, &future)

	recent, err := database.GetDripActivationCandidates("recent", 5)
	if err != nil || len(recent) != 3 || recent[0].SeriesID != 2 {
		t.Fatalf("expected series 2 first for recent order, got %+v, err=%v", recent, err)
	}

	rated, err := database.GetDripActivationCandidates("rating", 5)
	if err != nil || len(rated) != 3 || rated[0].SeriesID != 3 {
		t.Fatalf("expected series 3 first for rating order, got %+v, err=%v", rated, err)
	}

	alpha, err := database.GetDripActivationCandidates("alphabetical", 5)
	if err != nil || len(alpha) != 3 || alpha[0].SeriesID != 1 {
		t.Fatalf("expected series 1 first for alphabetical order, got %+v, err=%v", alpha, err)
	}

	// Verify audit counting
	_ = database.RecordActivationAudit(2, "auto")
	_ = database.RecordActivationAudit(3, "vip")
	cnt, err := database.GetRecentAutoActivationCount(24 * time.Hour)
	if err != nil || cnt != 1 {
		t.Errorf("expected 1 auto activation in audit (vip excluded), got %d, err=%v", cnt, err)
	}

	// Verify priority ordering in sync_queue
	_ = database.EnqueueTask("movie", 1, "write_movie", models.PriorityBatch)
	_ = database.EnqueueTask("series", 2, "activate", models.PriorityAutoActivate)
	_ = database.EnqueueTask("series", 3, "update_episodes", models.PriorityAiring)
	_ = database.EnqueueTask("series", 4, "activate", models.PriorityVIP)

	t1, _ := database.PopNextTask("movie")
	if t1 == nil || t1.ItemID != 4 || t1.Priority != models.PriorityVIP {
		t.Fatalf("expected VIP task first, got %+v", t1)
	}
	t2, _ := database.PopNextTask("movie")
	if t2 == nil || t2.ItemID != 3 || t2.Priority != models.PriorityAiring {
		t.Fatalf("expected Airing task second, got %+v", t2)
	}
	t3, _ := database.PopNextTask("movie")
	if t3 == nil || t3.ItemID != 2 || t3.Priority != models.PriorityAutoActivate {
		t.Fatalf("expected AutoActivate task third, got %+v", t3)
	}
}

func TestSameTitleYearDifferentTMDBIDsCoexist(t *testing.T) {
	tempDir := t.TempDir()
	database, err := Open(filepath.Join(tempDir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	now := time.Now()

	// 1. Legacy un-ID'd movie "Chaos" (2005) IS superseded when TMDB-tagged "Chaos" (2005, TMDB 5289) arrives.
	_, sup0, _, err := database.UpsertMovieFromSync(MovieState{
		MovieID:    900,
		Title:      "Chaos",
		Year:       2005,
		FolderName: "Chaos (2005)",
	}, now)
	if err != nil || sup0 != 0 {
		t.Fatalf("initial insert failed: sup=%d err=%v", sup0, err)
	}

	oldFolder, sup1, _, err := database.UpsertMovieFromSync(MovieState{
		MovieID:    901,
		TMDBID:     "5289",
		Title:      "Chaos",
		Year:       2005,
		FolderName: "Chaos (2005) [tmdbid=5289]",
	}, now)
	if err != nil || sup1 != 900 || oldFolder != "Chaos (2005)" {
		t.Fatalf("expected TMDB 5289 to supersede legacy un-ID'd ID 900: sup=%d oldFolder=%q err=%v", sup1, oldFolder, err)
	}

	// 2. A distinct movie with the same title & year ("Chaos", 2005, TMDB 39914) MUST coexist cleanly.
	_, sup2, _, err := database.UpsertMovieFromSync(MovieState{
		MovieID:    902,
		TMDBID:     "39914",
		Title:      "Chaos",
		Year:       2005,
		FolderName: "Chaos (2005) [tmdbid=39914]",
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if sup2 != 0 {
		t.Fatalf("expected different TMDB ID 39914 NOT to supersede TMDB 5289, got supersededID=%d", sup2)
	}
	cnt, _ := database.GetMovieCount()
	if cnt != 2 {
		t.Fatalf("expected both Chaos (2005) movies to coexist (count=2), got %d", cnt)
	}

	// FindMovieByFingerprint must NOT cross-match TMDB 5289 with TMDB 39914.
	if match, mErr := database.FindMovieByFingerprint(901, "5289", "", "Chaos", 2005); mErr != nil || match != nil {
		t.Fatalf("expected nil fingerprint match across distinct TMDB IDs, got %+v (err=%v)", match, mErr)
	}

	// 3. Same guarantee for two distinct TV series sharing Title + Year with different TMDB IDs.
	_, _, supS1, _, err := database.UpsertSeriesFromSync(SeriesState{
		SeriesID:   1001,
		TMDBID:     "11111",
		Title:      "Life",
		Year:       2009,
		FolderName: "Life (2009) [tmdbid=11111]",
	}, now)
	if err != nil || supS1 != 0 {
		t.Fatalf("series 1 insert failed: sup=%d err=%v", supS1, err)
	}

	_, _, supS2, _, err := database.UpsertSeriesFromSync(SeriesState{
		SeriesID:   1002,
		TMDBID:     "22222",
		Title:      "Life",
		Year:       2009,
		FolderName: "Life (2009) [tmdbid=22222]",
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if supS2 != 0 {
		t.Fatalf("expected series TMDB 22222 NOT to supersede TMDB 11111, got supersededID=%d", supS2)
	}
	sCnt, _ := database.GetSeriesCount()
	if sCnt != 2 {
		t.Fatalf("expected both Life (2009) series to coexist (count=2), got %d", sCnt)
	}

	if match, sErr := database.FindSeriesByFingerprint(1001, "11111", "", "Life", 2009); sErr != nil || match != nil {
		t.Fatalf("expected nil series fingerprint match across distinct TMDB IDs, got %+v (err=%v)", match, sErr)
	}
}
