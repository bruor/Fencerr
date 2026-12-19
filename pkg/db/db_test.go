package db

import (
	"database/sql"
	"fmt"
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

	// Verify EXPLAIN QUERY PLAN uses idx_sync_queue_type_poll and idx_sync_queue_poll without temp B-trees
	assertQueryPlan := func(query, wantIndex string) {
		t.Helper()
		rows, qErr := database.conn.Query("EXPLAIN QUERY PLAN " + query)
		if qErr != nil {
			t.Fatal(qErr)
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
		out := planText.String()
		if !strings.Contains(out, wantIndex) {
			t.Fatalf("expected query plan to use %s, got:\n%s", wantIndex, out)
		}
		if strings.Contains(strings.ToUpper(out), "TEMP B-TREE") {
			t.Fatalf("unexpected TEMP B-TREE sort in query plan for %s:\n%s", wantIndex, out)
		}
	}

	assertQueryPlan(`
		SELECT id, item_type, item_id, action, priority, sort_key, status, attempts, last_error, created_at, updated_at
		FROM sync_queue
		WHERE status = 'pending'
		  AND priority = (SELECT MAX(priority) FROM sync_queue WHERE status = 'pending')
		  AND item_type = 'series'
		ORDER BY sort_key DESC, id ASC
		LIMIT 1
	`, "idx_sync_queue_type_poll")

	assertQueryPlan(`
		SELECT id, item_type, item_id, action, priority, sort_key, status, attempts, last_error, created_at, updated_at
		FROM sync_queue
		WHERE status = 'pending' AND priority >= 100
		ORDER BY priority DESC, sort_key DESC, id ASC
		LIMIT 1
	`, "idx_sync_queue_poll")

	assertQueryPlan(`
		SELECT id, item_type, item_id, action, priority, sort_key, status, attempts, last_error, created_at, updated_at
		FROM sync_queue
		WHERE status = 'pending'
		ORDER BY priority DESC, sort_key DESC, id ASC
		LIMIT 1
	`, "idx_sync_queue_poll")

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

	// Verify priority ordering in sync_queue: VIP > Airing > Batch > AutoActivate
	_ = database.EnqueueTask("movie", 1, "write_movie", models.PriorityBatch)
	_ = database.EnqueueTask("series", 2, "activate", models.PriorityAutoActivate)
	_ = database.EnqueueTask("series", 3, "update_episodes", models.PriorityAiring)
	_ = database.EnqueueTask("series", 4, "activate", models.PriorityVIP)

	higherCnt, dripCnt, err := database.CountActiveTasksByTier()
	if err != nil || higherCnt != 3 || dripCnt != 1 {
		t.Fatalf("expected 3 higher-priority and 1 drip task, got higher=%d drip=%d err=%v", higherCnt, dripCnt, err)
	}

	t1, _ := database.PopNextTask("movie")
	if t1 == nil || t1.ItemID != 4 || t1.Priority != models.PriorityVIP {
		t.Fatalf("expected VIP task first, got %+v", t1)
	}
	t2, _ := database.PopNextTask("movie")
	if t2 == nil || t2.ItemID != 3 || t2.Priority != models.PriorityAiring {
		t.Fatalf("expected Airing task second, got %+v", t2)
	}
	t3, _ := database.PopNextTask("movie")
	if t3 == nil || t3.ItemID != 1 || t3.Priority != models.PriorityBatch {
		t.Fatalf("expected Batch ingestion task third, got %+v", t3)
	}
	t4, _ := database.PopNextTask("movie")
	if t4 == nil || t4.ItemID != 2 || t4.Priority != models.PriorityAutoActivate {
		t.Fatalf("expected AutoActivate task fourth (lowest), got %+v", t4)
	}
	_ = database.MarkTasksComplete([]int{t1.ID, t2.ID, t3.ID, t4.ID})

	// Verify NormalizeAutoActivatePriorities demotes legacy priority=15 drip rows without touching VIP rows
	_ = database.EnqueueTask("series", 10, "activate", 15)
	_ = database.EnqueueTask("series", 11, "activate", models.PriorityVIP)
	normalized, err := database.NormalizeAutoActivatePriorities()
	if err != nil || normalized != 1 {
		t.Fatalf("expected 1 normalized drip task, got %d err=%v", normalized, err)
	}
	_ = database.EnqueueTask("movie", 12, "write_movie", models.PriorityBatch)
	n1, _ := database.PopNextTask("movie")
	n2, _ := database.PopNextTask("movie")
	n3, _ := database.PopNextTask("movie")
	if n1 == nil || n1.ItemID != 11 || n1.Priority != models.PriorityVIP {
		t.Fatalf("expected VIP row untouched first, got %+v", n1)
	}
	if n2 == nil || n2.ItemID != 12 || n2.Priority != models.PriorityBatch {
		t.Fatalf("expected Batch row before demoted drip row, got %+v", n2)
	}
	if n3 == nil || n3.ItemID != 10 || n3.Priority != models.PriorityAutoActivate {
		t.Fatalf("expected demoted drip row last with priority=%d, got %+v", models.PriorityAutoActivate, n3)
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

func TestV2SchemaSortKeyAutoMigration(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "fencerr.db")
	rawConn, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	_, err = rawConn.Exec(`
		CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
		INSERT INTO schema_meta (key, value) VALUES ('version', '2');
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
		CREATE INDEX idx_sync_queue_poll ON sync_queue(status, priority DESC, id ASC);
		CREATE INDEX idx_sync_queue_type_poll ON sync_queue(status, priority DESC, item_type, id ASC);
		INSERT INTO sync_queue (item_type, item_id, action, priority, status, created_at, updated_at)
		VALUES ('movie', 55, 'write_movie', 10, 'pending', '2026-01-01 00:00:00', '2026-01-01 00:00:00');
	`)
	if err != nil {
		t.Fatalf("seed legacy v2 db: %v", err)
	}
	_ = rawConn.Close()

	database, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(migrated v2 db) failed: %v", err)
	}
	defer database.Close()

	for _, idxName := range []string{"idx_sync_queue_poll", "idx_sync_queue_type_poll"} {
		var idxSQL string
		if qErr := database.conn.QueryRow(`SELECT sql FROM sqlite_master WHERE type='index' AND name=?`, idxName).Scan(&idxSQL); qErr != nil {
			t.Fatalf("missing index %s: %v", idxName, qErr)
		}
		if !strings.Contains(strings.ToLower(idxSQL), "sort_key") {
			t.Fatalf("expected %s to be recreated with sort_key, got %s", idxName, idxSQL)
		}
	}

	task, err := database.PopNextTask("movie")
	if err != nil || task == nil || task.ItemID != 55 || task.SortKey != 0 {
		t.Fatalf("expected migrated pending task popped cleanly, got %+v err=%v", task, err)
	}
}

func TestQueueSortKeyOrderingReconcileRoundRobinAndRefresh(t *testing.T) {
	database, err := Open(filepath.Join(t.TempDir(), "fencerr.db"))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer database.Close()

	now := time.Now()
	// Movies: M1 (old ts, newest year 2026), M2 (newest ts, older year 2020)
	_, _, _, _ = database.UpsertMovieFromSync(MovieState{MovieID: 1, Title: "M1", Year: 2026, Rating: "7.0", AddedAt: 1000}, now)
	_, _, _, _ = database.UpsertMovieFromSync(MovieState{MovieID: 2, Title: "M2", Year: 2020, Rating: "9.0", AddedAt: 2000}, now)
	// Series: S1 (old ts, newest year 2026), S2 (newest ts, older year 2021)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{SeriesID: 11, Title: "S1", Year: 2026, Rating: "7.5", LastModified: 1000}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{SeriesID: 12, Title: "S2", Year: 2021, Rating: "9.5", LastModified: 2000}, now)

	recentFields := models.ParseIngestOrder("recent,year,rating")
	_ = database.EnqueueTaskWithSortKey("series", 11, "reconcile_series", models.PriorityReconcile, models.ComputeSortKey(recentFields, 1000, 2026, "7.5"))
	_ = database.EnqueueTaskWithSortKey("series", 12, "reconcile_series", models.PriorityReconcile, models.ComputeSortKey(recentFields, 2000, 2021, "9.5"))
	_ = database.EnqueueTaskWithSortKey("movie", 1, "reconcile_movie", models.PriorityReconcile, models.ComputeSortKey(recentFields, 1000, 2026, "7.0"))
	_ = database.EnqueueTaskWithSortKey("movie", 2, "reconcile_movie", models.PriorityReconcile, models.ComputeSortKey(recentFields, 2000, 2020, "9.0"))

	// PriorityVIP must jump ahead and bypass round-robin
	_ = database.EnqueueTaskWithSortKey("series", 99, "activate", models.PriorityVIP, 0)
	_ = database.EnqueueTaskWithSortKey("series", 98, "activate", models.PriorityVIP, 0)

	vip1, _ := database.PopNextTask("movie")
	vip2, _ := database.PopNextTask("movie")
	if vip1 == nil || vip1.ItemID != 99 || vip2 == nil || vip2.ItemID != 98 {
		t.Fatalf("expected both VIP tasks before round-robin reconcile, got %+v, %+v", vip1, vip2)
	}

	// Reconcile tasks must round-robin (series -> movie -> series -> movie) by sort_key DESC
	r1, _ := database.PopNextTask("series")
	r2, _ := database.PopNextTask("movie")
	r3, _ := database.PopNextTask("series")
	r4, _ := database.PopNextTask("movie")
	if r1 == nil || r1.ItemID != 12 || r2 == nil || r2.ItemID != 2 || r3 == nil || r3.ItemID != 11 || r4 == nil || r4.ItemID != 1 {
		t.Fatalf("expected 1:1 reconcile round-robin by recent sort_key (12, 2, 11, 1), got %+v %+v %+v %+v", r1, r2, r3, r4)
	}

	// Test RefreshPendingSortKeys reorders pending queue without deadlocking on SetMaxOpenConns(1)
	_ = database.EnqueueTaskWithSortKey("movie", 1, "write_movie", models.PriorityBatch, models.ComputeSortKey(recentFields, 1000, 2026, "7.0"))
	_ = database.EnqueueTaskWithSortKey("movie", 2, "write_movie", models.PriorityBatch, models.ComputeSortKey(recentFields, 2000, 2020, "9.0"))
	_ = database.EnqueueTaskWithSortKey("series", 11, "activate", models.PriorityAutoActivate, models.ComputeSortKey(recentFields, 1000, 2026, "7.5"))
	_ = database.EnqueueTaskWithSortKey("series", 12, "activate", models.PriorityAutoActivate, models.ComputeSortKey(recentFields, 2000, 2021, "9.5"))

	updated, err := database.RefreshPendingSortKeys("year,recent", "alphabetical")
	if err != nil {
		t.Fatalf("RefreshPendingSortKeys failed: %v", err)
	}
	if updated != 4 {
		t.Fatalf("expected 4 updated pending tasks, got %d", updated)
	}

	// PriorityBatch (10) pops before PriorityAutoActivate (5); movies sorted by year DESC -> Movie 1 (2026) before Movie 2 (2020)
	m1, _ := database.PopNextTask("movie")
	m2, _ := database.PopNextTask("movie")
	if m1 == nil || m1.ItemID != 1 || m2 == nil || m2.ItemID != 2 {
		t.Fatalf("expected Movie 1 (2026) before Movie 2 (2020) after RefreshPendingSortKeys, got %+v %+v", m1, m2)
	}
	if err := database.MarkTasksComplete([]int{m1.ID, m2.ID}); err != nil {
		t.Fatalf("MarkTasksComplete failed: %v", err)
	}

	// Remaining PriorityAutoActivate (5) tasks; alphabetical resets sort_key=0 -> FIFO id ASC (11 then 12)
	a1, _ := database.PopNextTask("series")
	a2, _ := database.PopNextTask("series")
	if a1 == nil || a1.ItemID != 11 || a1.SortKey != 0 || a2 == nil || a2.ItemID != 12 || a2.SortKey != 0 {
		t.Fatalf("expected alphabetical activate tasks with sort_key=0 FIFO, got %+v %+v", a1, a2)
	}
	if err := database.MarkTasksComplete([]int{a1.ID, a2.ID}); err != nil {
		t.Fatalf("MarkTasksComplete failed: %v", err)
	}

	// Re-enqueue and switch to provider order ("") -> sort_key resets to 0
	_ = database.EnqueueTaskWithSortKey("movie", 2, "write_movie", models.PriorityBatch, 99999)
	_ = database.EnqueueTaskWithSortKey("movie", 1, "write_movie", models.PriorityBatch, 11111)
	if _, err := database.RefreshPendingSortKeys("", ""); err != nil {
		t.Fatalf("RefreshPendingSortKeys provider order failed: %v", err)
	}
	p1, _ := database.PopNextTask("movie")
	p2, _ := database.PopNextTask("movie")
	if p1 == nil || p1.ItemID != 2 || p1.SortKey != 0 || p2 == nil || p2.ItemID != 1 || p2.SortKey != 0 {
		t.Fatalf("expected provider order (id ASC, sort_key=0: 2 then 1), got %+v %+v", p1, p2)
	}
}

func TestDripCandidatesCSVOrdering(t *testing.T) {
	database, err := Open(filepath.Join(t.TempDir(), "fencerr.db"))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer database.Close()

	now := time.Now()
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{SeriesID: 1, Title: "Show 2022", Year: 2022, Rating: "9.5", LastModified: 1000}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{SeriesID: 2, Title: "Show 2026 Low", Year: 2026, Rating: "6.0", LastModified: 1000}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{SeriesID: 3, Title: "Show 2026 High", Year: 2026, Rating: "8.5", LastModified: 1000}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{SeriesID: 4, Title: "Show 2019 Recent", Year: 2019, Rating: "5.0", LastModified: 5000}, now)

	// recent,year,rating -> 4 (ts 5000), 3 (ts 1000, 2026, 8.5), 2 (ts 1000, 2026, 6.0), 1 (ts 1000, 2022, 9.5)
	got, err := database.GetDripActivationCandidates("recent,year,rating", 10)
	if err != nil || len(got) != 4 || got[0].SeriesID != 4 || got[1].SeriesID != 3 || got[2].SeriesID != 2 || got[3].SeriesID != 1 {
		t.Fatalf("unexpected recent,year,rating order: %+v err=%v", got, err)
	}

	// year,rating -> 3 (2026, 8.5), 2 (2026, 6.0), 1 (2022, 9.5), 4 (2019, 5.0)
	got, err = database.GetDripActivationCandidates("year,rating", 10)
	if err != nil || len(got) != 4 || got[0].SeriesID != 3 || got[1].SeriesID != 2 || got[2].SeriesID != 1 || got[3].SeriesID != 4 {
		t.Fatalf("unexpected year,rating order: %+v err=%v", got, err)
	}

	// "" -> provider order (series_id ASC: 1, 2, 3, 4)
	got, err = database.GetDripActivationCandidates("", 10)
	if err != nil || len(got) != 4 || got[0].SeriesID != 1 || got[1].SeriesID != 2 || got[2].SeriesID != 3 || got[3].SeriesID != 4 {
		t.Fatalf("unexpected provider order: %+v err=%v", got, err)
	}
}

func TestV2ShardingSchemaMigrationAndMeta(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "fencerr.db")
	rawConn, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	_, err = rawConn.Exec(`
		CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
		INSERT INTO schema_meta (key, value) VALUES ('version', '2');
		CREATE TABLE movie_state (
			movie_id INTEGER PRIMARY KEY,
			tmdb_id TEXT NOT NULL DEFAULT '',
			imdb_id TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			year INTEGER DEFAULT 0,
			folder_name TEXT NOT NULL DEFAULT '',
			category_name TEXT NOT NULL DEFAULT '',
			rating TEXT NOT NULL DEFAULT '',
			added_at INTEGER NOT NULL DEFAULT 0,
			is_activated BOOLEAN NOT NULL DEFAULT 0,
			activated_at DATETIME,
			last_checked_at DATETIME,
			deleted_at DATETIME
		);
		CREATE TABLE series_state (
			series_id INTEGER PRIMARY KEY,
			tmdb_id TEXT NOT NULL DEFAULT '',
			imdb_id TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			year INTEGER DEFAULT 0,
			folder_name TEXT NOT NULL DEFAULT '',
			category_name TEXT NOT NULL DEFAULT '',
			rating TEXT NOT NULL DEFAULT '',
			is_activated BOOLEAN NOT NULL DEFAULT 0,
			activated_at DATETIME,
			last_episode_count INTEGER DEFAULT 0,
			last_modified INTEGER DEFAULT 0,
			last_checked_at DATETIME,
			last_refreshed_at DATETIME,
			activation_retry_after DATETIME,
			pending_recheck_after DATETIME,
			deleted_at DATETIME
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
			UNIQUE(item_id, item_type, season_num, episode_num, variant_key)
		);
		CREATE TABLE sync_queue (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			item_type TEXT NOT NULL,
			item_id INTEGER NOT NULL,
			action TEXT NOT NULL,
			priority INTEGER NOT NULL DEFAULT 10,
			sort_key INTEGER NOT NULL DEFAULT 0,
			status TEXT NOT NULL DEFAULT 'pending',
			attempts INTEGER NOT NULL DEFAULT 0,
			last_error TEXT DEFAULT '',
			created_at DATETIME NOT NULL,
			updated_at DATETIME NOT NULL,
			UNIQUE(item_type, item_id, action)
		);
		INSERT INTO movie_state (movie_id, title, year, folder_name) VALUES (1, 'Legacy Movie', 2020, 'Legacy Movie (2020)');
	`)
	if err != nil {
		t.Fatalf("seed pre-shard v2 db: %v", err)
	}
	_ = rawConn.Close()

	database, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(migrated sharding db) failed: %v", err)
	}
	defer database.Close()

	m1, err := database.GetMovieState(1)
	if err != nil || m1 == nil || m1.Shard != "" || m1.LegacyPath != "" {
		t.Fatalf("unexpected migrated movie state: %+v err=%v", m1, err)
	}

	if err := database.SetSchemaMeta("active_shard_count", "16"); err != nil {
		t.Fatalf("SetSchemaMeta failed: %v", err)
	}
	val, ok, err := database.GetSchemaMeta("active_shard_count")
	if err != nil || !ok || val != "16" {
		t.Fatalf("GetSchemaMeta = %q ok=%v err=%v", val, ok, err)
	}

	// Verify shard poll query plan uses idx_sync_queue_shard_poll without TEMP B-TREE
	rows, err := database.conn.Query(`EXPLAIN QUERY PLAN
		SELECT id, item_type, item_id, action, priority, sort_key, shard, status, attempts, last_error, created_at, updated_at
		FROM sync_queue
		WHERE status = 'pending'
		  AND priority = (SELECT MAX(priority) FROM sync_queue WHERE status = 'pending')
		  AND item_type = 'series'
		  AND shard = '03'
		ORDER BY sort_key DESC, id ASC
		LIMIT 1`)
	if err != nil {
		t.Fatal(err)
	}
	var plan strings.Builder
	for rows.Next() {
		var a, b, c int
		var d string
		_ = rows.Scan(&a, &b, &c, &d)
		plan.WriteString(d)
		plan.WriteByte('\n')
	}
	rows.Close()
	if (!strings.Contains(plan.String(), "idx_sync_queue_shard_poll") && !strings.Contains(plan.String(), "idx_sync_queue_item_shard_poll")) || strings.Contains(strings.ToUpper(plan.String()), "TEMP B-TREE") {
		t.Fatalf("expected idx_sync_queue_shard_poll or idx_sync_queue_item_shard_poll without TEMP B-TREE, got:\n%s", plan.String())
	}
}

func TestAnchorFirstShardQueueUpsertsBackfillAndReshardQueries(t *testing.T) {
	database, err := Open(filepath.Join(t.TempDir(), "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	now := time.Now()
	// 1. Preserve existing shard and inherit superseded shard
	_, _, effShard, _, _, err := database.UpsertMovieFromSyncDetailed(MovieState{
		MovieID: 100, TMDBID: "", Title: "Sharded Sup", Year: 2024, FolderName: "Sharded Sup (2024)", Shard: "04", IsActivated: true,
	}, now)
	if err != nil || effShard != "04" {
		t.Fatalf("initial insert shard = %q err=%v", effShard, err)
	}
	_, oldShard, effShard2, supID, _, err := database.UpsertMovieFromSyncDetailed(MovieState{
		MovieID: 101, TMDBID: "5555", Title: "Sharded Sup", Year: 2024, FolderName: "Sharded Sup (2024) [tmdbid=5555]", Shard: "09", IsActivated: true,
	}, now)
	if err != nil || supID != 100 || oldShard != "04" || effShard2 != "04" {
		t.Fatalf("expected inherited shard '04', got old=%q eff=%q sup=%d err=%v", oldShard, effShard2, supID, err)
	}
	// Re-syncing existing legacy movie must NOT overwrite empty shard
	_, _, _, _, _, _ = database.UpsertMovieFromSyncDetailed(MovieState{
		MovieID: 102, TMDBID: "6666", Title: "Legacy Film", Year: 2020, FolderName: "Legacy Film (2020) [tmdbid=6666]", Shard: "", IsActivated: true,
	}, now)
	_, _, effLegacy, _, _, _ := database.UpsertMovieFromSyncDetailed(MovieState{
		MovieID: 102, TMDBID: "6666", Title: "Legacy Film", Year: 2020, FolderName: "Legacy Film (2020) [tmdbid=6666]", Shard: "07", IsActivated: true,
	}, now)
	if effLegacy != "" {
		t.Fatalf("expected existing legacy movie shard preserved as empty, got %q", effLegacy)
	}

	// 2. Anchor-first batch queue popping + VIP override
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 1, "write_series_shell", models.PriorityBatch, 500, "02")
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 2, "write_series_shell", models.PriorityBatch, 400, "07")
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 3, "write_series_shell", models.PriorityBatch, 300, "02")
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 99, "activate", models.PriorityVIP, 0, "")

	tVIP, _ := database.PopNextTaskForBatch("series", "series", "02", true)
	if tVIP == nil || tVIP.ItemID != 99 || tVIP.Priority != models.PriorityVIP {
		t.Fatalf("expected VIP task to bypass shard lock, got %+v", tVIP)
	}
	t1, _ := database.PopNextTaskForBatch("series", "", "", false)
	if t1 == nil || t1.ItemID != 1 || t1.Shard != "02" {
		t.Fatalf("expected global #1 anchor series 1 in shard 02, got %+v", t1)
	}
	t2, _ := database.PopNextTaskForBatch("series", t1.ItemType, t1.Shard, true)
	if t2 == nil || t2.ItemID != 3 || t2.Shard != "02" {
		t.Fatalf("expected series 3 in locked shard 02, got %+v", t2)
	}
	t3, _ := database.PopNextTaskForBatch("series", t1.ItemType, t1.Shard, true)
	if t3 != nil {
		t.Fatalf("expected nil once shard 02 drained under lock, got %+v", t3)
	}
	tNext, _ := database.PopNextTaskForBatch("series", "", "", false)
	if tNext == nil || tNext.ItemID != 2 || tNext.Shard != "07" {
		t.Fatalf("expected remaining shard 07 task after unlock, got %+v", tNext)
	}
	_ = database.MarkTasksComplete([]int{tVIP.ID, t1.ID, t2.ID, tNext.ID})

	// 3. BackfillUnwrittenQueueShards
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{
		SeriesID: 201, TMDBID: "111", Title: "On Legacy Disk", Year: 2022, FolderName: "On Legacy Disk (2022) [tmdbid=111]",
	}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{
		SeriesID: 202, TMDBID: "222", Title: "Not On Disk Yet", Year: 2025, FolderName: "Not On Disk Yet (2025) [tmdbid=222]",
	}, now)
	_ = database.EnqueueTask("series", 201, "write_series_shell", models.PriorityBatch)
	_ = database.EnqueueTask("series", 202, "write_series_shell", models.PriorityBatch)
	existingLegacy := map[string]bool{"On Legacy Disk (2022) [tmdbid=111]": true}
	assigned, err := database.BackfillUnwrittenQueueShards("series", existingLegacy, 16)
	if err != nil || assigned != 1 {
		t.Fatalf("BackfillUnwrittenQueueShards assigned=%d err=%v; want 1", assigned, err)
	}
	s201, _ := database.GetSeriesState(201)
	s202, _ := database.GetSeriesState(202)
	if s201.Shard != "" || s202.Shard == "" {
		t.Fatalf("unexpected shards after backfill: s201=%q s202=%q", s201.Shard, s202.Shard)
	}
	// Verify pending queue task for 202 also got its shard updated
	pTask, _ := database.PopNextTaskForBatch("series", "series", s202.Shard, true)
	if pTask == nil || pTask.ItemID != 202 {
		t.Fatalf("expected queued task 202 backfilled with shard %q, got %+v", s202.Shard, pTask)
	}
	_ = database.MarkTaskComplete(pTask.ID)

	// 4. Reshard batch queries, MarkResharded, ClearLegacyPath, and GetShardStats
	// Legacy movie 102 should be returned for resharding; MarkResharded transitions it cleanly.
	wantM102 := models.ComputeShard("movie", 102, "6666", "", "Legacy Film", 2020, 16)
	mShard, mItems, err := database.GetReshardMovieBatch(16, 10)
	if err != nil || mShard != wantM102 || len(mItems) != 1 || mItems[0].MovieID != 102 {
		t.Fatalf("GetReshardMovieBatch = shard=%q items=%+v err=%v", mShard, mItems, err)
	}
	if err := database.MarkMovieResharded(102, wantM102, filepath.Join("Movies", mItems[0].FolderName)); err != nil {
		t.Fatalf("MarkMovieResharded failed: %v", err)
	}
	stats, err := database.GetShardStats()
	if err != nil || stats.PendingCleanupMovies != 1 || stats.LegacyMovies != 0 || stats.ShardedMovies != 2 {
		t.Fatalf("unexpected ShardStats after MarkMovieResharded: %+v err=%v", stats, err)
	}
	_ = database.ClearMovieLegacyPath(102)
	stats2, _ := database.GetShardStats()
	if stats2.PendingCleanupMovies != 0 {
		t.Fatalf("expected PendingCleanupMovies=0 after Clear, got %+v", stats2)
	}
}

func TestCrossTierShardCoalescingAndSingleShardDripCandidates(t *testing.T) {
	database, err := Open(filepath.Join(t.TempDir(), "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// 1. Verify EXPLAIN QUERY PLAN for cross-tier anchored shard poll uses idx_sync_queue_item_shard_poll without TEMP B-TREE
	rows, err := database.conn.Query(`EXPLAIN QUERY PLAN
		SELECT id, item_type, item_id, action, priority, sort_key, shard, status, attempts, last_error, created_at, updated_at
		FROM sync_queue
		WHERE status = 'pending'
		  AND item_type = 'series'
		  AND shard = '03'
		  AND priority >= 10
		  AND priority < 100
		ORDER BY priority DESC, sort_key DESC, id ASC
		LIMIT 1`)
	if err != nil {
		t.Fatal(err)
	}
	var plan strings.Builder
	for rows.Next() {
		var a, b, c int
		var d string
		_ = rows.Scan(&a, &b, &c, &d)
		plan.WriteString(d)
		plan.WriteByte('\n')
	}
	rows.Close()
	if !strings.Contains(plan.String(), "idx_sync_queue_item_shard_poll") || strings.Contains(strings.ToUpper(plan.String()), "TEMP B-TREE") {
		t.Fatalf("expected idx_sync_queue_item_shard_poll without TEMP B-TREE, got:\n%s", plan.String())
	}

	// 2. Cross-tier shard coalescing in PopNextTaskForBatchMode (excludes drip=5, yields to VIP=100)
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 10, "reconcile_series", models.PriorityReconcile, 100, "02")
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 11, "update_episodes", models.PriorityAiring, 200, "02")
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 12, "write_series_shell", models.PriorityBatch, 900, "02")
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 13, "delete", models.PriorityBatch, 0, "02")
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 14, "activate", models.PriorityAutoActivate, 999, "02")
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 20, "reconcile_series", models.PriorityReconcile, 50, "07")
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 99, "activate", models.PriorityVIP, 0, "08")

	// VIP preempts even when anchored to shard 02
	tVIP, err := database.PopNextTaskForBatchMode("series", "series", "02", true, false)
	if err != nil || tVIP == nil || tVIP.ItemID != 99 || tVIP.Priority != models.PriorityVIP {
		t.Fatalf("expected VIP task 99, got %+v err=%v", tVIP, err)
	}
	_ = database.MarkTaskComplete(tVIP.ID)

	// Drain all non-VIP, non-drip tasks in shard 02 across priority tiers before flushing
	var gotIDs []int
	t1, _ := database.PopNextTaskForBatchMode("series", "", "", false, false)
	if t1 == nil || t1.ItemID != 10 || t1.Shard != "02" {
		t.Fatalf("expected reconcile_series 10 in shard 02, got %+v", t1)
	}
	gotIDs = append(gotIDs, t1.ItemID)
	for {
		nxt, nErr := database.PopNextTaskForBatchMode("series", "series", "02", true, false)
		if nErr != nil {
			t.Fatal(nErr)
		}
		if nxt == nil {
			break
		}
		gotIDs = append(gotIDs, nxt.ItemID)
		_ = database.MarkTaskComplete(nxt.ID)
	}
	_ = database.MarkTaskComplete(t1.ID)

	wantIDs := []int{10, 11, 12, 13}
	if fmt.Sprint(gotIDs) != fmt.Sprint(wantIDs) {
		t.Fatalf("expected cross-tier coalesced order %v in shard 02 (excluding drip 14 and shard 07), got %v", wantIDs, gotIDs)
	}

	// Drain shard 07 reconcile task so only drip task 14 remains
	t20, _ := database.PopNextTaskForBatchMode("series", "", "", false, false)
	if t20 == nil || t20.ItemID != 20 {
		t.Fatalf("expected remaining reconcile task 20 in shard 07, got %+v", t20)
	}
	_ = database.MarkTaskComplete(t20.ID)

	// lockedIsDrip=true drains drip 14 in shard 02, but yields if higher-priority work appears
	_ = database.EnqueueTaskWithSortKeyAndShard("series", 15, "activate", models.PriorityAutoActivate, 800, "02")
	t14, _ := database.PopNextTaskForBatchMode("series", "", "", false, false)
	if t14 == nil || t14.ItemID != 14 {
		t.Fatalf("expected drip task 14 when queue otherwise empty, got %+v", t14)
	}
	// Inject a higher-priority task while lockedIsDrip=true -> must return nil so caller flushes
	_ = database.EnqueueTaskWithSortKeyAndShard("movie", 300, "write_movie", models.PriorityBatch, 100, "01")
	tYield, _ := database.PopNextTaskForBatchMode("series", "series", "02", true, true)
	if tYield != nil {
		t.Fatalf("expected lockedIsDrip=true to yield nil when higher-priority task arrives, got %+v", tYield)
	}
	_ = database.MarkTaskComplete(t14.ID)

	// 3. GetDripActivationCandidatesSingleShard anchors on global #1 show's shard
	now := time.Now()
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{SeriesID: 501, Title: "Rank1 Shard02", LastModified: 5000, Shard: "02"}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{SeriesID: 502, Title: "Rank2 Shard07", LastModified: 4000, Shard: "07"}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{SeriesID: 503, Title: "Rank3 Shard02", LastModified: 3000, Shard: "02"}, now)
	_, _, _, _, _ = database.UpsertSeriesFromSync(SeriesState{SeriesID: 504, Title: "Activated Shard02", LastModified: 9000, Shard: "02"}, now)
	_ = database.SetSeriesActivated(504, "", "Activated Shard02")

	anchorShard, cands, err := database.GetDripActivationCandidatesSingleShard("recent", 5)
	if err != nil {
		t.Fatal(err)
	}
	if anchorShard != "02" || len(cands) != 2 || cands[0].SeriesID != 501 || cands[1].SeriesID != 503 {
		t.Fatalf("GetDripActivationCandidatesSingleShard = shard=%q cands=%+v; want shard=02 ids=[501,503]", anchorShard, cands)
	}
}

func TestDeduplicateTitleYearAndWALBusyGuard(t *testing.T) {
	// 1. deduplicateStateRowsInTx preserves is_activated, activated_at, and last_modified on (title, year) duplicates
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fencerr.db")
	d, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	_, err = d.conn.Exec(`
		INSERT INTO movie_state (movie_id, tmdb_id, title, year, folder_name, is_activated, activated_at)
		VALUES
			(100, '', 'Classic Film', 1995, 'Classic Film (1995)', 1, '2026-02-01 00:00:00'),
			(200, '', 'Classic Film', 1995, 'Classic Film (1995)', 0, NULL);
		INSERT INTO series_state (series_id, tmdb_id, title, year, folder_name, is_activated, activated_at, last_modified)
		VALUES
			(10, '', 'Mystery Show', 2020, 'Mystery Show (2020)', 1, '2026-01-01 12:00:00', 1700000500),
			(20, '', 'Mystery Show', 2020, 'Mystery Show (2020)', 0, NULL, 1700000100);
	`)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := d.conn.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := deduplicateStateRowsInTx(tx); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	mv, err := d.GetMovieState(200)
	if err != nil || mv == nil || !mv.IsActivated || mv.ActivatedAt == nil {
		t.Fatalf("expected winning movie 200 to preserve activation & activated_at, got %+v err=%v", mv, err)
	}
	if oldMv, _ := d.GetMovieState(100); oldMv != nil {
		t.Fatalf("expected duplicate movie 100 deleted, got %+v", oldMv)
	}
	st, err := d.GetSeriesState(20)
	if err != nil || st == nil || !st.IsActivated || st.ActivatedAt == nil || st.LastModified != 1700000500 {
		t.Fatalf("expected winning series 20 to preserve activation, activated_at, and last_modified=1700000500, got %+v err=%v", st, err)
	}
	if oldSt, _ := d.GetSeriesState(10); oldSt != nil {
		t.Fatalf("expected duplicate series 10 deleted, got %+v", oldSt)
	}

	// 2. MigrateLegacyDBFile aborts without deleting WAL sidecar when another connection blocks checkpoint
	walDir := t.TempDir()
	legacyPath := filepath.Join(walDir, "dp2strm.db")
	targetPath := filepath.Join(walDir, "fencerr.db")

	setupConn, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := setupConn.Exec(`PRAGMA journal_mode=WAL; CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1);`); err != nil {
		setupConn.Close()
		t.Fatal(err)
	}
	// Hold an active write transaction open so wal_checkpoint(TRUNCATE) reports busy=1
	txHold, err := setupConn.Begin()
	if err != nil {
		setupConn.Close()
		t.Fatal(err)
	}
	if _, err := txHold.Exec(`INSERT INTO t VALUES (2);`); err != nil {
		_ = txHold.Rollback()
		setupConn.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = txHold.Rollback()
		_ = setupConn.Close()
	}()

	if err := MigrateLegacyDBFile(targetPath); err == nil {
		t.Fatalf("expected MigrateLegacyDBFile to abort while WAL is busy")
	}
	if _, err := os.Stat(targetPath); !os.IsNotExist(err) {
		t.Fatalf("expected fencerr.db not to be created on busy WAL abort")
	}
	if _, err := os.Stat(legacyPath); err != nil {
		t.Fatalf("expected dp2strm.db to remain intact: %v", err)
	}
	if _, err := os.Stat(legacyPath + "-wal"); err != nil {
		t.Fatalf("expected dp2strm.db-wal to remain intact: %v", err)
	}
}

func TestStageTxCommitRollbackAndPlaceholderVerified(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(filepath.Join(dir, "fencerr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	now := time.Now()
	// 1. Rolled-back StageTx leaves no movie/variant/queue rows behind
	sentinelErr := fmt.Errorf("abort chunk")
	if err := d.WithStageTx(func(tx *StageTx) error {
		if _, _, _, _, _, err := tx.UpsertMovieFromSyncDetailed(MovieState{
			MovieID: 901, Title: "Rollback Movie", Year: 2024, IsActivated: true,
		}, now); err != nil {
			return err
		}
		if _, err := tx.SaveStreamVariant(&StreamVariant{
			ItemID: 901, ItemType: "movie", VariantKey: "base", TargetURL: "http://xc/movie/u/p/901.mkv", StreamID: "901", ContainerExtension: "mkv",
		}); err != nil {
			return err
		}
		_ = tx.EnqueueTaskWithSortKeyAndShard("movie", 901, "write_movie", 10, 0, "")
		return sentinelErr
	}); err != sentinelErr {
		t.Fatalf("expected sentinelErr, got %v", err)
	}
	if mv, _ := d.GetMovieState(901); mv != nil {
		t.Fatalf("expected rolled-back movie 901 absent, got %+v", mv)
	}

	// 2. Committed StageTx persists series + queue + GetActivatedSeriesCount
	if err := d.WithStageTx(func(tx *StageTx) error {
		_, _, _, _, _, _, err := tx.UpsertSeriesFromSyncDetailed(SeriesState{SeriesID: 1, Title: "Act Show", Year: 2024}, now)
		if err != nil {
			return err
		}
		_, _, _, _, _, _, err = tx.UpsertSeriesFromSyncDetailed(SeriesState{SeriesID: 2, Title: "Unact Show", Year: 2024}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.SetSeriesActivated(1, "100", "Act Show"); err != nil {
		t.Fatal(err)
	}
	actCount, err := d.GetActivatedSeriesCount()
	if err != nil || actCount != 1 {
		t.Fatalf("GetActivatedSeriesCount = %d, err=%v; want 1", actCount, err)
	}

	// 3. placeholder_verified_at persists across re-activation and clears on unactivation
	verifiedAt := time.Now().UTC().Truncate(time.Second)
	if err := d.MarkSeriesPlaceholderVerified(1, verifiedAt); err != nil {
		t.Fatal(err)
	}
	if err := d.SetSeriesActivated(1, "100", "Act Show"); err != nil {
		t.Fatal(err)
	}
	st, err := d.GetSeriesState(1)
	if err != nil || st == nil || st.PlaceholderVerifiedAt == nil {
		t.Fatalf("expected PlaceholderVerifiedAt preserved while already activated, got %+v err=%v", st, err)
	}
	if err := d.SetSeriesUnactivated(1, nil); err != nil {
		t.Fatal(err)
	}
	stAfter, err := d.GetSeriesState(1)
	if err != nil || stAfter == nil || stAfter.PlaceholderVerifiedAt != nil {
		t.Fatalf("expected PlaceholderVerifiedAt cleared on unactivation, got %+v err=%v", stAfter, err)
	}
}
