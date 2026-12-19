package db

import (
	"database/sql"
	"fmt"
	"log"
	"path/filepath"
	"regexp"
	"strings"

	"dp2strm/pkg/sanitizer"
)

const currentSchemaVersion = "2"

var (
	tmdbTagRegex = regexp.MustCompile(`\[tmdbid=([^\]]+)\]`)
	imdbTagRegex = regexp.MustCompile(`\[imdbid=([^\]]+)\]`)
)

func extractEmbeddedIDs(folderName string) (tmdbID, imdbID string) {
	if m := tmdbTagRegex.FindStringSubmatch(folderName); len(m) > 1 {
		tmdbID = strings.TrimSpace(m[1])
	}
	if m := imdbTagRegex.FindStringSubmatch(folderName); len(m) > 1 {
		imdbID = strings.TrimSpace(m[1])
	}
	return tmdbID, imdbID
}

func (d *DB) initAndMigrateSchema() error {
	baseSchema := `
	CREATE TABLE IF NOT EXISTS schema_meta (
		key TEXT PRIMARY KEY,
		value TEXT NOT NULL
	);

	CREATE TABLE IF NOT EXISTS movie_state (
		movie_id INTEGER PRIMARY KEY,
		tmdb_id TEXT NOT NULL DEFAULT '',
		imdb_id TEXT NOT NULL DEFAULT '',
		title TEXT NOT NULL DEFAULT '',
		year INTEGER DEFAULT 0,
		folder_name TEXT NOT NULL DEFAULT '',
		shard TEXT NOT NULL DEFAULT '',
		legacy_path TEXT NOT NULL DEFAULT '',
		category_name TEXT NOT NULL DEFAULT '',
		rating TEXT NOT NULL DEFAULT '',
		added_at INTEGER NOT NULL DEFAULT 0,
		is_activated BOOLEAN NOT NULL DEFAULT 0,
		activated_at DATETIME,
		last_checked_at DATETIME,
		deleted_at DATETIME
	);

	CREATE TABLE IF NOT EXISTS series_state (
		series_id INTEGER PRIMARY KEY,
		tmdb_id TEXT NOT NULL DEFAULT '',
		imdb_id TEXT NOT NULL DEFAULT '',
		title TEXT NOT NULL DEFAULT '',
		year INTEGER DEFAULT 0,
		folder_name TEXT NOT NULL DEFAULT '',
		shard TEXT NOT NULL DEFAULT '',
		legacy_path TEXT NOT NULL DEFAULT '',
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
		placeholder_verified_at DATETIME,
		deleted_at DATETIME
	);

	CREATE TABLE IF NOT EXISTS stream_variants (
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

	CREATE TABLE IF NOT EXISTS sync_queue (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		item_type TEXT NOT NULL,
		item_id INTEGER NOT NULL,
		action TEXT NOT NULL,
		priority INTEGER NOT NULL DEFAULT 10,
		sort_key INTEGER NOT NULL DEFAULT 0,
		shard TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'pending',
		attempts INTEGER NOT NULL DEFAULT 0,
		last_error TEXT DEFAULT '',
		created_at DATETIME NOT NULL,
		updated_at DATETIME NOT NULL,
		UNIQUE(item_type, item_id, action)
	);

	CREATE TABLE IF NOT EXISTS activation_audit (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		series_id INTEGER NOT NULL,
		source TEXT NOT NULL DEFAULT 'auto',
		activated_at DATETIME NOT NULL
	);
	`
	if _, err := d.conn.Exec(baseSchema); err != nil {
		return err
	}

	var storedVersion string
	_ = d.conn.QueryRow(`SELECT value FROM schema_meta WHERE key = 'version'`).Scan(&storedVersion)
	if storedVersion != currentSchemaVersion {
		if err := d.migrateV1ToV2(); err != nil {
			return err
		}
	}

	if err := d.ensureSyncQueueSortKeySchema(); err != nil {
		return err
	}
	if err := d.ensureShardingSchema(); err != nil {
		return err
	}
	if err := d.ensurePlaceholderVerifiedSchema(); err != nil {
		return err
	}

	// Ensure v2 indexes exist (after any legacy index referencing dropped v1 columns has been replaced).
	indexes := `
	CREATE INDEX IF NOT EXISTS idx_series_state_activated ON series_state(is_activated, deleted_at);
	CREATE INDEX IF NOT EXISTS idx_series_state_drip ON series_state(is_activated, deleted_at, activation_retry_after);
	CREATE INDEX IF NOT EXISTS idx_series_state_tmdb ON series_state(tmdb_id);
	CREATE INDEX IF NOT EXISTS idx_series_state_imdb ON series_state(imdb_id);
	CREATE INDEX IF NOT EXISTS idx_series_state_title_year ON series_state(title, year);
	CREATE INDEX IF NOT EXISTS idx_series_state_shard ON series_state(shard, deleted_at);
	CREATE INDEX IF NOT EXISTS idx_series_state_legacy_cleanup ON series_state(legacy_path) WHERE legacy_path != '';
	CREATE INDEX IF NOT EXISTS idx_movie_state_deleted ON movie_state(deleted_at);
	CREATE INDEX IF NOT EXISTS idx_movie_state_tmdb ON movie_state(tmdb_id);
	CREATE INDEX IF NOT EXISTS idx_movie_state_imdb ON movie_state(imdb_id);
	CREATE INDEX IF NOT EXISTS idx_movie_state_title_year ON movie_state(title, year);
	CREATE INDEX IF NOT EXISTS idx_movie_state_shard ON movie_state(shard, deleted_at);
	CREATE INDEX IF NOT EXISTS idx_movie_state_legacy_cleanup ON movie_state(legacy_path) WHERE legacy_path != '';
	CREATE INDEX IF NOT EXISTS idx_stream_variants_lookup ON stream_variants(item_id, item_type, season_num, episode_num, variant_key);
	CREATE INDEX IF NOT EXISTS idx_sync_queue_poll ON sync_queue(status, priority DESC, sort_key DESC, id ASC);
	CREATE INDEX IF NOT EXISTS idx_sync_queue_type_poll ON sync_queue(status, priority DESC, item_type, sort_key DESC, id ASC);
	CREATE INDEX IF NOT EXISTS idx_sync_queue_shard_poll ON sync_queue(status, priority DESC, item_type, shard, sort_key DESC, id ASC);
	CREATE INDEX IF NOT EXISTS idx_sync_queue_item_shard_poll ON sync_queue(status, item_type, shard, priority DESC, sort_key DESC, id ASC);
	CREATE INDEX IF NOT EXISTS idx_activation_audit_time ON activation_audit(source, activated_at);
	`
	if _, err := d.conn.Exec(indexes); err != nil {
		return err
	}

	return nil
}

func (d *DB) ensureSyncQueueSortKeySchema() error {
	rows, err := d.conn.Query(`PRAGMA table_info(sync_queue);`)
	if err != nil {
		return err
	}
	hasSortKey := false
	for rows.Next() {
		var cid, notNull, pk int
		var name, colType string
		var dflt sql.NullString
		if sErr := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); sErr == nil {
			if strings.EqualFold(name, "sort_key") {
				hasSortKey = true
			}
		}
	}
	rErr := rows.Err()
	rows.Close()
	if rErr != nil {
		return rErr
	}

	if !hasSortKey {
		if _, err := d.conn.Exec(`ALTER TABLE sync_queue ADD COLUMN sort_key INTEGER NOT NULL DEFAULT 0;`); err != nil {
			return err
		}
	}

	for _, idxName := range []string{"idx_sync_queue_poll", "idx_sync_queue_type_poll"} {
		var idxSQL sql.NullString
		qErr := d.conn.QueryRow(`SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?`, idxName).Scan(&idxSQL)
		if qErr == nil && idxSQL.Valid && !strings.Contains(strings.ToLower(idxSQL.String), "sort_key") {
			if _, dErr := d.conn.Exec(`DROP INDEX IF EXISTS ` + idxName); dErr != nil {
				return dErr
			}
		}
	}
	return nil
}

func (d *DB) ensureShardingSchema() error {
	textDef := `TEXT NOT NULL DEFAULT ''`
	if err := d.ensureTableColumns("movie_state", [][2]string{{"shard", textDef}, {"legacy_path", textDef}}); err != nil {
		return err
	}
	if err := d.ensureTableColumns("series_state", [][2]string{{"shard", textDef}, {"legacy_path", textDef}}); err != nil {
		return err
	}
	return d.ensureTableColumns("sync_queue", [][2]string{{"shard", textDef}})
}

func (d *DB) ensurePlaceholderVerifiedSchema() error {
	return d.ensureTableColumns("series_state", [][2]string{{"placeholder_verified_at", "DATETIME"}})
}

func (d *DB) ensureTableColumns(table string, cols [][2]string) error {
	rows, err := d.conn.Query(fmt.Sprintf(`PRAGMA table_info(%s);`, table))
	if err != nil {
		return err
	}
	existing := make(map[string]bool)
	for rows.Next() {
		var cid, notNull, pk int
		var name, colType string
		var dflt sql.NullString
		if sErr := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); sErr == nil {
			existing[strings.ToLower(name)] = true
		}
	}
	rErr := rows.Err()
	rows.Close()
	if rErr != nil {
		return rErr
	}

	for _, col := range cols {
		if !existing[strings.ToLower(col[0])] {
			stmt := fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s;`, table, col[0], col[1])
			if _, err := d.conn.Exec(stmt); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *DB) migrateV1ToV2() error {
	// 1. Add any missing v2 columns to existing v1 tables before opening the migration transaction.
	addColumns := []string{
		`ALTER TABLE movie_state ADD COLUMN year INTEGER DEFAULT 0;`,
		`ALTER TABLE movie_state ADD COLUMN folder_name TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE movie_state ADD COLUMN imdb_id TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE movie_state ADD COLUMN last_checked_at DATETIME;`,
		`ALTER TABLE movie_state ADD COLUMN category_name TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE movie_state ADD COLUMN rating TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE movie_state ADD COLUMN added_at INTEGER NOT NULL DEFAULT 0;`,
		`ALTER TABLE movie_state ADD COLUMN deleted_at DATETIME;`,

		`ALTER TABLE series_state ADD COLUMN year INTEGER DEFAULT 0;`,
		`ALTER TABLE series_state ADD COLUMN folder_name TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE series_state ADD COLUMN imdb_id TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE series_state ADD COLUMN last_checked_at DATETIME;`,
		`ALTER TABLE series_state ADD COLUMN last_refreshed_at DATETIME;`,
		`ALTER TABLE series_state ADD COLUMN category_name TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE series_state ADD COLUMN rating TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE series_state ADD COLUMN activation_retry_after DATETIME;`,
		`ALTER TABLE series_state ADD COLUMN pending_recheck_after DATETIME;`,
		`ALTER TABLE series_state ADD COLUMN deleted_at DATETIME;`,
	}
	for _, stmt := range addColumns {
		_, _ = d.conn.Exec(stmt)
	}

	tx, err := d.conn.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// 2. Normalize legacy timestamp strings into fixed-width UTC.
	if err := normalizeTimestampsInTx(tx); err != nil {
		log.Printf("[DB] Warning normalizing timestamps during v1->v2 migration: %v", err)
	}

	// 3. Deduplicate any historical duplicate state rows before migrating soft deletes.
	if err := deduplicateStateRowsInTx(tx); err != nil {
		return fmt.Errorf("deduplicate v1 state rows: %w", err)
	}

	// 4. Migrate legacy soft_deleted_items into movie_state.deleted_at / series_state.deleted_at.
	if tableExistsInTx(tx, "soft_deleted_items") {
		if err := migrateSoftDeletedTableInTx(tx); err != nil {
			return fmt.Errorf("migrate soft_deleted_items: %w", err)
		}
		if _, err := tx.Exec(`DROP TABLE IF EXISTS soft_deleted_items;`); err != nil {
			return err
		}
	}
	_, _ = tx.Exec(`DROP TABLE IF EXISTS removal_audit;`)

	// 5. Migrate legacy v1 queue action names ('pass1' -> 'write_movie' / 'write_series_shell').
	_, _ = tx.Exec(`UPDATE OR IGNORE sync_queue SET action = 'write_movie' WHERE item_type = 'movie' AND action = 'pass1';`)
	_, _ = tx.Exec(`UPDATE OR IGNORE sync_queue SET action = 'write_series_shell' WHERE item_type = 'series' AND action = 'pass1';`)
	_, _ = tx.Exec(`DELETE FROM sync_queue WHERE action = 'pass1';`)

	// 6. Drop obsolete v1 index & columns when upgrading from v1.
	_, _ = tx.Exec(`DROP INDEX IF EXISTS idx_series_state_activated;`)
	dropColumns := []string{
		`ALTER TABLE series_state DROP COLUMN status;`,
		`ALTER TABLE series_state DROP COLUMN next_episode_air_date;`,
		`ALTER TABLE series_state DROP COLUMN dispatcharr_updated_at;`,
		`ALTER TABLE stream_variants DROP COLUMN last_tapped_at;`,
	}
	for _, stmt := range dropColumns {
		_, _ = tx.Exec(stmt)
	}

	// 7. Reset legacy REST /proxy/vod/ variants cleanly:
	//    - Movies are recreated immediately on first XC StageCatalog pass.
	//    - Activated series get last_modified reset to 0 so the first XC StageCatalog pass
	//      sees upstream last_modified > 0 (or refreshes pending) and updates episodes cleanly.
	_, _ = tx.Exec(`DELETE FROM stream_variants WHERE item_type = 'movie' AND target_url LIKE '%/proxy/vod/%';`)
	_, _ = tx.Exec(`UPDATE series_state SET last_modified = 0 WHERE is_activated = 1 AND series_id IN (SELECT DISTINCT item_id FROM stream_variants WHERE item_type = 'series' AND target_url LIKE '%/proxy/vod/%');`)

	if _, err := tx.Exec(`INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('version', ?);`, currentSchemaVersion); err != nil {
		return err
	}

	return tx.Commit()
}

func tableExistsInTx(tx *sql.Tx, name string) bool {
	var count int
	err := tx.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`, name).Scan(&count)
	return err == nil && count > 0
}

func migrateSoftDeletedTableInTx(tx *sql.Tx) error {
	rows, err := tx.Query(`SELECT item_path, item_type, CAST(soft_deleted_at AS TEXT) FROM soft_deleted_items`)
	if err != nil {
		return err
	}
	type sdRow struct {
		path      string
		itemType  string
		deletedAt string
	}
	var entries []sdRow
	for rows.Next() {
		var r sdRow
		var rawTS sql.NullString
		if sErr := rows.Scan(&r.path, &r.itemType, &rawTS); sErr == nil {
			if rawTS.Valid {
				if parsed, ok := parseDBTimeString(rawTS.String); ok {
					r.deletedAt = formatDBTime(parsed)
				} else {
					r.deletedAt = rawTS.String
				}
			}
			entries = append(entries, r)
		}
	}
	rows.Close()

	for _, e := range entries {
		if e.deletedAt == "" {
			continue
		}
		folderName := filepath.Base(e.path)
		tmdbID, imdbID := extractEmbeddedIDs(folderName)
		parsedTitle, parsedYear := sanitizer.ExtractYearAndTitle(folderName)

		if e.itemType == "movie" {
			_, _ = tx.Exec(`
				UPDATE movie_state
				SET deleted_at = COALESCE(deleted_at, ?)
				WHERE folder_name = ?
				   OR (? != '' AND ? != '0' AND tmdb_id = ?)
				   OR (? != '' AND imdb_id = ?)
				   OR (? != '' AND ? > 0 AND title = ? AND year = ?);
			`, e.deletedAt, folderName, tmdbID, tmdbID, tmdbID, imdbID, imdbID, parsedTitle, parsedYear, parsedTitle, parsedYear)
		} else if e.itemType == "series" {
			_, _ = tx.Exec(`
				UPDATE series_state
				SET deleted_at = COALESCE(deleted_at, ?)
				WHERE folder_name = ?
				   OR (? != '' AND ? != '0' AND tmdb_id = ?)
				   OR (? != '' AND imdb_id = ?)
				   OR (? != '' AND ? > 0 AND title = ? AND year = ?);
			`, e.deletedAt, folderName, tmdbID, tmdbID, tmdbID, imdbID, imdbID, parsedTitle, parsedYear, parsedTitle, parsedYear)
		}
	}
	return nil
}

func normalizeTimestampsInTx(tx *sql.Tx) error {
	targets := []struct {
		table string
		col   string
	}{
		{"series_state", "activated_at"},
		{"series_state", "last_checked_at"},
		{"series_state", "last_refreshed_at"},
		{"series_state", "activation_retry_after"},
		{"series_state", "pending_recheck_after"},
		{"series_state", "deleted_at"},
		{"movie_state", "activated_at"},
		{"movie_state", "last_checked_at"},
		{"movie_state", "deleted_at"},
		{"stream_variants", "updated_at"},
		{"sync_queue", "created_at"},
		{"sync_queue", "updated_at"},
		{"activation_audit", "activated_at"},
	}

	for _, target := range targets {
		selectQ := fmt.Sprintf(
			`SELECT rowid, CAST(%s AS TEXT) FROM %s WHERE %s IS NOT NULL AND CAST(%s AS TEXT) != '' AND CAST(%s AS TEXT) NOT LIKE '____-__-__ __:__:__._________+00:00'`,
			target.col, target.table, target.col, target.col, target.col,
		)
		rows, qErr := tx.Query(selectQ)
		if qErr != nil {
			continue
		}
		type rowVal struct {
			rowid int64
			val   string
		}
		var updates []rowVal
		for rows.Next() {
			var rid int64
			var raw sql.NullString
			if sErr := rows.Scan(&rid, &raw); sErr == nil && raw.Valid {
				if parsed, ok := parseDBTimeString(raw.String); ok {
					updates = append(updates, rowVal{rowid: rid, val: formatDBTime(parsed)})
				}
			}
		}
		rows.Close()
		if len(updates) == 0 {
			continue
		}
		updStmt, pErr := tx.Prepare(fmt.Sprintf(`UPDATE %s SET %s = ? WHERE rowid = ?`, target.table, target.col))
		if pErr != nil {
			return pErr
		}
		for _, u := range updates {
			_, _ = updStmt.Exec(u.val, u.rowid)
		}
		updStmt.Close()
	}
	return nil
}

func deduplicateStateRowsInTx(tx *sql.Tx) error {
	transfer := func(itemType string, oldID, newID int) {
		_, _ = tx.Exec(`UPDATE OR IGNORE stream_variants SET item_id = ? WHERE item_type = ? AND item_id = ?`, newID, itemType, oldID)
		_, _ = tx.Exec(`DELETE FROM stream_variants WHERE item_type = ? AND item_id = ?`, itemType, oldID)
	}

	collectPairs := func(table, idCol string) [][2]int {
		q := fmt.Sprintf(`
			SELECT s.%s, w.max_id
			FROM %s s
			JOIN (
				SELECT tmdb_id, MAX(%s) AS max_id FROM %s
				WHERE tmdb_id != '' AND tmdb_id != '0'
				GROUP BY tmdb_id HAVING COUNT(*) > 1
			) w ON s.tmdb_id = w.tmdb_id AND s.%s != w.max_id
			UNION ALL
			SELECT s.%s, w.max_id
			FROM %s s
			JOIN (
				SELECT title, year, MAX(%s) AS max_id FROM %s
				WHERE (tmdb_id = '' OR tmdb_id = '0') AND title != '' AND year > 0
				GROUP BY title, year HAVING COUNT(*) > 1
			) w ON (s.tmdb_id = '' OR s.tmdb_id = '0') AND s.title = w.title AND s.year = w.year AND s.%s != w.max_id
		`, idCol, table, idCol, table, idCol, idCol, table, idCol, table, idCol)
		rows, err := tx.Query(q)
		if err != nil {
			return nil
		}
		defer rows.Close()
		var pairs [][2]int
		for rows.Next() {
			var oldID, newID int
			if err := rows.Scan(&oldID, &newID); err == nil {
				pairs = append(pairs, [2]int{oldID, newID})
			}
		}
		return pairs
	}

	// Preserve activation flag, activated_at, and series last_modified on winning rows
	// for both tmdb_id and (title, year) duplicate groups before pruning losers.
	for _, p := range collectPairs("movie_state", "movie_id") {
		if _, err := tx.Exec(`
			UPDATE movie_state
			SET is_activated = CASE
					WHEN is_activated = 1 OR EXISTS (SELECT 1 FROM movie_state o WHERE o.movie_id = ? AND o.is_activated = 1)
					THEN 1 ELSE 0 END,
				activated_at = COALESCE(activated_at, (SELECT o.activated_at FROM movie_state o WHERE o.movie_id = ?))
			WHERE movie_id = ?
		`, p[0], p[0], p[1]); err != nil {
			return fmt.Errorf("failed to preserve winning movie_state metadata for %d -> %d: %w", p[0], p[1], err)
		}
		transfer("movie", p[0], p[1])
		_, _ = tx.Exec(`DELETE FROM movie_state WHERE movie_id = ?`, p[0])
	}
	for _, p := range collectPairs("series_state", "series_id") {
		if _, err := tx.Exec(`
			UPDATE series_state
			SET is_activated = CASE
					WHEN is_activated = 1 OR EXISTS (SELECT 1 FROM series_state o WHERE o.series_id = ? AND o.is_activated = 1)
					THEN 1 ELSE 0 END,
				activated_at = COALESCE(activated_at, (SELECT o.activated_at FROM series_state o WHERE o.series_id = ?)),
				last_modified = CASE
					WHEN COALESCE(last_modified, 0) >= COALESCE((SELECT o.last_modified FROM series_state o WHERE o.series_id = ?), 0)
					THEN last_modified
					ELSE (SELECT o.last_modified FROM series_state o WHERE o.series_id = ?) END
			WHERE series_id = ?
		`, p[0], p[0], p[0], p[0], p[1]); err != nil {
			return fmt.Errorf("failed to preserve winning series_state metadata for %d -> %d: %w", p[0], p[1], err)
		}
		transfer("series", p[0], p[1])
		_, _ = tx.Exec(`DELETE FROM series_state WHERE series_id = ?`, p[0])
	}

	_, _ = tx.Exec(`DELETE FROM stream_variants WHERE item_type = 'movie' AND item_id NOT IN (SELECT movie_id FROM movie_state);`)
	_, _ = tx.Exec(`DELETE FROM stream_variants WHERE item_type = 'series' AND item_id NOT IN (SELECT series_id FROM series_state);`)
	return nil
}
