package db

import (
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"

	"dp2strm/pkg/models"
	"dp2strm/pkg/sanitizer"
)

// MovieState represents the SQLite record for a Movie entity.
type MovieState struct {
	MovieID       int
	TMDBID        string
	IMDBID        string
	Title         string
	Year          int
	FolderName    string
	CategoryName  string
	Rating        string
	AddedAt       int64
	IsActivated   bool
	ActivatedAt   *time.Time
	LastCheckedAt *time.Time
	DeletedAt     *time.Time
	Shard         string
	LegacyPath    string
}

// SeriesState represents the SQLite record for a TV series entity.
type SeriesState struct {
	SeriesID             int
	TMDBID               string
	IMDBID               string
	Title                string
	Year                 int
	FolderName           string
	CategoryName         string
	Rating               string
	IsActivated          bool
	ActivatedAt          *time.Time
	LastEpisodeCount     int
	LastModified         int64
	LastCheckedAt        *time.Time
	LastRefreshedAt       *time.Time
	ActivationRetryAfter  *time.Time
	PendingRecheckAfter   *time.Time
	PlaceholderVerifiedAt *time.Time
	DeletedAt             *time.Time
	Shard                 string
	LegacyPath            string
}

const movieSelectColumns = `movie_id, tmdb_id, imdb_id, title, year, folder_name, category_name, rating, added_at, is_activated, activated_at, last_checked_at, deleted_at, shard, legacy_path`
const seriesSelectColumns = `series_id, tmdb_id, imdb_id, title, year, folder_name, category_name, rating, is_activated, activated_at, last_episode_count, last_modified, last_checked_at, last_refreshed_at, activation_retry_after, pending_recheck_after, placeholder_verified_at, deleted_at, shard, legacy_path`

func (d *DB) scanMovieRow(scanner interface{ Scan(...any) error }) (*MovieState, error) {
	var m MovieState
	var actAt, chkAt, delAt sql.NullTime
	err := scanner.Scan(
		&m.MovieID, &m.TMDBID, &m.IMDBID, &m.Title, &m.Year, &m.FolderName,
		&m.CategoryName, &m.Rating, &m.AddedAt, &m.IsActivated,
		&actAt, &chkAt, &delAt, &m.Shard, &m.LegacyPath,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if actAt.Valid {
		m.ActivatedAt = &actAt.Time
	}
	if chkAt.Valid {
		m.LastCheckedAt = &chkAt.Time
	}
	if delAt.Valid {
		m.DeletedAt = &delAt.Time
	}
	return &m, nil
}

func (d *DB) scanSeriesRow(scanner interface{ Scan(...any) error }) (*SeriesState, error) {
	var s SeriesState
	var actAt, chkAt, refAt, retryAt, recheckAt, phVerifiedAt, delAt sql.NullTime
	err := scanner.Scan(
		&s.SeriesID, &s.TMDBID, &s.IMDBID, &s.Title, &s.Year, &s.FolderName,
		&s.CategoryName, &s.Rating, &s.IsActivated, &actAt,
		&s.LastEpisodeCount, &s.LastModified, &chkAt, &refAt,
		&retryAt, &recheckAt, &phVerifiedAt, &delAt, &s.Shard, &s.LegacyPath,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if actAt.Valid {
		s.ActivatedAt = &actAt.Time
	}
	if chkAt.Valid {
		s.LastCheckedAt = &chkAt.Time
	}
	if refAt.Valid {
		s.LastRefreshedAt = &refAt.Time
	}
	if retryAt.Valid {
		s.ActivationRetryAfter = &retryAt.Time
	}
	if recheckAt.Valid {
		s.PendingRecheckAfter = &recheckAt.Time
	}
	if phVerifiedAt.Valid {
		s.PlaceholderVerifiedAt = &phVerifiedAt.Time
	}
	if delAt.Valid {
		s.DeletedAt = &delAt.Time
	}
	return &s, nil
}

// --- Movie Queries ---

func (d *DB) getMovieStateWith(q sqlExecer, movieID int) (*MovieState, error) {
	return d.scanMovieRow(q.QueryRow(`SELECT `+movieSelectColumns+` FROM movie_state WHERE movie_id = ?`, movieID))
}

func (d *DB) GetMovieState(movieID int) (*MovieState, error) {
	return d.getMovieStateWith(d.conn, movieID)
}

func (stx *StageTx) GetMovieState(movieID int) (*MovieState, error) {
	return stx.db.getMovieStateWith(stx.tx, movieID)
}

func (d *DB) GetAllMovieStates() ([]*MovieState, error) {
	rows, err := d.conn.Query(`SELECT ` + movieSelectColumns + ` FROM movie_state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*MovieState
	for rows.Next() {
		if m, sErr := d.scanMovieRow(rows); sErr == nil && m != nil {
			out = append(out, m)
		}
	}
	return out, rows.Err()
}

// GetMovieIDByIdentifier resolves "tmdb:<id>", "imdb:<id>", or numeric ID to the active MovieID.
func (d *DB) GetMovieIDByIdentifier(identifier string) (int, string, error) {
	raw := strings.TrimSpace(identifier)
	if raw == "" {
		return 0, "", fmt.Errorf("empty movie identifier")
	}

	if strings.HasPrefix(strings.ToLower(raw), "tmdb:") {
		tmdb := strings.TrimSpace(raw[5:])
		var movieID int
		var foundTMDB string
		err := d.conn.QueryRow(
			`SELECT movie_id, tmdb_id FROM movie_state WHERE tmdb_id = ? ORDER BY (deleted_at IS NOT NULL) ASC, movie_id DESC LIMIT 1`,
			tmdb,
		).Scan(&movieID, &foundTMDB)
		if err == sql.ErrNoRows {
			return 0, tmdb, nil
		}
		return movieID, foundTMDB, err
	}

	if strings.HasPrefix(strings.ToLower(raw), "imdb:") {
		imdb := strings.TrimSpace(raw[5:])
		var movieID int
		var foundTMDB string
		err := d.conn.QueryRow(
			`SELECT movie_id, tmdb_id FROM movie_state WHERE imdb_id = ? ORDER BY (deleted_at IS NOT NULL) ASC, movie_id DESC LIMIT 1`,
			imdb,
		).Scan(&movieID, &foundTMDB)
		if err == sql.ErrNoRows {
			return 0, "", nil
		}
		return movieID, foundTMDB, err
	}

	if numID, err := strconv.Atoi(raw); err == nil && numID > 0 {
		var movieID int
		var foundTMDB string
		err := d.conn.QueryRow(`SELECT movie_id, tmdb_id FROM movie_state WHERE movie_id = ? LIMIT 1`, numID).Scan(&movieID, &foundTMDB)
		if err == sql.ErrNoRows {
			return 0, "", nil
		}
		return movieID, foundTMDB, err
	}

	return 0, "", fmt.Errorf("unrecognized movie identifier format: %s", identifier)
}

// UpsertMovieFromSync inserts or updates a movie during catalog sync, clearing deleted_at
// and migrating any superseded older movie_id row matching the same fingerprint.
func (d *DB) UpsertMovieFromSync(m MovieState, checkedAt time.Time) (oldFolder string, supersededID int, folderChanged bool, err error) {
	oldFolder, _, _, supersededID, folderChanged, err = d.UpsertMovieFromSyncDetailed(m, checkedAt)
	return oldFolder, supersededID, folderChanged, err
}

// UpsertMovieFromSyncDetailed inserts or updates a movie and also returns the superseded/existing
// shard and effective shard preserved on the winning row.
func (d *DB) UpsertMovieFromSyncDetailed(m MovieState, checkedAt time.Time) (oldFolder, oldShard, effectiveShard string, supersededID int, folderChanged bool, err error) {
	tx, err := d.conn.Begin()
	if err != nil {
		return "", "", "", 0, false, err
	}
	defer tx.Rollback()

	oldFolder, oldShard, effectiveShard, supersededID, folderChanged, err = upsertMovieFromSyncInTx(tx, m, checkedAt)
	if err != nil {
		return "", "", "", 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return "", "", "", 0, false, err
	}
	return oldFolder, oldShard, effectiveShard, supersededID, folderChanged, nil
}

// UpsertMovieFromSyncDetailed performs a movie upsert within the active StageTx.
func (stx *StageTx) UpsertMovieFromSyncDetailed(m MovieState, checkedAt time.Time) (oldFolder, oldShard, effectiveShard string, supersededID int, folderChanged bool, err error) {
	return upsertMovieFromSyncInTx(stx.tx, m, checkedAt)
}

func upsertMovieFromSyncInTx(tx *sql.Tx, m MovieState, checkedAt time.Time) (oldFolder, oldShard, effectiveShard string, supersededID int, folderChanged bool, err error) {
	nowStr := formatDBTime(checkedAt)

	// Find any existing row by ID first, else by TMDB / IMDB / (Title + Year).
	var existingID int
	var existingFolder, existingShard, existingLegacy string
	var existingActivated bool
	var existingActAt sql.NullTime

	err = tx.QueryRow(`SELECT movie_id, folder_name, shard, legacy_path, is_activated, activated_at FROM movie_state WHERE movie_id = ?`, m.MovieID).
		Scan(&existingID, &existingFolder, &existingShard, &existingLegacy, &existingActivated, &existingActAt)
	if err == sql.ErrNoRows {
		existingID = 0
	} else if err != nil {
		return "", "", "", 0, false, err
	}
	oldShard = existingShard

	// Check for superseded row under a different ID matching TMDB, IMDB, or Title+Year.
	if m.TMDBID != "" && m.TMDBID != "0" {
		var sID int
		var sFolder, sShard, sLegacy string
		var sAct bool
		var sActAt sql.NullTime
		sErr := tx.QueryRow(`SELECT movie_id, folder_name, shard, legacy_path, is_activated, activated_at FROM movie_state WHERE tmdb_id = ? AND movie_id != ? ORDER BY movie_id DESC LIMIT 1`, m.TMDBID, m.MovieID).
			Scan(&sID, &sFolder, &sShard, &sLegacy, &sAct, &sActAt)
		if sErr == nil && sID > 0 {
			supersededID = sID
			if existingFolder == "" {
				existingFolder = sFolder
				oldShard = sShard
			} else if existingID == 0 {
				oldShard = sShard
			}
			if existingShard == "" {
				existingShard = sShard
			}
			if existingLegacy == "" {
				existingLegacy = sLegacy
			}
			if sAct {
				existingActivated = true
			}
			if !existingActAt.Valid && sActAt.Valid {
				existingActAt = sActAt
			}
		}
	}
	if supersededID == 0 && m.IMDBID != "" {
		var sID int
		var sFolder, sShard, sLegacy string
		var sAct bool
		var sActAt sql.NullTime
		sErr := tx.QueryRow(`SELECT movie_id, folder_name, shard, legacy_path, is_activated, activated_at FROM movie_state WHERE imdb_id = ? AND movie_id != ? ORDER BY movie_id DESC LIMIT 1`, m.IMDBID, m.MovieID).
			Scan(&sID, &sFolder, &sShard, &sLegacy, &sAct, &sActAt)
		if sErr == nil && sID > 0 {
			supersededID = sID
			if existingFolder == "" {
				existingFolder = sFolder
				oldShard = sShard
			} else if existingID == 0 {
				oldShard = sShard
			}
			if existingShard == "" {
				existingShard = sShard
			}
			if existingLegacy == "" {
				existingLegacy = sLegacy
			}
			if sAct {
				existingActivated = true
			}
			if !existingActAt.Valid && sActAt.Valid {
				existingActAt = sActAt
			}
		}
	}
	if supersededID == 0 && m.Title != "" && m.Year > 0 {
		var sID int
		var sFolder, sShard, sLegacy string
		var sAct bool
		var sActAt sql.NullTime
		sErr := tx.QueryRow(`SELECT movie_id, folder_name, shard, legacy_path, is_activated, activated_at FROM movie_state WHERE title = ? AND year = ? AND movie_id != ? AND (tmdb_id = '' OR tmdb_id = '0') AND imdb_id = '' ORDER BY movie_id DESC LIMIT 1`, m.Title, m.Year, m.MovieID).
			Scan(&sID, &sFolder, &sShard, &sLegacy, &sAct, &sActAt)
		if sErr == nil && sID > 0 {
			supersededID = sID
			if existingFolder == "" {
				existingFolder = sFolder
				oldShard = sShard
			} else if existingID == 0 {
				oldShard = sShard
			}
			if existingShard == "" {
				existingShard = sShard
			}
			if existingLegacy == "" {
				existingLegacy = sLegacy
			}
			if sAct {
				existingActivated = true
			}
			if !existingActAt.Valid && sActAt.Valid {
				existingActAt = sActAt
			}
		}
	}

	if supersededID > 0 {
		_, _ = tx.Exec(`UPDATE OR IGNORE stream_variants SET item_id = ? WHERE item_type = 'movie' AND item_id = ?`, m.MovieID, supersededID)
		_, _ = tx.Exec(`DELETE FROM stream_variants WHERE item_type = 'movie' AND item_id = ?`, supersededID)
		_, _ = tx.Exec(`DELETE FROM sync_queue WHERE item_type = 'movie' AND item_id = ?`, supersededID)
		_, _ = tx.Exec(`DELETE FROM movie_state WHERE movie_id = ?`, supersededID)
	}

	actFlag := m.IsActivated || existingActivated
	var actAtParam any
	if existingActAt.Valid {
		actAtParam = formatDBTime(existingActAt.Time)
	} else if actFlag {
		actAtParam = nowStr
	}

	insertShard := m.Shard
	insertLegacy := m.LegacyPath
	if existingID > 0 || supersededID > 0 {
		insertShard = existingShard
		insertLegacy = existingLegacy
	}
	effectiveShard = insertShard

	_, err = tx.Exec(`
		INSERT INTO movie_state (movie_id, tmdb_id, imdb_id, title, year, folder_name, category_name, rating, added_at, is_activated, activated_at, last_checked_at, deleted_at, shard, legacy_path)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
		ON CONFLICT(movie_id) DO UPDATE SET
			tmdb_id = CASE WHEN EXCLUDED.tmdb_id != '' THEN EXCLUDED.tmdb_id ELSE movie_state.tmdb_id END,
			imdb_id = CASE WHEN EXCLUDED.imdb_id != '' THEN EXCLUDED.imdb_id ELSE movie_state.imdb_id END,
			title = CASE WHEN EXCLUDED.title != '' THEN EXCLUDED.title ELSE movie_state.title END,
			year = CASE WHEN EXCLUDED.year > 0 THEN EXCLUDED.year ELSE movie_state.year END,
			folder_name = CASE WHEN EXCLUDED.folder_name != '' THEN EXCLUDED.folder_name ELSE movie_state.folder_name END,
			category_name = CASE WHEN EXCLUDED.category_name != '' THEN EXCLUDED.category_name ELSE movie_state.category_name END,
			rating = CASE WHEN EXCLUDED.rating != '' THEN EXCLUDED.rating ELSE movie_state.rating END,
			added_at = CASE WHEN EXCLUDED.added_at > 0 THEN EXCLUDED.added_at ELSE movie_state.added_at END,
			is_activated = CASE WHEN EXCLUDED.is_activated = 1 THEN 1 ELSE movie_state.is_activated END,
			activated_at = COALESCE(movie_state.activated_at, EXCLUDED.activated_at),
			last_checked_at = EXCLUDED.last_checked_at,
			deleted_at = NULL,
			shard = CASE WHEN movie_state.shard != '' THEN movie_state.shard ELSE EXCLUDED.shard END,
			legacy_path = CASE WHEN movie_state.legacy_path != '' THEN movie_state.legacy_path ELSE EXCLUDED.legacy_path END;
	`, m.MovieID, m.TMDBID, m.IMDBID, m.Title, m.Year, m.FolderName, m.CategoryName, m.Rating, m.AddedAt, actFlag, actAtParam, nowStr, insertShard, insertLegacy)
	if err != nil {
		return "", "", "", 0, false, err
	}

	folderChanged = existingFolder != "" && existingFolder != m.FolderName
	return existingFolder, oldShard, effectiveShard, supersededID, folderChanged, nil
}

func (d *DB) UpdateMovieFolderName(movieID int, folderName string) error {
	_, err := d.conn.Exec(`UPDATE movie_state SET folder_name = ? WHERE movie_id = ?`, folderName, movieID)
	return err
}

func (d *DB) MarkMovieDeleted(movieID int, deletedAt time.Time) error {
	_, err := d.conn.Exec(`UPDATE movie_state SET deleted_at = COALESCE(deleted_at, ?) WHERE movie_id = ?`, formatDBTime(deletedAt), movieID)
	return err
}

func (d *DB) ClearMovieDeleted(movieID int) error {
	_, err := d.conn.Exec(`UPDATE movie_state SET deleted_at = NULL, last_checked_at = ? WHERE movie_id = ?`, formatDBTime(time.Now()), movieID)
	return err
}

func (d *DB) GetStaleMovies(cutoff time.Time) ([]*MovieState, error) {
	rows, err := d.conn.Query(
		`SELECT `+movieSelectColumns+` FROM movie_state WHERE deleted_at IS NULL AND (last_checked_at IS NULL OR last_checked_at < ?)`,
		formatDBTime(cutoff),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*MovieState
	for rows.Next() {
		if m, sErr := d.scanMovieRow(rows); sErr == nil && m != nil {
			out = append(out, m)
		}
	}
	return out, rows.Err()
}

func (d *DB) GetExpiredDeletedMovies(retentionGraceDays int) ([]*MovieState, error) {
	cutoff := formatDBTime(time.Now().AddDate(0, 0, -retentionGraceDays))
	rows, err := d.conn.Query(`SELECT `+movieSelectColumns+` FROM movie_state WHERE deleted_at IS NOT NULL AND deleted_at <= ?`, cutoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*MovieState
	for rows.Next() {
		if m, sErr := d.scanMovieRow(rows); sErr == nil && m != nil {
			out = append(out, m)
		}
	}
	return out, rows.Err()
}

func (d *DB) FindMovieByFingerprint(excludeMovieID int, tmdbID, imdbID, title string, year int) (*MovieState, error) {
	if tmdbID != "" && tmdbID != "0" {
		m, err := d.scanMovieRow(d.conn.QueryRow(
			`SELECT `+movieSelectColumns+` FROM movie_state WHERE tmdb_id = ? AND movie_id != ? ORDER BY (deleted_at IS NOT NULL) ASC, movie_id DESC LIMIT 1`,
			tmdbID, excludeMovieID,
		))
		if err == nil && m != nil {
			return m, nil
		}
	}
	if imdbID != "" {
		m, err := d.scanMovieRow(d.conn.QueryRow(
			`SELECT `+movieSelectColumns+` FROM movie_state WHERE imdb_id = ? AND movie_id != ? ORDER BY (deleted_at IS NOT NULL) ASC, movie_id DESC LIMIT 1`,
			imdbID, excludeMovieID,
		))
		if err == nil && m != nil {
			return m, nil
		}
	}
	if title != "" && year > 0 {
		m, err := d.scanMovieRow(d.conn.QueryRow(
			`SELECT `+movieSelectColumns+` FROM movie_state WHERE title = ? AND year = ? AND movie_id != ? AND (tmdb_id = '' OR tmdb_id = '0' OR ? = '' OR ? = '0') AND (imdb_id = '' OR ? = '') ORDER BY (deleted_at IS NOT NULL) ASC, movie_id DESC LIMIT 1`,
			title, year, excludeMovieID, tmdbID, tmdbID, imdbID,
		))
		if err == nil && m != nil {
			return m, nil
		}
	}
	return nil, nil
}

func (d *DB) DeleteMovieWithCleanup(movieID int) error {
	tx, err := d.conn.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := deleteItemInTx(tx, "movie", movieID); err != nil {
		return err
	}
	return tx.Commit()
}

// --- Series Queries ---

func (d *DB) getSeriesStateWith(q sqlExecer, seriesID int) (*SeriesState, error) {
	return d.scanSeriesRow(q.QueryRow(`SELECT `+seriesSelectColumns+` FROM series_state WHERE series_id = ?`, seriesID))
}

func (d *DB) GetSeriesState(seriesID int) (*SeriesState, error) {
	return d.getSeriesStateWith(d.conn, seriesID)
}

func (stx *StageTx) GetSeriesState(seriesID int) (*SeriesState, error) {
	return stx.db.getSeriesStateWith(stx.tx, seriesID)
}

func (d *DB) GetAllSeriesStates() ([]*SeriesState, error) {
	rows, err := d.conn.Query(`SELECT ` + seriesSelectColumns + ` FROM series_state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*SeriesState
	for rows.Next() {
		if s, sErr := d.scanSeriesRow(rows); sErr == nil && s != nil {
			out = append(out, s)
		}
	}
	return out, rows.Err()
}

// GetSeriesIDByIdentifier resolves "tmdb:<id>", "imdb:<id>", or numeric ID to the active SeriesID.
func (d *DB) GetSeriesIDByIdentifier(identifier string) (int, string, error) {
	raw := strings.TrimSpace(identifier)
	if raw == "" {
		return 0, "", fmt.Errorf("empty series identifier")
	}

	if strings.HasPrefix(strings.ToLower(raw), "tmdb:") {
		tmdb := strings.TrimSpace(raw[5:])
		var seriesID int
		var foundTMDB string
		err := d.conn.QueryRow(
			`SELECT series_id, tmdb_id FROM series_state WHERE tmdb_id = ? ORDER BY (deleted_at IS NOT NULL) ASC, series_id DESC LIMIT 1`,
			tmdb,
		).Scan(&seriesID, &foundTMDB)
		if err == sql.ErrNoRows {
			return 0, tmdb, nil
		}
		return seriesID, foundTMDB, err
	}

	if strings.HasPrefix(strings.ToLower(raw), "imdb:") {
		imdb := strings.TrimSpace(raw[5:])
		var seriesID int
		var foundTMDB string
		err := d.conn.QueryRow(
			`SELECT series_id, tmdb_id FROM series_state WHERE imdb_id = ? ORDER BY (deleted_at IS NOT NULL) ASC, series_id DESC LIMIT 1`,
			imdb,
		).Scan(&seriesID, &foundTMDB)
		if err == sql.ErrNoRows {
			return 0, "", nil
		}
		return seriesID, foundTMDB, err
	}

	if numID, err := strconv.Atoi(raw); err == nil && numID > 0 {
		var seriesID int
		var foundTMDB string
		err := d.conn.QueryRow(`SELECT series_id, tmdb_id FROM series_state WHERE series_id = ? LIMIT 1`, numID).Scan(&seriesID, &foundTMDB)
		if err == sql.ErrNoRows {
			return 0, "", nil
		}
		return seriesID, foundTMDB, err
	}

	return 0, "", fmt.Errorf("unrecognized series identifier format: %s", identifier)
}

// UpsertSeriesFromSync inserts or updates series shell metadata during catalog sync.
// IMPORTANT: When is_activated = 1, last_modified is intentionally preserved in SQLite until
// episode variants are actually fetched and written, ensuring crash-safe episode diffing.
func (d *DB) UpsertSeriesFromSync(s SeriesState, checkedAt time.Time) (existing *SeriesState, oldFolder string, supersededID int, isNew bool, err error) {
	existing, oldFolder, _, _, supersededID, isNew, err = d.UpsertSeriesFromSyncDetailed(s, checkedAt)
	return existing, oldFolder, supersededID, isNew, err
}

// UpsertSeriesFromSyncDetailed inserts or updates series metadata and returns the prior/superseded
// shard alongside the effective shard preserved on the winning row.
func (d *DB) UpsertSeriesFromSyncDetailed(s SeriesState, checkedAt time.Time) (existing *SeriesState, oldFolder, oldShard, effectiveShard string, supersededID int, isNew bool, err error) {
	tx, err := d.conn.Begin()
	if err != nil {
		return nil, "", "", "", 0, false, err
	}
	defer tx.Rollback()

	existing, oldFolder, oldShard, effectiveShard, supersededID, isNew, err = d.upsertSeriesFromSyncInTx(tx, s, checkedAt)
	if err != nil {
		return nil, "", "", "", 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, "", "", "", 0, false, err
	}
	return existing, oldFolder, oldShard, effectiveShard, supersededID, isNew, nil
}

// UpsertSeriesFromSyncDetailed performs a series upsert within the active StageTx.
func (stx *StageTx) UpsertSeriesFromSyncDetailed(s SeriesState, checkedAt time.Time) (existing *SeriesState, oldFolder, oldShard, effectiveShard string, supersededID int, isNew bool, err error) {
	return stx.db.upsertSeriesFromSyncInTx(stx.tx, s, checkedAt)
}

func (d *DB) upsertSeriesFromSyncInTx(tx *sql.Tx, s SeriesState, checkedAt time.Time) (existing *SeriesState, oldFolder, oldShard, effectiveShard string, supersededID int, isNew bool, err error) {
	nowStr := formatDBTime(checkedAt)

	curRow, err := d.scanSeriesRow(tx.QueryRow(`SELECT `+seriesSelectColumns+` FROM series_state WHERE series_id = ?`, s.SeriesID))
	if err != nil {
		return nil, "", "", "", 0, false, err
	}
	if curRow == nil {
		isNew = true
	} else {
		existing = curRow
		oldFolder = curRow.FolderName
		oldShard = curRow.Shard
	}

	// Check for superseded record under an older series_id matching the same fingerprint
	var sup *SeriesState
	if s.TMDBID != "" && s.TMDBID != "0" {
		sup, _ = d.scanSeriesRow(tx.QueryRow(`SELECT `+seriesSelectColumns+` FROM series_state WHERE tmdb_id = ? AND series_id != ? ORDER BY series_id DESC LIMIT 1`, s.TMDBID, s.SeriesID))
	}
	if sup == nil && s.IMDBID != "" {
		sup, _ = d.scanSeriesRow(tx.QueryRow(`SELECT `+seriesSelectColumns+` FROM series_state WHERE imdb_id = ? AND series_id != ? ORDER BY series_id DESC LIMIT 1`, s.IMDBID, s.SeriesID))
	}
	if sup == nil && s.Title != "" && s.Year > 0 {
		sup, _ = d.scanSeriesRow(tx.QueryRow(`SELECT `+seriesSelectColumns+` FROM series_state WHERE title = ? AND year = ? AND series_id != ? AND (tmdb_id = '' OR tmdb_id = '0') AND imdb_id = '' ORDER BY series_id DESC LIMIT 1`, s.Title, s.Year, s.SeriesID))
	}

	if sup != nil {
		supersededID = sup.SeriesID
		if oldFolder == "" {
			oldFolder = sup.FolderName
			oldShard = sup.Shard
		} else if curRow == nil {
			oldShard = sup.Shard
		}
		if existing == nil {
			existing = sup
			isNew = false
		} else {
			if sup.IsActivated && !existing.IsActivated {
				existing.IsActivated = true
				existing.ActivatedAt = sup.ActivatedAt
			}
			if sup.LastModified > existing.LastModified {
				existing.LastModified = sup.LastModified
			}
			if existing.Shard == "" {
				existing.Shard = sup.Shard
			}
			if existing.LegacyPath == "" {
				existing.LegacyPath = sup.LegacyPath
			}
			if existing.PlaceholderVerifiedAt == nil && sup.PlaceholderVerifiedAt != nil {
				existing.PlaceholderVerifiedAt = sup.PlaceholderVerifiedAt
			}
		}
		_, _ = tx.Exec(`UPDATE OR IGNORE stream_variants SET item_id = ? WHERE item_type = 'series' AND item_id = ?`, s.SeriesID, supersededID)
		_, _ = tx.Exec(`DELETE FROM stream_variants WHERE item_type = 'series' AND item_id = ?`, supersededID)
		_, _ = tx.Exec(`DELETE FROM sync_queue WHERE item_type = 'series' AND item_id = ?`, supersededID)
		_, _ = tx.Exec(`DELETE FROM series_state WHERE series_id = ?`, supersededID)
	}

	isActivated := false
	var actAtParam any
	var lastEpCount int
	storedLastModified := s.LastModified
	var lastRefParam, retryParam, recheckParam, phVerifiedParam any
	insertShard := s.Shard
	insertLegacy := s.LegacyPath

	if existing != nil {
		isActivated = existing.IsActivated
		if existing.ActivatedAt != nil {
			actAtParam = formatDBTime(*existing.ActivatedAt)
		}
		lastEpCount = existing.LastEpisodeCount
		if existing.IsActivated {
			// Preserve previously-synced episode last_modified until episodes are fetched
			storedLastModified = existing.LastModified
		}
		if existing.LastRefreshedAt != nil {
			lastRefParam = formatDBTime(*existing.LastRefreshedAt)
		}
		if existing.ActivationRetryAfter != nil {
			retryParam = formatDBTime(*existing.ActivationRetryAfter)
		}
		if existing.PendingRecheckAfter != nil {
			recheckParam = formatDBTime(*existing.PendingRecheckAfter)
		}
		if existing.PlaceholderVerifiedAt != nil {
			phVerifiedParam = formatDBTime(*existing.PlaceholderVerifiedAt)
		}
		insertShard = existing.Shard
		insertLegacy = existing.LegacyPath
	}
	effectiveShard = insertShard

	_, err = tx.Exec(`
		INSERT INTO series_state (
			series_id, tmdb_id, imdb_id, title, year, folder_name, category_name, rating,
			is_activated, activated_at, last_episode_count, last_modified, last_checked_at,
			last_refreshed_at, activation_retry_after, pending_recheck_after, placeholder_verified_at,
			deleted_at, shard, legacy_path
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
		ON CONFLICT(series_id) DO UPDATE SET
			tmdb_id = CASE WHEN EXCLUDED.tmdb_id != '' THEN EXCLUDED.tmdb_id ELSE series_state.tmdb_id END,
			imdb_id = CASE WHEN EXCLUDED.imdb_id != '' THEN EXCLUDED.imdb_id ELSE series_state.imdb_id END,
			title = CASE WHEN EXCLUDED.title != '' THEN EXCLUDED.title ELSE series_state.title END,
			year = CASE WHEN EXCLUDED.year > 0 THEN EXCLUDED.year ELSE series_state.year END,
			folder_name = CASE WHEN EXCLUDED.folder_name != '' THEN EXCLUDED.folder_name ELSE series_state.folder_name END,
			category_name = CASE WHEN EXCLUDED.category_name != '' THEN EXCLUDED.category_name ELSE series_state.category_name END,
			rating = CASE WHEN EXCLUDED.rating != '' THEN EXCLUDED.rating ELSE series_state.rating END,
			is_activated = CASE WHEN EXCLUDED.is_activated = 1 THEN 1 ELSE series_state.is_activated END,
			activated_at = COALESCE(series_state.activated_at, EXCLUDED.activated_at),
			last_modified = CASE WHEN series_state.is_activated = 0 THEN EXCLUDED.last_modified ELSE series_state.last_modified END,
			last_checked_at = EXCLUDED.last_checked_at,
			deleted_at = NULL,
			shard = CASE WHEN series_state.shard != '' THEN series_state.shard ELSE EXCLUDED.shard END,
			legacy_path = CASE WHEN series_state.legacy_path != '' THEN series_state.legacy_path ELSE EXCLUDED.legacy_path END;
	`, s.SeriesID, s.TMDBID, s.IMDBID, s.Title, s.Year, s.FolderName, s.CategoryName, s.Rating,
		isActivated, actAtParam, lastEpCount, storedLastModified, nowStr,
		lastRefParam, retryParam, recheckParam, phVerifiedParam, insertShard, insertLegacy,
	)
	if err != nil {
		return nil, "", "", "", 0, false, err
	}

	return existing, oldFolder, oldShard, effectiveShard, supersededID, isNew, nil
}

func (d *DB) SetSeriesActivated(seriesID int, tmdbID, title string) error {
	now := formatDBTime(time.Now())
	_, err := d.conn.Exec(`
		INSERT INTO series_state (series_id, tmdb_id, title, is_activated, activated_at, last_checked_at)
		VALUES (?, ?, ?, 1, ?, ?)
		ON CONFLICT(series_id) DO UPDATE SET
			is_activated = 1,
			tmdb_id = CASE WHEN EXCLUDED.tmdb_id != '' THEN EXCLUDED.tmdb_id ELSE series_state.tmdb_id END,
			title = CASE WHEN EXCLUDED.title != '' THEN EXCLUDED.title ELSE series_state.title END,
			activated_at = COALESCE(series_state.activated_at, EXCLUDED.activated_at),
			activation_retry_after = NULL,
			placeholder_verified_at = CASE WHEN series_state.is_activated = 1 THEN series_state.placeholder_verified_at ELSE NULL END;
	`, seriesID, tmdbID, title, now, now)
	return err
}

func (d *DB) SetSeriesUnactivated(seriesID int, retryAfter *time.Time) error {
	var retryParam any
	if retryAfter != nil && !retryAfter.IsZero() {
		retryParam = formatDBTime(*retryAfter)
	}
	_, err := d.conn.Exec(`
		UPDATE series_state
		SET is_activated = 0, activated_at = NULL, last_episode_count = 0, activation_retry_after = ?, placeholder_verified_at = NULL
		WHERE series_id = ?;
	`, retryParam, seriesID)
	return err
}

// MarkSeriesPlaceholderVerified records that Emby's S01E01 metadata was checked and confirmed free of placeholder residue.
func (d *DB) MarkSeriesPlaceholderVerified(seriesID int, verifiedAt time.Time) error {
	_, err := d.conn.Exec(`UPDATE series_state SET placeholder_verified_at = ? WHERE series_id = ?`, formatDBTime(verifiedAt), seriesID)
	return err
}

func (d *DB) MarkSeriesRefreshed(seriesID int, epCount int, lastModified int64, pendingRecheckAfter *time.Time) error {
	now := formatDBTime(time.Now())
	var recheckParam any
	if pendingRecheckAfter != nil && !pendingRecheckAfter.IsZero() {
		recheckParam = formatDBTime(*pendingRecheckAfter)
	}
	_, err := d.conn.Exec(`
		UPDATE series_state SET
			last_refreshed_at = CASE WHEN ? IS NULL THEN ? ELSE COALESCE(last_refreshed_at, ?) END,
			last_episode_count = CASE WHEN ? > 0 THEN ? ELSE last_episode_count END,
			last_modified = CASE WHEN ? > last_modified THEN ? ELSE last_modified END,
			pending_recheck_after = ?
		WHERE series_id = ?;
	`, recheckParam, now, now, epCount, epCount, lastModified, lastModified, recheckParam, seriesID)
	return err
}

func (d *DB) SetSeriesPendingRecheckAfter(seriesID int, recheckAfter time.Time) error {
	_, err := d.conn.Exec(`UPDATE series_state SET pending_recheck_after = ? WHERE series_id = ?`, formatNullableDBTime(recheckAfter), seriesID)
	return err
}

func (d *DB) UpdateSeriesFolderName(seriesID int, folderName string) error {
	_, err := d.conn.Exec(`UPDATE series_state SET folder_name = ? WHERE series_id = ?`, folderName, seriesID)
	return err
}

func (d *DB) MarkSeriesDeleted(seriesID int, deletedAt time.Time) error {
	_, err := d.conn.Exec(`UPDATE series_state SET deleted_at = COALESCE(deleted_at, ?) WHERE series_id = ?`, formatDBTime(deletedAt), seriesID)
	return err
}

func (d *DB) ClearSeriesDeleted(seriesID int) error {
	_, err := d.conn.Exec(`UPDATE series_state SET deleted_at = NULL, last_checked_at = ? WHERE series_id = ?`, formatDBTime(time.Now()), seriesID)
	return err
}

func (d *DB) GetStaleSeries(cutoff time.Time) ([]*SeriesState, error) {
	rows, err := d.conn.Query(
		`SELECT `+seriesSelectColumns+` FROM series_state WHERE deleted_at IS NULL AND (last_checked_at IS NULL OR last_checked_at < ?)`,
		formatDBTime(cutoff),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*SeriesState
	for rows.Next() {
		if s, sErr := d.scanSeriesRow(rows); sErr == nil && s != nil {
			out = append(out, s)
		}
	}
	return out, rows.Err()
}

func (d *DB) GetExpiredDeletedSeries(retentionGraceDays int) ([]*SeriesState, error) {
	cutoff := formatDBTime(time.Now().AddDate(0, 0, -retentionGraceDays))
	rows, err := d.conn.Query(`SELECT `+seriesSelectColumns+` FROM series_state WHERE deleted_at IS NOT NULL AND deleted_at <= ?`, cutoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*SeriesState
	for rows.Next() {
		if s, sErr := d.scanSeriesRow(rows); sErr == nil && s != nil {
			out = append(out, s)
		}
	}
	return out, rows.Err()
}

func (d *DB) FindSeriesByFingerprint(excludeSeriesID int, tmdbID, imdbID, title string, year int) (*SeriesState, error) {
	if tmdbID != "" && tmdbID != "0" {
		s, err := d.scanSeriesRow(d.conn.QueryRow(
			`SELECT `+seriesSelectColumns+` FROM series_state WHERE tmdb_id = ? AND series_id != ? ORDER BY (deleted_at IS NOT NULL) ASC, series_id DESC LIMIT 1`,
			tmdbID, excludeSeriesID,
		))
		if err == nil && s != nil {
			return s, nil
		}
	}
	if imdbID != "" {
		s, err := d.scanSeriesRow(d.conn.QueryRow(
			`SELECT `+seriesSelectColumns+` FROM series_state WHERE imdb_id = ? AND series_id != ? ORDER BY (deleted_at IS NOT NULL) ASC, series_id DESC LIMIT 1`,
			imdbID, excludeSeriesID,
		))
		if err == nil && s != nil {
			return s, nil
		}
	}
	if title != "" && year > 0 {
		s, err := d.scanSeriesRow(d.conn.QueryRow(
			`SELECT `+seriesSelectColumns+` FROM series_state WHERE title = ? AND year = ? AND series_id != ? AND (tmdb_id = '' OR tmdb_id = '0' OR ? = '' OR ? = '0') AND (imdb_id = '' OR ? = '') ORDER BY (deleted_at IS NOT NULL) ASC, series_id DESC LIMIT 1`,
			title, year, excludeSeriesID, tmdbID, tmdbID, imdbID,
		))
		if err == nil && s != nil {
			return s, nil
		}
	}
	return nil, nil
}

// GetSeriesDueForFallbackRefresh returns up to limit activated, non-deleted series
// whose last_refreshed_at is NULL or older than maxAge (oldest first).
func (d *DB) GetSeriesDueForFallbackRefresh(maxAge time.Duration, limit int) ([]int, error) {
	if maxAge <= 0 || limit <= 0 {
		return nil, nil
	}
	cutoff := formatDBTime(time.Now().Add(-maxAge))
	rows, err := d.conn.Query(`
		SELECT series_id FROM series_state
		WHERE is_activated = 1
		  AND deleted_at IS NULL
		  AND (last_refreshed_at IS NULL OR last_refreshed_at <= ?)
		ORDER BY (last_refreshed_at IS NOT NULL) ASC, last_refreshed_at ASC, series_id ASC
		LIMIT ?;
	`, cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err == nil {
			ids = append(ids, id)
		}
	}
	return ids, rows.Err()
}

func buildDripOrderClause(orderMode string) string {
	tokens := models.ParseAutoActivateOrder(orderMode)
	var clauses []string
	for _, tok := range tokens {
		switch tok {
		case "recent":
			clauses = append(clauses, "last_modified DESC")
		case "year":
			clauses = append(clauses, "year DESC")
		case "rating":
			clauses = append(clauses, "CAST(NULLIF(rating, '') AS REAL) DESC")
		case "alphabetical":
			clauses = append(clauses, "LOWER(title) ASC")
		}
	}

	if len(clauses) == 0 {
		return "series_id ASC"
	}
	if tokens[0] == "alphabetical" {
		clauses = append(clauses, "series_id ASC")
	} else {
		clauses = append(clauses, "series_id DESC")
	}
	return strings.Join(clauses, ", ")
}

// GetDripActivationCandidates returns up to limit unactivated, non-deleted series eligible
// for background activation (excluding series queued or in backoff), ordered by orderMode.
func (d *DB) GetDripActivationCandidates(orderMode string, limit int) ([]*SeriesState, error) {
	if limit <= 0 {
		return nil, nil
	}
	nowStr := formatDBTime(time.Now())
	orderClause := buildDripOrderClause(orderMode)

	query := fmt.Sprintf(`
		SELECT %s FROM series_state
		WHERE is_activated = 0
		  AND deleted_at IS NULL
		  AND (activation_retry_after IS NULL OR activation_retry_after <= ?)
		  AND NOT EXISTS (
			  SELECT 1 FROM sync_queue sq
			  WHERE sq.item_type = 'series' AND sq.item_id = series_state.series_id
			    AND sq.action = 'activate' AND sq.status IN ('pending', 'in_progress')
		  )
		ORDER BY %s
		LIMIT ?;
	`, seriesSelectColumns, orderClause)

	rows, err := d.conn.Query(query, nowStr, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*SeriesState
	for rows.Next() {
		if s, sErr := d.scanSeriesRow(rows); sErr == nil && s != nil {
			out = append(out, s)
		}
	}
	return out, rows.Err()
}

// GetDripActivationCandidatesSingleShard anchors on the highest-ranked eligible unactivated series'
// shard and returns up to limit eligible candidates strictly within that single shard.
func (d *DB) GetDripActivationCandidatesSingleShard(orderMode string, limit int) (string, []*SeriesState, error) {
	if limit <= 0 {
		return "", nil, nil
	}
	nowStr := formatDBTime(time.Now())
	orderClause := buildDripOrderClause(orderMode)

	anchorQuery := fmt.Sprintf(`
		SELECT shard FROM series_state
		WHERE is_activated = 0
		  AND deleted_at IS NULL
		  AND (activation_retry_after IS NULL OR activation_retry_after <= ?)
		  AND NOT EXISTS (
			  SELECT 1 FROM sync_queue sq
			  WHERE sq.item_type = 'series' AND sq.item_id = series_state.series_id
			    AND sq.action = 'activate' AND sq.status IN ('pending', 'in_progress')
		  )
		ORDER BY %s
		LIMIT 1;
	`, orderClause)

	var anchorShard string
	err := d.conn.QueryRow(anchorQuery, nowStr).Scan(&anchorShard)
	if err != nil {
		if err == sql.ErrNoRows {
			return "", nil, nil
		}
		return "", nil, err
	}

	query := fmt.Sprintf(`
		SELECT %s FROM series_state
		WHERE is_activated = 0
		  AND deleted_at IS NULL
		  AND shard = ?
		  AND (activation_retry_after IS NULL OR activation_retry_after <= ?)
		  AND NOT EXISTS (
			  SELECT 1 FROM sync_queue sq
			  WHERE sq.item_type = 'series' AND sq.item_id = series_state.series_id
			    AND sq.action = 'activate' AND sq.status IN ('pending', 'in_progress')
		  )
		ORDER BY %s
		LIMIT ?;
	`, seriesSelectColumns, orderClause)

	rows, err := d.conn.Query(query, anchorShard, nowStr, limit)
	if err != nil {
		return "", nil, err
	}
	defer rows.Close()

	var out []*SeriesState
	for rows.Next() {
		if s, sErr := d.scanSeriesRow(rows); sErr == nil && s != nil {
			out = append(out, s)
		}
	}
	return anchorShard, out, rows.Err()
}

// RecordActivationAudit logs a series activation event and prunes entries older than 7 days.
func (d *DB) RecordActivationAudit(seriesID int, source string) error {
	if source == "" {
		source = "auto"
	}
	now := time.Now()
	_, _ = d.conn.Exec(`DELETE FROM activation_audit WHERE activated_at < ?`, formatDBTime(now.AddDate(0, 0, -7)))
	_, err := d.conn.Exec(`INSERT INTO activation_audit (series_id, source, activated_at) VALUES (?, ?, ?)`, seriesID, source, formatDBTime(now))
	return err
}

// GetRecentAutoActivationCount returns the number of background drip activations recorded in the given window.
func (d *DB) GetRecentAutoActivationCount(window time.Duration) (int, error) {
	cutoff := formatDBTime(time.Now().Add(-window))
	var count int
	err := d.conn.QueryRow(`SELECT COUNT(*) FROM activation_audit WHERE source = 'auto' AND activated_at >= ?`, cutoff).Scan(&count)
	return count, err
}

// GetMovieCount returns the total number of tracked movie rows via COUNT(*).
func (d *DB) GetMovieCount() (int, error) {
	var count int
	err := d.conn.QueryRow(`SELECT COUNT(*) FROM movie_state`).Scan(&count)
	return count, err
}

// GetSeriesCount returns the total number of tracked series rows via COUNT(*).
func (d *DB) GetSeriesCount() (int, error) {
	var count int
	err := d.conn.QueryRow(`SELECT COUNT(*) FROM series_state`).Scan(&count)
	return count, err
}

// GetActivatedSeriesCount returns the total number of activated series rows via COUNT(*).
func (d *DB) GetActivatedSeriesCount() (int, error) {
	var count int
	err := d.conn.QueryRow(`SELECT COUNT(*) FROM series_state WHERE is_activated = 1`).Scan(&count)
	return count, err
}

// GetPendingDeletedMovieCount returns the number of soft-deleted movies waiting in the grace period.
func (d *DB) GetPendingDeletedMovieCount() (int, error) {
	var count int
	err := d.conn.QueryRow(`SELECT COUNT(*) FROM movie_state WHERE deleted_at IS NOT NULL`).Scan(&count)
	return count, err
}

// GetPendingDeletedSeriesCount returns the number of soft-deleted series waiting in the grace period.
func (d *DB) GetPendingDeletedSeriesCount() (int, error) {
	var count int
	err := d.conn.QueryRow(`SELECT COUNT(*) FROM series_state WHERE deleted_at IS NOT NULL`).Scan(&count)
	return count, err
}

func (d *DB) GetPendingDeletedCount() (int, error) {
	mCount, err := d.GetPendingDeletedMovieCount()
	if err != nil {
		return 0, err
	}
	sCount, err := d.GetPendingDeletedSeriesCount()
	if err != nil {
		return 0, err
	}
	return mCount + sCount, nil
}

func (d *DB) DeleteSeriesWithCleanup(seriesID int) error {
	tx, err := d.conn.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := deleteItemInTx(tx, "series", seriesID); err != nil {
		return err
	}
	return tx.Commit()
}

func deleteItemInTx(tx *sql.Tx, itemType string, itemID int) error {
	if _, err := tx.Exec(`DELETE FROM stream_variants WHERE item_id = ? AND item_type = ?`, itemID, itemType); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM sync_queue WHERE item_id = ? AND item_type = ?`, itemID, itemType); err != nil {
		return err
	}
	if itemType == "movie" {
		_, err := tx.Exec(`DELETE FROM movie_state WHERE movie_id = ?`, itemID)
		return err
	}
	_, err := tx.Exec(`DELETE FROM series_state WHERE series_id = ?`, itemID)
	return err
}

// UpdateMovieShard persists the shard assignment on movie_state and active queue tasks.
func (d *DB) UpdateMovieShard(movieID int, shard string) error {
	tx, err := d.conn.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`UPDATE movie_state SET shard = ? WHERE movie_id = ?`, shard, movieID); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE sync_queue SET shard = ? WHERE item_type = 'movie' AND item_id = ? AND status IN ('pending', 'in_progress')`, shard, movieID); err != nil {
		return err
	}
	return tx.Commit()
}

// UpdateSeriesShard persists the shard assignment on series_state and active queue tasks.
func (d *DB) UpdateSeriesShard(seriesID int, shard string) error {
	tx, err := d.conn.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`UPDATE series_state SET shard = ? WHERE series_id = ?`, shard, seriesID); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE sync_queue SET shard = ? WHERE item_type = 'series' AND item_id = ? AND status IN ('pending', 'in_progress')`, shard, seriesID); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkMovieResharded records a verified shard copy and queues its previous folder for bulk legacy cleanup.
func (d *DB) MarkMovieResharded(movieID int, newShard, legacyRelPath string) error {
	tx, err := d.conn.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`UPDATE movie_state SET shard = ?, legacy_path = ? WHERE movie_id = ?`, newShard, legacyRelPath, movieID); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE sync_queue SET shard = ? WHERE item_type = 'movie' AND item_id = ? AND status IN ('pending', 'in_progress')`, newShard, movieID); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkSeriesResharded records a verified shard copy and queues its previous folder for bulk legacy cleanup.
func (d *DB) MarkSeriesResharded(seriesID int, newShard, legacyRelPath string) error {
	tx, err := d.conn.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`UPDATE series_state SET shard = ?, legacy_path = ? WHERE series_id = ?`, newShard, legacyRelPath, seriesID); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE sync_queue SET shard = ? WHERE item_type = 'series' AND item_id = ? AND status IN ('pending', 'in_progress')`, newShard, seriesID); err != nil {
		return err
	}
	return tx.Commit()
}

// ClearMovieLegacyPath clears legacy_path after post-window bulk cleanup removes the old directory.
func (d *DB) ClearMovieLegacyPath(movieID int) error {
	_, err := d.conn.Exec(`UPDATE movie_state SET legacy_path = '' WHERE movie_id = ?`, movieID)
	return err
}

// ClearSeriesLegacyPath clears legacy_path after post-window bulk cleanup removes the old directory.
func (d *DB) ClearSeriesLegacyPath(seriesID int) error {
	_, err := d.conn.Exec(`UPDATE series_state SET legacy_path = '' WHERE series_id = ?`, seriesID)
	return err
}

// GetMoviesPendingLegacyCleanup returns movies whose resharded copy was verified and old folder awaits cleanup.
func (d *DB) GetMoviesPendingLegacyCleanup() ([]*MovieState, error) {
	rows, err := d.conn.Query(`SELECT ` + movieSelectColumns + ` FROM movie_state WHERE legacy_path != ''`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*MovieState
	for rows.Next() {
		if m, sErr := d.scanMovieRow(rows); sErr == nil && m != nil {
			out = append(out, m)
		}
	}
	return out, rows.Err()
}

// GetSeriesPendingLegacyCleanup returns series whose resharded copy was verified and old folder awaits cleanup.
func (d *DB) GetSeriesPendingLegacyCleanup() ([]*SeriesState, error) {
	rows, err := d.conn.Query(`SELECT ` + seriesSelectColumns + ` FROM series_state WHERE legacy_path != ''`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*SeriesState
	for rows.Next() {
		if s, sErr := d.scanSeriesRow(rows); sErr == nil && s != nil {
			out = append(out, s)
		}
	}
	return out, rows.Err()
}

// GetReshardMovieBatch selects up to limit movies targeting a single shard for overnight resharding.
// Legacy flat items (shard = ”) drain completely before mismatched-shard expansion items (16->32->64).
func firstSkipMap(skipIDs ...map[int]bool) map[int]bool {
	if len(skipIDs) > 0 {
		return skipIDs[0]
	}
	return nil
}

func (d *DB) GetReshardMovieBatch(shardCount, limit int, skipIDs ...map[int]bool) (targetShard string, items []*MovieState, err error) {
	if shardCount <= 0 || limit <= 0 {
		return "", nil, nil
	}
	skip := firstSkipMap(skipIDs...)
	targetShard, items, err = d.scanReshardMovies(false, shardCount, limit, skip)
	if err != nil || len(items) > 0 {
		return targetShard, items, err
	}
	return d.scanReshardMovies(true, shardCount, limit, skip)
}

func (d *DB) scanReshardMovies(mismatched bool, shardCount, limit int, skipIDs map[int]bool) (string, []*MovieState, error) {
	shardCond := "shard = ''"
	if mismatched {
		shardCond = "shard != ''"
	}
	query := fmt.Sprintf(`
		SELECT %s FROM movie_state
		WHERE deleted_at IS NULL
		  AND %s
		  AND legacy_path = ''
		  AND folder_name != ''
		  AND NOT EXISTS (
			  SELECT 1 FROM sync_queue sq
			  WHERE sq.item_type = 'movie' AND sq.item_id = movie_state.movie_id
			    AND sq.action IN ('write_movie', 'reconcile_movie')
			    AND sq.status IN ('pending', 'in_progress')
		  )
		ORDER BY added_at DESC, movie_id DESC;
	`, movieSelectColumns, shardCond)

	rows, err := d.conn.Query(query)
	if err != nil {
		return "", nil, err
	}
	defer rows.Close()

	var targetShard string
	var items []*MovieState
	for rows.Next() {
		m, sErr := d.scanMovieRow(rows)
		if sErr != nil || m == nil {
			continue
		}
		if skipIDs != nil && skipIDs[m.MovieID] {
			continue
		}
		want := models.ComputeShard("movie", m.MovieID, m.TMDBID, m.IMDBID, m.Title, m.Year, shardCount)
		if want == "" || want == m.Shard {
			continue
		}
		if targetShard == "" {
			targetShard = want
		}
		if want == targetShard {
			items = append(items, m)
			if len(items) >= limit {
				break
			}
		}
	}
	return targetShard, items, rows.Err()
}

// GetReshardSeriesBatch selects up to itemLimit series (bounded by epLimit estimated episodes)
// targeting a single shard for overnight resharding. Unactivated shows sort ahead of activated ones.
func (d *DB) GetReshardSeriesBatch(shardCount, itemLimit, epLimit int, skipIDs ...map[int]bool) (targetShard string, items []*SeriesState, err error) {
	if shardCount <= 0 || itemLimit <= 0 {
		return "", nil, nil
	}
	skip := firstSkipMap(skipIDs...)
	targetShard, items, err = d.scanReshardSeries(false, shardCount, itemLimit, epLimit, skip)
	if err != nil || len(items) > 0 {
		return targetShard, items, err
	}
	return d.scanReshardSeries(true, shardCount, itemLimit, epLimit, skip)
}

func (d *DB) scanReshardSeries(mismatched bool, shardCount, itemLimit, epLimit int, skipIDs map[int]bool) (string, []*SeriesState, error) {
	shardCond := "shard = ''"
	if mismatched {
		shardCond = "shard != ''"
	}
	query := fmt.Sprintf(`
		SELECT %s FROM series_state
		WHERE deleted_at IS NULL
		  AND %s
		  AND legacy_path = ''
		  AND folder_name != ''
		  AND NOT EXISTS (
			  SELECT 1 FROM sync_queue sq
			  WHERE sq.item_type = 'series' AND sq.item_id = series_state.series_id
			    AND sq.action IN ('write_series_shell', 'reconcile_series', 'activate')
			    AND sq.status IN ('pending', 'in_progress')
		  )
		ORDER BY is_activated ASC, last_modified DESC, series_id DESC;
	`, seriesSelectColumns, shardCond)

	rows, err := d.conn.Query(query)
	if err != nil {
		return "", nil, err
	}
	defer rows.Close()

	var targetShard string
	var items []*SeriesState
	totalEps := 0
	for rows.Next() {
		s, sErr := d.scanSeriesRow(rows)
		if sErr != nil || s == nil {
			continue
		}
		if skipIDs != nil && skipIDs[s.SeriesID] {
			continue
		}
		want := models.ComputeShard("series", s.SeriesID, s.TMDBID, s.IMDBID, s.Title, s.Year, shardCount)
		if want == "" || want == s.Shard {
			continue
		}
		if targetShard == "" {
			targetShard = want
		}
		if want != targetShard {
			continue
		}
		epCost := 1
		if s.IsActivated && s.LastEpisodeCount > 1 {
			epCost = s.LastEpisodeCount
		}
		if len(items) > 0 && epLimit > 0 && totalEps+epCost > epLimit {
			continue
		}
		items = append(items, s)
		totalEps += epCost
		if len(items) >= itemLimit || (epLimit > 0 && totalEps >= epLimit) {
			break
		}
	}
	return targetShard, items, rows.Err()
}

// ShardStats summarizes legacy vs sharded counts and pending legacy cleanup items.
type ShardStats struct {
	LegacyMovies         int `json:"legacy_movies"`
	ShardedMovies        int `json:"sharded_movies"`
	PendingCleanupMovies int `json:"pending_cleanup_movies"`
	LegacySeries         int `json:"legacy_series"`
	ShardedSeries        int `json:"sharded_series"`
	PendingCleanupSeries int `json:"pending_cleanup_series"`
}

// GetShardStats queries counts of legacy, sharded, and cleanup-pending movies & series.
func (d *DB) GetShardStats() (ShardStats, error) {
	var st ShardStats
	var mLeg, mShd, mCln sql.NullInt64
	if err := d.conn.QueryRow(`
		SELECT
			SUM(CASE WHEN deleted_at IS NULL AND shard = '' THEN 1 ELSE 0 END),
			SUM(CASE WHEN deleted_at IS NULL AND shard != '' THEN 1 ELSE 0 END),
			SUM(CASE WHEN legacy_path != '' THEN 1 ELSE 0 END)
		FROM movie_state;
	`).Scan(&mLeg, &mShd, &mCln); err != nil {
		return st, err
	}
	st.LegacyMovies = int(mLeg.Int64)
	st.ShardedMovies = int(mShd.Int64)
	st.PendingCleanupMovies = int(mCln.Int64)

	var sLeg, sShd, sCln sql.NullInt64
	if err := d.conn.QueryRow(`
		SELECT
			SUM(CASE WHEN deleted_at IS NULL AND shard = '' THEN 1 ELSE 0 END),
			SUM(CASE WHEN deleted_at IS NULL AND shard != '' THEN 1 ELSE 0 END),
			SUM(CASE WHEN legacy_path != '' THEN 1 ELSE 0 END)
		FROM series_state;
	`).Scan(&sLeg, &sShd, &sCln); err != nil {
		return st, err
	}
	st.LegacySeries = int(sLeg.Int64)
	st.ShardedSeries = int(sShd.Int64)
	st.PendingCleanupSeries = int(sCln.Int64)
	return st, nil
}

// BackfillUnwrittenQueueShards assigns shards to pending unwritten queue tasks whose item folders do
// not yet exist in existingLegacyFolders, and keeps sync_queue.shard synchronized with state rows.
func (d *DB) BackfillUnwrittenQueueShards(itemType string, existingLegacyFolders map[string]bool, shardCount int) (int64, error) {
	if shardCount <= 0 {
		return 0, nil
	}
	var query string
	if itemType == "movie" {
		query = `
			SELECT sq.id, sq.action, sq.shard, m.movie_id, m.tmdb_id, m.imdb_id, m.title, m.year, m.folder_name, m.shard, m.legacy_path
			FROM sync_queue sq
			JOIN movie_state m ON m.movie_id = sq.item_id
			WHERE sq.item_type = 'movie' AND sq.status = 'pending';
		`
	} else {
		query = `
			SELECT sq.id, sq.action, sq.shard, s.series_id, s.tmdb_id, s.imdb_id, s.title, s.year, s.folder_name, s.shard, s.legacy_path
			FROM sync_queue sq
			JOIN series_state s ON s.series_id = sq.item_id
			WHERE sq.item_type = 'series' AND sq.status = 'pending';
		`
	}

	rows, err := d.conn.Query(query)
	if err != nil {
		return 0, err
	}

	type shardBackfill struct {
		queueID     int
		itemID      int
		newShard    string
		updateState bool
		updateQueue bool
	}
	var updates []shardBackfill
	for rows.Next() {
		var qID, itemID, year int
		var action, sqShard, tmdbID, imdbID, title, folderName, stateShard, legacyPath string
		if sErr := rows.Scan(&qID, &action, &sqShard, &itemID, &tmdbID, &imdbID, &title, &year, &folderName, &stateShard, &legacyPath); sErr != nil {
			rows.Close()
			return 0, sErr
		}

		if stateShard != "" {
			if sqShard != stateShard {
				updates = append(updates, shardBackfill{queueID: qID, newShard: stateShard, updateQueue: true})
			}
			continue
		}

		isWriteOrReconcile := (itemType == "movie" && (action == "write_movie" || action == "reconcile_movie")) ||
			(itemType == "series" && (action == "write_series_shell" || action == "reconcile_series"))
		if !isWriteOrReconcile || legacyPath != "" {
			continue
		}

		if hasFolderInSet(existingLegacyFolders, folderName, title, year, tmdbID, imdbID) {
			continue
		}

		newShard := models.ComputeShard(itemType, itemID, tmdbID, imdbID, title, year, shardCount)
		if newShard != "" {
			updates = append(updates, shardBackfill{
				queueID:     qID,
				itemID:      itemID,
				newShard:    newShard,
				updateState: true,
				updateQueue: sqShard != newShard,
			})
		}
	}
	rErr := rows.Err()
	rows.Close()
	if rErr != nil {
		return 0, rErr
	}
	if len(updates) == 0 {
		return 0, nil
	}

	tx, err := d.conn.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	stateStmtQuery := `UPDATE movie_state SET shard = ? WHERE movie_id = ?;`
	if itemType == "series" {
		stateStmtQuery = `UPDATE series_state SET shard = ? WHERE series_id = ?;`
	}
	stateStmt, err := tx.Prepare(stateStmtQuery)
	if err != nil {
		return 0, err
	}
	defer stateStmt.Close()

	queueStmt, err := tx.Prepare(`UPDATE sync_queue SET shard = ? WHERE id = ?;`)
	if err != nil {
		return 0, err
	}
	defer queueStmt.Close()

	var assigned int64
	for _, u := range updates {
		if u.updateState {
			if _, err := stateStmt.Exec(u.newShard, u.itemID); err != nil {
				return 0, err
			}
			assigned++
		}
		if u.updateQueue {
			if _, err := queueStmt.Exec(u.newShard, u.queueID); err != nil {
				return 0, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return assigned, nil
}

func hasFolderInSet(folders map[string]bool, currentFolder, title string, year int, tmdbID, imdbID string) bool {
	if len(folders) == 0 {
		return false
	}
	cleanTitle := sanitizer.CleanTitle(title)
	canonical := sanitizer.BuildFolderName(cleanTitle, year, tmdbID, imdbID)
	return sanitizer.FolderExistsInSet(folders, canonical, currentFolder, cleanTitle, year)
}
