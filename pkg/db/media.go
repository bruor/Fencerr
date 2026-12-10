package db

import (
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"

	"dp2strm/pkg/models"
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
	LastRefreshedAt      *time.Time
	ActivationRetryAfter *time.Time
	PendingRecheckAfter  *time.Time
	DeletedAt            *time.Time
}

const movieSelectColumns = `movie_id, tmdb_id, imdb_id, title, year, folder_name, category_name, rating, added_at, is_activated, activated_at, last_checked_at, deleted_at`
const seriesSelectColumns = `series_id, tmdb_id, imdb_id, title, year, folder_name, category_name, rating, is_activated, activated_at, last_episode_count, last_modified, last_checked_at, last_refreshed_at, activation_retry_after, pending_recheck_after, deleted_at`

func (d *DB) scanMovieRow(scanner interface{ Scan(...any) error }) (*MovieState, error) {
	var m MovieState
	var actAt, chkAt, delAt sql.NullTime
	err := scanner.Scan(
		&m.MovieID, &m.TMDBID, &m.IMDBID, &m.Title, &m.Year, &m.FolderName,
		&m.CategoryName, &m.Rating, &m.AddedAt, &m.IsActivated,
		&actAt, &chkAt, &delAt,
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
	var actAt, chkAt, refAt, retryAt, recheckAt, delAt sql.NullTime
	err := scanner.Scan(
		&s.SeriesID, &s.TMDBID, &s.IMDBID, &s.Title, &s.Year, &s.FolderName,
		&s.CategoryName, &s.Rating, &s.IsActivated, &actAt,
		&s.LastEpisodeCount, &s.LastModified, &chkAt, &refAt,
		&retryAt, &recheckAt, &delAt,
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
	if delAt.Valid {
		s.DeletedAt = &delAt.Time
	}
	return &s, nil
}

// --- Movie Queries ---

func (d *DB) GetMovieState(movieID int) (*MovieState, error) {
	return d.scanMovieRow(d.conn.QueryRow(`SELECT `+movieSelectColumns+` FROM movie_state WHERE movie_id = ?`, movieID))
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
		if err == nil {
			return movieID, foundTMDB, nil
		}
		return numID, "", nil
	}

	return 0, "", fmt.Errorf("unrecognized movie identifier format: %s", identifier)
}

// UpsertMovieFromSync inserts or updates a movie during catalog sync, clearing deleted_at
// and migrating any superseded older movie_id row matching the same fingerprint.
func (d *DB) UpsertMovieFromSync(m MovieState, checkedAt time.Time) (oldFolder string, supersededID int, folderChanged bool, err error) {
	nowStr := formatDBTime(checkedAt)
	tx, err := d.conn.Begin()
	if err != nil {
		return "", 0, false, err
	}
	defer tx.Rollback()

	// Find any existing row by ID first, else by TMDB / IMDB / (Title + Year).
	var existingID int
	var existingFolder string
	var existingActivated bool
	var existingActAt sql.NullTime

	err = tx.QueryRow(`SELECT movie_id, folder_name, is_activated, activated_at FROM movie_state WHERE movie_id = ?`, m.MovieID).
		Scan(&existingID, &existingFolder, &existingActivated, &existingActAt)
	if err == sql.ErrNoRows {
		existingID = 0
	} else if err != nil {
		return "", 0, false, err
	}

	// Check for superseded row under a different ID matching TMDB, IMDB, or Title+Year.
	if m.TMDBID != "" && m.TMDBID != "0" {
		var sID int
		var sFolder string
		var sAct bool
		var sActAt sql.NullTime
		sErr := tx.QueryRow(`SELECT movie_id, folder_name, is_activated, activated_at FROM movie_state WHERE tmdb_id = ? AND movie_id != ? ORDER BY movie_id DESC LIMIT 1`, m.TMDBID, m.MovieID).
			Scan(&sID, &sFolder, &sAct, &sActAt)
		if sErr == nil && sID > 0 {
			supersededID = sID
			if existingFolder == "" {
				existingFolder = sFolder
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
		var sFolder string
		var sAct bool
		var sActAt sql.NullTime
		sErr := tx.QueryRow(`SELECT movie_id, folder_name, is_activated, activated_at FROM movie_state WHERE imdb_id = ? AND movie_id != ? ORDER BY movie_id DESC LIMIT 1`, m.IMDBID, m.MovieID).
			Scan(&sID, &sFolder, &sAct, &sActAt)
		if sErr == nil && sID > 0 {
			supersededID = sID
			if existingFolder == "" {
				existingFolder = sFolder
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
		var sFolder string
		var sAct bool
		var sActAt sql.NullTime
		sErr := tx.QueryRow(`SELECT movie_id, folder_name, is_activated, activated_at FROM movie_state WHERE title = ? AND year = ? AND movie_id != ? AND (tmdb_id = '' OR tmdb_id = '0') AND imdb_id = '' ORDER BY movie_id DESC LIMIT 1`, m.Title, m.Year, m.MovieID).
			Scan(&sID, &sFolder, &sAct, &sActAt)
		if sErr == nil && sID > 0 {
			supersededID = sID
			if existingFolder == "" {
				existingFolder = sFolder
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

	_, err = tx.Exec(`
		INSERT INTO movie_state (movie_id, tmdb_id, imdb_id, title, year, folder_name, category_name, rating, added_at, is_activated, activated_at, last_checked_at, deleted_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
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
			deleted_at = NULL;
	`, m.MovieID, m.TMDBID, m.IMDBID, m.Title, m.Year, m.FolderName, m.CategoryName, m.Rating, m.AddedAt, actFlag, actAtParam, nowStr)
	if err != nil {
		return "", 0, false, err
	}

	if err := tx.Commit(); err != nil {
		return "", 0, false, err
	}

	folderChanged = existingFolder != "" && existingFolder != m.FolderName
	return existingFolder, supersededID, folderChanged, nil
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

func (d *DB) GetSeriesState(seriesID int) (*SeriesState, error) {
	return d.scanSeriesRow(d.conn.QueryRow(`SELECT `+seriesSelectColumns+` FROM series_state WHERE series_id = ?`, seriesID))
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
		if err == nil {
			return seriesID, foundTMDB, nil
		}
		return numID, "", nil
	}

	return 0, "", fmt.Errorf("unrecognized series identifier format: %s", identifier)
}

// UpsertSeriesFromSync inserts or updates series shell metadata during catalog sync.
// IMPORTANT: When is_activated = 1, last_modified is intentionally preserved in SQLite until
// episode variants are actually fetched and written, ensuring crash-safe episode diffing.
func (d *DB) UpsertSeriesFromSync(s SeriesState, checkedAt time.Time) (existing *SeriesState, oldFolder string, supersededID int, isNew bool, err error) {
	nowStr := formatDBTime(checkedAt)
	tx, err := d.conn.Begin()
	if err != nil {
		return nil, "", 0, false, err
	}
	defer tx.Rollback()

	curRow, err := d.scanSeriesRow(tx.QueryRow(`SELECT `+seriesSelectColumns+` FROM series_state WHERE series_id = ?`, s.SeriesID))
	if err != nil {
		return nil, "", 0, false, err
	}
	if curRow == nil {
		isNew = true
	} else {
		existing = curRow
		oldFolder = curRow.FolderName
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
	var lastRefParam, retryParam, recheckParam any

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
	}

	_, err = tx.Exec(`
		INSERT INTO series_state (
			series_id, tmdb_id, imdb_id, title, year, folder_name, category_name, rating,
			is_activated, activated_at, last_episode_count, last_modified, last_checked_at,
			last_refreshed_at, activation_retry_after, pending_recheck_after, deleted_at
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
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
			deleted_at = NULL;
	`, s.SeriesID, s.TMDBID, s.IMDBID, s.Title, s.Year, s.FolderName, s.CategoryName, s.Rating,
		isActivated, actAtParam, lastEpCount, storedLastModified, nowStr,
		lastRefParam, retryParam, recheckParam,
	)
	if err != nil {
		return nil, "", 0, false, err
	}

	if err := tx.Commit(); err != nil {
		return nil, "", 0, false, err
	}

	return existing, oldFolder, supersededID, isNew, nil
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
			activation_retry_after = NULL;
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
		SET is_activated = 0, activated_at = NULL, last_episode_count = 0, activation_retry_after = ?
		WHERE series_id = ?;
	`, retryParam, seriesID)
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

// GetDripActivationCandidates returns up to limit unactivated, non-deleted series eligible
// for background activation (excluding series queued or in backoff), ordered by orderMode.
func (d *DB) GetDripActivationCandidates(orderMode string, limit int) ([]*SeriesState, error) {
	if limit <= 0 {
		return nil, nil
	}
	nowStr := formatDBTime(time.Now())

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

	var orderClause string
	if len(clauses) == 0 {
		orderClause = "series_id ASC"
	} else {
		if tokens[0] == "alphabetical" {
			clauses = append(clauses, "series_id ASC")
		} else {
			clauses = append(clauses, "series_id DESC")
		}
		orderClause = strings.Join(clauses, ", ")
	}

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
