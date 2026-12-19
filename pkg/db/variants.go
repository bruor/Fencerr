package db

import (
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// StreamVariant represents a 302 target stream mapping for a movie or episode variant.
type StreamVariant struct {
	ItemID             int
	ItemType           string // "movie" or "series"
	SeasonNum          int
	EpisodeNum         int
	VariantKey         string // "base", "4k", "4k-2", "version2"
	TargetURL          string
	Quality            string
	StreamID           string
	ContainerExtension string
	UpdatedAt          time.Time
}

// EpisodeTarget represents an upcoming sequential episode for Skimmarr &next_url= prehydration.
type EpisodeTarget struct {
	SeasonNum          int
	EpisodeNum         int
	TargetURL          string
	VariantKey         string
	StreamID           string
	ContainerExtension string
}

func saveStreamVariantWith(q sqlExecer, v *StreamVariant) (changed bool, err error) {
	if v.VariantKey == "" {
		v.VariantKey = "base"
	}

	var prevURL, prevStreamID, prevExt string
	lookupErr := q.QueryRow(`
		SELECT target_url, stream_id, container_extension
		FROM stream_variants
		WHERE item_id = ? AND item_type = ? AND season_num = ? AND episode_num = ? AND variant_key = ?`,
		v.ItemID, v.ItemType, v.SeasonNum, v.EpisodeNum, v.VariantKey,
	).Scan(&prevURL, &prevStreamID, &prevExt)

	if lookupErr == nil {
		// One-time v1 -> v2 upgrade from Dispatcharr /proxy/vod/ URLs keeps the same upstream
		// stream without triggering Emby metadata invalidation across every catalog item.
		if !strings.Contains(prevURL, "/proxy/vod/") &&
			(prevURL != v.TargetURL || prevStreamID != v.StreamID || prevExt != v.ContainerExtension) {
			changed = true
		}
	} else if lookupErr != sql.ErrNoRows {
		return false, lookupErr
	}

	query := `
	INSERT INTO stream_variants (item_id, item_type, season_num, episode_num, variant_key, target_url, quality, stream_id, container_extension, updated_at)
	VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(item_id, item_type, season_num, episode_num, variant_key) DO UPDATE SET
		target_url = EXCLUDED.target_url,
		quality = EXCLUDED.quality,
		stream_id = EXCLUDED.stream_id,
		container_extension = EXCLUDED.container_extension,
		updated_at = EXCLUDED.updated_at;
	`
	_, err = q.Exec(query, v.ItemID, v.ItemType, v.SeasonNum, v.EpisodeNum, v.VariantKey, v.TargetURL, v.Quality, v.StreamID, v.ContainerExtension, formatDBTime(time.Now()))
	return changed, err
}

// SaveStreamVariant inserts or updates a stream target mapping and reports whether
// the backing stream (stream_id, container_extension, or target_url) changed from a prior value.
func (d *DB) SaveStreamVariant(v *StreamVariant) (changed bool, err error) {
	return saveStreamVariantWith(d.conn, v)
}

// SaveStreamVariant inserts or updates a stream variant within the active StageTx.
func (stx *StageTx) SaveStreamVariant(v *StreamVariant) (changed bool, err error) {
	return saveStreamVariantWith(stx.tx, v)
}

// GetMovieTargetURL retrieves the target 302 stream URL for a movie and variant key ("base", "4k").
func (d *DB) GetMovieTargetURL(movieID int, variantKey string) (string, error) {
	if variantKey == "" {
		variantKey = "base"
	}
	var targetURL string
	err := d.conn.QueryRow(
		`SELECT target_url FROM stream_variants WHERE item_id = ? AND item_type = 'movie' AND variant_key = ?`,
		movieID, variantKey,
	).Scan(&targetURL)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return targetURL, err
}

// GetMovieStreamVariant retrieves a single movie variant record.
func (d *DB) GetMovieStreamVariant(movieID int, variantKey string) (*StreamVariant, error) {
	if variantKey == "" {
		variantKey = "base"
	}
	var v StreamVariant
	err := d.conn.QueryRow(
		`SELECT item_id, item_type, season_num, episode_num, variant_key, target_url, quality, stream_id, container_extension FROM stream_variants WHERE item_id = ? AND item_type = 'movie' AND variant_key = ?`,
		movieID, variantKey,
	).Scan(&v.ItemID, &v.ItemType, &v.SeasonNum, &v.EpisodeNum, &v.VariantKey, &v.TargetURL, &v.Quality, &v.StreamID, &v.ContainerExtension)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &v, nil
}

func getMovieStreamVariantsWith(q sqlExecer, movieID int) ([]*StreamVariant, error) {
	rows, err := q.Query(
		`SELECT item_id, item_type, season_num, episode_num, variant_key, target_url, quality, stream_id, container_extension FROM stream_variants WHERE item_id = ? AND item_type = 'movie' ORDER BY id ASC`,
		movieID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var variants []*StreamVariant
	for rows.Next() {
		var v StreamVariant
		if err := rows.Scan(&v.ItemID, &v.ItemType, &v.SeasonNum, &v.EpisodeNum, &v.VariantKey, &v.TargetURL, &v.Quality, &v.StreamID, &v.ContainerExtension); err != nil {
			return nil, err
		}
		variants = append(variants, &v)
	}
	return variants, rows.Err()
}

// GetMovieStreamVariants retrieves all stream variant mappings for a movie.
func (d *DB) GetMovieStreamVariants(movieID int) ([]*StreamVariant, error) {
	return getMovieStreamVariantsWith(d.conn, movieID)
}

// GetMovieStreamVariants retrieves all stream variant mappings for a movie within the active StageTx.
func (stx *StageTx) GetMovieStreamVariants(movieID int) ([]*StreamVariant, error) {
	return getMovieStreamVariantsWith(stx.tx, movieID)
}

func deleteMovieVariantsNotInWith(q sqlExecer, movieID int, keepKeys map[string]bool) error {
	existing, err := getMovieStreamVariantsWith(q, movieID)
	if err != nil {
		return err
	}
	for _, ev := range existing {
		if !keepKeys[ev.VariantKey] {
			if _, dErr := q.Exec(`DELETE FROM stream_variants WHERE item_id = ? AND item_type = 'movie' AND variant_key = ?`, movieID, ev.VariantKey); dErr != nil {
				return dErr
			}
		}
	}
	return nil
}

// DeleteMovieVariantsNotIn prunes movie variants whose variant_key is no longer in keepKeys.
func (d *DB) DeleteMovieVariantsNotIn(movieID int, keepKeys map[string]bool) error {
	return deleteMovieVariantsNotInWith(d.conn, movieID, keepKeys)
}

// DeleteMovieVariantsNotIn prunes obsolete movie variants within the active StageTx.
func (stx *StageTx) DeleteMovieVariantsNotIn(movieID int, keepKeys map[string]bool) error {
	return deleteMovieVariantsNotInWith(stx.tx, movieID, keepKeys)
}

// GetSeriesEpisodeVariant retrieves a single series episode variant record.
func (d *DB) GetSeriesEpisodeVariant(seriesID, seasonNum, episodeNum int, variantKey string) (*StreamVariant, error) {
	if variantKey == "" {
		variantKey = "base"
	}
	var v StreamVariant
	err := d.conn.QueryRow(
		`SELECT item_id, item_type, season_num, episode_num, variant_key, target_url, quality, stream_id, container_extension FROM stream_variants WHERE item_id = ? AND item_type = 'series' AND season_num = ? AND episode_num = ? AND variant_key = ?`,
		seriesID, seasonNum, episodeNum, variantKey,
	).Scan(&v.ItemID, &v.ItemType, &v.SeasonNum, &v.EpisodeNum, &v.VariantKey, &v.TargetURL, &v.Quality, &v.StreamID, &v.ContainerExtension)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// GetSeriesTargetURL retrieves the target 302 stream URL for a TV episode and variant key.
func (d *DB) GetSeriesTargetURL(seriesID, seasonNum, episodeNum int, variantKey string) (string, error) {
	if variantKey == "" {
		variantKey = "base"
	}
	var targetURL string
	err := d.conn.QueryRow(
		`SELECT target_url FROM stream_variants WHERE item_id = ? AND item_type = 'series' AND season_num = ? AND episode_num = ? AND variant_key = ?`,
		seriesID, seasonNum, episodeNum, variantKey,
	).Scan(&targetURL)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return targetURL, err
}

// GetFirstAvailableSeriesVariant retrieves the earliest available episode stream variant for a series (e.g. Season 2+ shows).
func (d *DB) GetFirstAvailableSeriesVariant(seriesID int, variantKey string) (*StreamVariant, error) {
	if variantKey == "" {
		variantKey = "base"
	}
	var v StreamVariant
	err := d.conn.QueryRow(
		`SELECT item_id, item_type, season_num, episode_num, variant_key, target_url, quality, stream_id, container_extension FROM stream_variants WHERE item_id = ? AND item_type = 'series' AND variant_key = ? ORDER BY season_num ASC, episode_num ASC LIMIT 1`,
		seriesID, variantKey,
	).Scan(&v.ItemID, &v.ItemType, &v.SeasonNum, &v.EpisodeNum, &v.VariantKey, &v.TargetURL, &v.Quality, &v.StreamID, &v.ContainerExtension)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// GetFirstAvailableSeriesTargetURL retrieves the earliest available episode stream URL for a series (e.g. Season 2+ shows).
func (d *DB) GetFirstAvailableSeriesTargetURL(seriesID int, variantKey string) (string, error) {
	v, err := d.GetFirstAvailableSeriesVariant(seriesID, variantKey)
	if err != nil || v == nil {
		return "", err
	}
	return v.TargetURL, nil
}

// GetSeriesEpisodeVariants retrieves all episode variants stored for a series.
func (d *DB) GetSeriesEpisodeVariants(seriesID int) ([]*StreamVariant, error) {
	rows, err := d.conn.Query(
		`SELECT item_id, item_type, season_num, episode_num, variant_key, target_url, quality, stream_id, container_extension FROM stream_variants WHERE item_id = ? AND item_type = 'series' ORDER BY season_num ASC, episode_num ASC`,
		seriesID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*StreamVariant
	for rows.Next() {
		var v StreamVariant
		if err := rows.Scan(&v.ItemID, &v.ItemType, &v.SeasonNum, &v.EpisodeNum, &v.VariantKey, &v.TargetURL, &v.Quality, &v.StreamID, &v.ContainerExtension); err != nil {
			return nil, err
		}
		out = append(out, &v)
	}
	return out, rows.Err()
}

// DeleteSeriesEpisodeVariantsNotIn removes episode variants whose "S:E" key is absent from keepEpisodes.
func (d *DB) DeleteSeriesEpisodeVariantsNotIn(seriesID int, keepEpisodes map[string]bool) error {
	existing, err := d.GetSeriesEpisodeVariants(seriesID)
	if err != nil {
		return err
	}
	for _, ev := range existing {
		k := fmt.Sprintf("%d:%d", ev.SeasonNum, ev.EpisodeNum)
		if !keepEpisodes[k] {
			if _, dErr := d.conn.Exec(
				`DELETE FROM stream_variants WHERE item_id = ? AND item_type = 'series' AND season_num = ? AND episode_num = ?`,
				seriesID, ev.SeasonNum, ev.EpisodeNum,
			); dErr != nil {
				return dErr
			}
		}
	}
	return nil
}

// GetNextSeriesEpisodes retrieves up to `count` sequential episodes for a series starting after seasonNum and episodeNum.
func (d *DB) GetNextSeriesEpisodes(seriesID, seasonNum, episodeNum int, variantKey string, count int) ([]EpisodeTarget, error) {
	if count <= 0 {
		return nil, nil
	}
	if variantKey == "" {
		variantKey = "base"
	}

	query := `
	WITH next_eps AS (
		SELECT DISTINCT season_num, episode_num
		FROM stream_variants
		WHERE item_id = ? AND item_type = 'series'
		  AND (season_num > ? OR (season_num = ? AND episode_num > ?))
		ORDER BY season_num ASC, episode_num ASC
		LIMIT ?
	)
	SELECT ne.season_num, ne.episode_num, sv.target_url, sv.variant_key, sv.stream_id, sv.container_extension
	FROM next_eps ne
	JOIN stream_variants sv ON sv.item_id = ? AND sv.item_type = 'series'
	  AND sv.season_num = ne.season_num AND sv.episode_num = ne.episode_num
	  AND sv.variant_key = (
		  CASE WHEN EXISTS (
			  SELECT 1 FROM stream_variants sv2
			  WHERE sv2.item_id = sv.item_id AND sv2.item_type = 'series'
			    AND sv2.season_num = ne.season_num AND sv2.episode_num = ne.episode_num
			    AND sv2.variant_key = ?
		  ) THEN ? ELSE 'base' END
	  )
	ORDER BY ne.season_num ASC, ne.episode_num ASC`

	rows, err := d.conn.Query(query, seriesID, seasonNum, seasonNum, episodeNum, count, seriesID, variantKey, variantKey)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var targets []EpisodeTarget
	for rows.Next() {
		var t EpisodeTarget
		if err := rows.Scan(&t.SeasonNum, &t.EpisodeNum, &t.TargetURL, &t.VariantKey, &t.StreamID, &t.ContainerExtension); err != nil {
			return nil, err
		}
		if strings.TrimSpace(t.TargetURL) != "" || strings.TrimSpace(t.StreamID) != "" {
			targets = append(targets, t)
		}
	}
	return targets, rows.Err()
}
