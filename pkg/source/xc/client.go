package xc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"dp2strm/pkg/models"
	"dp2strm/pkg/sanitizer"
)

var (
	// ErrRateLimited indicates HTTP 429 Too Many Requests from the XC server.
	ErrRateLimited = errors.New("HTTP 429 Too Many Requests (Rate Limited)")
	// ErrNotFound indicates HTTP 404 Not Found from the XC server.
	ErrNotFound = errors.New("HTTP 404 Not Found")
	// ErrAuthFailed indicates HTTP 401/403 authentication or authorization failure.
	ErrAuthFailed = errors.New("XC authentication or authorization failed")
)

const maxXCResponseBytes int64 = 256 << 20 // 256 MiB safety cap on XC API responses

var xcRetryBackoffs = [...]time.Duration{
	250 * time.Millisecond,
	750 * time.Millisecond,
}

var (
	xcMediaCredPathRegex        = regexp.MustCompile(`(/(?:movie|series|live)/)([^/]+)/([^/]+)(/[^/?#]*)`)
	xcMediaCredEncodedPathRegex = regexp.MustCompile(`(?i)(%2f(?:movie|series|live)%2f)([^&\s"]+?)(%2f)([^&\s"]+?)(%2f[^&\s"]*)`)
	xcCredQueryFallbackRegex    = regexp.MustCompile(`(?i)((?:password|pass|username|user|token|api_key)=)[^&\s"]+`)
)

// Client communicates exclusively with an Xtream Codes (XC) player_api.php server
// (Dispatcharr XC output or a direct XC IPTV provider).
type Client struct {
	baseURL       string
	username      string
	password      string
	stripLangTags bool
	httpClient    *http.Client
	probeClient   *http.Client
}

// NewClient initializes a new pure XC API client.
func NewClient(baseURL, username, password string, stripLangTags bool) *Client {
	return &Client{
		baseURL:       strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		username:      strings.TrimSpace(username),
		password:      password,
		stripLangTags: stripLangTags,
		httpClient: &http.Client{
			Timeout: 120 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        50,
				MaxIdleConnsPerHost: 20,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		probeClient: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        20,
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     30 * time.Second,
			},
		},
	}
}

// IsConfigured reports whether XCURL, XCUser, and XCPassword are all set.
func (c *Client) IsConfigured() bool {
	return c != nil && c.baseURL != "" && c.username != "" && c.password != ""
}

func (c *Client) doPlayerAPI(ctx context.Context, action string, extra url.Values) ([]byte, error) {
	if !c.IsConfigured() {
		return nil, fmt.Errorf("XC client is not configured (XC_URL, XC_USER, XC_PASSWORD required)")
	}

	query := url.Values{}
	query.Set("username", c.username)
	query.Set("password", c.password)
	if action != "" {
		query.Set("action", action)
	}
	for k, vals := range extra {
		for _, v := range vals {
			query.Add(k, v)
		}
	}

	reqURL := c.baseURL + "/player_api.php?" + query.Encode()

	var lastErr error
	for attempt := 0; attempt <= len(xcRetryBackoffs); attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(xcRetryBackoffs[attempt-1])
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, fmt.Errorf("XC request canceled for %s: %s", RedactURL(reqURL), sanitizeErr(ctx.Err()))
			case <-timer.C:
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to build XC request for action %q: %s", action, sanitizeErr(err))
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", "Fencerr/2.0")

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("XC HTTP request failed (%s): %s", RedactURL(reqURL), sanitizeErr(err))
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, lastErr
			}
			if attempt < len(xcRetryBackoffs) {
				continue
			}
			return nil, lastErr
		}

		switch resp.StatusCode {
		case http.StatusTooManyRequests:
			resp.Body.Close()
			return nil, ErrRateLimited
		case http.StatusNotFound:
			resp.Body.Close()
			return nil, ErrNotFound
		case http.StatusUnauthorized, http.StatusForbidden:
			resp.Body.Close()
			return nil, fmt.Errorf("%w (HTTP %d)", ErrAuthFailed, resp.StatusCode)
		}

		if isTransientXCStatus(resp.StatusCode) {
			_, _ = io.CopyN(io.Discard, resp.Body, 4096)
			resp.Body.Close()
			lastErr = fmt.Errorf("XC HTTP error %d for %s: %s", resp.StatusCode, RedactURL(reqURL), resp.Status)
			if attempt < len(xcRetryBackoffs) {
				continue
			}
			return nil, lastErr
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			resp.Body.Close()
			return nil, fmt.Errorf("XC HTTP error %d for %s: %s", resp.StatusCode, RedactURL(reqURL), resp.Status)
		}

		limited := io.LimitReader(resp.Body, maxXCResponseBytes+1)
		body, readErr := io.ReadAll(limited)
		resp.Body.Close()
		if readErr != nil {
			lastErr = fmt.Errorf("failed to read XC response for %s: %s", action, sanitizeErr(readErr))
			if ctx.Err() != nil || errors.Is(readErr, context.Canceled) || errors.Is(readErr, context.DeadlineExceeded) {
				return nil, lastErr
			}
			if attempt < len(xcRetryBackoffs) {
				continue
			}
			return nil, lastErr
		}
		if int64(len(body)) > maxXCResponseBytes {
			return nil, fmt.Errorf("XC response for %s exceeded %d byte limit", action, maxXCResponseBytes)
		}
		return body, nil
	}
	return nil, lastErr
}

func isTransientXCStatus(code int) bool {
	switch code {
	case http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func sanitizeErr(err error) string {
	if err == nil {
		return ""
	}
	return RedactURL(err.Error())
}

type rawCategory struct {
	CategoryID   FlexString `json:"category_id"`
	CategoryName FlexString `json:"category_name"`
}

func (c *Client) fetchCategories(ctx context.Context, action, catType string) ([]models.Category, error) {
	body, err := c.doPlayerAPI(ctx, action, nil)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("[]")) {
		return []models.Category{}, nil
	}

	var raw []rawCategory
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return nil, fmt.Errorf("failed to decode XC %s response: %w", action, err)
	}

	cats := make([]models.Category, 0, len(raw))
	for _, r := range raw {
		id := strings.TrimSpace(string(r.CategoryID))
		name := strings.TrimSpace(string(r.CategoryName))
		if id == "" && name == "" {
			continue
		}
		cats = append(cats, models.Category{
			ID:           id,
			Name:         name,
			CategoryType: catType,
		})
	}
	return cats, nil
}

// GetVodCategories retrieves movie categories from player_api.php?action=get_vod_categories.
func (c *Client) GetVodCategories(ctx context.Context) ([]models.Category, error) {
	return c.fetchCategories(ctx, "get_vod_categories", "movie")
}

// GetSeriesCategories retrieves TV series categories from player_api.php?action=get_series_categories.
func (c *Client) GetSeriesCategories(ctx context.Context) ([]models.Category, error) {
	return c.fetchCategories(ctx, "get_series_categories", "series")
}

type rawMovie struct {
	StreamID           FlexInt    `json:"stream_id"`
	Name               FlexString `json:"name"`
	Rating             FlexString `json:"rating"`
	Added              FlexInt64  `json:"added"`
	IsAdult            FlexBool   `json:"is_adult"`
	TMDBID             FlexString `json:"tmdb_id"`
	TMDB               FlexString `json:"tmdb"`
	IMDBID             FlexString `json:"imdb_id"`
	IMDB               FlexString `json:"imdb"`
	Year               FlexInt    `json:"year"`
	ReleaseDate        FlexString `json:"release_date"`
	ReleaseDateCamel   FlexString `json:"releaseDate"`
	CategoryID         FlexString   `json:"category_id"`
	CategoryIDs        FlexIntSlice `json:"category_ids"`
	CategoryName       FlexString   `json:"category_name"`
	ContainerExtension FlexString   `json:"container_extension"`
}

// GetVodStreams retrieves movies from player_api.php?action=get_vod_streams (optionally filtered by categoryID).
func (c *Client) GetVodStreams(ctx context.Context, categoryID string) ([]models.Movie, error) {
	var extra url.Values
	if strings.TrimSpace(categoryID) != "" {
		extra = url.Values{}
		extra.Set("category_id", strings.TrimSpace(categoryID))
	}

	body, err := c.doPlayerAPI(ctx, "get_vod_streams", extra)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("[]")) {
		return []models.Movie{}, nil
	}

	var raw []rawMovie
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return nil, fmt.Errorf("failed to decode XC get_vod_streams response: %w", err)
	}

	movies := make([]models.Movie, 0, len(raw))
	for _, r := range raw {
		if r.StreamID <= 0 {
			continue
		}
		name := strings.TrimSpace(string(r.Name))
		if c.stripLangTags {
			name = sanitizer.StripLanguageTag(name)
		}
		catID := strings.TrimSpace(string(r.CategoryID))
		if (catID == "" || catID == "0") && len(r.CategoryIDs) > 0 && r.CategoryIDs[0] > 0 {
			catID = strconv.Itoa(int(r.CategoryIDs[0]))
		}
		if catID == "" && strings.TrimSpace(categoryID) != "" {
			catID = strings.TrimSpace(categoryID)
		}
		ext := strings.TrimPrefix(strings.TrimSpace(string(r.ContainerExtension)), ".")
		if ext == "" {
			ext = "mkv"
		}
		tmdb := normalizeExternalID(firstNonEmpty(string(r.TMDBID), string(r.TMDB)))
		imdb := normalizeExternalID(firstNonEmpty(string(r.IMDBID), string(r.IMDB)))
		yr := extractYear(int(r.Year), []string{string(r.ReleaseDate), string(r.ReleaseDateCamel)}, name)

		movies = append(movies, models.Movie{
			StreamID:           int(r.StreamID),
			Name:               name,
			Year:               yr,
			Rating:             strings.TrimSpace(string(r.Rating)),
			TMDBID:             tmdb,
			IMDBID:             imdb,
			CategoryID:         catID,
			CategoryName:       strings.TrimSpace(string(r.CategoryName)),
			ContainerExtension: ext,
			Added:              int64(r.Added),
			IsAdult:            bool(r.IsAdult),
		})
	}
	return movies, nil
}

type rawSeries struct {
	SeriesID         FlexInt    `json:"series_id"`
	Name             FlexString `json:"name"`
	Rating           FlexString `json:"rating"`
	LastModified     FlexInt64  `json:"last_modified"`
	TMDBID           FlexString `json:"tmdb_id"`
	TMDB             FlexString `json:"tmdb"`
	IMDBID           FlexString `json:"imdb_id"`
	IMDB             FlexString `json:"imdb"`
	Year             FlexInt    `json:"year"`
	ReleaseDate      FlexString `json:"release_date"`
	ReleaseDateCamel FlexString `json:"releaseDate"`
	CategoryID       FlexString   `json:"category_id"`
	CategoryIDs      FlexIntSlice `json:"category_ids"`
	CategoryName     FlexString   `json:"category_name"`
}

// GetSeries retrieves TV series from player_api.php?action=get_series (optionally filtered by categoryID).
func (c *Client) GetSeries(ctx context.Context, categoryID string) ([]models.Series, error) {
	var extra url.Values
	if strings.TrimSpace(categoryID) != "" {
		extra = url.Values{}
		extra.Set("category_id", strings.TrimSpace(categoryID))
	}

	body, err := c.doPlayerAPI(ctx, "get_series", extra)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("[]")) {
		return []models.Series{}, nil
	}

	var raw []rawSeries
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return nil, fmt.Errorf("failed to decode XC get_series response: %w", err)
	}

	seriesList := make([]models.Series, 0, len(raw))
	for _, r := range raw {
		if r.SeriesID <= 0 {
			continue
		}
		name := strings.TrimSpace(string(r.Name))
		if c.stripLangTags {
			name = sanitizer.StripLanguageTag(name)
		}
		catID := strings.TrimSpace(string(r.CategoryID))
		if (catID == "" || catID == "0") && len(r.CategoryIDs) > 0 && r.CategoryIDs[0] > 0 {
			catID = strconv.Itoa(int(r.CategoryIDs[0]))
		}
		if catID == "" && strings.TrimSpace(categoryID) != "" {
			catID = strings.TrimSpace(categoryID)
		}
		tmdb := normalizeExternalID(firstNonEmpty(string(r.TMDBID), string(r.TMDB)))
		imdb := normalizeExternalID(firstNonEmpty(string(r.IMDBID), string(r.IMDB)))
		yr := extractYear(int(r.Year), []string{string(r.ReleaseDate), string(r.ReleaseDateCamel)}, name)

		seriesList = append(seriesList, models.Series{
			SeriesID:     int(r.SeriesID),
			Name:         name,
			Year:         yr,
			Rating:       strings.TrimSpace(string(r.Rating)),
			TMDBID:       tmdb,
			IMDBID:       imdb,
			CategoryID:   catID,
			CategoryName: strings.TrimSpace(string(r.CategoryName)),
			LastModified: int64(r.LastModified),
		})
	}
	return seriesList, nil
}

type rawSeriesInfoMeta struct {
	Name             FlexString `json:"name"`
	Rating           FlexString `json:"rating"`
	LastModified     FlexInt64  `json:"last_modified"`
	TMDBID           FlexString `json:"tmdb_id"`
	TMDB             FlexString `json:"tmdb"`
	IMDBID           FlexString `json:"imdb_id"`
	IMDB             FlexString `json:"imdb"`
	Year             FlexInt    `json:"year"`
	ReleaseDate      FlexString `json:"release_date"`
	ReleaseDateCamel FlexString `json:"releaseDate"`
	CategoryID       FlexString `json:"category_id"`
}

type rawEpisode struct {
	ID                 FlexInt    `json:"id"`
	Season             *FlexInt   `json:"season"`
	EpisodeNum         FlexInt    `json:"episode_num"`
	Title              FlexString `json:"title"`
	ContainerExtension FlexString `json:"container_extension"`
}

// GetSeriesInfo retrieves series details and episodes via player_api.php?action=get_series_info&series_id=<id>.
func (c *Client) GetSeriesInfo(ctx context.Context, seriesID int) (*models.SeriesInfo, error) {
	extra := url.Values{}
	extra.Set("series_id", strconv.Itoa(seriesID))

	body, err := c.doPlayerAPI(ctx, "get_series_info", extra)
	if err != nil {
		return nil, err
	}

	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("[]")) || bytes.Equal(trimmed, []byte("{}")) {
		return nil, fmt.Errorf("%w: empty series info for ID %d", ErrNotFound, seriesID)
	}

	var envelope struct {
		Info     json.RawMessage `json:"info"`
		Episodes json.RawMessage `json:"episodes"`
	}
	if err := json.Unmarshal(trimmed, &envelope); err != nil {
		return nil, fmt.Errorf("failed to decode XC get_series_info for series %d: %w", seriesID, err)
	}

	info := parseSeriesInfoMeta(envelope.Info, seriesID, c.stripLangTags)
	episodes, err := parseSeriesEpisodes(envelope.Episodes, seriesID)
	if err != nil {
		return nil, fmt.Errorf("failed to decode episodes for series %d: %w", seriesID, err)
	}

	return &models.SeriesInfo{
		Series:   info,
		Episodes: episodes,
	}, nil
}

func parseSeriesInfoMeta(raw json.RawMessage, seriesID int, stripLang bool) models.Series {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return models.Series{SeriesID: seriesID}
	}

	var meta rawSeriesInfoMeta
	if trimmed[0] == '[' {
		var list []rawSeriesInfoMeta
		if err := json.Unmarshal(trimmed, &list); err == nil && len(list) > 0 {
			meta = list[0]
		}
	} else {
		_ = json.Unmarshal(trimmed, &meta)
	}

	name := strings.TrimSpace(string(meta.Name))
	if stripLang {
		name = sanitizer.StripLanguageTag(name)
	}
	tmdb := normalizeExternalID(firstNonEmpty(string(meta.TMDB), string(meta.TMDBID)))
	imdb := normalizeExternalID(firstNonEmpty(string(meta.IMDB), string(meta.IMDBID)))
	yr := extractYear(int(meta.Year), []string{string(meta.ReleaseDate), string(meta.ReleaseDateCamel)}, name)

	return models.Series{
		SeriesID:     seriesID,
		Name:         name,
		Year:         yr,
		Rating:       strings.TrimSpace(string(meta.Rating)),
		TMDBID:       tmdb,
		IMDBID:       imdb,
		CategoryID:   strings.TrimSpace(string(meta.CategoryID)),
		LastModified: int64(meta.LastModified),
	}
}

func parseSeriesEpisodes(raw json.RawMessage, seriesID int) ([]models.Episode, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("[]")) || bytes.Equal(trimmed, []byte("{}")) {
		return []models.Episode{}, nil
	}

	var result []models.Episode
	appendEp := func(r rawEpisode, fallbackSeason int) {
		if r.ID <= 0 {
			return
		}
		season := fallbackSeason
		if r.Season != nil {
			season = int(*r.Season)
		}
		ext := strings.TrimPrefix(strings.TrimSpace(string(r.ContainerExtension)), ".")
		if ext == "" {
			ext = "mkv"
		}
		result = append(result, models.Episode{
			ID:                 int(r.ID),
			SeriesID:           seriesID,
			Name:               strings.TrimSpace(string(r.Title)),
			SeasonNumber:       season,
			EpisodeNumber:      int(r.EpisodeNum),
			ContainerExtension: ext,
		})
	}

	if trimmed[0] == '{' {
		var bySeason map[string][]rawEpisode
		if err := json.Unmarshal(trimmed, &bySeason); err != nil {
			return nil, err
		}
		for seasonKey, eps := range bySeason {
			fallbackSeason := 1
			if parsed, err := strconv.Atoi(strings.TrimSpace(seasonKey)); err == nil && parsed >= 0 {
				fallbackSeason = parsed
			}
			for _, ep := range eps {
				appendEp(ep, fallbackSeason)
			}
		}
	} else if trimmed[0] == '[' {
		var flat []rawEpisode
		if err := json.Unmarshal(trimmed, &flat); err == nil {
			for _, ep := range flat {
				appendEp(ep, 1)
			}
		} else {
			var nested [][]rawEpisode
			if nestedErr := json.Unmarshal(trimmed, &nested); nestedErr != nil {
				return nil, err
			}
			for seasonIdx, eps := range nested {
				for _, ep := range eps {
					appendEp(ep, seasonIdx)
				}
			}
		}
	} else {
		return nil, fmt.Errorf("unexpected episodes JSON shape")
	}

	sort.Slice(result, func(i, j int) bool {
		if result[i].SeasonNumber != result[j].SeasonNumber {
			return result[i].SeasonNumber < result[j].SeasonNumber
		}
		if result[i].EpisodeNumber != result[j].EpisodeNumber {
			return result[i].EpisodeNumber < result[j].EpisodeNumber
		}
		return result[i].ID < result[j].ID
	})

	return result, nil
}

// ProbeStreamURL performs a lightweight 1-byte Range GET against an upstream stream URL
// to verify upstream liveness before triggering invasive Emby repair actions.
func (c *Client) ProbeStreamURL(ctx context.Context, targetURL string) (int, error) {
	if strings.TrimSpace(targetURL) == "" {
		return 0, fmt.Errorf("empty target URL")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to create probe request for %s: %s", RedactURL(targetURL), sanitizeErr(err))
	}
	req.Header.Set("Range", "bytes=0-0")
	req.Header.Set("User-Agent", "Fencerr/2.0")

	resp, err := c.probeClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("stream probe failed for %s: %s", RedactURL(targetURL), sanitizeErr(err))
	}
	defer resp.Body.Close()
	_, _ = io.CopyN(io.Discard, resp.Body, 64)
	return resp.StatusCode, nil
}

func normalizeExternalID(val string) string {
	v := strings.TrimSpace(val)
	if v == "" || v == "0" || strings.EqualFold(v, "null") {
		return ""
	}
	return v
}

// BuildMovieURL constructs the standard XC movie playback URL: <base>/movie/<user>/<pass>/<streamID>.<ext>.
func BuildMovieURL(baseURL, user, pass string, streamID int, ext string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	cleanExt := strings.TrimPrefix(strings.TrimSpace(ext), ".")
	if cleanExt == "" {
		cleanExt = "mkv"
	}
	return fmt.Sprintf("%s/movie/%s/%s/%d.%s", base, url.PathEscape(user), url.PathEscape(pass), streamID, cleanExt)
}

// BuildEpisodeURL constructs the standard XC episode playback URL: <base>/series/<user>/<pass>/<episodeID>.<ext>.
func BuildEpisodeURL(baseURL, user, pass string, episodeID int, ext string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	cleanExt := strings.TrimPrefix(strings.TrimSpace(ext), ".")
	if cleanExt == "" {
		cleanExt = "mkv"
	}
	return fmt.Sprintf("%s/series/%s/%s/%d.%s", base, url.PathEscape(user), url.PathEscape(pass), episodeID, cleanExt)
}

// RedactURL scrubs XC credentials from direct XC URLs, player_api.php query URLs,
// and Skimmarr-wrapped (?url= / &next_url=) redirect targets before logging.
func RedactURL(raw string) string {
	if raw == "" {
		return ""
	}
	parsed, err := url.Parse(raw)
	if err == nil && parsed.Scheme != "" && parsed.Host != "" {
		parsed.Path = xcMediaCredPathRegex.ReplaceAllString(parsed.Path, "${1}***:***${4}")
		if parsed.RawQuery != "" {
			q := parsed.Query()
			changed := false
			for _, secretKey := range []string{"password", "pass", "token", "api_key"} {
				if q.Has(secretKey) {
					q.Set(secretKey, "***")
					changed = true
				}
			}
			for _, userKey := range []string{"username", "user"} {
				if q.Has(userKey) && q.Get(userKey) != "" {
					q.Set(userKey, "***")
					changed = true
				}
			}
			for _, nestedKey := range []string{"url", "next_url"} {
				if q.Has(nestedKey) {
					vals := q[nestedKey]
					newVals := make([]string, len(vals))
					for i, v := range vals {
						newVals[i] = RedactURL(v)
					}
					q[nestedKey] = newVals
					changed = true
				}
			}
			if changed {
				parsed.RawQuery = q.Encode()
			}
		}
		if parsed.User != nil {
			parsed.User = url.UserPassword("***", "***")
		}
		return parsed.String()
	}

	// Fallback regex scrubbing for raw error strings containing embedded URLs
	redacted := xcMediaCredPathRegex.ReplaceAllString(raw, "${1}***:***${4}")
	redacted = xcMediaCredEncodedPathRegex.ReplaceAllString(redacted, "${1}***${3}***${5}")
	redacted = xcCredQueryFallbackRegex.ReplaceAllString(redacted, "${1}***")
	return redacted
}
