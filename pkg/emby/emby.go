package emby

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"dp2strm/pkg/models"
	"dp2strm/pkg/nfo"
)

// Client handles Emby library discovery, session inspection, targeted refreshes, and log checks.
type Client struct {
	cfg        *models.Config
	httpClient *http.Client
	mu         sync.RWMutex

	tvLibraryID           string
	tvLibraryPath         string
	tvRealtimeMonitor     bool
	moviesLibraryID       string
	moviesLibraryPath     string
	moviesRealtimeMonitor bool
	discovered            bool
}

// NewClient initializes a new Emby API client.
func NewClient(cfg *models.Config) *Client {
	return &Client{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
		},
	}
}

// IsConfigured returns true if EmbyURL and EmbyAPIKey are set.
func (c *Client) IsConfigured() bool {
	return c != nil && c.cfg != nil && c.cfg.EmbyURL != "" && c.cfg.EmbyAPIKey != ""
}

func (c *Client) newRequest(ctx context.Context, method, fullURL string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, fullURL, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Emby-Token", c.cfg.EmbyAPIKey)
	req.Header.Set("X-MediaBrowser-Token", c.cfg.EmbyAPIKey)
	return req, nil
}

// DiscoverLibraries queries Emby's VirtualFolders API to detect TV and Movie libraries.
func (c *Client) DiscoverLibraries(ctx context.Context) error {
	if !c.IsConfigured() {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	reqURL := fmt.Sprintf("%s/Library/VirtualFolders", strings.TrimRight(c.cfg.EmbyURL, "/"))
	req, err := c.newRequest(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create VirtualFolders request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("VirtualFolders API request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("VirtualFolders API returned status %d", resp.StatusCode)
	}

	var virtualFolders []struct {
		Name           string   `json:"Name"`
		CollectionType string   `json:"CollectionType"`
		ItemID         string   `json:"ItemId"`
		Locations      []string `json:"Locations"`
		LibraryOptions struct {
			EnableRealtimeMonitor bool `json:"EnableRealtimeMonitor"`
		} `json:"LibraryOptions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&virtualFolders); err != nil {
		return fmt.Errorf("failed to decode VirtualFolders response: %w", err)
	}

	for _, folder := range virtualFolders {
		loc := ""
		if len(folder.Locations) > 0 {
			loc = folder.Locations[0]
		}

		isTV := folder.CollectionType == "tvshows"
		if c.cfg.EmbyTVLibrary != "" && strings.EqualFold(folder.Name, c.cfg.EmbyTVLibrary) {
			isTV = true
		}
		if isTV && (c.tvLibraryID == "" || strings.EqualFold(folder.Name, c.cfg.EmbyTVLibrary)) {
			c.tvLibraryID = folder.ItemID
			c.tvLibraryPath = loc
			c.tvRealtimeMonitor = folder.LibraryOptions.EnableRealtimeMonitor
			log.Printf("[Emby] Auto-discovered TV library %q (ID: %s, Mount: %q, RealtimeMonitor: %v)", folder.Name, folder.ItemID, loc, c.tvRealtimeMonitor)
		}

		isMovies := folder.CollectionType == "movies"
		if c.cfg.EmbyMoviesLibrary != "" && strings.EqualFold(folder.Name, c.cfg.EmbyMoviesLibrary) {
			isMovies = true
		}
		if isMovies && (c.moviesLibraryID == "" || strings.EqualFold(folder.Name, c.cfg.EmbyMoviesLibrary)) {
			c.moviesLibraryID = folder.ItemID
			c.moviesLibraryPath = loc
			c.moviesRealtimeMonitor = folder.LibraryOptions.EnableRealtimeMonitor
			log.Printf("[Emby] Auto-discovered Movies library %q (ID: %s, Mount: %q, RealtimeMonitor: %v)", folder.Name, folder.ItemID, loc, c.moviesRealtimeMonitor)
		}
	}

	if c.cfg.EmbyMediaPath != "" {
		log.Printf("[Emby] Using explicit EMBY_MEDIA_PATH override: %q", c.cfg.EmbyMediaPath)
	}

	c.discovered = true
	return nil
}

// GetTVLibraryPath returns the active TV library path in Emby.
func (c *Client) GetTVLibraryPath() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.cfg.EmbyMediaPath != "" {
		return filepath.Join(c.cfg.EmbyMediaPath, "TV Shows")
	}
	return c.tvLibraryPath
}

// GetMoviesLibraryPath returns the active Movies library path in Emby.
func (c *Client) GetMoviesLibraryPath() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.cfg.EmbyMediaPath != "" {
		return filepath.Join(c.cfg.EmbyMediaPath, "Movies")
	}
	return c.moviesLibraryPath
}

// HasRealtimeMonitor returns whether the specified media library has RealtimeMonitor active.
func (c *Client) HasRealtimeMonitor(itemType string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if itemType == "series" {
		return c.tvRealtimeMonitor
	}
	return c.moviesRealtimeMonitor
}

// FindSeriesItemID resolves Emby's internal Item ID for a TV series using TMDB ID, IMDb ID, or Title.
func (c *Client) FindSeriesItemID(ctx context.Context, tmdbID, imdbID, title string, expectedFolderName ...string) (string, error) {
	folderName := ""
	if len(expectedFolderName) > 0 {
		folderName = expectedFolderName[0]
	}
	tvDir := c.GetTVLibraryPath()

	if tmdbID != "" {
		if id := c.queryItemID(ctx, fmt.Sprintf("AnyProviderIdEquals=tmdb.%s&IncludeItemTypes=Series", url.QueryEscape(tmdbID)), folderName, tvDir); id != "" {
			return id, nil
		}
	}
	if imdbID != "" {
		cleanIMDB := imdbID
		if !strings.HasPrefix(strings.ToLower(cleanIMDB), "tt") {
			cleanIMDB = "tt" + cleanIMDB
		}
		if id := c.queryItemID(ctx, fmt.Sprintf("AnyProviderIdEquals=imdb.%s&IncludeItemTypes=Series", url.QueryEscape(cleanIMDB)), folderName, tvDir); id != "" {
			return id, nil
		}
	}
	if title != "" {
		if id := c.queryItemID(ctx, fmt.Sprintf("searchTerm=%s&IncludeItemTypes=Series", url.QueryEscape(title)), folderName, tvDir); id != "" {
			return id, nil
		}
	}
	return "", nil
}

// FindMovieItemID resolves Emby's internal Item ID for a Movie using TMDB ID, IMDb ID, or Title.
func (c *Client) FindMovieItemID(ctx context.Context, tmdbID, imdbID, title string, expectedFolderName ...string) (string, error) {
	folderName := ""
	if len(expectedFolderName) > 0 {
		folderName = expectedFolderName[0]
	}
	movieDir := c.GetMoviesLibraryPath()

	if tmdbID != "" {
		if id := c.queryItemID(ctx, fmt.Sprintf("AnyProviderIdEquals=tmdb.%s&IncludeItemTypes=Movie", url.QueryEscape(tmdbID)), folderName, movieDir); id != "" {
			return id, nil
		}
	}
	if imdbID != "" {
		cleanIMDB := imdbID
		if !strings.HasPrefix(strings.ToLower(cleanIMDB), "tt") {
			cleanIMDB = "tt" + cleanIMDB
		}
		if id := c.queryItemID(ctx, fmt.Sprintf("AnyProviderIdEquals=imdb.%s&IncludeItemTypes=Movie", url.QueryEscape(cleanIMDB)), folderName, movieDir); id != "" {
			return id, nil
		}
	}
	if title != "" {
		if id := c.queryItemID(ctx, fmt.Sprintf("searchTerm=%s&IncludeItemTypes=Movie", url.QueryEscape(title)), folderName, movieDir); id != "" {
			return id, nil
		}
	}
	return "", nil
}

func (c *Client) queryItemID(ctx context.Context, queryParam, expectedFolderName, expectedBaseDir string) string {
	if !c.IsConfigured() {
		return ""
	}
	searchURL := fmt.Sprintf("%s/Items?%s&Recursive=true&Fields=Path", strings.TrimRight(c.cfg.EmbyURL, "/"), queryParam)
	req, err := c.newRequest(ctx, http.MethodGet, searchURL, nil)
	if err != nil {
		return ""
	}

	resp, err := c.httpClient.Do(req)
	if err != nil || resp == nil {
		return ""
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return ""
	}

	var res struct {
		Items []struct {
			ID   string `json:"Id"`
			Path string `json:"Path"`
		} `json:"Items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil || len(res.Items) == 0 {
		return ""
	}

	if len(res.Items) == 1 && expectedFolderName == "" && expectedBaseDir == "" {
		return res.Items[0].ID
	}

	if expectedFolderName != "" && expectedBaseDir != "" {
		for _, it := range res.Items {
			if it.Path != "" && (strings.HasPrefix(it.Path, expectedBaseDir) || strings.Contains(it.Path, expectedBaseDir)) &&
				(filepath.Base(it.Path) == expectedFolderName || strings.HasSuffix(filepath.Clean(it.Path), expectedFolderName)) {
				return it.ID
			}
		}
	}

	if expectedFolderName != "" {
		for _, it := range res.Items {
			if it.Path != "" && (filepath.Base(it.Path) == expectedFolderName || strings.HasSuffix(filepath.Clean(it.Path), expectedFolderName)) {
				return it.ID
			}
		}
	}

	if expectedBaseDir != "" {
		for _, it := range res.Items {
			if it.Path != "" && (strings.HasPrefix(it.Path, expectedBaseDir) || strings.Contains(it.Path, expectedBaseDir)) {
				return it.ID
			}
		}
	}

	return res.Items[0].ID
}

// EpisodeSummary captures basic episode metadata and MediaSources returned by Emby.
type EpisodeSummary struct {
	ID                string            `json:"Id"`
	Name              string            `json:"Name"`
	IndexNumber       int               `json:"IndexNumber"`
	ParentIndexNumber int               `json:"ParentIndexNumber"`
	RunTimeTicks      int64             `json:"RunTimeTicks"`
	Path              string            `json:"Path"`
	MediaSources      []MediaSourceInfo `json:"MediaSources"`
}

// GetSeriesEpisodes queries Emby for child episodes under a series.
func (c *Client) GetSeriesEpisodes(ctx context.Context, seriesID string, fields ...string) ([]EpisodeSummary, error) {
	if !c.IsConfigured() || seriesID == "" {
		return nil, nil
	}
	epURL := fmt.Sprintf("%s/Shows/%s/Episodes", strings.TrimRight(c.cfg.EmbyURL, "/"), url.PathEscape(seriesID))
	if len(fields) > 0 {
		epURL += "?Fields=" + url.QueryEscape(strings.Join(fields, ","))
	}
	req, err := c.newRequest(ctx, http.MethodGet, epURL, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Emby /Shows/%s/Episodes returned status %d", seriesID, resp.StatusCode)
	}

	var epRes struct {
		Items []EpisodeSummary `json:"Items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&epRes); err != nil {
		return nil, err
	}
	return epRes.Items, nil
}

// FindEpisodeItemID resolves Emby's Item ID for a specific season/episode under an Emby series ID.
func (c *Client) FindEpisodeItemID(ctx context.Context, embySeriesID string, season, episode int) (string, error) {
	if !c.IsConfigured() || embySeriesID == "" {
		return "", nil
	}
	epURL := fmt.Sprintf("%s/Shows/%s/Episodes?Season=%d&Fields=Path", strings.TrimRight(c.cfg.EmbyURL, "/"), url.PathEscape(embySeriesID), season)
	req, err := c.newRequest(ctx, http.MethodGet, epURL, nil)
	if err != nil {
		return "", err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", nil
	}

	var epRes struct {
		Items []EpisodeSummary `json:"Items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&epRes); err != nil {
		return "", err
	}
	for _, ep := range epRes.Items {
		if ep.ParentIndexNumber == season && ep.IndexNumber == episode {
			return ep.ID, nil
		}
	}
	return "", nil
}

// RefreshItemByID triggers a FullRefresh metadata refresh on a specific Emby item ID.
func (c *Client) RefreshItemByID(ctx context.Context, itemID string) error {
	if !c.IsConfigured() || itemID == "" {
		return nil
	}

	refreshURL := fmt.Sprintf(
		"%s/Items/%s/Refresh?Recursive=true&MetadataRefreshMode=FullRefresh&ImageRefreshMode=Default&ReplaceAllMetadata=true&ReplaceAllImages=false",
		strings.TrimRight(c.cfg.EmbyURL, "/"),
		url.PathEscape(itemID),
	)
	req, err := c.newRequest(ctx, http.MethodPost, refreshURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("targeted item refresh request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("targeted item refresh returned status %d", resp.StatusCode)
	}
	return nil
}

// RefreshSeriesEpisodes triggers ReplaceAllMetadata on S01E01 and any placeholder episodes under a series.
func (c *Client) RefreshSeriesEpisodes(ctx context.Context, seriesID string) error {
	items, err := c.GetSeriesEpisodes(ctx, seriesID)
	if err != nil || len(items) == 0 {
		return err
	}
	for _, ep := range items {
		if (ep.ParentIndexNumber == 1 && ep.IndexNumber == 1) || nfo.IsActivationPlaceholderTitle(ep.Name) {
			_ = c.RefreshItemByID(ctx, ep.ID)
		}
	}
	return nil
}

// MediaStreamInfo describes a single video/audio/subtitle stream cached by Emby.
type MediaStreamInfo struct {
	Type  string `json:"Type"`
	Codec string `json:"Codec"`
}

// MediaSourceInfo describes an Emby MediaSource entry for an item.
type MediaSourceInfo struct {
	ID           string            `json:"Id"`
	Container    string            `json:"Container"`
	Path         string            `json:"Path"`
	RunTimeTicks int64             `json:"RunTimeTicks"`
	MediaStreams []MediaStreamInfo `json:"MediaStreams"`
}

// ItemMediaInfo captures Emby item path, runtime, and probed MediaSources.
type ItemMediaInfo struct {
	ID           string            `json:"Id"`
	Name         string            `json:"Name"`
	Path         string            `json:"Path"`
	RunTimeTicks int64             `json:"RunTimeTicks"`
	MediaSources []MediaSourceInfo `json:"MediaSources"`
}

// GetItemMediaInfo queries Emby for cached MediaSources, MediaStreams, and RunTimeTicks.
func (c *Client) GetItemMediaInfo(ctx context.Context, itemID string) (*ItemMediaInfo, error) {
	if !c.IsConfigured() || itemID == "" {
		return nil, nil
	}
	itemURL := fmt.Sprintf(
		"%s/Items?Ids=%s&Fields=MediaSources,MediaStreams,Path,RunTimeTicks",
		strings.TrimRight(c.cfg.EmbyURL, "/"),
		url.QueryEscape(itemID),
	)
	req, err := c.newRequest(ctx, http.MethodGet, itemURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Emby /Items?Ids=%s returned status %d", itemID, resp.StatusCode)
	}

	var res struct {
		Items []ItemMediaInfo `json:"Items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, err
	}
	if len(res.Items) == 0 {
		return nil, nil
	}
	return &res.Items[0], nil
}

// Session represents an Emby client playback session from GET /Sessions.
type Session struct {
	ID             string `json:"Id"`
	Client         string `json:"Client"`
	DeviceName     string `json:"DeviceName"`
	PlayState      *struct {
		PositionTicks int64 `json:"PositionTicks"`
		IsPaused      bool  `json:"IsPaused"`
	} `json:"PlayState"`
	NowPlayingItem *struct {
		ID                string            `json:"Id"`
		Name              string            `json:"Name"`
		SeriesID          string            `json:"SeriesId"`
		SeriesName        string            `json:"SeriesName"`
		Type              string            `json:"Type"`
		Path              string            `json:"Path"`
		IndexNumber       int               `json:"IndexNumber"`
		ParentIndexNumber int               `json:"ParentIndexNumber"`
		ProviderIDs       map[string]string `json:"ProviderIds"`
	} `json:"NowPlayingItem"`
}

// GetSessions fetches current Emby client sessions from GET /Sessions.
func (c *Client) GetSessions(ctx context.Context) ([]Session, error) {
	if !c.IsConfigured() {
		return nil, nil
	}
	sessionsURL := fmt.Sprintf("%s/Sessions", strings.TrimRight(c.cfg.EmbyURL, "/"))
	req, err := c.newRequest(ctx, http.MethodGet, sessionsURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Emby /Sessions returned status %d", resp.StatusCode)
	}
	var sessions []Session
	if err := json.NewDecoder(resp.Body).Decode(&sessions); err != nil {
		return nil, err
	}
	return sessions, nil
}

// HasActivePlayback returns true if any Emby client currently has an active NowPlayingItem.
func (c *Client) HasActivePlayback(ctx context.Context) bool {
	sessions, err := c.GetSessions(ctx)
	if err != nil {
		return false
	}
	for _, s := range sessions {
		if s.NowPlayingItem != nil {
			return true
		}
	}
	return false
}

// IsSeriesPlaying checks if a specific series is currently playing in Emby.
func (c *Client) IsSeriesPlaying(ctx context.Context, tmdbID, imdbID, title string) bool {
	sessions, err := c.GetSessions(ctx)
	if err != nil {
		return false
	}
	cleanIMDb := imdbID
	if cleanIMDb != "" && !strings.HasPrefix(strings.ToLower(cleanIMDb), "tt") {
		cleanIMDb = "tt" + cleanIMDb
	}
	cleanTitle := strings.ToLower(strings.TrimSpace(title))

	for _, s := range sessions {
		if s.NowPlayingItem == nil {
			continue
		}
		item := s.NowPlayingItem
		if matchesProviderIDs(item.ProviderIDs, tmdbID, cleanIMDb) {
			return true
		}
		if cleanTitle != "" && strings.EqualFold(strings.TrimSpace(item.SeriesName), cleanTitle) {
			return true
		}
	}
	return false
}

func matchesProviderIDs(ids map[string]string, tmdbID, cleanIMDb string) bool {
	if ids == nil {
		return false
	}
	if tmdbID != "" {
		if v, ok := ids["Tmdb"]; ok && v == tmdbID {
			return true
		}
		if v, ok := ids["tmdb"]; ok && v == tmdbID {
			return true
		}
	}
	if cleanIMDb != "" {
		if v, ok := ids["Imdb"]; ok && strings.EqualFold(v, cleanIMDb) {
			return true
		}
		if v, ok := ids["imdb"]; ok && strings.EqualFold(v, cleanIMDb) {
			return true
		}
	}
	return false
}

// WaitForPlaybackSession polls GET /Sessions until the specified series is actively playing or maxWait elapses.
func (c *Client) WaitForPlaybackSession(ctx context.Context, tmdbID, imdbID, title string, maxWait time.Duration) bool {
	if !c.IsConfigured() || maxWait <= 0 {
		return false
	}

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.After(maxWait)

	for {
		select {
		case <-ctx.Done():
			return false
		case <-timeout:
			return false
		case <-ticker.C:
			if c.IsSeriesPlaying(ctx, tmdbID, imdbID, title) {
				return true
			}
		}
	}
}

// WaitForSeriesEpisodesIndexed polls GET /Shows/{seriesID}/Episodes until Emby has indexed
// at least minEpisodes or updated the S01E01 placeholder title.
func (c *Client) WaitForSeriesEpisodesIndexed(ctx context.Context, embySeriesID string, minEpisodes int, maxWait time.Duration) (int, bool) {
	if !c.IsConfigured() || embySeriesID == "" {
		return 0, true
	}
	if minEpisodes <= 0 {
		minEpisodes = 2
	}
	if maxWait <= 0 {
		maxWait = 25 * time.Second
	}

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	timeout := time.After(maxWait)
	lastCount := 0

	for {
		_, _ = c.CancelRunningLibraryScan(ctx)

		epURL := fmt.Sprintf("%s/Shows/%s/Episodes", strings.TrimRight(c.cfg.EmbyURL, "/"), url.PathEscape(embySeriesID))
		if req, err := c.newRequest(ctx, http.MethodGet, epURL, nil); err == nil {
			if resp, rErr := c.httpClient.Do(req); rErr == nil {
				var epRes struct {
					TotalRecordCount int              `json:"TotalRecordCount"`
					Items            []EpisodeSummary `json:"Items"`
				}
				if decErr := json.NewDecoder(resp.Body).Decode(&epRes); decErr == nil {
					count := epRes.TotalRecordCount
					if count == 0 && len(epRes.Items) > 0 {
						count = len(epRes.Items)
					}
					lastCount = count
					if count >= minEpisodes {
						resp.Body.Close()
						return count, true
					}
					for _, ep := range epRes.Items {
						if ep.ParentIndexNumber == 1 && ep.IndexNumber == 1 && ep.Name != "" && !nfo.IsActivationPlaceholderTitle(ep.Name) {
							resp.Body.Close()
							return count, true
						}
					}
				}
				resp.Body.Close()
			}
		}

		select {
		case <-ctx.Done():
			return lastCount, false
		case <-timeout:
			return lastCount, false
		case <-ticker.C:
		}
	}
}

// NotifyMediaUpdated sends POST /Library/Media/Updated to Emby for a specific item folder.
// updateType defaults to "Created" when omitted ("Created", "Modified", or "Deleted").
func (c *Client) NotifyMediaUpdated(ctx context.Context, itemType, folderName string, updateTypes ...string) error {
	if !c.IsConfigured() || folderName == "" {
		return nil
	}

	updateType := "Created"
	if len(updateTypes) > 0 && strings.TrimSpace(updateTypes[0]) != "" {
		updateType = strings.TrimSpace(updateTypes[0])
	}

	c.mu.RLock()
	basePath := c.moviesLibraryPath
	if itemType == "series" {
		basePath = c.tvLibraryPath
	}
	if c.cfg.EmbyMediaPath != "" {
		if itemType == "series" {
			basePath = filepath.Join(c.cfg.EmbyMediaPath, "TV Shows")
		} else {
			basePath = filepath.Join(c.cfg.EmbyMediaPath, "Movies")
		}
	}
	c.mu.RUnlock()

	if basePath == "" {
		return nil
	}

	embyItemPath := filepath.Join(basePath, folderName)
	updateURL := fmt.Sprintf("%s/Library/Media/Updated", strings.TrimRight(c.cfg.EmbyURL, "/"))
	body := map[string]any{
		"Updates": []map[string]string{
			{
				"Path":       embyItemPath,
				"UpdateType": updateType,
			},
		},
	}
	jsonBytes, err := json.Marshal(body)
	if err != nil {
		return err
	}

	req, err := c.newRequest(ctx, http.MethodPost, updateURL, bytes.NewReader(jsonBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("media updated notification failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("media updated notification returned status %d", resp.StatusCode)
	}
	return nil
}

// TriggerGlobalRefresh sends POST /Library/Refresh to Emby.
func (c *Client) TriggerGlobalRefresh(ctx context.Context) error {
	if !c.IsConfigured() {
		return nil
	}
	refreshURL := fmt.Sprintf("%s/Library/Refresh", strings.TrimRight(c.cfg.EmbyURL, "/"))
	req, err := c.newRequest(ctx, http.MethodPost, refreshURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("global refresh request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("global refresh returned status %d", resp.StatusCode)
	}
	return nil
}

// WaitForScanCompletion polls Emby scheduled tasks until RefreshLibrary reaches Idle.
func (c *Client) WaitForScanCompletion(ctx context.Context, maxWait time.Duration) bool {
	if !c.IsConfigured() {
		return true
	}
	deadline := time.Now().Add(maxWait)
	lastLoggedPct := -1
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return false
		default:
		}

		req, err := c.newRequest(ctx, http.MethodGet, fmt.Sprintf("%s/ScheduledTasks", strings.TrimRight(c.cfg.EmbyURL, "/")), nil)
		if err != nil {
			return false
		}

		resp, err := c.httpClient.Do(req)
		if err != nil || resp == nil {
			time.Sleep(1 * time.Second)
			continue
		}

		var tasks []struct {
			Key                       string  `json:"Key"`
			State                     string  `json:"State"`
			CurrentProgressPercentage float64 `json:"CurrentProgressPercentage"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&tasks)
		resp.Body.Close()

		scanning := false
		for _, t := range tasks {
			if t.Key == "RefreshLibrary" && t.State == "Running" {
				scanning = true
				bucket := int(t.CurrentProgressPercentage) / 20 * 20
				if bucket > 100 {
					bucket = 100
				}
				if lastLoggedPct == -1 || bucket > lastLoggedPct {
					log.Printf("[Emby] Active media library scan progress: %.1f%%", t.CurrentProgressPercentage)
					lastLoggedPct = bucket
				}
				break
			}
		}
		if !scanning {
			return true
		}
		time.Sleep(1 * time.Second)
	}
	return false
}

// IsLibraryScanRunning reports whether RefreshLibrary is currently running in Emby.
func (c *Client) IsLibraryScanRunning(ctx context.Context) bool {
	if !c.IsConfigured() {
		return false
	}
	req, err := c.newRequest(ctx, http.MethodGet, fmt.Sprintf("%s/ScheduledTasks", strings.TrimRight(c.cfg.EmbyURL, "/")), nil)
	if err != nil {
		return false
	}
	resp, err := c.httpClient.Do(req)
	if err != nil || resp == nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}

	var tasks []struct {
		Key   string `json:"Key"`
		State string `json:"State"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tasks); err == nil {
		for _, t := range tasks {
			if t.Key == "RefreshLibrary" && t.State == "Running" {
				return true
			}
		}
	}
	return false
}

// CancelRunningLibraryScan stops any active RefreshLibrary task so VIP activations proceed immediately.
func (c *Client) CancelRunningLibraryScan(ctx context.Context) (bool, error) {
	if !c.IsConfigured() {
		return false, nil
	}

	deadline := time.Now().Add(5 * time.Second)
	cancelledAny := false

	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return cancelledAny, ctx.Err()
		default:
		}

		req, err := c.newRequest(ctx, http.MethodGet, fmt.Sprintf("%s/ScheduledTasks", strings.TrimRight(c.cfg.EmbyURL, "/")), nil)
		if err != nil {
			return cancelledAny, err
		}

		resp, err := c.httpClient.Do(req)
		if err != nil || resp == nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}

		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return cancelledAny, fmt.Errorf("ScheduledTasks returned status %d", resp.StatusCode)
		}

		var tasks []struct {
			ID    string `json:"Id"`
			Key   string `json:"Key"`
			State string `json:"State"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&tasks)
		resp.Body.Close()

		stillBusy := false
		for _, t := range tasks {
			if t.Key == "RefreshLibrary" {
				if t.State == "Running" {
					stillBusy = true
					log.Printf("[Emby] VIP Priority: Stopping active global media library scan (Task ID: %s)...", t.ID)
					stopURL := fmt.Sprintf("%s/ScheduledTasks/Running/%s", strings.TrimRight(c.cfg.EmbyURL, "/"), url.PathEscape(t.ID))
					if stopReq, sErr := c.newRequest(ctx, http.MethodDelete, stopURL, nil); sErr == nil {
						if stopResp, dErr := c.httpClient.Do(stopReq); dErr == nil && stopResp != nil {
							stopResp.Body.Close()
							cancelledAny = true
						}
					}
				} else if t.State == "Cancelling" {
					stillBusy = true
					cancelledAny = true
				}
				break
			}
		}

		if !stillBusy {
			if cancelledAny {
				log.Printf("[Emby] Active media library scan confirmed stopped and Idle.")
			}
			return cancelledAny, nil
		}

		time.Sleep(200 * time.Millisecond)
	}

	return cancelledAny, nil
}

// HasRecentFFmpegFailure inspects recent Emby ffmpeg logs via GET /System/Logs as optional
// corroboration for a failed playback event. Fails closed (false) on any permission/API error.
func (c *Client) HasRecentFFmpegFailure(ctx context.Context, itemFilename string, since time.Time) bool {
	if !c.IsConfigured() {
		return false
	}

	logsURL := fmt.Sprintf("%s/System/Logs", strings.TrimRight(c.cfg.EmbyURL, "/"))
	req, err := c.newRequest(ctx, http.MethodGet, logsURL, nil)
	if err != nil {
		return false
	}
	resp, err := c.httpClient.Do(req)
	if err != nil || resp == nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}

	var entries []struct {
		Name         string    `json:"Name"`
		DateModified time.Time `json:"DateModified"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&entries); err != nil {
		return false
	}

	var candidates []struct {
		Name string
		Mod  time.Time
	}
	for _, e := range entries {
		lower := strings.ToLower(e.Name)
		if !strings.HasPrefix(lower, "ffmpeg-") {
			continue
		}
		if !e.DateModified.IsZero() && e.DateModified.Before(since) {
			continue
		}
		candidates = append(candidates, struct {
			Name string
			Mod  time.Time
		}{Name: e.Name, Mod: e.DateModified})
	}

	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].Mod.After(candidates[j].Mod)
	})
	if len(candidates) > 3 {
		candidates = candidates[:3]
	}

	stem := strings.TrimSuffix(itemFilename, filepath.Ext(itemFilename))
	for _, cand := range candidates {
		logURL := fmt.Sprintf("%s/System/Logs/Log?name=%s", strings.TrimRight(c.cfg.EmbyURL, "/"), url.QueryEscape(cand.Name))
		lReq, lErr := c.newRequest(ctx, http.MethodGet, logURL, nil)
		if lErr != nil {
			continue
		}
		lResp, rErr := c.httpClient.Do(lReq)
		if rErr != nil || lResp == nil {
			continue
		}
		bodyBytes, _ := io.ReadAll(io.LimitReader(lResp.Body, 128*1024))
		lResp.Body.Close()

		content := string(bodyBytes)
		if itemFilename != "" && !strings.Contains(content, itemFilename) && (stem == "" || !strings.Contains(content, stem)) {
			continue
		}
		lowerContent := strings.ToLower(content)
		for _, sig := range []string{
			"invalid data found",
			"error opening input",
			"404 not found",
			"403 forbidden",
			"502 bad gateway",
			"503 service unavailable",
			"connection refused",
			"operation timed out",
			"conversion failed",
			"no compatible stream",
		} {
			if strings.Contains(lowerContent, sig) {
				return true
			}
		}
	}

	return false
}
