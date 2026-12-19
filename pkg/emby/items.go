package emby

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"

	"dp2strm/pkg/models"
	"dp2strm/pkg/nfo"
)

func buildItemLookupQueries(includeType, tmdbID, imdbID, title string) []string {
	var queries []string
	if tmdbID != "" {
		queries = append(queries, fmt.Sprintf("AnyProviderIdEquals=tmdb.%s&IncludeItemTypes=%s", url.QueryEscape(tmdbID), includeType))
	}
	if imdbID != "" {
		cleanIMDB := imdbID
		if !strings.HasPrefix(strings.ToLower(cleanIMDB), "tt") {
			cleanIMDB = "tt" + cleanIMDB
		}
		queries = append(queries, fmt.Sprintf("AnyProviderIdEquals=imdb.%s&IncludeItemTypes=%s", url.QueryEscape(cleanIMDB), includeType))
	}
	if title != "" {
		queries = append(queries, fmt.Sprintf("searchTerm=%s&IncludeItemTypes=%s", url.QueryEscape(title), includeType))
	}
	return queries
}

// FindSeriesItemID resolves Emby's internal Item ID for a TV series using TMDB ID, IMDb ID, or Title.
func (c *Client) FindSeriesItemID(ctx context.Context, tmdbID, imdbID, title string, expectedFolderName ...string) (string, error) {
	folderName := ""
	if len(expectedFolderName) > 0 {
		folderName = expectedFolderName[0]
	}
	tvDirs := c.getManagedLibraryPaths("series")

	for _, qp := range buildItemLookupQueries("Series", tmdbID, imdbID, title) {
		if id := c.queryItemID(ctx, qp, folderName, tvDirs); id != "" {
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
	movieDirs := c.getManagedLibraryPaths("movie")

	for _, qp := range buildItemLookupQueries("Movie", tmdbID, imdbID, title) {
		if id := c.queryItemID(ctx, qp, folderName, movieDirs); id != "" {
			return id, nil
		}
	}
	return "", nil
}

// HasItemAtFolder reports whether Emby has an indexed item matching the item metadata
// whose on-disk folder name strictly matches expectedFolderName (without falling back to
// legacy non-matching paths).
func (c *Client) HasItemAtFolder(ctx context.Context, itemType, tmdbID, imdbID, title, expectedFolderName string) bool {
	if !c.IsConfigured() || strings.TrimSpace(expectedFolderName) == "" {
		return false
	}
	includeType := "Movie"
	if itemType == "series" {
		includeType = "Series"
	}
	baseDirs := c.getManagedLibraryPaths(itemType)

	for _, qp := range buildItemLookupQueries(includeType, tmdbID, imdbID, title) {
		if c.queryItemHasExactFolder(ctx, qp, expectedFolderName, baseDirs) {
			return true
		}
	}
	return false
}

// HasItemAtShardPath reports whether Emby has indexed the item inside the exact shard folder,
// inspecting MediaSources (multi-version merged movies) and child episodes (auto-grouped series).
func (c *Client) HasItemAtShardPath(ctx context.Context, itemType, shard, tmdbID, imdbID, title, expectedFolderName string) bool {
	if !c.IsConfigured() || strings.TrimSpace(expectedFolderName) == "" {
		return false
	}
	includeType := "Movie"
	if itemType == "series" {
		includeType = "Series"
	}

	rootPath := c.GetItemEmbyRootPath(itemType, shard)
	expectedDir := ""
	if rootPath != "" {
		expectedDir = filepath.Clean(filepath.Join(rootPath, expectedFolderName))
	}
	relSuffix := filepath.Clean(models.ItemRelFolderPath(itemType, shard, expectedFolderName))

	matchesExpectedDir := func(p string) bool {
		if p == "" {
			return false
		}
		cleaned := filepath.Clean(p)
		if expectedDir != "" {
			return cleaned == expectedDir || strings.HasPrefix(cleaned, expectedDir+string(filepath.Separator))
		}
		return relSuffix != "" && relSuffix != "." &&
			(strings.HasSuffix(cleaned, string(filepath.Separator)+relSuffix) ||
				strings.Contains(cleaned, string(filepath.Separator)+relSuffix+string(filepath.Separator)))
	}

	checkedSeries := make(map[string]bool)
	for _, qp := range buildItemLookupQueries(includeType, tmdbID, imdbID, title) {
		items := c.queryItemEntries(ctx, qp)
		for _, it := range items {
			if matchesExpectedDir(it.Path) {
				return true
			}
			for _, ms := range it.MediaSources {
				if matchesExpectedDir(ms.Path) {
					return true
				}
			}
			if itemType == "series" && it.ID != "" && !checkedSeries[it.ID] {
				checkedSeries[it.ID] = true
				eps, err := c.GetSeriesSeasonEpisodes(ctx, it.ID, 1, "Path", "MediaSources")
				if err == nil && len(eps) == 0 {
					eps, err = c.GetSeriesEpisodes(ctx, it.ID, "Path", "MediaSources")
				}
				if err == nil {
					for _, ep := range eps {
						if matchesExpectedDir(ep.Path) {
							return true
						}
						for _, ms := range ep.MediaSources {
							if matchesExpectedDir(ms.Path) {
								return true
							}
						}
					}
				}
			}
		}
	}
	return false
}

type itemPathEntry struct {
	ID           string            `json:"Id"`
	Path         string            `json:"Path"`
	MediaSources []MediaSourceInfo `json:"MediaSources"`
}

func (c *Client) queryItemEntries(ctx context.Context, queryParam string) []itemPathEntry {
	if !c.IsConfigured() {
		return nil
	}
	searchURL := fmt.Sprintf("%s/Items?%s&Recursive=true&Fields=Path,MediaSources", strings.TrimRight(c.cfg.EmbyURL, "/"), queryParam)
	req, err := c.newRequest(ctx, http.MethodGet, searchURL, nil)
	if err != nil {
		return nil
	}

	resp, err := c.httpClient.Do(req)
	if err != nil || resp == nil {
		return nil
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil
	}

	var res struct {
		Items []itemPathEntry `json:"Items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil || len(res.Items) == 0 {
		return nil
	}
	return res.Items
}

func pathMatchesExactFolder(itemPath, expectedFolderName string) bool {
	if itemPath == "" || expectedFolderName == "" {
		return false
	}
	cleaned := filepath.Clean(itemPath)
	if filepath.Base(cleaned) == expectedFolderName ||
		strings.HasSuffix(cleaned, string(filepath.Separator)+expectedFolderName) {
		return true
	}
	// In real Emby, Movie items report Item.Path as the .strm file inside the movie folder.
	if strings.EqualFold(filepath.Ext(cleaned), ".strm") {
		parent := filepath.Dir(cleaned)
		return filepath.Base(parent) == expectedFolderName ||
			strings.HasSuffix(parent, string(filepath.Separator)+expectedFolderName)
	}
	return false
}

func pathHasAnyBaseDir(p string, baseDirs []string) bool {
	if p == "" || len(baseDirs) == 0 {
		return false
	}
	cleaned := filepath.Clean(p)
	for _, base := range baseDirs {
		b := filepath.Clean(base)
		if b == "" || b == "." {
			continue
		}
		if cleaned == b || strings.HasPrefix(cleaned, b+string(filepath.Separator)) || strings.Contains(cleaned, b) {
			return true
		}
	}
	return false
}

func itemPaths(it itemPathEntry) []string {
	paths := make([]string, 0, 1+len(it.MediaSources))
	if it.Path != "" {
		paths = append(paths, it.Path)
	}
	for _, ms := range it.MediaSources {
		if ms.Path != "" {
			paths = append(paths, ms.Path)
		}
	}
	return paths
}

func (c *Client) queryItemHasExactFolder(ctx context.Context, queryParam, expectedFolderName string, expectedBaseDirs []string) bool {
	if expectedFolderName == "" {
		return false
	}
	items := c.queryItemEntries(ctx, queryParam)
	if len(items) == 0 {
		return false
	}
	if len(expectedBaseDirs) > 0 {
		for _, it := range items {
			for _, p := range itemPaths(it) {
				if pathHasAnyBaseDir(p, expectedBaseDirs) && pathMatchesExactFolder(p, expectedFolderName) {
					return true
				}
			}
		}
	}
	for _, it := range items {
		for _, p := range itemPaths(it) {
			if pathMatchesExactFolder(p, expectedFolderName) {
				return true
			}
		}
	}
	return false
}

func (c *Client) queryItemID(ctx context.Context, queryParam, expectedFolderName string, expectedBaseDirs []string) string {
	items := c.queryItemEntries(ctx, queryParam)
	if len(items) == 0 {
		return ""
	}

	if len(items) == 1 && expectedFolderName == "" && len(expectedBaseDirs) == 0 {
		return items[0].ID
	}

	if expectedFolderName != "" && len(expectedBaseDirs) > 0 {
		for _, it := range items {
			for _, p := range itemPaths(it) {
				if pathHasAnyBaseDir(p, expectedBaseDirs) && pathMatchesExactFolder(p, expectedFolderName) {
					return it.ID
				}
			}
		}
	}

	if expectedFolderName != "" {
		for _, it := range items {
			for _, p := range itemPaths(it) {
				if pathMatchesExactFolder(p, expectedFolderName) {
					return it.ID
				}
			}
		}
	}

	if len(expectedBaseDirs) > 0 {
		for _, it := range items {
			for _, p := range itemPaths(it) {
				if pathHasAnyBaseDir(p, expectedBaseDirs) {
					return it.ID
				}
			}
		}
	}

	return items[0].ID
}

// EpisodeSummary captures basic episode metadata and MediaSources returned by Emby.
type EpisodeSummary struct {
	ID                string            `json:"Id"`
	Name              string            `json:"Name"`
	Overview          string            `json:"Overview"`
	IndexNumber       int               `json:"IndexNumber"`
	ParentIndexNumber int               `json:"ParentIndexNumber"`
	RunTimeTicks      int64             `json:"RunTimeTicks"`
	Path              string            `json:"Path"`
	MediaSources      []MediaSourceInfo `json:"MediaSources"`
}

func (c *Client) fetchSeriesEpisodes(ctx context.Context, seriesID string, season *int, fields ...string) ([]EpisodeSummary, error) {
	if !c.IsConfigured() || seriesID == "" {
		return nil, nil
	}
	epURL := fmt.Sprintf("%s/Shows/%s/Episodes", strings.TrimRight(c.cfg.EmbyURL, "/"), url.PathEscape(seriesID))
	sep := "?"
	if season != nil {
		epURL += fmt.Sprintf("%sSeason=%d", sep, *season)
		sep = "&"
	}
	if len(fields) > 0 {
		epURL += sep + "Fields=" + url.QueryEscape(strings.Join(fields, ","))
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

// GetSeriesEpisodes queries Emby for child episodes under a series.
func (c *Client) GetSeriesEpisodes(ctx context.Context, seriesID string, fields ...string) ([]EpisodeSummary, error) {
	return c.fetchSeriesEpisodes(ctx, seriesID, nil, fields...)
}

// GetSeriesSeasonEpisodes queries Emby for child episodes of a specific season under a series.
func (c *Client) GetSeriesSeasonEpisodes(ctx context.Context, seriesID string, season int, fields ...string) ([]EpisodeSummary, error) {
	return c.fetchSeriesEpisodes(ctx, seriesID, &season, fields...)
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

func (c *Client) refreshItem(ctx context.Context, itemID, query, actionLabel string) error {
	if !c.IsConfigured() || itemID == "" {
		return nil
	}

	refreshURL := fmt.Sprintf(
		"%s/Items/%s/Refresh?%s",
		strings.TrimRight(c.cfg.EmbyURL, "/"),
		url.PathEscape(itemID),
		query,
	)
	req, err := c.newRequest(ctx, http.MethodPost, refreshURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("%s request failed: %w", actionLabel, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%s returned status %d", actionLabel, resp.StatusCode)
	}
	return nil
}

// ScanItemByID triggers a recursive Default-mode scan on an Emby item (e.g., a Series) to
// discover newly added seasons/episode .strm files without replacing existing metadata.
func (c *Client) ScanItemByID(ctx context.Context, itemID string) error {
	return c.refreshItem(
		ctx,
		itemID,
		"Recursive=true&MetadataRefreshMode=Default&ImageRefreshMode=Default&ReplaceAllMetadata=false&ReplaceAllImages=false",
		"targeted item scan",
	)
}

// RefreshItemByID triggers a non-recursive FullRefresh metadata replacement on a specific Emby item ID.
func (c *Client) RefreshItemByID(ctx context.Context, itemID string) error {
	return c.refreshItem(
		ctx,
		itemID,
		"Recursive=false&MetadataRefreshMode=FullRefresh&ImageRefreshMode=Default&ReplaceAllMetadata=true&ReplaceAllImages=false",
		"targeted item refresh",
	)
}

// RefreshStaleActivationPlaceholders inspects Season 1 of a series in Emby and triggers
// a non-recursive FullRefresh (ReplaceAllMetadata=true) on S01E01 (when forceS01E01 is true)
// and any episode retaining activation placeholder wording or bumper runtime.
func (c *Client) RefreshStaleActivationPlaceholders(ctx context.Context, seriesID string, forceS01E01 bool) (int, error) {
	if !c.IsConfigured() || seriesID == "" {
		return 0, nil
	}
	items, err := c.GetSeriesSeasonEpisodes(ctx, seriesID, 1, "Overview", "MediaSources")
	if err != nil || len(items) == 0 {
		return 0, err
	}
	refreshed := 0
	for _, ep := range items {
		isS01E01 := ep.ParentIndexNumber == 1 && ep.IndexNumber == 1
		isPlaceholder := nfo.IsActivationPlaceholderTitle(ep.Name) || nfo.IsActivationPlaceholderOverview(ep.Overview)
		isBumper := isS01E01 && ep.RunTimeTicks > 0 && ep.RunTimeTicks <= bumperMaxTicks
		if (forceS01E01 && isS01E01) || isPlaceholder || isBumper {
			_ = c.RefreshItemByID(ctx, ep.ID)
			refreshed++
		}
	}
	return refreshed, nil
}

// RefreshSeriesEpisodes triggers ReplaceAllMetadata on S01E01 and any placeholder episodes under a series.
func (c *Client) RefreshSeriesEpisodes(ctx context.Context, seriesID string) error {
	_, err := c.RefreshStaleActivationPlaceholders(ctx, seriesID, true)
	return err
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

// NotifyPathsUpdated sends a single batched POST /Library/Media/Updated for one or more Emby paths.
// updateType defaults to "Created" when omitted ("Created", "Modified", or "Deleted").
func (c *Client) NotifyPathsUpdated(ctx context.Context, paths []string, updateTypes ...string) error {
	if !c.IsConfigured() || len(paths) == 0 {
		return nil
	}

	updateType := "Created"
	if len(updateTypes) > 0 && strings.TrimSpace(updateTypes[0]) != "" {
		updateType = strings.TrimSpace(updateTypes[0])
	}

	seen := make(map[string]bool, len(paths))
	updates := make([]map[string]string, 0, len(paths))
	for _, p := range paths {
		cleaned := strings.TrimSpace(p)
		if cleaned == "" || seen[cleaned] {
			continue
		}
		seen[cleaned] = true
		updates = append(updates, map[string]string{
			"Path":       cleaned,
			"UpdateType": updateType,
		})
	}
	if len(updates) == 0 {
		return nil
	}

	updateURL := fmt.Sprintf("%s/Library/Media/Updated", strings.TrimRight(c.cfg.EmbyURL, "/"))
	body := map[string]any{"Updates": updates}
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

// NotifyMediaUpdated sends POST /Library/Media/Updated to Emby for a legacy item folder.
func (c *Client) NotifyMediaUpdated(ctx context.Context, itemType, folderName string, updateTypes ...string) error {
	return c.NotifyMediaUpdatedInShard(ctx, itemType, "", folderName, updateTypes...)
}

// NotifyMediaUpdatedInShard sends POST /Library/Media/Updated to Emby for a specific item folder
// inside either the legacy root (shard == "") or a sharded root.
func (c *Client) NotifyMediaUpdatedInShard(ctx context.Context, itemType, shard, folderName string, updateTypes ...string) error {
	if !c.IsConfigured() || folderName == "" {
		return nil
	}
	basePath := c.GetItemEmbyRootPath(itemType, shard)
	if basePath == "" {
		return nil
	}
	return c.NotifyPathsUpdated(ctx, []string{filepath.Join(basePath, folderName)}, updateTypes...)
}

// NotifySeriesSubpathsUpdated sends POST /Library/Media/Updated scoped to specific newly added
// episode relative paths in the legacy TV folder (coalescing to Season folders if >50 paths).
func (c *Client) NotifySeriesSubpathsUpdated(ctx context.Context, folderName string, relSubpaths []string, updateTypes ...string) error {
	return c.NotifySeriesSubpathsUpdatedInShard(ctx, "", folderName, relSubpaths, updateTypes...)
}

// NotifySeriesSubpathsUpdatedInShard sends POST /Library/Media/Updated scoped to specific newly added
// episode relative paths inside either the legacy TV root or a sharded TV folder.
func (c *Client) NotifySeriesSubpathsUpdatedInShard(ctx context.Context, shard, folderName string, relSubpaths []string, updateTypes ...string) error {
	if !c.IsConfigured() || folderName == "" {
		return nil
	}
	basePath := c.GetItemEmbyRootPath("series", shard)
	if basePath == "" {
		return nil
	}
	seriesDir := filepath.Join(basePath, folderName)
	if len(relSubpaths) == 0 {
		return c.NotifyPathsUpdated(ctx, []string{seriesDir}, updateTypes...)
	}

	var paths []string
	if len(relSubpaths) > 50 {
		seasonSeen := make(map[string]bool)
		for _, rel := range relSubpaths {
			dir := filepath.Dir(rel)
			target := seriesDir
			if dir != "" && dir != "." {
				target = filepath.Join(seriesDir, dir)
			}
			if !seasonSeen[target] {
				seasonSeen[target] = true
				paths = append(paths, target)
			}
		}
	} else {
		for _, rel := range relSubpaths {
			cleaned := strings.TrimSpace(rel)
			if cleaned == "" {
				continue
			}
			paths = append(paths, filepath.Join(seriesDir, cleaned))
		}
	}
	if len(paths) == 0 {
		paths = []string{seriesDir}
	}
	return c.NotifyPathsUpdated(ctx, paths, updateTypes...)
}
