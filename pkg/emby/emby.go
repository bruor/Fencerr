package emby

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"dp2strm/pkg/models"
	"dp2strm/pkg/nfo"
	"dp2strm/pkg/sanitizer"
)

// Client handles Emby library discovery, session inspection, targeted refreshes, and log checks.
type Client struct {
	cfg        *models.Config
	httpClient *http.Client
	mu         sync.RWMutex

	tvLibraryID           string
	tvLibraryName         string
	tvLibraryGUID         string
	tvLibraryPath         string
	tvLocations           []string
	tvMediaRoot           string
	tvRealtimeMonitor     bool
	tvShardsReady         bool
	moviesLibraryID       string
	moviesLibraryName     string
	moviesLibraryGUID     string
	moviesLibraryPath     string
	moviesLocations       []string
	moviesMediaRoot       string
	moviesRealtimeMonitor bool
	moviesShardsReady     bool
	discovered            bool
	locationFolderIDs     map[string]string

	allMovieLibraries   []discoveredLibrary
	allTVLibraries      []discoveredLibrary
	verifiedMoviesLibID string
	verifiedMoviesRoot  string
	verifiedTVLibID     string
	verifiedTVRoot      string
	shardRetryDelays    []time.Duration

	monitorDelaySeconds int
	hasTestMonitorDelay bool
	testMonitorDelay    time.Duration
	lastMoviesCount     int
	lastTVCount         int
	activeScanLibrary   string
	activeScanPct       float64

	pollInterval   time.Duration
	rtmPickupGrace time.Duration
	stallWarnAfter time.Duration
}

// NewClient initializes a new Emby API client.
func NewClient(cfg *models.Config) *Client {
	return &Client{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
		},
		lastMoviesCount: -1,
		lastTVCount:     -1,
	}
}

// SetTestTimings overrides polling, RTM pickup grace, and stall warning durations for fast tests.
func (c *Client) SetTestTimings(pollInterval, rtmPickupGrace, stallWarnAfter time.Duration) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.pollInterval = pollInterval
	c.rtmPickupGrace = rtmPickupGrace
	c.stallWarnAfter = stallWarnAfter
	c.mu.Unlock()
}

// DirectoryEntry represents a filesystem entry returned by Emby's GET /Environment/DirectoryContents.
type DirectoryEntry struct {
	Name string `json:"Name"`
	Path string `json:"Path"`
	Type string `json:"Type"`
}

type discoveredLibrary struct {
	ID              string
	Name            string
	GUID            string
	Locations       []string
	RealtimeMonitor bool
}

type httpStatusError struct {
	Op         string
	Path       string
	StatusCode int
	Body       string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("%s(%q) returned status %d: %s", e.Op, e.Path, e.StatusCode, e.Body)
}

func isHTTPStatus(err error, code int) bool {
	var se *httpStatusError
	return errors.As(err, &se) && se.StatusCode == code
}

// SetTestMonitorDelay overrides the effective monitor delay used in pickup timeout calculations during tests.
func (c *Client) SetTestMonitorDelay(delay time.Duration) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.hasTestMonitorDelay = true
	c.testMonitorDelay = delay
	c.mu.Unlock()
}

// SetTestShardRetryDelays overrides the NAS visibility / 404 retry backoff schedule during tests.
func (c *Client) SetTestShardRetryDelays(delays []time.Duration) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.shardRetryDelays = append([]time.Duration(nil), delays...)
	c.mu.Unlock()
}

func (c *Client) effectiveShardRetryDelays() []time.Duration {
	c.mu.RLock()
	custom := append([]time.Duration(nil), c.shardRetryDelays...)
	pollInt := c.pollInterval
	c.mu.RUnlock()
	if len(custom) > 0 {
		return custom
	}
	if pollInt > 0 {
		return []time.Duration{5 * time.Millisecond, 5 * time.Millisecond}
	}
	return []time.Duration{2 * time.Second, 5 * time.Second, 10 * time.Second, 15 * time.Second}
}

func (c *Client) effectivePollInterval() time.Duration {
	c.mu.RLock()
	d := c.pollInterval
	c.mu.RUnlock()
	if d > 0 {
		return d
	}
	return 2 * time.Second
}

func (c *Client) effectiveRTMPickupGrace() time.Duration {
	c.mu.RLock()
	d := c.rtmPickupGrace
	c.mu.RUnlock()
	if d > 0 {
		return d
	}
	return 60 * time.Second
}

func (c *Client) effectiveStallWarnAfter() time.Duration {
	c.mu.RLock()
	d := c.stallWarnAfter
	c.mu.RUnlock()
	if d > 0 {
		return d
	}
	return 15 * time.Minute
}

func (c *Client) effectiveMonitorDelay() time.Duration {
	c.mu.RLock()
	hasOverride := c.hasTestMonitorDelay
	override := c.testMonitorDelay
	c.mu.RUnlock()
	if hasOverride {
		return override
	}
	return c.GetMonitorDelay()
}

// IsDiscovered reports whether Emby library discovery has already succeeded.
func (c *Client) IsDiscovered() bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.discovered
}

// GetMonitorDelay returns Emby's configured LibraryMonitorDelaySeconds (default 90s).
func (c *Client) GetMonitorDelay() time.Duration {
	if c == nil {
		return 90 * time.Second
	}
	c.mu.RLock()
	sec := c.monitorDelaySeconds
	cfgSec := 0
	if c.cfg != nil {
		cfgSec = c.cfg.EmbyMonitorDelaySeconds
	}
	c.mu.RUnlock()
	if sec > 0 {
		return time.Duration(sec) * time.Second
	}
	if cfgSec > 0 {
		return time.Duration(cfgSec) * time.Second
	}
	return 90 * time.Second
}

// GetLibraryID returns the discovered Emby item ID for the given media type ("series" or "movie").
func (c *Client) GetLibraryID(itemType string) string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if itemType == "series" {
		return c.tvLibraryID
	}
	return c.moviesLibraryID
}

// StatusSnapshot returns a lightweight, lock-safe Emby telemetry map for /status.
func (c *Client) StatusSnapshot() map[string]any {
	if c == nil {
		return map[string]any{"configured": false}
	}
	configured := c.IsConfigured()
	c.mu.RLock()
	defer c.mu.RUnlock()

	snap := map[string]any{
		"configured":              configured,
		"discovered":              c.discovered,
		"monitor_delay_seconds":   c.monitorDelaySeconds,
		"movies_library_id":       c.moviesLibraryID,
		"movies_realtime_monitor": c.moviesRealtimeMonitor,
		"movies_locations_count":  len(c.moviesLocations),
		"movies_shards_ready":     c.moviesShardsReady,
		"tv_library_id":           c.tvLibraryID,
		"tv_realtime_monitor":     c.tvRealtimeMonitor,
		"tv_locations_count":      len(c.tvLocations),
		"tv_shards_ready":         c.tvShardsReady,
	}
	if c.monitorDelaySeconds <= 0 {
		if c.cfg != nil && c.cfg.EmbyMonitorDelaySeconds > 0 {
			snap["monitor_delay_seconds"] = c.cfg.EmbyMonitorDelaySeconds
		} else {
			snap["monitor_delay_seconds"] = 90
		}
	}
	if c.lastMoviesCount >= 0 {
		snap["movies_indexed_count"] = c.lastMoviesCount
	}
	if c.lastTVCount >= 0 {
		snap["tv_indexed_count"] = c.lastTVCount
	}
	if c.activeScanLibrary != "" {
		snap["active_scan_library"] = c.activeScanLibrary
		snap["active_scan_progress_pct"] = c.activeScanPct
	}
	return snap
}

func (c *Client) setActiveScanStatus(itemType string, pct float64, active bool) {
	c.mu.Lock()
	if active {
		c.activeScanLibrary = itemType
		c.activeScanPct = pct
	} else {
		c.activeScanLibrary = ""
		c.activeScanPct = 0
	}
	c.mu.Unlock()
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

type virtualFolderInfo struct {
	Name            string   `json:"Name"`
	CollectionType  string   `json:"CollectionType"`
	ItemID          string   `json:"ItemId"`
	GUID            string   `json:"Guid"`
	Locations       []string `json:"Locations"`
	RefreshProgress *float64 `json:"RefreshProgress"`
	LibraryOptions  struct {
		EnableRealtimeMonitor bool `json:"EnableRealtimeMonitor"`
	} `json:"LibraryOptions"`
}

func (c *Client) fetchVirtualFolders(ctx context.Context) ([]virtualFolderInfo, error) {
	reqURL := fmt.Sprintf("%s/Library/VirtualFolders", strings.TrimRight(c.cfg.EmbyURL, "/"))
	req, err := c.newRequest(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create VirtualFolders request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("VirtualFolders API request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("VirtualFolders API returned status %d", resp.StatusCode)
	}

	var virtualFolders []virtualFolderInfo
	if err := json.NewDecoder(resp.Body).Decode(&virtualFolders); err != nil {
		return nil, fmt.Errorf("failed to decode VirtualFolders response: %w", err)
	}
	return virtualFolders, nil
}

func pickPrimaryLibraryLocation(locations []string, itemType string) string {
	want := models.LegacyDirName(itemType)
	for _, loc := range locations {
		if filepath.Base(filepath.Clean(loc)) == want {
			return loc
		}
	}
	for _, loc := range locations {
		if strings.EqualFold(filepath.Base(filepath.Clean(loc)), want) {
			return loc
		}
	}
	if len(locations) > 0 {
		return locations[0]
	}
	return ""
}

func candidateMediaRoots(cfgEmbyMediaPath string, locations []string, itemType string) []string {
	if trimmed := strings.TrimSpace(cfgEmbyMediaPath); trimmed != "" {
		return []string{filepath.Clean(trimmed)}
	}
	wantLegacy := models.LegacyDirName(itemType)
	wantShardedBase := models.ShardedBaseDirName(itemType)

	var raw []string
	// 1. Prioritize parents of existing shard folders (e.g., <root>/Movie Shards/00 -> <root>)
	for _, loc := range locations {
		cleaned := filepath.Clean(loc)
		parent := filepath.Dir(cleaned)
		if strings.EqualFold(filepath.Base(parent), wantShardedBase) {
			if r := filepath.Dir(parent); r != "" && r != "." {
				raw = append(raw, r)
			}
		}
	}
	// 2. Parents of legacy Movies/ or TV Shows/ folders
	for _, loc := range locations {
		cleaned := filepath.Clean(loc)
		if strings.EqualFold(filepath.Base(cleaned), wantLegacy) {
			if r := filepath.Dir(cleaned); r != "" && r != "." {
				raw = append(raw, r)
			}
		}
	}
	// 3. Parents of any remaining library locations
	for _, loc := range locations {
		cleaned := filepath.Clean(loc)
		parent := filepath.Dir(cleaned)
		if strings.EqualFold(filepath.Base(parent), wantShardedBase) || strings.EqualFold(filepath.Base(cleaned), wantLegacy) {
			continue
		}
		if parent != "" && parent != "." {
			raw = append(raw, parent)
		}
	}
	return dedupeCleanPaths(raw)
}

func deriveMediaRoot(cfgEmbyMediaPath string, locations []string, itemType string) string {
	roots := candidateMediaRoots(cfgEmbyMediaPath, locations, itemType)
	if len(roots) > 0 {
		return roots[0]
	}
	return ""
}

func pickActiveLibrary(libs []discoveredLibrary, verifiedID, preferredName string) (discoveredLibrary, bool) {
	if len(libs) == 0 {
		return discoveredLibrary{}, false
	}
	if preferredName != "" {
		for _, lib := range libs {
			if strings.EqualFold(lib.Name, preferredName) {
				return lib, true
			}
		}
	}
	if verifiedID != "" {
		for _, lib := range libs {
			if lib.ID == verifiedID {
				return lib, true
			}
		}
	}
	return libs[0], true
}

func (c *Client) selectVerifiedLibraryLocked(itemType string, lib discoveredLibrary, root string) {
	cleanedRoot := filepath.Clean(root)
	if itemType == "series" {
		c.tvLibraryID = lib.ID
		c.tvLibraryName = lib.Name
		c.tvLibraryGUID = lib.GUID
		c.tvLocations = append([]string(nil), lib.Locations...)
		c.tvLibraryPath = pickPrimaryLibraryLocation(lib.Locations, "series")
		c.tvMediaRoot = cleanedRoot
		c.tvRealtimeMonitor = lib.RealtimeMonitor
		c.verifiedTVLibID = lib.ID
		c.verifiedTVRoot = cleanedRoot
	} else {
		c.moviesLibraryID = lib.ID
		c.moviesLibraryName = lib.Name
		c.moviesLibraryGUID = lib.GUID
		c.moviesLocations = append([]string(nil), lib.Locations...)
		c.moviesLibraryPath = pickPrimaryLibraryLocation(lib.Locations, "movie")
		c.moviesMediaRoot = cleanedRoot
		c.moviesRealtimeMonitor = lib.RealtimeMonitor
		c.verifiedMoviesLibID = lib.ID
		c.verifiedMoviesRoot = cleanedRoot
	}
}

func (c *Client) applyVirtualFoldersLocked(virtualFolders []virtualFolderInfo, logDiscovery bool) {
	var movieLibs, tvLibs []discoveredLibrary
	prefTV := ""
	prefMovies := ""
	mediaPathOverride := ""
	if c.cfg != nil {
		prefTV = strings.TrimSpace(c.cfg.EmbyTVLibrary)
		prefMovies = strings.TrimSpace(c.cfg.EmbyMoviesLibrary)
		mediaPathOverride = c.cfg.EmbyMediaPath
	}

	for _, folder := range virtualFolders {
		locs := append([]string(nil), folder.Locations...)
		dl := discoveredLibrary{
			ID:              folder.ItemID,
			Name:            folder.Name,
			GUID:            folder.GUID,
			Locations:       locs,
			RealtimeMonitor: folder.LibraryOptions.EnableRealtimeMonitor,
		}
		if folder.CollectionType == "tvshows" || (prefTV != "" && strings.EqualFold(folder.Name, prefTV)) {
			tvLibs = append(tvLibs, dl)
		}
		if folder.CollectionType == "movies" || (prefMovies != "" && strings.EqualFold(folder.Name, prefMovies)) {
			movieLibs = append(movieLibs, dl)
		}
	}

	c.allTVLibraries = tvLibs
	c.allMovieLibraries = movieLibs

	if tvLib, ok := pickActiveLibrary(tvLibs, c.verifiedTVLibID, prefTV); ok {
		primaryTV := pickPrimaryLibraryLocation(tvLib.Locations, "series")
		c.tvLibraryID = tvLib.ID
		c.tvLibraryName = tvLib.Name
		c.tvLibraryGUID = tvLib.GUID
		c.tvLocations = append([]string(nil), tvLib.Locations...)
		c.tvLibraryPath = primaryTV
		if mediaPathOverride == "" && c.verifiedTVRoot != "" && tvLib.ID == c.verifiedTVLibID {
			c.tvMediaRoot = c.verifiedTVRoot
		} else {
			c.tvMediaRoot = deriveMediaRoot(mediaPathOverride, tvLib.Locations, "series")
		}
		c.tvRealtimeMonitor = tvLib.RealtimeMonitor
		if logDiscovery {
			log.Printf("[Emby] Auto-discovered TV library %q (ID: %s, Mount: %q, Locations: %d, RealtimeMonitor: %v)",
				tvLib.Name, tvLib.ID, primaryTV, len(tvLib.Locations), c.tvRealtimeMonitor)
		}
	}

	if mvLib, ok := pickActiveLibrary(movieLibs, c.verifiedMoviesLibID, prefMovies); ok {
		primaryLoc := pickPrimaryLibraryLocation(mvLib.Locations, "movie")
		c.moviesLibraryID = mvLib.ID
		c.moviesLibraryName = mvLib.Name
		c.moviesLibraryGUID = mvLib.GUID
		c.moviesLocations = append([]string(nil), mvLib.Locations...)
		c.moviesLibraryPath = primaryLoc
		if mediaPathOverride == "" && c.verifiedMoviesRoot != "" && mvLib.ID == c.verifiedMoviesLibID {
			c.moviesMediaRoot = c.verifiedMoviesRoot
		} else {
			c.moviesMediaRoot = deriveMediaRoot(mediaPathOverride, mvLib.Locations, "movie")
		}
		c.moviesRealtimeMonitor = mvLib.RealtimeMonitor
		if logDiscovery {
			log.Printf("[Emby] Auto-discovered Movies library %q (ID: %s, Mount: %q, Locations: %d, RealtimeMonitor: %v)",
				mvLib.Name, mvLib.ID, primaryLoc, len(mvLib.Locations), c.moviesRealtimeMonitor)
		}
	}
}

// DiscoverLibraries queries Emby's VirtualFolders and System/Configuration APIs to detect
// library IDs, Real-Time Monitoring status, LibraryMonitorDelaySeconds, and initial item counts.
func (c *Client) DiscoverLibraries(ctx context.Context) error {
	if !c.IsConfigured() {
		return nil
	}

	virtualFolders, err := c.fetchVirtualFolders(ctx)
	if err != nil {
		return err
	}

	c.mu.Lock()
	c.applyVirtualFoldersLocked(virtualFolders, true)

	if c.cfg.EmbyMediaPath != "" {
		log.Printf("[Emby] Using explicit EMBY_MEDIA_PATH override: %q", c.cfg.EmbyMediaPath)
	}
	moviesMode := "TargetedAPI"
	if c.moviesRealtimeMonitor {
		moviesMode = "RealTimeMonitor"
	}
	tvMode := "TargetedAPI"
	if c.tvRealtimeMonitor {
		tvMode = "RealTimeMonitor"
	}
	c.discovered = true
	c.mu.Unlock()

	if cfgErr := c.SyncSystemConfiguration(ctx); cfgErr != nil && c.cfg.EmbyMonitorDelaySeconds > 0 {
		log.Printf("[Emby] Warning: Failed to update LibraryMonitorDelaySeconds via System/Configuration: %v", cfgErr)
	}
	_, _ = c.GetLibraryItemCount(ctx, "movie")
	_, _ = c.GetLibraryItemCount(ctx, "series")
	_ = c.RefreshLocationFolderIDs(ctx)

	log.Printf("[Emby] Adaptive ingestion configured (Movies: %s, TV: %s, LibraryMonitorDelay: %ds)",
		moviesMode, tvMode, int(c.GetMonitorDelay().Seconds()))
	return nil
}

// SyncSystemConfiguration reads Emby's /System/Configuration using a raw map with json.Number
// to preserve every existing field verbatim, reads LibraryMonitorDelaySeconds, and optionally
// updates it if EMBY_MONITOR_DELAY_SECONDS > 0 differs from Emby's current setting.
func (c *Client) SyncSystemConfiguration(ctx context.Context) error {
	if !c.IsConfigured() {
		return nil
	}

	cfgURL := fmt.Sprintf("%s/System/Configuration", strings.TrimRight(c.cfg.EmbyURL, "/"))
	req, err := c.newRequest(ctx, http.MethodGet, cfgURL, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("System/Configuration returned status %d", resp.StatusCode)
	}

	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	var rawCfg map[string]any
	if err := dec.Decode(&rawCfg); err != nil {
		return fmt.Errorf("failed to decode System/Configuration: %w", err)
	}

	currentDelay := 90
	if rawVal, ok := rawCfg["LibraryMonitorDelaySeconds"]; ok && rawVal != nil {
		switch v := rawVal.(type) {
		case json.Number:
			if n, nErr := v.Int64(); nErr == nil && n > 0 {
				currentDelay = int(n)
			} else if f, fErr := v.Float64(); fErr == nil && f > 0 {
				currentDelay = int(f)
			}
		case float64:
			if v > 0 {
				currentDelay = int(v)
			}
		}
	}

	c.mu.Lock()
	c.monitorDelaySeconds = currentDelay
	desiredDelay := 0
	if c.cfg != nil {
		desiredDelay = c.cfg.EmbyMonitorDelaySeconds
	}
	c.mu.Unlock()

	if desiredDelay > 0 && currentDelay != desiredDelay {
		rawCfg["LibraryMonitorDelaySeconds"] = desiredDelay
		payload, mErr := json.Marshal(rawCfg)
		if mErr != nil {
			return fmt.Errorf("failed to marshal updated System/Configuration: %w", mErr)
		}
		postReq, pErr := c.newRequest(ctx, http.MethodPost, cfgURL, bytes.NewReader(payload))
		if pErr != nil {
			return fmt.Errorf("failed to create System/Configuration POST request: %w", pErr)
		}
		postReq.Header.Set("Content-Type", "application/json")
		postResp, pErr := c.httpClient.Do(postReq)
		if pErr != nil {
			return fmt.Errorf("System/Configuration POST failed: %w", pErr)
		}
		postResp.Body.Close()
		if postResp.StatusCode < 200 || postResp.StatusCode >= 300 {
			return fmt.Errorf("System/Configuration POST returned status %d", postResp.StatusCode)
		}

		c.mu.Lock()
		c.monitorDelaySeconds = desiredDelay
		c.mu.Unlock()
		if desiredDelay == models.EmbyServerDefaultMonitorDelaySeconds {
			log.Printf("[Emby] Restored Emby LibraryMonitorDelaySeconds to Emby default: %ds -> %ds (persisted to system.xml; restart Emby once if active file watchers continue using the previous delay).",
				currentDelay, desiredDelay)
		} else {
			log.Printf("[Emby] Updated Emby LibraryMonitorDelaySeconds: %ds -> %ds (persisted to system.xml; restart Emby once if active file watchers continue using the previous delay). Note: this adjusts Emby's server-wide monitor delay; set EMBY_MONITOR_DELAY_SECONDS=default to restore Emby's %ds default (at the cost of increased reconciliation and VIP activation time), or 0 to leave Emby unmanaged.",
				currentDelay, desiredDelay, models.EmbyServerDefaultMonitorDelaySeconds)
		}
	}
	return nil
}

// GetLibraryItemCount queries Emby for the indexed Movie or Series TotalRecordCount in the target library.
func (c *Client) GetLibraryItemCount(ctx context.Context, itemType string) (int, error) {
	if !c.IsConfigured() {
		return 0, nil
	}
	libID := c.GetLibraryID(itemType)
	includeType := "Movie"
	if itemType == "series" {
		includeType = "Series"
	}

	reqURL := fmt.Sprintf("%s/Items?Recursive=true&IncludeItemTypes=%s&Limit=0",
		strings.TrimRight(c.cfg.EmbyURL, "/"), includeType)
	if libID != "" {
		reqURL += "&ParentId=" + url.QueryEscape(libID)
	}

	req, err := c.newRequest(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("Emby /Items count returned status %d", resp.StatusCode)
	}

	var res struct {
		TotalRecordCount int `json:"TotalRecordCount"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return 0, err
	}

	c.mu.Lock()
	if itemType == "series" {
		c.lastTVCount = res.TotalRecordCount
	} else {
		c.lastMoviesCount = res.TotalRecordCount
	}
	c.mu.Unlock()
	return res.TotalRecordCount, nil
}

// TriggerLibraryRefresh starts a single-library Default scan when its Emby library ID is known,
// falling back to TriggerGlobalRefresh otherwise.
func (c *Client) TriggerLibraryRefresh(ctx context.Context, itemType string) error {
	if !c.IsConfigured() {
		return nil
	}
	if libID := c.GetLibraryID(itemType); libID != "" {
		return c.ScanItemByID(ctx, libID)
	}
	return c.TriggerGlobalRefresh(ctx)
}

// RefreshLocationFolderIDs queries Emby for top-level location Folder ItemIds matching known
// movie and series library roots (legacy + shard subfolders) and caches them by cleaned path.
func (c *Client) RefreshLocationFolderIDs(ctx context.Context) error {
	if !c.IsConfigured() {
		return nil
	}
	knownPaths := make(map[string]bool)
	for _, p := range c.GetAllLibraryPaths("movie") {
		if cleaned := filepath.Clean(strings.TrimSpace(p)); cleaned != "" && cleaned != "." {
			knownPaths[cleaned] = true
		}
	}
	for _, p := range c.GetAllLibraryPaths("series") {
		if cleaned := filepath.Clean(strings.TrimSpace(p)); cleaned != "" && cleaned != "." {
			knownPaths[cleaned] = true
		}
	}
	if len(knownPaths) == 0 {
		return nil
	}

	reqURL := fmt.Sprintf("%s/Items?ParentId=1&Fields=Path&Limit=500", strings.TrimRight(c.cfg.EmbyURL, "/"))
	req, err := c.newRequest(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Emby /Items?ParentId=1 returned status %d", resp.StatusCode)
	}

	var res struct {
		Items []struct {
			ID   string `json:"Id"`
			Path string `json:"Path"`
			Type string `json:"Type"`
		} `json:"Items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return err
	}

	c.mu.Lock()
	if c.locationFolderIDs == nil {
		c.locationFolderIDs = make(map[string]string)
	}
	for _, it := range res.Items {
		if it.ID == "" || strings.TrimSpace(it.Path) == "" {
			continue
		}
		if it.Type != "" && !strings.EqualFold(it.Type, "Folder") {
			continue
		}
		cleaned := filepath.Clean(it.Path)
		if knownPaths[cleaned] {
			c.locationFolderIDs[cleaned] = it.ID
		}
	}
	c.mu.Unlock()
	return nil
}

// GetShardFolderID resolves Emby's Folder ItemId for the given itemType and shard ("00" or "" for legacy),
// consulting the in-memory cache first and falling back to a targeted GET /Items?Path=... query.
func (c *Client) GetShardFolderID(ctx context.Context, itemType, shard string) string {
	if !c.IsConfigured() {
		return ""
	}
	targetPath := strings.TrimSpace(c.GetItemEmbyRootPath(itemType, shard))
	if targetPath == "" {
		return ""
	}
	cleaned := filepath.Clean(targetPath)

	c.mu.RLock()
	if c.locationFolderIDs != nil {
		if cachedID := c.locationFolderIDs[cleaned]; cachedID != "" {
			c.mu.RUnlock()
			return cachedID
		}
	}
	c.mu.RUnlock()

	reqURL := fmt.Sprintf("%s/Items?Path=%s&Fields=Path&Limit=5",
		strings.TrimRight(c.cfg.EmbyURL, "/"),
		url.QueryEscape(cleaned),
	)
	req, err := c.newRequest(ctx, http.MethodGet, reqURL, nil)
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
			Type string `json:"Type"`
		} `json:"Items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return ""
	}

	for _, it := range res.Items {
		if it.ID == "" || strings.TrimSpace(it.Path) == "" {
			continue
		}
		if it.Type != "" && !strings.EqualFold(it.Type, "Folder") {
			continue
		}
		if filepath.Clean(it.Path) == cleaned {
			c.mu.Lock()
			if c.locationFolderIDs == nil {
				c.locationFolderIDs = make(map[string]string)
			}
			c.locationFolderIDs[cleaned] = it.ID
			c.mu.Unlock()
			return it.ID
		}
	}
	return ""
}

// TriggerShardRefresh starts a targeted Default-mode scan on the exact shard/location Folder ItemId
// when known, falling back to TriggerLibraryRefresh only if no Folder ItemId is available.
func (c *Client) TriggerShardRefresh(ctx context.Context, itemType, shard string) error {
	if !c.IsConfigured() {
		return nil
	}
	if folderID := c.GetShardFolderID(ctx, itemType, shard); folderID != "" {
		return c.ScanItemByID(ctx, folderID)
	}
	return c.TriggerLibraryRefresh(ctx, itemType)
}

func (c *Client) matchVirtualFolder(vf virtualFolderInfo, itemType string) bool {
	c.mu.RLock()
	targetID := c.moviesLibraryID
	targetCol := "movies"
	targetName := ""
	if c.cfg != nil {
		targetName = c.cfg.EmbyMoviesLibrary
	}
	if itemType == "series" {
		targetID = c.tvLibraryID
		targetCol = "tvshows"
		if c.cfg != nil {
			targetName = c.cfg.EmbyTVLibrary
		}
	}
	c.mu.RUnlock()

	if targetID != "" {
		return vf.ItemID == targetID
	}
	if targetName != "" && strings.EqualFold(vf.Name, targetName) {
		return true
	}
	return vf.CollectionType == targetCol
}

// GetLibraryRefreshProgress checks Emby's VirtualFolders API for an active
// library refresh on the TV or Movies library.
func (c *Client) GetLibraryRefreshProgress(ctx context.Context, itemType string) (float64, bool) {
	if !c.IsConfigured() {
		return 0, false
	}
	virtualFolders, err := c.fetchVirtualFolders(ctx)
	if err != nil {
		return 0, false
	}
	for _, vf := range virtualFolders {
		if c.matchVirtualFolder(vf, itemType) && vf.RefreshProgress != nil && *vf.RefreshProgress >= 0 && *vf.RefreshProgress < 100 {
			return *vf.RefreshProgress, true
		}
	}
	return 0, false
}

// GetAnyLibraryRefreshProgress checks Emby's VirtualFolders API for any active library refresh
// across TV, Movies, or other libraries.
func (c *Client) GetAnyLibraryRefreshProgress(ctx context.Context) (libLabel, itemType string, pct float64, active bool) {
	if !c.IsConfigured() {
		return "", "", 0, false
	}
	virtualFolders, err := c.fetchVirtualFolders(ctx)
	if err != nil {
		return "", "", 0, false
	}
	for _, vf := range virtualFolders {
		if vf.RefreshProgress == nil || *vf.RefreshProgress < 0 || *vf.RefreshProgress >= 100 {
			continue
		}
		if c.matchVirtualFolder(vf, "series") {
			return vf.Name, "series", *vf.RefreshProgress, true
		}
		if c.matchVirtualFolder(vf, "movie") {
			return vf.Name, "movie", *vf.RefreshProgress, true
		}
	}
	for _, vf := range virtualFolders {
		if vf.RefreshProgress != nil && *vf.RefreshProgress >= 0 && *vf.RefreshProgress < 100 {
			return vf.Name, vf.CollectionType, *vf.RefreshProgress, true
		}
	}
	return "", "", 0, false
}

// WaitForAnyRefreshIdle waits until no VirtualFolders library refresh is active.
func (c *Client) WaitForAnyRefreshIdle(ctx context.Context) bool {
	if !c.IsConfigured() {
		return true
	}
	poll := c.effectivePollInterval()
	for {
		if ctx.Err() != nil {
			return false
		}
		if _, _, _, active := c.GetAnyLibraryRefreshProgress(ctx); !active {
			return true
		}
		t := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			t.Stop()
			return false
		case <-t.C:
		}
	}
}

// WaitForRTMSettle observes Emby briefly after in-place .strm edits when Real-Time Monitoring is on,
// waiting for any triggered library walk to finish without ever issuing a Refresh API call.
// Returns true if interrupted by an active VIP series activation.
func (c *Client) WaitForRTMSettle(ctx context.Context, itemType string, isVIPActive func() bool) bool {
	if !c.IsConfigured() || !c.HasRealtimeMonitor(itemType) {
		return false
	}

	poll := c.effectivePollInterval()
	monitorDelay := c.effectiveMonitorDelay()
	var observeWindow time.Duration
	if poll < 500*time.Millisecond {
		observeWindow = monitorDelay + 2*poll
	} else {
		observeWindow = monitorDelay + 2*time.Second
		if observeWindow > 20*time.Second {
			observeWindow = 20 * time.Second
		}
	}

	sleepPoll := func() bool {
		t := time.NewTimer(poll)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
			return true
		}
	}

	deadline := time.Now().Add(observeWindow)
	sawActive := false
	for {
		if ctx.Err() != nil {
			return false
		}
		if isVIPActive != nil && isVIPActive() {
			return true
		}
		_, vfActive := c.GetLibraryRefreshProgress(ctx, itemType)
		_, _, _, anyActive := c.GetAnyLibraryRefreshProgress(ctx)
		if vfActive || anyActive {
			sawActive = true
			break
		}
		if time.Now().After(deadline) {
			return false
		}
		if !sleepPoll() {
			return false
		}
	}

	if !sawActive {
		return false
	}

	for {
		if ctx.Err() != nil {
			return false
		}
		if isVIPActive != nil && isVIPActive() {
			return true
		}
		if !sleepPoll() {
			return false
		}
		_, vfActive := c.GetLibraryRefreshProgress(ctx, itemType)
		_, _, _, anyActive := c.GetAnyLibraryRefreshProgress(ctx)
		if !vfActive && !anyActive {
			return false
		}
	}
}

// GetTVLibraryPath returns the active primary/legacy TV library path in Emby.
func (c *Client) GetTVLibraryPath() string {
	return c.GetItemEmbyRootPath("series", "")
}

// GetMoviesLibraryPath returns the active primary/legacy Movies library path in Emby.
func (c *Client) GetMoviesLibraryPath() string {
	return c.GetItemEmbyRootPath("movie", "")
}

// GetItemEmbyRootPath resolves the Emby-visible library root directory for an itemType and shard
// (e.g. "/media/strm/TV Shows" when shard == "", or "/media/strm/TV Shards/07" when sharded).
func (c *Client) GetItemEmbyRootPath(itemType, shard string) string {
	c.mu.RLock()
	cfgMediaPath := ""
	if c.cfg != nil {
		cfgMediaPath = strings.TrimSpace(c.cfg.EmbyMediaPath)
	}
	primary := c.moviesLibraryPath
	mediaRoot := c.moviesMediaRoot
	if itemType == "series" {
		primary = c.tvLibraryPath
		mediaRoot = c.tvMediaRoot
	}
	c.mu.RUnlock()

	trimmedShard := strings.TrimSpace(shard)
	if cfgMediaPath != "" {
		return models.ItemRootDir(cfgMediaPath, itemType, trimmedShard)
	}
	if trimmedShard == "" {
		if primary != "" {
			if strings.EqualFold(filepath.Base(filepath.Dir(filepath.Clean(primary))), models.ShardedBaseDirName(itemType)) && mediaRoot != "" {
				return models.ItemRootDir(mediaRoot, itemType, "")
			}
			return primary
		}
		if mediaRoot != "" {
			return models.ItemRootDir(mediaRoot, itemType, "")
		}
		return ""
	}
	if mediaRoot == "" && primary != "" {
		mediaRoot = deriveMediaRoot("", []string{primary}, itemType)
	}
	if mediaRoot == "" {
		return ""
	}
	return models.ItemRootDir(mediaRoot, itemType, trimmedShard)
}

// GetAllLibraryPaths returns all Emby VirtualFolder locations discovered for itemType.
func (c *Client) GetAllLibraryPaths(itemType string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var raw []string
	if itemType == "series" {
		raw = append(raw, c.tvLocations...)
	} else {
		raw = append(raw, c.moviesLocations...)
	}
	primary := c.moviesLibraryPath
	if itemType == "series" {
		primary = c.tvLibraryPath
	}
	if primary != "" {
		raw = append([]string{primary}, raw...)
	}
	if c.cfg != nil && strings.TrimSpace(c.cfg.EmbyMediaPath) != "" {
		raw = append([]string{models.ItemRootDir(c.cfg.EmbyMediaPath, itemType, "")}, raw...)
	}
	return dedupeCleanPaths(raw)
}

func (c *Client) getManagedLibraryPaths(itemType string) []string {
	primary := c.GetItemEmbyRootPath(itemType, "")
	c.mu.RLock()
	locs := append([]string(nil), c.moviesLocations...)
	mediaRoot := c.moviesMediaRoot
	if itemType == "series" {
		locs = append([]string(nil), c.tvLocations...)
		mediaRoot = c.tvMediaRoot
	}
	if c.cfg != nil && strings.TrimSpace(c.cfg.EmbyMediaPath) != "" {
		mediaRoot = filepath.Clean(c.cfg.EmbyMediaPath)
	}
	c.mu.RUnlock()

	var out []string
	if primary != "" {
		out = append(out, primary)
	}
	shardBase := ""
	if mediaRoot != "" {
		shardBase = filepath.Clean(filepath.Join(mediaRoot, models.ShardedBaseDirName(itemType)))
	}
	for _, loc := range locs {
		cleaned := filepath.Clean(loc)
		if shardBase != "" && strings.EqualFold(filepath.Dir(cleaned), shardBase) {
			out = append(out, loc)
		}
	}
	return dedupeCleanPaths(out)
}

func dedupeCleanPaths(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, p := range in {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		cleaned := filepath.Clean(trimmed)
		if seen[cleaned] {
			continue
		}
		seen[cleaned] = true
		out = append(out, trimmed)
	}
	return out
}

// AddLibraryPath adds a media location to the discovered TV or Movies library via
// POST /Library/VirtualFolders/Paths with RefreshLibrary=false.
func (c *Client) AddLibraryPath(ctx context.Context, itemType, path string) error {
	if !c.IsConfigured() {
		return nil
	}
	libID := c.GetLibraryID(itemType)
	if libID == "" {
		return fmt.Errorf("Emby %s library ID unknown; run DiscoverLibraries first", itemType)
	}
	cleanedPath := strings.TrimSpace(path)
	if cleanedPath == "" {
		return fmt.Errorf("empty media path")
	}

	payload := map[string]any{
		"Id":             libID,
		"Path":           cleanedPath,
		"PathInfo":       map[string]string{"Path": cleanedPath},
		"RefreshLibrary": false,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	addURL := fmt.Sprintf("%s/Library/VirtualFolders/Paths", strings.TrimRight(c.cfg.EmbyURL, "/"))
	req, err := c.newRequest(ctx, http.MethodPost, addURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("AddLibraryPath(%q) request failed: %w", cleanedPath, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errSnippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return &httpStatusError{
			Op:         "AddLibraryPath",
			Path:       cleanedPath,
			StatusCode: resp.StatusCode,
			Body:       strings.TrimSpace(string(errSnippet)),
		}
	}
	return nil
}

// GetDirectoryContents queries Emby's GET /Environment/DirectoryContents endpoint to inspect
// directory/file visibility from Emby's own host/container perspective.
func (c *Client) GetDirectoryContents(ctx context.Context, dirPath string, includeFiles, includeDirs bool) (entries []DirectoryEntry, statusCode int, supported bool, err error) {
	if !c.IsConfigured() {
		return nil, 0, false, nil
	}
	cleaned := strings.TrimSpace(dirPath)
	if cleaned == "" {
		return nil, 0, false, fmt.Errorf("empty directory path")
	}
	reqURL := fmt.Sprintf("%s/Environment/DirectoryContents?Path=%s&IncludeFiles=%s&IncludeDirectories=%s",
		strings.TrimRight(c.cfg.EmbyURL, "/"),
		url.QueryEscape(cleaned),
		strconv.FormatBool(includeFiles),
		strconv.FormatBool(includeDirs),
	)
	req, err := c.newRequest(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, 0, false, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, false, fmt.Errorf("DirectoryContents(%q) request failed: %w", cleaned, err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		body, rErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		if rErr != nil {
			return nil, resp.StatusCode, true, fmt.Errorf("DirectoryContents(%q) read failed: %w", cleaned, rErr)
		}
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) == 0 || trimmed[0] != '[' {
			return nil, resp.StatusCode, false, nil
		}
		if uErr := json.Unmarshal(trimmed, &entries); uErr != nil {
			return nil, resp.StatusCode, true, fmt.Errorf("DirectoryContents(%q) decode failed: %w", cleaned, uErr)
		}
		return entries, resp.StatusCode, true, nil
	case http.StatusNotFound:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, resp.StatusCode, true, nil
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusMethodNotAllowed, http.StatusNotImplemented:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, resp.StatusCode, false, nil
	default:
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, resp.StatusCode, true, fmt.Errorf("DirectoryContents(%q) returned status %d: %s", cleaned, resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
}

func (c *Client) addLibraryPathWithRetry(ctx context.Context, itemType, path string) error {
	err := c.AddLibraryPath(ctx, itemType, path)
	if err == nil || !isHTTPStatus(err, http.StatusNotFound) {
		return err
	}
	delays := c.effectiveShardRetryDelays()
	for i, delay := range delays {
		log.Printf("[Shard] Emby returned 404 for %q (possible NAS cache lag); retrying (%d/%d) in %s...",
			path, i+1, len(delays), delay)
		if delay > 0 {
			t := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				t.Stop()
				return ctx.Err()
			case <-t.C:
			}
		}
		err = c.AddLibraryPath(ctx, itemType, path)
		if err == nil || !isHTTPStatus(err, http.StatusNotFound) {
			return err
		}
	}
	return err
}

// RemoveLibraryPath removes a media location from the discovered TV or Movies library via
// POST /Library/VirtualFolders/Paths/Delete with RefreshLibrary=false.
func (c *Client) RemoveLibraryPath(ctx context.Context, itemType, path string) error {
	if !c.IsConfigured() {
		return nil
	}
	libID := c.GetLibraryID(itemType)
	if libID == "" {
		return fmt.Errorf("Emby %s library ID unknown; run DiscoverLibraries first", itemType)
	}
	cleanedPath := strings.TrimSpace(path)
	if cleanedPath == "" {
		return fmt.Errorf("empty media path")
	}

	payload := map[string]any{
		"Id":             libID,
		"Path":           cleanedPath,
		"RefreshLibrary": false,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	delURL := fmt.Sprintf("%s/Library/VirtualFolders/Paths/Delete", strings.TrimRight(c.cfg.EmbyURL, "/"))
	req, err := c.newRequest(ctx, http.MethodPost, delURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("RemoveLibraryPath(%q) request failed: %w", cleanedPath, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errSnippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("RemoveLibraryPath(%q) returned status %d: %s", cleanedPath, resp.StatusCode, strings.TrimSpace(string(errSnippet)))
	}
	return nil
}

// EnsureShardLocations ensures every shard folder for itemType is registered as a Location
// on its Emby VirtualFolder (with RefreshLibrary=false).
func (c *Client) EnsureShardLocations(ctx context.Context, itemType string, shardNames []string) (int, error) {
	return c.EnsureShardLocationsWithProbe(ctx, itemType, shardNames, "")
}

type shardProbeCandidate struct {
	lib  discoveredLibrary
	root string
}

func uniqueCandidateRoots(cands []shardProbeCandidate) []string {
	raw := make([]string, 0, len(cands))
	for _, cand := range cands {
		raw = append(raw, cand.root)
	}
	return dedupeCleanPaths(raw)
}

func computeMissingShardPaths(mediaRoot, itemType string, shardNames, existing []string) (expected, missing []string) {
	existingSet := make(map[string]bool, len(existing))
	for _, loc := range existing {
		existingSet[filepath.Clean(loc)] = true
	}
	expected = make([]string, 0, len(shardNames))
	for _, sh := range shardNames {
		p := filepath.Clean(models.ItemRootDir(mediaRoot, itemType, sh))
		expected = append(expected, p)
		if !existingSet[p] {
			missing = append(missing, p)
		}
	}
	return expected, missing
}

func (c *Client) buildShardProbeCandidatesLocked(itemType string) (initialLibID, initialRoot string, candidates []shardProbeCandidate) {
	var libs []discoveredLibrary
	prefName := ""
	cfgMediaPath := ""
	if c.cfg != nil {
		cfgMediaPath = strings.TrimSpace(c.cfg.EmbyMediaPath)
	}
	if itemType == "series" {
		initialLibID = c.tvLibraryID
		initialRoot = c.tvMediaRoot
		libs = append(libs, c.allTVLibraries...)
		if len(libs) == 0 && c.tvLibraryID != "" {
			libs = append(libs, discoveredLibrary{
				ID:              c.tvLibraryID,
				Name:            c.tvLibraryName,
				GUID:            c.tvLibraryGUID,
				Locations:       append([]string(nil), c.tvLocations...),
				RealtimeMonitor: c.tvRealtimeMonitor,
			})
		}
		if c.cfg != nil {
			prefName = strings.TrimSpace(c.cfg.EmbyTVLibrary)
		}
	} else {
		initialLibID = c.moviesLibraryID
		initialRoot = c.moviesMediaRoot
		libs = append(libs, c.allMovieLibraries...)
		if len(libs) == 0 && c.moviesLibraryID != "" {
			libs = append(libs, discoveredLibrary{
				ID:              c.moviesLibraryID,
				Name:            c.moviesLibraryName,
				GUID:            c.moviesLibraryGUID,
				Locations:       append([]string(nil), c.moviesLocations...),
				RealtimeMonitor: c.moviesRealtimeMonitor,
			})
		}
		if c.cfg != nil {
			prefName = strings.TrimSpace(c.cfg.EmbyMoviesLibrary)
		}
	}

	var filtered []discoveredLibrary
	if prefName != "" {
		for _, lib := range libs {
			if strings.EqualFold(lib.Name, prefName) {
				filtered = append(filtered, lib)
			}
		}
	}
	if len(filtered) == 0 {
		filtered = libs
	}

	ordered := make([]discoveredLibrary, 0, len(filtered))
	for _, lib := range filtered {
		if lib.ID == initialLibID {
			ordered = append(ordered, lib)
		}
	}
	for _, lib := range filtered {
		if lib.ID != initialLibID {
			ordered = append(ordered, lib)
		}
	}

	seen := make(map[string]bool)
	for _, lib := range ordered {
		roots := candidateMediaRoots(cfgMediaPath, lib.Locations, itemType)
		if len(roots) == 0 && initialRoot != "" && lib.ID == initialLibID {
			roots = []string{filepath.Clean(initialRoot)}
		}
		for _, r := range roots {
			key := lib.ID + "\x00" + filepath.Clean(r)
			if seen[key] {
				continue
			}
			seen[key] = true
			candidates = append(candidates, shardProbeCandidate{lib: lib, root: filepath.Clean(r)})
		}
	}
	return initialLibID, initialRoot, candidates
}

// EnsureShardLocationsWithProbe verifies Emby library & NAS folder visibility via /Environment/DirectoryContents
// (matching an optional ephemeral probeFilename created in Fencerr's OUTPUT_DIR alongside the shard folders) with
// backoff retries before registering missing shard Locations via POST /Library/VirtualFolders/Paths (RefreshLibrary=false).
func (c *Client) EnsureShardLocationsWithProbe(ctx context.Context, itemType string, shardNames []string, probeFilename string) (int, error) {
	if !c.IsConfigured() || len(shardNames) == 0 {
		return 0, nil
	}
	libID := c.GetLibraryID(itemType)
	if libID == "" {
		return 0, fmt.Errorf("%s library not discovered in Emby", itemType)
	}

	c.mu.RLock()
	var existing []string
	var mediaRoot string
	if itemType == "series" {
		existing = append(existing, c.tvLocations...)
		mediaRoot = c.tvMediaRoot
	} else {
		existing = append(existing, c.moviesLocations...)
		mediaRoot = c.moviesMediaRoot
	}
	if c.cfg != nil && strings.TrimSpace(c.cfg.EmbyMediaPath) != "" {
		mediaRoot = filepath.Clean(c.cfg.EmbyMediaPath)
	}
	initialLibID, initialRoot, candidates := c.buildShardProbeCandidatesLocked(itemType)
	c.mu.RUnlock()

	// Fast path: all shard paths already registered on currently selected library.
	if mediaRoot != "" {
		if _, missing := computeMissingShardPaths(mediaRoot, itemType, shardNames, existing); len(missing) == 0 {
			c.mu.Lock()
			if itemType == "series" {
				c.tvShardsReady = true
			} else {
				c.moviesShardsReady = true
			}
			c.mu.Unlock()
			return 0, nil
		}
	}

	if len(candidates) == 0 {
		return 0, fmt.Errorf("could not determine Emby media root for %s library (set EMBY_MEDIA_PATH)", itemType)
	}

	delays := c.effectiveShardRetryDelays()
	anySupported := false
	matched := false
	shardBaseDir := models.ShardedBaseDirName(itemType)
	firstShard := shardNames[0]
	lastShard := shardNames[len(shardNames)-1]
	var lastDiag []string

	for attempt := 0; attempt <= len(delays); attempt++ {
		if attempt > 0 {
			delay := delays[attempt-1]
			if delay > 0 {
				t := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					t.Stop()
					return 0, ctx.Err()
				case <-t.C:
				}
			}
		}

		var diagParts []string
		unsupportedBreak := false
		for _, cand := range candidates {
			entries, status, supported, err := c.GetDirectoryContents(ctx, cand.root, probeFilename != "", true)
			if err != nil {
				if ctx.Err() != nil {
					return 0, ctx.Err()
				}
				diagParts = append(diagParts, fmt.Sprintf("%s [%s]: %v", cand.root, cand.lib.Name, err))
				continue
			}
			if !supported {
				unsupportedBreak = true
				break
			}
			anySupported = true
			if status != http.StatusOK {
				diagParts = append(diagParts, fmt.Sprintf("%s [%s] (HTTP %d)", cand.root, cand.lib.Name, status))
				continue
			}

			probeOK := probeFilename == ""
			shardDirOK := false
			for _, ent := range entries {
				if probeFilename != "" && ent.Name == probeFilename {
					probeOK = true
				}
				if ent.Name == shardBaseDir && (ent.Type == "" || strings.EqualFold(ent.Type, "Directory")) {
					shardDirOK = true
				}
			}
			if !probeOK || !shardDirOK {
				diagParts = append(diagParts, fmt.Sprintf("%s [%s] (probe=%v, shardDir=%v)", cand.root, cand.lib.Name, probeOK, shardDirOK))
				continue
			}

			subDir := filepath.Join(cand.root, shardBaseDir)
			subEntries, subStatus, subSup, subErr := c.GetDirectoryContents(ctx, subDir, false, true)
			if subErr != nil {
				if ctx.Err() != nil {
					return 0, ctx.Err()
				}
				diagParts = append(diagParts, fmt.Sprintf("%s [%s]: %v", subDir, cand.lib.Name, subErr))
				continue
			}
			if subSup {
				if subStatus != http.StatusOK {
					diagParts = append(diagParts, fmt.Sprintf("%s [%s] (HTTP %d)", subDir, cand.lib.Name, subStatus))
					continue
				}
				hasFirst, hasLast := false, false
				for _, ent := range subEntries {
					if ent.Type != "" && !strings.EqualFold(ent.Type, "Directory") {
						continue
					}
					if ent.Name == firstShard {
						hasFirst = true
					}
					if ent.Name == lastShard {
						hasLast = true
					}
				}
				if !hasFirst || !hasLast {
					diagParts = append(diagParts, fmt.Sprintf("%s [%s] (firstShard=%v, lastShard=%v)", subDir, cand.lib.Name, hasFirst, hasLast))
					continue
				}
			}

			c.mu.Lock()
			c.selectVerifiedLibraryLocked(itemType, cand.lib, cand.root)
			c.mu.Unlock()
			if cand.lib.ID != initialLibID || filepath.Clean(cand.root) != filepath.Clean(initialRoot) || attempt > 0 {
				log.Printf("[Shard] Verified Emby %s library %q (ID: %s) sees shard folders under %q (attempt %d).",
					itemType, cand.lib.Name, cand.lib.ID, cand.root, attempt+1)
			}
			matched = true
			break
		}

		lastDiag = diagParts
		if unsupportedBreak || matched {
			break
		}
		if attempt < len(delays) {
			log.Printf("[Shard] Emby did not yet see %s/%s under %v (possible NAS cache lag); retrying visibility probe (%d/%d) in %s...",
				shardBaseDir, firstShard, uniqueCandidateRoots(candidates), attempt+1, len(delays), delays[attempt])
		}
	}

	if anySupported && !matched {
		return 0, fmt.Errorf("Emby did not see Fencerr shard folder %q under checked library root(s) %v after %d attempt(s) (%s) — ensure Emby mounts the same parent directory as Fencerr OUTPUT_DIR or set EMBY_MEDIA_PATH / EMBY_MOVIES_LIBRARY / EMBY_TV_LIBRARY",
			shardBaseDir, uniqueCandidateRoots(candidates), len(delays)+1, strings.Join(lastDiag, "; "))
	}

	c.mu.RLock()
	existing = nil
	if itemType == "series" {
		existing = append(existing, c.tvLocations...)
		mediaRoot = c.tvMediaRoot
	} else {
		existing = append(existing, c.moviesLocations...)
		mediaRoot = c.moviesMediaRoot
	}
	if c.cfg != nil && strings.TrimSpace(c.cfg.EmbyMediaPath) != "" {
		mediaRoot = filepath.Clean(c.cfg.EmbyMediaPath)
	}
	c.mu.RUnlock()

	if mediaRoot == "" {
		return 0, fmt.Errorf("could not determine Emby media root for %s library (set EMBY_MEDIA_PATH)", itemType)
	}

	expected, missing := computeMissingShardPaths(mediaRoot, itemType, shardNames, existing)

	added := 0
	for _, p := range missing {
		if err := c.addLibraryPathWithRetry(ctx, itemType, p); err != nil {
			return added, err
		}
		added++
	}

	if added > 0 {
		vfs, err := c.fetchVirtualFolders(ctx)
		if err != nil {
			return added, fmt.Errorf("added %d shard location(s) but failed to verify VirtualFolders: %w", added, err)
		}
		c.mu.Lock()
		c.applyVirtualFoldersLocked(vfs, false)
		existing = nil
		if itemType == "series" {
			existing = append(existing, c.tvLocations...)
		} else {
			existing = append(existing, c.moviesLocations...)
		}
		c.mu.Unlock()

		verifiedSet := make(map[string]bool, len(existing))
		for _, loc := range existing {
			verifiedSet[filepath.Clean(loc)] = true
		}
		for _, exp := range expected {
			if !verifiedSet[exp] {
				return added, fmt.Errorf("Emby did not retain shard location %q after registration", exp)
			}
		}
		_ = c.RefreshLocationFolderIDs(ctx)
	}

	c.mu.Lock()
	if itemType == "series" {
		c.tvShardsReady = true
	} else {
		c.moviesShardsReady = true
	}
	c.mu.Unlock()
	return added, nil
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
	return c.IsSeriesPlayingTarget(ctx, "", tmdbID, imdbID, title, "")
}

// IsSeriesPlayingTarget checks if a specific series is currently playing in Emby,
// matching by Emby SeriesId, folder path, provider IDs, or exact/year-stripped title.
func (c *Client) IsSeriesPlayingTarget(ctx context.Context, embySeriesID, tmdbID, imdbID, title, folderName string) bool {
	sessions, err := c.GetSessions(ctx)
	if err != nil {
		return false
	}
	cleanIMDb := imdbID
	if cleanIMDb != "" && !strings.HasPrefix(strings.ToLower(cleanIMDb), "tt") {
		cleanIMDb = "tt" + cleanIMDb
	}
	cleanTitle := strings.TrimSpace(title)
	strippedTitle := strings.TrimSpace(sanitizer.StripYearFromTitle(cleanTitle, 0))

	for _, s := range sessions {
		if s.NowPlayingItem == nil {
			continue
		}
		item := s.NowPlayingItem
		if embySeriesID != "" && item.SeriesID == embySeriesID {
			return true
		}
		if folderName != "" && item.Path != "" && strings.Contains(item.Path, folderName) {
			return true
		}
		if matchesProviderIDs(item.ProviderIDs, tmdbID, cleanIMDb) {
			return true
		}
		itemSeriesName := strings.TrimSpace(item.SeriesName)
		if itemSeriesName != "" && cleanTitle != "" {
			if strings.EqualFold(itemSeriesName, cleanTitle) ||
				(strippedTitle != "" && strings.EqualFold(itemSeriesName, strippedTitle)) {
				return true
			}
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
	return c.WaitForPlaybackSessionTarget(ctx, "", tmdbID, imdbID, title, "", maxWait)
}

// WaitForPlaybackSessionTarget polls GET /Sessions until the targeted series is actively playing or maxWait elapses.
func (c *Client) WaitForPlaybackSessionTarget(ctx context.Context, embySeriesID, tmdbID, imdbID, title, folderName string, maxWait time.Duration) bool {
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
			if c.IsSeriesPlayingTarget(ctx, embySeriesID, tmdbID, imdbID, title, folderName) {
				return true
			}
		}
	}
}

// WaitForSeriesEpisodesIndexed polls GET /Shows/{seriesID}/Episodes until Emby has indexed
// at least minEpisodes (or cleared the S01E01 placeholder title when minEpisodes <= 1).
// If an existing library refresh is active in VirtualFolders, it keeps holding the VIP lock
// until that blocking refresh clears (bounded by 4x maxWait, or at least 20m for minute+ waits),
// then nudges the series scan once and gives Emby a fresh post-scan indexing window.
func (c *Client) WaitForSeriesEpisodesIndexed(ctx context.Context, embySeriesID string, minEpisodes int, maxWait time.Duration) (int, bool) {
	if !c.IsConfigured() || embySeriesID == "" {
		return 0, true
	}
	if minEpisodes < 1 {
		minEpisodes = 2
	}
	if maxWait <= 0 {
		maxWait = 25 * time.Second
	}

	pollEvery := 1 * time.Second
	if pi := c.effectivePollInterval(); pi > 0 && pi < pollEvery {
		pollEvery = pi
	}

	startTime := time.Now()
	idleDeadline := startTime.Add(maxWait)
	hardMaxWait := maxWait * 4
	if maxWait >= time.Minute && hardMaxWait < 20*time.Minute {
		hardMaxWait = 20 * time.Minute
	}
	hardDeadline := startTime.Add(hardMaxWait)

	bgCheckEvery := 10 * time.Second
	if pollEvery < 500*time.Millisecond {
		bgCheckEvery = pollEvery
	}
	cancelEvery := 5 * time.Second
	if pollEvery < 500*time.Millisecond {
		cancelEvery = pollEvery
	}

	var lastCancelCheck time.Time
	var lastBgCheck time.Time
	var lastBgLog time.Time
	wasBlockedByBg := false
	nudgedAfterBg := false
	lastCount := 0

	for {
		if lastCancelCheck.IsZero() || time.Since(lastCancelCheck) >= cancelEvery {
			lastCancelCheck = time.Now()
			_, _ = c.CancelRunningLibraryScan(ctx)
		}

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
					if minEpisodes <= 1 {
						for _, ep := range epRes.Items {
							if ep.ParentIndexNumber == 1 && ep.IndexNumber == 1 && ep.Name != "" && !nfo.IsActivationPlaceholderTitle(ep.Name) {
								resp.Body.Close()
								return count, true
							}
						}
					}
				}
				resp.Body.Close()
			}
		}

		if lastBgCheck.IsZero() || time.Since(lastBgCheck) >= bgCheckEvery {
			lastBgCheck = time.Now()
			if libName, _, pct, active := c.GetAnyLibraryRefreshProgress(ctx); active {
				wasBlockedByBg = true
				nudgedAfterBg = false
				if lastBgLog.IsZero() || time.Since(lastBgLog) >= 30*time.Second {
					log.Printf("[Emby] VIP refresh for series %s waiting behind active Emby %s library refresh (%.1f%%); holding background worker...",
						embySeriesID, libName, pct)
					lastBgLog = time.Now()
				}
				postScanWindow := c.effectiveMonitorDelay() + 90*time.Second
				if postScanWindow < 2*time.Minute {
					postScanWindow = 2 * time.Minute
				}
				if postScanWindow > maxWait {
					postScanWindow = maxWait
				}
				newDeadline := time.Now().Add(postScanWindow)
				if newDeadline.After(hardDeadline) {
					newDeadline = hardDeadline
				}
				if newDeadline.After(idleDeadline) {
					idleDeadline = newDeadline
				}
			} else if wasBlockedByBg && !nudgedAfterBg {
				nudgedAfterBg = true
				log.Printf("[Emby] Active Emby library refresh cleared; nudging VIP series %s refresh...", embySeriesID)
				_ = c.ScanItemByID(ctx, embySeriesID)
			}
		}

		now := time.Now()
		if !now.Before(idleDeadline) || !now.Before(hardDeadline) {
			return lastCount, false
		}

		waitStep := pollEvery
		if rem := idleDeadline.Sub(now); rem < waitStep {
			waitStep = rem
		}
		if rem := hardDeadline.Sub(now); rem < waitStep {
			waitStep = rem
		}
		if waitStep <= 0 {
			return lastCount, false
		}

		timer := time.NewTimer(waitStep)
		select {
		case <-ctx.Done():
			timer.Stop()
			return lastCount, false
		case <-timer.C:
		}
	}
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

// BatchSyncResult summarizes closed-loop Emby ingestion observation for a single-library batch.
type BatchSyncResult struct {
	Duration         time.Duration
	UsedRealtime     bool
	FallbackScan     bool
	InterruptedByVIP bool
	BeforeCount      int
	AfterCount       int
	HasAfterCount    bool
	Verified         bool
}

func (c *Client) getRefreshLibraryState(ctx context.Context) (running bool, pct float64) {
	req, err := c.newRequest(ctx, http.MethodGet, fmt.Sprintf("%s/ScheduledTasks", strings.TrimRight(c.cfg.EmbyURL, "/")), nil)
	if err != nil {
		return false, 0
	}
	resp, err := c.httpClient.Do(req)
	if err != nil || resp == nil {
		return false, 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, 0
	}

	var tasks []struct {
		Key                       string  `json:"Key"`
		State                     string  `json:"State"`
		CurrentProgressPercentage float64 `json:"CurrentProgressPercentage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tasks); err != nil {
		return false, 0
	}
	for _, t := range tasks {
		if t.Key == "RefreshLibrary" && t.State == "Running" {
			return true, t.CurrentProgressPercentage
		}
	}
	return false, 0
}

// WaitForLibraryBatchSync adapts batch synchronization to the target library's Real-Time
// Monitoring configuration, waits for Emby pickup and completion with progress/stall telemetry,
// falls back automatically if RTM does not pick up files, and verifies indexed library deltas
// (positive expectedDelta for net additions, negative for net deletions).
func (c *Client) WaitForLibraryBatchSync(
	ctx context.Context,
	itemType string,
	beforeCount int,
	expectedDelta int,
	sampleCheckFn func(context.Context) bool,
	isVIPActive func() bool,
) BatchSyncResult {
	return c.WaitForLibraryBatchSyncForShard(ctx, itemType, "", beforeCount, expectedDelta, sampleCheckFn, isVIPActive)
}

// WaitForLibraryBatchSyncForShard adapts batch synchronization for a specific shard or legacy root,
// pausing RTM pickup timeouts while another Emby library is actively scanning, targeting only the
// affected shard/location Folder ItemId when triggering explicit or fallback refreshes, verifying
// signed count deltas (positive for net additions, negative for net deletions), and allowing a
// short multi-poll settle grace after shard refreshes.
func (c *Client) WaitForLibraryBatchSyncForShard(
	ctx context.Context,
	itemType string,
	shard string,
	beforeCount int,
	expectedDelta int,
	sampleCheckFn func(context.Context) bool,
	isVIPActive func() bool,
) BatchSyncResult {
	res := BatchSyncResult{BeforeCount: beforeCount}
	if !c.IsConfigured() {
		res.Verified = true
		return res
	}

	defer c.setActiveScanStatus("", 0, false)
	scanStart := time.Now()
	pollInterval := c.effectivePollInterval()
	sawScan := false

	countDeltaSatisfied := func(after int) bool {
		if beforeCount < 0 {
			return false
		}
		if expectedDelta > 0 {
			return after >= beforeCount+expectedDelta
		}
		if expectedDelta < 0 {
			return after <= beforeCount+expectedDelta
		}
		return false
	}

	sleepOrCancel := func(d time.Duration) bool {
		if d <= 0 {
			return ctx.Err() == nil
		}
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
			return true
		}
	}

	if c.HasRealtimeMonitor(itemType) {
		res.UsedRealtime = true
		monitorDelay := c.effectiveMonitorDelay()
		pickupWindow := monitorDelay + c.effectiveRTMPickupGrace()
		pickupDeadline := time.Now().Add(pickupWindow)
		crossLibWaitTotal := time.Duration(0)
		maxCrossLibWait := 15 * time.Minute
		if pollInterval < 500*time.Millisecond {
			maxCrossLibWait = 20 * pollInterval
		}
		pollNum := 0

		for {
			if ctx.Err() != nil {
				res.Duration = time.Since(scanStart)
				return res
			}
			if isVIPActive != nil && isVIPActive() {
				res.InterruptedByVIP = true
				res.Duration = time.Since(scanStart)
				return res
			}

			vfPct, vfActive := c.GetLibraryRefreshProgress(ctx, itemType)
			schedRunning, schedPct := c.getRefreshLibraryState(ctx)
			if vfActive || schedRunning {
				sawScan = true
				if vfActive {
					c.setActiveScanStatus(itemType, vfPct, true)
				} else {
					c.setActiveScanStatus("global", schedPct, true)
				}
				break
			}

			if (expectedDelta != 0 || sampleCheckFn != nil) &&
				(pollNum%5 == 0 || (time.Since(scanStart) >= monitorDelay && pollNum%2 == 0) || pollInterval < 500*time.Millisecond) {
				if expectedDelta != 0 {
					if after, err := c.GetLibraryItemCount(ctx, itemType); err == nil && countDeltaSatisfied(after) {
						// For mixed batches with net negative delta (e.g., 1 add + 3 deletes), ensure the added
						// sample is also indexed before early-exiting on count decrease alone.
						if expectedDelta > 0 || sampleCheckFn == nil || (time.Since(scanStart) >= monitorDelay && sampleCheckFn(ctx)) {
							res.AfterCount = after
							res.HasAfterCount = true
							res.Verified = true
							res.Duration = time.Since(scanStart)
							return res
						}
					}
				}
				if sampleCheckFn != nil && time.Since(scanStart) >= monitorDelay && sampleCheckFn(ctx) {
					if after, err := c.GetLibraryItemCount(ctx, itemType); err == nil {
						res.AfterCount = after
						res.HasAfterCount = true
					}
					res.Verified = true
					res.Duration = time.Since(scanStart)
					return res
				}
			}

			if _, otherType, _, anyActive := c.GetAnyLibraryRefreshProgress(ctx); anyActive && otherType != itemType && crossLibWaitTotal < maxCrossLibWait {
				ext := pollInterval
				if crossLibWaitTotal+ext > maxCrossLibWait {
					ext = maxCrossLibWait - crossLibWaitTotal
				}
				pickupDeadline = pickupDeadline.Add(ext)
				crossLibWaitTotal += ext
			}

			if time.Now().After(pickupDeadline) {
				if strings.TrimSpace(shard) != "" {
					log.Printf("[Emby] Real-Time Monitoring did not pick up %s shard %s batch within %s (possible network mount or inotify watch limit); falling back to targeted shard refresh...",
						itemType, strings.TrimSpace(shard), pickupWindow.Round(time.Second))
				} else {
					log.Printf("[Emby] Real-Time Monitoring did not pick up %s batch within %s (possible network mount or inotify watch limit); falling back to targeted library refresh...",
						itemType, pickupWindow.Round(time.Second))
				}
				res.FallbackScan = true
				_ = c.TriggerShardRefresh(ctx, itemType, shard)
				settle := 2 * time.Second
				if 2*pollInterval < settle {
					settle = 2 * pollInterval
				}
				if !sleepOrCancel(settle) {
					res.Duration = time.Since(scanStart)
					return res
				}
				break
			}

			pollNum++
			if !sleepOrCancel(pollInterval) {
				res.Duration = time.Since(scanStart)
				return res
			}
		}
	} else {
		res.UsedRealtime = false
		_ = c.TriggerShardRefresh(ctx, itemType, shard)
		settle := 2 * time.Second
		if 2*pollInterval < settle {
			settle = 2 * pollInterval
		}
		if !sleepOrCancel(settle) {
			res.Duration = time.Since(scanStart)
			return res
		}
	}

	// Phase 2: Wait for active refresh completion with milestone and stall telemetry.
	lastLoggedPct := -1
	lastProgressVal := -1.0
	lastProgressAt := time.Now()
	stalledLogged := false
	stallWarnAfter := c.effectiveStallWarnAfter()
	initialIdleChecks := 0
	usedFallbackOrDirect := res.FallbackScan || !res.UsedRealtime
	maxIdleChecks := 1
	if usedFallbackOrDirect {
		maxIdleChecks = 3
	}

	for {
		if ctx.Err() != nil {
			res.Duration = time.Since(scanStart)
			return res
		}
		if isVIPActive != nil && isVIPActive() {
			res.InterruptedByVIP = true
			res.Duration = time.Since(scanStart)
			return res
		}

		vfPct, vfActive := c.GetLibraryRefreshProgress(ctx, itemType)
		schedRunning, schedPct := c.getRefreshLibraryState(ctx)

		if vfActive || schedRunning {
			sawScan = true
			pct := vfPct
			scanLabel := itemType
			if !vfActive && schedRunning {
				pct = schedPct
				scanLabel = "global"
			}
			c.setActiveScanStatus(scanLabel, pct, true)

			bucket := int(pct) / 20 * 20
			if bucket > 100 {
				bucket = 100
			}
			if lastLoggedPct == -1 || bucket > lastLoggedPct {
				log.Printf("[Emby] Active %s library refresh progress: %.1f%%", itemType, pct)
				lastLoggedPct = bucket
			}

			if lastProgressVal < 0 || pct-lastProgressVal > 0.01 || lastProgressVal-pct > 0.01 {
				lastProgressVal = pct
				lastProgressAt = time.Now()
				stalledLogged = false
			} else if !stalledLogged && stallWarnAfter > 0 && time.Since(lastProgressAt) >= stallWarnAfter {
				log.Printf("[Emby] WARNING: %s library refresh progress stalled at %.1f%% for %s (possible upstream metadata provider throttling).",
					itemType, pct, stallWarnAfter.Round(time.Second))
				stalledLogged = true
			}
		} else {
			if sawScan {
				break
			}
			if expectedDelta != 0 && beforeCount >= 0 {
				if after, err := c.GetLibraryItemCount(ctx, itemType); err == nil && countDeltaSatisfied(after) {
					if expectedDelta > 0 || sampleCheckFn == nil || sampleCheckFn(ctx) {
						res.AfterCount = after
						res.HasAfterCount = true
						res.Verified = true
						break
					}
				}
			}
			if sampleCheckFn != nil && sampleCheckFn(ctx) {
				if after, err := c.GetLibraryItemCount(ctx, itemType); err == nil {
					res.AfterCount = after
					res.HasAfterCount = true
				}
				res.Verified = true
				break
			}
			if initialIdleChecks >= maxIdleChecks {
				break
			}
			initialIdleChecks++
		}

		if !sleepOrCancel(pollInterval) {
			res.Duration = time.Since(scanStart)
			return res
		}
	}

	if isVIPActive != nil && isVIPActive() {
		res.InterruptedByVIP = true
	}
	res.Duration = time.Since(scanStart)

	if !res.HasAfterCount {
		if after, err := c.GetLibraryItemCount(ctx, itemType); err == nil {
			res.AfterCount = after
			res.HasAfterCount = true
		}
	}
	if expectedDelta == 0 ||
		(expectedDelta > 0 && beforeCount >= 0 && res.HasAfterCount && res.AfterCount > beforeCount) ||
		(expectedDelta < 0 && beforeCount >= 0 && res.HasAfterCount && res.AfterCount < beforeCount) ||
		(sampleCheckFn != nil && sampleCheckFn(ctx)) {
		res.Verified = true
	}
	return res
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
