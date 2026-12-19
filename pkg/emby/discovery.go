package emby

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"dp2strm/pkg/models"
)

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

func (c *Client) libraryRefreshProgressFromFolders(virtualFolders []virtualFolderInfo, itemType string) (float64, bool) {
	for _, vf := range virtualFolders {
		if c.matchVirtualFolder(vf, itemType) && vf.RefreshProgress != nil && *vf.RefreshProgress >= 0 && *vf.RefreshProgress < 100 {
			return *vf.RefreshProgress, true
		}
	}
	return 0, false
}

func (c *Client) anyLibraryRefreshProgressFromFolders(virtualFolders []virtualFolderInfo) (libLabel, itemType string, pct float64, active bool) {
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
	return c.libraryRefreshProgressFromFolders(virtualFolders, itemType)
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
	return c.anyLibraryRefreshProgressFromFolders(virtualFolders)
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
	observeWindow := c.effectiveRTMSettleWindow(c.effectiveMonitorDelay())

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

	checkActive := func() bool {
		vfs, err := c.fetchVirtualFolders(ctx)
		if err != nil {
			return false
		}
		_, vfActive := c.libraryRefreshProgressFromFolders(vfs, itemType)
		_, _, _, anyActive := c.anyLibraryRefreshProgressFromFolders(vfs)
		return vfActive || anyActive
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
		if checkActive() {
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
		if !checkActive() {
			return false
		}
	}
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
