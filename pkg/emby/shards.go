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
	"strconv"
	"strings"
	"time"

	"dp2strm/pkg/models"
)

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
