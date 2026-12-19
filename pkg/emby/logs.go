package emby

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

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
