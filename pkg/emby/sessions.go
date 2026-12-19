package emby

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"dp2strm/pkg/nfo"
	"dp2strm/pkg/sanitizer"
)

// Session represents an Emby client playback session from GET /Sessions.
type Session struct {
	ID         string `json:"Id"`
	Client     string `json:"Client"`
	DeviceName string `json:"DeviceName"`
	PlayState  *struct {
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

	bgCheckEvery := c.effectiveEpisodeBgCheckInterval()
	cancelEvery := c.effectiveEpisodeCancelCheckInterval()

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
