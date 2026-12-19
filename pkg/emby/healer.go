package emby

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"dp2strm/pkg/models"
	"dp2strm/pkg/nfo"
	"dp2strm/pkg/sanitizer"
)

const (
	healthyPlaybackTicks  = 30_000_000      // 3 seconds in Emby ticks (1s = 10,000,000 ticks)
	bumperMaxTicks        = 15 * 10_000_000 // 15 seconds threshold for bumper cache detection
	maxHealerTrackedItems = 2048
	healerItemTTL         = 24 * time.Hour
)

// PlaybackEvent captures the context of a /play/ redirect emitted to Emby.
type PlaybackEvent struct {
	ItemType     string // "movie" or "series"
	ItemID       int
	TMDBID       string
	IMDBID       string
	Title        string
	FolderName   string
	Shard        string
	Season       int
	Episode      int
	VariantKey   string
	TargetURL    string
	ContainerExt string
	STRMPath     string
}

type healRecord struct {
	watching              bool
	recentHits            []time.Time
	lastHealedAt          time.Time
	lastSeenAt            time.Time
	softHealsSinceSuccess int
}

// Healer implements Layer 1 proactive metadata invalidation and Layer 2 reactive
// failed-playback detection and escalating recovery for stale Emby .strm entries.
type Healer struct {
	emby              *Client
	cfg               *models.Config
	probeFn           func(ctx context.Context, targetURL string) (int, error)
	refreshUpstreamFn func(ctx context.Context, ev PlaybackEvent) (bool, error)

	mu            sync.Mutex
	watchWg       sync.WaitGroup
	skipHealFn    func(ev PlaybackEvent) bool
	items         map[string]*healRecord
	watchWindow   time.Duration
	pollInterval  time.Duration
	hardPurgeWait time.Duration
}

// WaitIdle blocks until all in-flight playback outcome watcher goroutines finish.
func (h *Healer) WaitIdle() {
	if h != nil {
		h.watchWg.Wait()
	}
}

// SetSkipHealFunc registers an optional predicate to suppress healing during active operations (such as VIP activation).
func (h *Healer) SetSkipHealFunc(fn func(ev PlaybackEvent) bool) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.skipHealFn = fn
	h.mu.Unlock()
}

// NewHealer constructs a new Emby metadata & playback healer.
func NewHealer(
	embyClient *Client,
	cfg *models.Config,
	probeFn func(ctx context.Context, targetURL string) (int, error),
	refreshUpstreamFn func(ctx context.Context, ev PlaybackEvent) (bool, error),
) *Healer {
	return &Healer{
		emby:              embyClient,
		cfg:               cfg,
		probeFn:           probeFn,
		refreshUpstreamFn: refreshUpstreamFn,
		items:             make(map[string]*healRecord),
		watchWindow:       18 * time.Second,
		pollInterval:      1 * time.Second,
		hardPurgeWait:     3 * time.Second,
	}
}

// InvalidateItem implements Layer 1 proactive invalidation in the legacy root.
func (h *Healer) InvalidateItem(ctx context.Context, itemType, tmdbID, imdbID, title, folderName string, season, episode int, strmPath string) error {
	return h.InvalidateItemInShard(ctx, itemType, "", tmdbID, imdbID, title, folderName, season, episode, strmPath)
}

// InvalidateItemInShard implements Layer 1 proactive invalidation: touches the .strm file's mtime,
// notifies Emby that the shard/legacy directory was Modified, and triggers a FullRefresh on the item.
func (h *Healer) InvalidateItemInShard(ctx context.Context, itemType, shard, tmdbID, imdbID, title, folderName string, season, episode int, strmPath string) error {
	if strmPath != "" {
		if _, err := os.Stat(strmPath); err == nil {
			now := time.Now()
			_ = os.Chtimes(strmPath, now, now)
		}
	}
	if h == nil || h.emby == nil || !h.emby.IsConfigured() {
		return nil
	}

	var embyItemID string
	if itemType == "movie" {
		embyItemID, _ = h.emby.FindMovieItemID(ctx, tmdbID, imdbID, title, folderName)
	} else {
		seriesEmbyID, _ := h.emby.FindSeriesItemID(ctx, tmdbID, imdbID, title, folderName)
		if seriesEmbyID != "" {
			if season >= 0 && episode > 0 {
				epID, _ := h.emby.FindEpisodeItemID(ctx, seriesEmbyID, season, episode)
				if epID != "" {
					embyItemID = epID
				} else {
					embyItemID = seriesEmbyID
				}
			} else {
				embyItemID = seriesEmbyID
			}
		}
	}

	if embyItemID != "" {
		if folderName != "" {
			_ = h.emby.NotifyMediaUpdatedInShard(ctx, itemType, shard, folderName, "Modified")
		}
		return h.emby.RefreshItemByID(ctx, embyItemID)
	}
	return nil
}

// VerifyActivationMetadata verifies after series activation that S01E01 no longer carries
// placeholder wording or a cached 5s bumper duration, forcing a targeted episode refresh if found.
func (h *Healer) VerifyActivationMetadata(ctx context.Context, embySeriesID string) {
	if h == nil || h.emby == nil || !h.emby.IsConfigured() || embySeriesID == "" {
		return
	}
	episodes, err := h.emby.GetSeriesSeasonEpisodes(ctx, embySeriesID, 1, "Overview", "MediaSources")
	if err != nil {
		return
	}
	for _, ep := range episodes {
		isPlaceholder := nfo.IsActivationPlaceholderTitle(ep.Name) || nfo.IsActivationPlaceholderOverview(ep.Overview)
		isBumperDuration := ep.ParentIndexNumber == 1 && ep.IndexNumber == 1 && ep.RunTimeTicks > 0 && ep.RunTimeTicks <= bumperMaxTicks
		if isPlaceholder || isBumperDuration {
			log.Printf("[Healer] Detected residual placeholder/bumper metadata on S%02dE%02d (Emby ID: %s, Name: %q). Forcing refresh...",
				ep.ParentIndexNumber, ep.IndexNumber, ep.ID, ep.Name)
			_ = h.emby.RefreshItemByID(ctx, ep.ID)
		}
	}
}

// ObservePlayback records a /play/ playback redirect and launches a short-lived background
// watcher to detect failed/stale playback outcomes without idle polling.
func (h *Healer) ObservePlayback(ev PlaybackEvent) {
	if h == nil || h.cfg == nil || !h.cfg.EmbyPlaybackHeal || h.emby == nil || !h.emby.IsConfigured() {
		return
	}
	key := fmt.Sprintf("%s:%d:%d:%d:%s", ev.ItemType, ev.ItemID, ev.Season, ev.Episode, ev.VariantKey)
	now := time.Now()

	h.mu.Lock()
	h.pruneItemsLocked(now)
	rec, ok := h.items[key]
	if !ok {
		rec = &healRecord{}
		h.items[key] = rec
	}
	rec.lastSeenAt = now
	// Keep hits within last 15 seconds
	var recent []time.Time
	for _, t := range rec.recentHits {
		if now.Sub(t) <= 15*time.Second {
			recent = append(recent, t)
		}
	}
	recent = append(recent, now)
	rec.recentHits = recent

	if rec.watching {
		h.mu.Unlock()
		return
	}
	rec.watching = true
	h.mu.Unlock()

	h.watchWg.Add(1)
	go h.watchPlaybackOutcome(key, ev, now)
}

func (h *Healer) pruneItemsLocked(now time.Time) {
	for k, rec := range h.items {
		if !rec.watching && !rec.lastSeenAt.IsZero() && now.Sub(rec.lastSeenAt) > healerItemTTL {
			delete(h.items, k)
		}
	}
	for len(h.items) >= maxHealerTrackedItems {
		oldestKey := ""
		var oldestTime time.Time
		for k, rec := range h.items {
			if rec.watching {
				continue
			}
			if oldestKey == "" || rec.lastSeenAt.Before(oldestTime) {
				oldestKey = k
				oldestTime = rec.lastSeenAt
			}
		}
		if oldestKey == "" {
			break
		}
		delete(h.items, oldestKey)
	}
}

func (h *Healer) watchPlaybackOutcome(key string, ev PlaybackEvent, startedAt time.Time) {
	defer h.watchWg.Done()
	defer func() {
		h.mu.Lock()
		if rec, ok := h.items[key]; ok {
			rec.watching = false
		}
		h.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), h.watchWindow+30*time.Second)
	defer cancel()

	ticker := time.NewTicker(h.pollInterval)
	defer ticker.Stop()
	deadline := time.After(h.watchWindow)

	sawSession := false
	var lastSessionSeen time.Time

	for {
		sessions, err := h.emby.GetSessions(ctx)
		if err == nil {
			matched, ticks := matchPlaybackSession(sessions, ev)
			if matched {
				sawSession = true
				lastSessionSeen = time.Now()
				if ticks >= healthyPlaybackTicks {
					// Healthy playback confirmed (>= 3s)
					h.mu.Lock()
					if rec, ok := h.items[key]; ok {
						rec.softHealsSinceSuccess = 0
					}
					h.mu.Unlock()
					return
				}
			} else if sawSession && time.Since(lastSessionSeen) >= 2*h.pollInterval {
				// Session disappeared shortly after starting with <3s progress -> failure candidate
				break
			}
		}

		select {
		case <-deadline:
			goto evaluate
		case <-ticker.C:
		}
	}

evaluate:
	h.evaluateAndHeal(ctx, key, ev, startedAt)
}

func (h *Healer) evaluateAndHeal(ctx context.Context, key string, ev PlaybackEvent, startedAt time.Time) {
	h.mu.Lock()
	skipFn := h.skipHealFn
	rec := h.items[key]
	if rec == nil {
		h.mu.Unlock()
		return
	}
	if !rec.lastHealedAt.IsZero() && time.Since(rec.lastHealedAt) < h.cfg.EmbyHealCooldown {
		h.mu.Unlock()
		return
	}
	now := time.Now()
	rapidHits := 0
	for _, t := range rec.recentHits {
		if now.Sub(t) <= 15*time.Second {
			rapidHits++
		}
	}
	softHeals := rec.softHealsSinceSuccess
	h.mu.Unlock()

	if skipFn != nil && skipFn(ev) {
		return
	}

	embyItemID := h.resolveEmbyItemID(ctx, ev)
	if embyItemID == "" {
		return
	}

	mediaInfo, err := h.emby.GetItemMediaInfo(ctx, embyItemID)
	corroborated := false
	reason := ""

	if err == nil && mediaInfo != nil {
		if len(mediaInfo.MediaSources) == 0 {
			corroborated = true
			reason = "empty MediaSources"
		} else {
			ms := mediaInfo.MediaSources[0]
			if len(ms.MediaStreams) == 0 {
				corroborated = true
				reason = "empty MediaStreams"
			} else if ev.ContainerExt != "" && ms.Container != "" && !containersMatch(ms.Container, ev.ContainerExt) {
				corroborated = true
				reason = fmt.Sprintf("container mismatch (emby=%q vs upstream=%q)", ms.Container, ev.ContainerExt)
			}
		}
		if !corroborated && mediaInfo.RunTimeTicks > 0 && mediaInfo.RunTimeTicks <= bumperMaxTicks {
			corroborated = true
			reason = "residual bumper RunTimeTicks"
		}
		if !corroborated && nfo.IsActivationPlaceholderTitle(mediaInfo.Name) {
			corroborated = true
			reason = "residual activation placeholder title"
		}
	}

	if !corroborated && rapidHits >= 2 {
		corroborated = true
		reason = fmt.Sprintf("rapid playback retry burst (%d attempts in 15s with 0 progress)", rapidHits)
	}

	if !corroborated && ev.STRMPath != "" && h.emby.HasRecentFFmpegFailure(ctx, filepath.Base(ev.STRMPath), startedAt.Add(-5*time.Second)) {
		corroborated = true
		reason = "Emby ffmpeg failure log detected"
	}

	if !corroborated {
		return
	}

	log.Printf("[Healer] Detected stale/failed Emby playback for %s %q (ItemID=%d, reason=%s). Starting recovery...",
		ev.ItemType, ev.Title, ev.ItemID, reason)

	h.mu.Lock()
	if rec := h.items[key]; rec != nil {
		rec.lastHealedAt = time.Now()
	}
	h.mu.Unlock()

	if h.refreshUpstreamFn != nil {
		_, _ = h.refreshUpstreamFn(ctx, ev)
	}

	// Escalate to Hard Purge only when opted-in, after a prior Soft Heal failed, and upstream stream is verified healthy.
	if h.cfg.EmbyHardPurgeOnRepeatFail && softHeals >= 1 && ev.STRMPath != "" && h.probeFn != nil {
		if code, pErr := h.probeFn(ctx, ev.TargetURL); pErr == nil && (code == 200 || code == 206) {
			if hpErr := h.performHardPurge(ctx, ev, embyItemID); hpErr == nil {
				h.mu.Lock()
				if rec := h.items[key]; rec != nil {
					rec.softHealsSinceSuccess = 0
				}
				h.mu.Unlock()
				return
			}
		}
	}

	// Default Soft Heal: bump .strm mtime + Modified + targeted FullRefresh
	if invErr := h.InvalidateItemInShard(ctx, ev.ItemType, ev.Shard, ev.TMDBID, ev.IMDBID, ev.Title, ev.FolderName, ev.Season, ev.Episode, ev.STRMPath); invErr != nil {
		log.Printf("[Healer] Soft Heal error for %q: %v", ev.Title, invErr)
		return
	}

	h.mu.Lock()
	if rec := h.items[key]; rec != nil {
		rec.softHealsSinceSuccess++
	}
	h.mu.Unlock()
	log.Printf("[Healer] Soft Heal completed for %s %q (Emby ID: %s).", ev.ItemType, ev.Title, embyItemID)
}

func (h *Healer) performHardPurge(ctx context.Context, ev PlaybackEvent, embyItemID string) error {
	if _, err := os.Stat(ev.STRMPath); err != nil {
		return err
	}
	tmpPath := ev.STRMPath + ".healing"
	if err := os.Rename(ev.STRMPath, tmpPath); err != nil {
		return err
	}
	_ = h.emby.NotifyMediaUpdatedInShard(ctx, ev.ItemType, ev.Shard, ev.FolderName, "Deleted")
	time.Sleep(h.hardPurgeWait)
	if err := os.Rename(tmpPath, ev.STRMPath); err != nil {
		return err
	}
	now := time.Now()
	_ = os.Chtimes(ev.STRMPath, now, now)
	_ = h.emby.NotifyMediaUpdatedInShard(ctx, ev.ItemType, ev.Shard, ev.FolderName, "Created")
	_ = h.emby.RefreshItemByID(ctx, embyItemID)
	log.Printf("[Healer] Hard Purge completed for %s %q (Emby ID: %s).", ev.ItemType, ev.Title, embyItemID)
	return nil
}

func (h *Healer) resolveEmbyItemID(ctx context.Context, ev PlaybackEvent) string {
	if ev.ItemType == "movie" {
		id, _ := h.emby.FindMovieItemID(ctx, ev.TMDBID, ev.IMDBID, ev.Title, ev.FolderName)
		return id
	}
	seriesID, _ := h.emby.FindSeriesItemID(ctx, ev.TMDBID, ev.IMDBID, ev.Title, ev.FolderName)
	if seriesID == "" {
		return ""
	}
	if ev.Season >= 0 && ev.Episode > 0 {
		if epID, _ := h.emby.FindEpisodeItemID(ctx, seriesID, ev.Season, ev.Episode); epID != "" {
			return epID
		}
	}
	return seriesID
}

func matchPlaybackSession(sessions []Session, ev PlaybackEvent) (bool, int64) {
	cleanIMDB := ev.IMDBID
	if cleanIMDB != "" && !strings.HasPrefix(strings.ToLower(cleanIMDB), "tt") {
		cleanIMDB = "tt" + cleanIMDB
	}
	for _, s := range sessions {
		item := s.NowPlayingItem
		if item == nil {
			continue
		}
		matched := false
		if ev.STRMPath != "" && item.Path != "" && filepath.Base(item.Path) == filepath.Base(ev.STRMPath) {
			matched = true
		} else if ev.FolderName != "" && item.Path != "" && strings.Contains(item.Path, ev.FolderName) &&
			(ev.ItemType == "movie" || (item.ParentIndexNumber == ev.Season && item.IndexNumber == ev.Episode)) {
			matched = true
		} else if matchesProviderIDs(item.ProviderIDs, ev.TMDBID, cleanIMDB) {
			if ev.ItemType == "movie" || (item.ParentIndexNumber == ev.Season && item.IndexNumber == ev.Episode) {
				matched = true
			}
		} else if ev.Title != "" {
			cleanTitle := strings.TrimSpace(ev.Title)
			strippedTitle := strings.TrimSpace(sanitizer.StripYearFromTitle(cleanTitle, 0))
			if ev.ItemType == "movie" && (strings.EqualFold(strings.TrimSpace(item.Name), cleanTitle) ||
				(strippedTitle != "" && strings.EqualFold(strings.TrimSpace(item.Name), strippedTitle))) {
				matched = true
			} else if ev.ItemType == "series" && (strings.EqualFold(strings.TrimSpace(item.SeriesName), cleanTitle) ||
				(strippedTitle != "" && strings.EqualFold(strings.TrimSpace(item.SeriesName), strippedTitle))) &&
				item.ParentIndexNumber == ev.Season && item.IndexNumber == ev.Episode {
				matched = true
			}
		}
		if matched {
			var ticks int64
			if s.PlayState != nil {
				ticks = s.PlayState.PositionTicks
			}
			return true, ticks
		}
	}
	return false, 0
}

func normalizeContainer(c string) string {
	lower := strings.ToLower(strings.TrimSpace(c))
	switch {
	case strings.Contains(lower, "matroska") || lower == "mkv":
		return "mkv"
	case strings.Contains(lower, "mp4") || strings.Contains(lower, "mov") || lower == "m4v":
		return "mp4"
	case strings.Contains(lower, "mpegts") || lower == "ts":
		return "ts"
	case strings.Contains(lower, "avi"):
		return "avi"
	default:
		return lower
	}
}

func containersMatch(embyContainer, upstreamExt string) bool {
	a := normalizeContainer(embyContainer)
	b := normalizeContainer(upstreamExt)
	if a == "" || b == "" {
		return true
	}
	return a == b
}
