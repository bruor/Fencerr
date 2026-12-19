package emby

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"dp2strm/pkg/models"
)

// TimingConfig configures polling, retry, and settle timings explicitly without test-only heuristics.
type TimingConfig struct {
	PollInterval               time.Duration
	RTMPickupGrace             time.Duration
	StallWarnAfter             time.Duration
	ShardRetryDelays           []time.Duration
	RTMSettleObservePad        time.Duration
	RTMSettleMaxObserve        time.Duration // 0 uses 20s default; <0 disables cap
	EpisodeBgCheckInterval     time.Duration
	EpisodeCancelCheckInterval time.Duration
	MaxCrossLibWait            time.Duration
	PostTriggerSettle          time.Duration
	SampleCheckEveryTick       bool
}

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

	monitorDelaySeconds int
	hasTestMonitorDelay bool
	testMonitorDelay    time.Duration
	lastMoviesCount     int
	lastTVCount         int
	activeScanLibrary   string
	activeScanPct       float64

	timings TimingConfig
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

// SetTimingConfig replaces the client's explicit polling, settle, and retry timing configuration.
func (c *Client) SetTimingConfig(tc TimingConfig) {
	if c == nil {
		return
	}
	tc.ShardRetryDelays = append([]time.Duration(nil), tc.ShardRetryDelays...)
	c.mu.Lock()
	c.timings = tc
	c.mu.Unlock()
}

// SetTestTimings overrides polling, RTM pickup grace, and stall warning durations for fast tests.
func (c *Client) SetTestTimings(pollInterval, rtmPickupGrace, stallWarnAfter time.Duration) {
	if c == nil {
		return
	}
	settle := 2 * time.Second
	if 2*pollInterval < settle {
		settle = 2 * pollInterval
	}
	c.mu.Lock()
	c.timings.PollInterval = pollInterval
	c.timings.RTMPickupGrace = rtmPickupGrace
	c.timings.StallWarnAfter = stallWarnAfter
	c.timings.RTMSettleObservePad = 2 * pollInterval
	c.timings.RTMSettleMaxObserve = -1
	c.timings.EpisodeBgCheckInterval = pollInterval
	c.timings.EpisodeCancelCheckInterval = pollInterval
	c.timings.MaxCrossLibWait = 20 * pollInterval
	c.timings.PostTriggerSettle = settle
	c.timings.SampleCheckEveryTick = true
	if len(c.timings.ShardRetryDelays) == 0 {
		c.timings.ShardRetryDelays = []time.Duration{5 * time.Millisecond, 5 * time.Millisecond}
	}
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
	c.timings.ShardRetryDelays = append([]time.Duration(nil), delays...)
	c.mu.Unlock()
}

func (c *Client) effectiveShardRetryDelays() []time.Duration {
	c.mu.RLock()
	custom := append([]time.Duration(nil), c.timings.ShardRetryDelays...)
	c.mu.RUnlock()
	if len(custom) > 0 {
		return custom
	}
	return []time.Duration{2 * time.Second, 5 * time.Second, 10 * time.Second, 15 * time.Second}
}

func (c *Client) effectivePollInterval() time.Duration {
	c.mu.RLock()
	d := c.timings.PollInterval
	c.mu.RUnlock()
	if d > 0 {
		return d
	}
	return 2 * time.Second
}

func (c *Client) effectiveRTMPickupGrace() time.Duration {
	c.mu.RLock()
	d := c.timings.RTMPickupGrace
	c.mu.RUnlock()
	if d > 0 {
		return d
	}
	return 60 * time.Second
}

func (c *Client) effectiveStallWarnAfter() time.Duration {
	c.mu.RLock()
	d := c.timings.StallWarnAfter
	c.mu.RUnlock()
	if d > 0 {
		return d
	}
	return 15 * time.Minute
}

func (c *Client) effectiveRTMSettleWindow(monitorDelay time.Duration) time.Duration {
	c.mu.RLock()
	pad := c.timings.RTMSettleObservePad
	maxObs := c.timings.RTMSettleMaxObserve
	c.mu.RUnlock()
	if pad <= 0 {
		pad = 2 * time.Second
	}
	window := monitorDelay + pad
	if maxObs == 0 {
		maxObs = 20 * time.Second
	}
	if maxObs > 0 && window > maxObs {
		window = maxObs
	}
	return window
}

func (c *Client) effectiveEpisodeBgCheckInterval() time.Duration {
	c.mu.RLock()
	d := c.timings.EpisodeBgCheckInterval
	c.mu.RUnlock()
	if d > 0 {
		return d
	}
	return 10 * time.Second
}

func (c *Client) effectiveEpisodeCancelCheckInterval() time.Duration {
	c.mu.RLock()
	d := c.timings.EpisodeCancelCheckInterval
	c.mu.RUnlock()
	if d > 0 {
		return d
	}
	return 5 * time.Second
}

func (c *Client) effectiveMaxCrossLibWait() time.Duration {
	c.mu.RLock()
	d := c.timings.MaxCrossLibWait
	c.mu.RUnlock()
	if d > 0 {
		return d
	}
	return 15 * time.Minute
}

func (c *Client) effectivePostTriggerSettle() time.Duration {
	c.mu.RLock()
	d := c.timings.PostTriggerSettle
	c.mu.RUnlock()
	if d > 0 {
		return d
	}
	return 2 * time.Second
}

func (c *Client) effectiveSampleCheckEveryTick() bool {
	c.mu.RLock()
	v := c.timings.SampleCheckEveryTick
	c.mu.RUnlock()
	return v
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
