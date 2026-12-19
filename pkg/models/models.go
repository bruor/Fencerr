package models

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Config represents the v2 XC-first application configuration.
type Config struct {
	// XC Source
	XCURL               string `json:"xc_url"`
	XCUser              string `json:"xc_user"`
	XCPassword          string `json:"xc_password"`
	XCPlaybackURL       string `json:"xc_playback_url"`
	XCFetchByCategory   bool   `json:"xc_fetch_by_category"`
	XCStripLanguageTags bool   `json:"xc_strip_language_tags"`

	// Skimmarr Direct-XC Proxy (Optional; leave empty when Dispatcharr + Skimmarr plugin handles XC)
	SkimmarrURL     string `json:"skimmarr_url"`
	PrehydrateCount int    `json:"prehydrate_count"`

	// Server & Paths
	OutputDir  string `json:"output_dir"`
	DBPath     string `json:"db_path"`
	Port       int    `json:"port"`
	URL        string `json:"url"`
	AdminToken string `json:"admin_token"`

	// Content Filtering
	AdultContent     string   `json:"adult_content"`
	AdultGroupFilter []string `json:"adult_group_filter"`

	// Scheduling & Emby Rate Control
	TZ                     string        `json:"tz"`
	SyncInterval           time.Duration `json:"sync_interval"`
	SyncCron               string        `json:"sync_cron"`
	SkipStartupSync        bool          `json:"skip_startup_sync"`
	ReconcileInterval      time.Duration `json:"reconcile_interval"`
	ReconcileCron          string        `json:"reconcile_cron"`
	EmbyURL                string        `json:"emby_url"`
	EmbyAPIKey             string        `json:"emby_api_key"`
	EmbyMediaPath          string        `json:"emby_media_path"`
	EmbyTVLibrary          string        `json:"emby_tv_library"`
	EmbyMoviesLibrary      string        `json:"emby_movies_library"`
	EmbyBatchSize          int           `json:"emby_batch_size"`
	EmbyEpisodeBatchSize   int           `json:"emby_episode_batch_size"`
	EmbyBatchCooldown      time.Duration `json:"emby_batch_cooldown"`
	EmbyMonitorDelaySeconds int          `json:"emby_monitor_delay_seconds"`
	ActivationRefreshDelay time.Duration `json:"activation_refresh_delay"`
	RetentionGraceDays     int           `json:"retention_grace_days"`
	MassDeleteGuardrailPct float64       `json:"mass_delete_guardrail_pct"`
	CircuitBreakerEnabled  bool          `json:"circuit_breaker_enabled"`

	// Series Drip Auto-Activation & Episode Updates
	IngestOrder                   string        `json:"ingest_order"`
	AutoActivateDailyLimit        int           `json:"auto_activate_daily_limit"`
	AutoActivateBatchSize         int           `json:"auto_activate_batch_size"`
	AutoActivateInterval          time.Duration `json:"auto_activate_interval"`
	AutoActivateOrder             string        `json:"auto_activate_order"`
	AutoActivatePaceDelay         time.Duration `json:"auto_activate_pace_delay"`
	AutoActivateCooldown          time.Duration `json:"auto_activate_cooldown"`
	AutoActivatePauseOnPlayback   bool          `json:"auto_activate_pause_on_playback"`
	SeriesFallbackRefreshInterval time.Duration `json:"series_fallback_refresh_interval"`
	SeriesFallbackRefreshBatch    int           `json:"series_fallback_refresh_batch"`

	// Emby Stale-Metadata & Failed-Playback Healing
	EmbyPlaybackHeal          bool          `json:"emby_playback_heal"`
	EmbyHealCooldown          time.Duration `json:"emby_heal_cooldown"`
	EmbyHardPurgeOnRepeatFail bool          `json:"emby_hard_purge_on_repeat_fail"`

	// Library Sharding & Overnight Resharding
	ShardCount         int    `json:"shard_count"`
	ShardCountExplicit bool   `json:"shard_count_explicit"`
	ShardMigrateWindow string `json:"shard_migrate_window"`
}

// IsAdultContentDisabled returns true if adult content is disabled (the default).
func (c *Config) IsAdultContentDisabled() bool {
	v := strings.ToLower(strings.TrimSpace(c.AdultContent))
	return v != "enabled" && v != "true" && v != "1"
}

// NormalizeProxyBaseURL honors any explicitly configured URL verbatim (trimming only whitespace
// and trailing "/"), supporting direct ports, HTTP port-80 proxies, HTTPS port-443 proxies, and
// subpath proxies without ever appending container PORT. When rawURL is empty, it falls back to
// http://localhost:<port> (defaulting to 8080).
func NormalizeProxyBaseURL(rawURL string, port int) string {
	trimmed := strings.TrimRight(strings.TrimSpace(rawURL), "/")
	if trimmed != "" {
		return trimmed
	}
	if port > 0 {
		return fmt.Sprintf("http://localhost:%d", port)
	}
	return "http://localhost:8080"
}

// GetPlaybackBaseURL returns XCPlaybackURL if set, otherwise falls back to XCURL.
func (c *Config) GetPlaybackBaseURL() string {
	if strings.TrimSpace(c.XCPlaybackURL) != "" {
		return strings.TrimRight(strings.TrimSpace(c.XCPlaybackURL), "/")
	}
	return strings.TrimRight(strings.TrimSpace(c.XCURL), "/")
}

// ResolveDBPath returns DBPath if configured, else /data/db/fencerr.db when /data/db exists,
// falling back to <OutputDir>/fencerr.db.
func (c *Config) ResolveDBPath() string {
	if p := strings.TrimSpace(c.DBPath); p != "" {
		return p
	}
	if _, err := os.Stat("/data/db"); err == nil {
		return "/data/db/fencerr.db"
	}
	out := strings.TrimSpace(c.OutputDir)
	if out == "" {
		out = "/data/strm"
	}
	return filepath.Join(out, "fencerr.db")
}

// EffectiveAutoActivateOrder returns AutoActivateOrder when explicitly set,
// falling back to the global IngestOrder otherwise.
func (c *Config) EffectiveAutoActivateOrder() string {
	if c == nil {
		return ""
	}
	if v := strings.TrimSpace(c.AutoActivateOrder); v != "" {
		return v
	}
	return c.IngestOrder
}

// Activation placeholder coordinates (Season 01 Episode 01).
const (
	ActivationSeasonNumber  = 1
	ActivationEpisodeNumber = 1
)

// Emby LibraryMonitorDelaySeconds defaults.
const (
	DefaultEmbyMonitorDelaySeconds    = 10 // Fast .strm monitoring debounce applied by default
	EmbyServerDefaultMonitorDelaySeconds = 90 // Emby's built-in server default (restored via =default)
)

// Queue priorities (Strict Priority Ordering: VIP > Reconcile > Airing > Batch > AutoActivate).
const (
	PriorityVIP          = 100 // On-demand user playback activation
	PriorityReconcile    = 50  // Daily reconciliation & maintenance
	PriorityAiring       = 30  // Activated series episode updates
	PriorityBatch        = 10  // Pass 1 catalog staging
	PriorityAutoActivate = 5   // Background drip series activation (idle lowest-priority job)
)

// QueueItem represents a task in the SQLite persistent sync_queue.
type QueueItem struct {
	ID        int       `json:"id"`
	ItemType  string    `json:"item_type"` // "series" or "movie"
	ItemID    int       `json:"item_id"`
	Action    string    `json:"action"` // "write_movie", "write_series_shell", "activate", "update_episodes", "reconcile_movie", "reconcile_series"
	Priority  int       `json:"priority"`
	SortKey   int64     `json:"sort_key"`
	Shard     string    `json:"shard,omitempty"`
	Status    string    `json:"status"` // "pending", "in_progress", "completed", "failed"
	Attempts  int       `json:"attempts"`
	LastError string    `json:"last_error"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Category represents an XC VOD or Series category.
type Category struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	CategoryType string `json:"category_type"` // "movie" or "series"
}

// Movie represents a normalized XC VOD movie stream entry.
type Movie struct {
	StreamID           int    `json:"stream_id"`
	Name               string `json:"name"`
	Year               int    `json:"year"`
	Rating             string `json:"rating"`
	TMDBID             string `json:"tmdb_id"`
	IMDBID             string `json:"imdb_id"`
	CategoryID         string `json:"category_id"`
	CategoryName       string `json:"category_name"`
	ContainerExtension string `json:"container_extension"`
	Added              int64  `json:"added"`
	IsAdult            bool   `json:"is_adult"`
}

// Series represents a normalized XC TV series entry.
type Series struct {
	SeriesID     int    `json:"series_id"`
	Name         string `json:"name"`
	Year         int    `json:"year"`
	Rating       string `json:"rating"`
	TMDBID       string `json:"tmdb_id"`
	IMDBID       string `json:"imdb_id"`
	CategoryID   string `json:"category_id"`
	CategoryName string `json:"category_name"`
	LastModified int64  `json:"last_modified"`
}

// Episode represents a normalized XC TV episode entry.
type Episode struct {
	ID                 int    `json:"id"`
	SeriesID           int    `json:"series_id"`
	Name               string `json:"name"`
	SeasonNumber       int    `json:"season_number"`
	EpisodeNumber      int    `json:"episode_number"`
	ContainerExtension string `json:"container_extension"`
}

// SeriesInfo represents the parsed result of XC get_series_info.
type SeriesInfo struct {
	Series   Series    `json:"series"`
	Episodes []Episode `json:"episodes"`
}

// QualityTier represents classified stream quality for Emby multi-version naming.
type QualityTier string

const (
	QualityBase QualityTier = "Base" // 1080p / Standard HD default
	Quality4K   QualityTier = "4K"   // 4K UHD secondary version
)

// StreamVersion holds classified stream information for STRM generation.
type StreamVersion struct {
	StreamID   int
	Container  string
	Quality    QualityTier
	VariantKey string // e.g. "base", "4k", "4k-2", "version2"
	Filename   string // e.g. "The Thing (1982).strm" or "The Thing (1982) - 4K.strm"
}
