package config

import (
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"dp2strm/pkg/models"
)

// DefaultConfig returns safe default v2 configuration parameters.
func DefaultConfig() *models.Config {
	return &models.Config{
		XCURL:                         "",
		XCUser:                        "",
		XCPassword:                    "",
		XCPlaybackURL:                 "",
		XCFetchByCategory:             false,
		XCStripLanguageTags:           true,
		SkimmarrURL:                   "",
		PrehydrateCount:               0,
		OutputDir:                     "/data/strm",
		DBPath:                        "",
		Port:                          8080,
		URL:                           "http://localhost:8080",
		AdminToken:                    "",
		AdultContent:                  "disabled",
		AdultGroupFilter:              []string{"18+", "adult", "porn", "xxx", "nutflix"},
		TZ:                            "UTC",
		SyncInterval:                  4 * time.Hour,
		SyncCron:                      "",
		SkipStartupSync:               false,
		ReconcileInterval:             24 * time.Hour,
		ReconcileCron:                 "",
		EmbyURL:                       "",
		EmbyAPIKey:                    "",
		EmbyMediaPath:                 "",
		EmbyTVLibrary:                 "",
		EmbyMoviesLibrary:             "",
		EmbyBatchSize:                 50,
		EmbyEpisodeBatchSize:          150,
		EmbyBatchCooldown:             30 * time.Second,
		EmbyMonitorDelaySeconds:       models.DefaultEmbyMonitorDelaySeconds,
		ActivationRefreshDelay:        10 * time.Second,
		RetentionGraceDays:            7,
		MassDeleteGuardrailPct:        5.0,
		CircuitBreakerEnabled:         true,
		IngestOrder:                   models.DefaultIngestOrder,
		AutoActivateDailyLimit:        0,
		AutoActivateBatchSize:         5,
		AutoActivateInterval:          1 * time.Hour,
		AutoActivateOrder:             "",
		AutoActivatePaceDelay:         5 * time.Second,
		AutoActivateCooldown:          30 * time.Second,
		AutoActivatePauseOnPlayback:   true,
		SeriesFallbackRefreshInterval: 0,
		SeriesFallbackRefreshBatch:    25,
		EmbyPlaybackHeal:              true,
		EmbyHealCooldown:              10 * time.Minute,
		EmbyHardPurgeOnRepeatFail:     false,
		ShardCount:                    models.ShardCountAuto,
		ShardMigrateWindow:            models.DefaultShardMigrateWindow,
	}
}

// LoadConfig loads configuration strictly from v2 environment variables.
func LoadConfig() *models.Config {
	cfg := DefaultConfig()

	// XC Source
	if v := strings.TrimSpace(os.Getenv("XC_URL")); v != "" {
		cfg.XCURL = v
	}
	if v := strings.TrimSpace(os.Getenv("XC_USER")); v != "" {
		cfg.XCUser = v
	}
	if v := strings.TrimSpace(os.Getenv("XC_PASSWORD")); v != "" {
		cfg.XCPassword = v
	}
	if v := strings.TrimSpace(os.Getenv("XC_PLAYBACK_URL")); v != "" {
		cfg.XCPlaybackURL = v
	}
	if v, ok := parseBoolEnv("XC_FETCH_BY_CATEGORY"); ok {
		cfg.XCFetchByCategory = v
	}
	if v, ok := parseBoolEnv("XC_STRIP_LANGUAGE_TAGS"); ok {
		cfg.XCStripLanguageTags = v
	}

	// Skimmarr Direct-XC Proxy
	if v := strings.TrimSpace(os.Getenv("SKIMMARR_URL")); v != "" {
		cfg.SkimmarrURL = v
	}
	prehydrateExplicit := false
	if v := strings.TrimSpace(os.Getenv("PREHYDRATE_COUNT")); v != "" {
		if cnt, err := strconv.Atoi(v); err == nil && cnt >= 0 {
			cfg.PrehydrateCount = cnt
			prehydrateExplicit = true
		}
	}
	if !prehydrateExplicit && cfg.SkimmarrURL != "" {
		cfg.PrehydrateCount = 1
	}

	// Server & Paths
	if v := strings.TrimSpace(os.Getenv("OUTPUT_DIR")); v != "" {
		cfg.OutputDir = v
	}
	if v := strings.TrimSpace(os.Getenv("DB_PATH")); v != "" {
		cfg.DBPath = v
	}
	urlEnvSet := false
	if v := strings.TrimSpace(os.Getenv("URL")); v != "" {
		cfg.URL = v
		urlEnvSet = true
	}
	if v := strings.TrimSpace(os.Getenv("PORT")); v != "" {
		if p, err := strconv.Atoi(v); err == nil && p > 0 {
			cfg.Port = p
			if !urlEnvSet {
				cfg.URL = fmt.Sprintf("http://localhost:%d", p)
			}
		}
	}
	if v := strings.TrimSpace(os.Getenv("ADMIN_TOKEN")); v != "" {
		cfg.AdminToken = v
	}

	// Content Filtering
	if v := strings.TrimSpace(os.Getenv("ADULT_CONTENT")); v != "" {
		cfg.AdultContent = strings.ToLower(v)
	}
	if v := os.Getenv("ADULT_GROUP_FILTER"); v != "" {
		var cleaned []string
		for _, p := range strings.Split(v, ",") {
			if trimmed := strings.ToLower(strings.TrimSpace(p)); trimmed != "" {
				cleaned = append(cleaned, trimmed)
			}
		}
		if len(cleaned) > 0 {
			cfg.AdultGroupFilter = cleaned
		}
	}

	// Scheduling & Emby Rate Control
	if v := strings.TrimSpace(os.Getenv("TZ")); v != "" {
		cfg.TZ = v
	}
	if d, ok := parseDurationEnv("SYNC_INTERVAL", false); ok {
		cfg.SyncInterval = d
	}
	if v := strings.TrimSpace(os.Getenv("SYNC_CRON")); v != "" {
		cfg.SyncCron = v
	}
	if v, ok := parseBoolEnv("SKIP_STARTUP_SYNC"); ok {
		cfg.SkipStartupSync = v
	}
	if d, ok := parseDurationEnv("RECONCILE_INTERVAL", false); ok {
		cfg.ReconcileInterval = d
	}
	if v := strings.TrimSpace(os.Getenv("RECONCILE_CRON")); v != "" {
		cfg.ReconcileCron = v
	}
	if v := strings.TrimSpace(os.Getenv("EMBY_URL")); v != "" {
		cfg.EmbyURL = v
	}
	if v := strings.TrimSpace(os.Getenv("EMBY_API_KEY")); v != "" {
		cfg.EmbyAPIKey = v
	}
	if v := strings.TrimSpace(os.Getenv("EMBY_MEDIA_PATH")); v != "" {
		cfg.EmbyMediaPath = v
	}
	if v := strings.TrimSpace(os.Getenv("EMBY_TV_LIBRARY")); v != "" {
		cfg.EmbyTVLibrary = v
	}
	if v := strings.TrimSpace(os.Getenv("EMBY_MOVIES_LIBRARY")); v != "" {
		cfg.EmbyMoviesLibrary = v
	}
	if n, ok := parseIntEnv("EMBY_BATCH_SIZE", 1); ok {
		cfg.EmbyBatchSize = n
	}
	if n, ok := parseIntEnv("EMBY_EPISODE_BATCH_SIZE", 1); ok {
		cfg.EmbyEpisodeBatchSize = n
	}
	if d, ok := parseDurationEnv("EMBY_BATCH_COOLDOWN", true); ok {
		cfg.EmbyBatchCooldown = d
	}
	if n, ok := parseMonitorDelayEnv("EMBY_MONITOR_DELAY_SECONDS", cfg.EmbyMonitorDelaySeconds); ok {
		cfg.EmbyMonitorDelaySeconds = n
	}
	if d, ok := parseDurationEnv("ACTIVATION_REFRESH_DELAY", true); ok {
		cfg.ActivationRefreshDelay = d
	}
	if n, ok := parseIntEnv("RETENTION_GRACE_DAYS", 0); ok {
		cfg.RetentionGraceDays = n
	}
	if v := strings.TrimSpace(os.Getenv("MASS_DELETE_GUARDRAIL_PCT")); v != "" {
		if p, err := strconv.ParseFloat(v, 64); err == nil && p > 0 && p <= 100 {
			cfg.MassDeleteGuardrailPct = p
		}
	}
	if v, ok := parseBoolEnv("CIRCUIT_BREAKER_ENABLED"); ok {
		cfg.CircuitBreakerEnabled = v
	}

	// Series Drip Auto-Activation & Episode Updates
	if raw, ok := os.LookupEnv("INGEST_ORDER"); ok {
		tokens, disabled, invalid := models.ParseOrderTokens(raw, false)
		if len(invalid) > 0 {
			log.Printf("[Config] Warning: Ignoring unknown INGEST_ORDER token(s): %s", strings.Join(invalid, ", "))
		}
		if disabled {
			cfg.IngestOrder = ""
		} else if len(tokens) > 0 {
			cfg.IngestOrder = strings.Join(tokens, ",")
		} else {
			log.Printf("[Config] Warning: INGEST_ORDER %q contains no valid fields; keeping default %q.", raw, models.DefaultIngestOrder)
		}
	}
	if n, ok := parseIntEnv("AUTO_ACTIVATE_DAILY_LIMIT", 0); ok {
		cfg.AutoActivateDailyLimit = n
	}
	if n, ok := parseIntEnv("AUTO_ACTIVATE_BATCH_SIZE", 1); ok {
		cfg.AutoActivateBatchSize = n
	}
	if d, ok := parseDurationEnv("AUTO_ACTIVATE_INTERVAL", false); ok {
		cfg.AutoActivateInterval = d
	}
	if raw, ok := os.LookupEnv("AUTO_ACTIVATE_ORDER"); ok {
		if strings.TrimSpace(raw) == "" {
			cfg.AutoActivateOrder = ""
		} else {
			tokens, disabled, invalid := models.ParseOrderTokens(raw, true)
			if len(invalid) > 0 {
				log.Printf("[Config] Warning: Ignoring unknown AUTO_ACTIVATE_ORDER token(s): %s", strings.Join(invalid, ", "))
			}
			if disabled {
				cfg.AutoActivateOrder = "provider"
			} else if len(tokens) > 0 {
				cfg.AutoActivateOrder = strings.Join(tokens, ",")
			} else {
				log.Printf("[Config] Warning: AUTO_ACTIVATE_ORDER %q contains no valid fields; inheriting INGEST_ORDER.", raw)
			}
		}
	}
	if d, ok := parseDurationEnv("AUTO_ACTIVATE_PACE_DELAY", true); ok {
		cfg.AutoActivatePaceDelay = d
	}
	if d, ok := parseDurationEnv("AUTO_ACTIVATE_COOLDOWN", true); ok {
		cfg.AutoActivateCooldown = d
	}
	if v, ok := parseBoolEnv("AUTO_ACTIVATE_PAUSE_ON_PLAYBACK"); ok {
		cfg.AutoActivatePauseOnPlayback = v
	}
	if d, ok := parseDurationEnv("SERIES_FALLBACK_REFRESH_INTERVAL", true); ok {
		cfg.SeriesFallbackRefreshInterval = d
	}
	if n, ok := parseIntEnv("SERIES_FALLBACK_REFRESH_BATCH", 1); ok {
		cfg.SeriesFallbackRefreshBatch = n
	}

	// Emby Stale-Metadata & Failed-Playback Healing
	if v, ok := parseBoolEnv("EMBY_PLAYBACK_HEAL"); ok {
		cfg.EmbyPlaybackHeal = v
	}
	if d, ok := parseDurationEnv("EMBY_HEAL_COOLDOWN", true); ok {
		cfg.EmbyHealCooldown = d
	}
	if v, ok := parseBoolEnv("EMBY_HARD_PURGE_ON_REPEAT_FAIL"); ok {
		cfg.EmbyHardPurgeOnRepeatFail = v
	}

	// Library Sharding & Overnight Resharding
	if n, ok := parseShardCountEnv("SHARD_COUNT"); ok {
		cfg.ShardCount = n
	}
	if w, ok := parseShardMigrateWindowEnv("SHARD_MIGRATE_WINDOW"); ok {
		cfg.ShardMigrateWindow = w
	}

	// Normalize paths & URLs
	if absDir, err := filepath.Abs(cfg.OutputDir); err == nil {
		cfg.OutputDir = absDir
	}
	cfg.XCURL = strings.TrimRight(cfg.XCURL, "/")
	cfg.XCPlaybackURL = strings.TrimRight(cfg.XCPlaybackURL, "/")
	cfg.SkimmarrURL = strings.TrimRight(cfg.SkimmarrURL, "/")
	cfg.EmbyURL = strings.TrimRight(cfg.EmbyURL, "/")

	cfg.URL = strings.TrimRight(cfg.URL, "/")
	if parsed, err := url.Parse(cfg.URL); err == nil && parsed.Host != "" {
		if parsed.Port() == "" && cfg.Port != 80 && cfg.Port != 443 {
			if !strings.Contains(parsed.Host, ":") {
				parsed.Host = fmt.Sprintf("%s:%d", parsed.Host, cfg.Port)
				cfg.URL = strings.TrimRight(parsed.String(), "/")
			}
		}
	}

	return cfg
}

var deprecatedEnvReplacements = []struct {
	name string
	hint string
}{
	{"DISPATCHARR_URL", "use XC_URL instead"},
	{"DISPATCHARR_API_KEY", "no longer required in XC-only mode (remove)"},
	{"DISPATCHARR_XC_USER", "use XC_USER instead"},
	{"DISPATCHARR_XC_PASSWORD", "use XC_PASSWORD instead"},
	{"STREAMCACHE_URL", "use SKIMMARR_URL instead (leave empty when using Dispatcharr + Skimmarr plugin)"},
	{"STREAMCACHE_DISPATCHARR_URL", "use XC_PLAYBACK_URL instead"},
	{"FETCH_AHEAD_COUNT", "use PREHYDRATE_COUNT instead"},
	{"PREFETCH_COUNT", "use PREHYDRATE_COUNT instead"},
	{"PREFETCH_DELAY", "removed (Skimmarr handles completion-gated prehydration via next_url)"},
	{"ENABLE_NFO", "removed (Emby scrapes TMDB/TVDB directly; only the activation S01E01 NFO is kept)"},
	{"GENERATE_NFO", "removed (Emby scrapes TMDB/TVDB directly)"},
	{"ACTIVE_SERIES_REFRESH_INTERVAL", "replaced by XC last_modified diffing (optional SERIES_FALLBACK_REFRESH_INTERVAL)"},
	{"DISPATCHARR_WORKERS", "removed in XC-only mode"},
	{"PAGE_WORKERS", "removed in XC-only mode"},
	{"PAGE_SIZE", "removed in XC-only mode"},
	{"DISPATCHARR_ORDERING", "removed in XC-only mode"},
	{"BATCH_SIZE", "removed (use --batch-size CLI flag for single-pass limits or AUTO_ACTIVATE_DAILY_LIMIT for gradual series growth)"},
	{"EMBY_PACE_DELAY", "removed (Emby pacing is governed by EMBY_BATCH_SIZE / EMBY_EPISODE_BATCH_SIZE and scan completion)"},
	{"EMBY_BATCH_IDLE_DELAY", "removed"},
}

// DetectDeprecatedEnvVars returns warning messages for any legacy v1 environment variables currently set.
func DetectDeprecatedEnvVars() []string {
	var warnings []string
	for _, item := range deprecatedEnvReplacements {
		if strings.TrimSpace(os.Getenv(item.name)) != "" {
			warnings = append(warnings, fmt.Sprintf("[Config] WARNING: Deprecated v1 env var %s is ignored in v2; %s.", item.name, item.hint))
		}
	}
	return warnings
}

// WarnDeprecatedEnvVars logs clear warnings for any legacy v1 environment variables present in the process environment.
func WarnDeprecatedEnvVars() {
	for _, w := range DetectDeprecatedEnvVars() {
		log.Println(w)
	}
}

func parseBoolEnv(name string) (bool, bool) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return false, false
	}
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return false, false
	}
	return v == "true" || v == "1" || v == "yes" || v == "enabled", true
}

func parseIntEnv(name string, minVal int) (int, bool) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, false
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < minVal {
		return 0, false
	}
	return n, true
}

func parseDurationEnv(name string, allowZero bool) (time.Duration, bool) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, false
	}
	if d, err := time.ParseDuration(raw); err == nil {
		if d > 0 || (allowZero && d == 0) {
			return d, true
		}
		return 0, false
	}
	if sec, err := strconv.Atoi(raw); err == nil {
		d := time.Duration(sec) * time.Second
		if d > 0 || (allowZero && d == 0) {
			return d, true
		}
	}
	return 0, false
}

func parseMonitorDelayEnv(name string, defaultSeconds int) (int, bool) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return 0, false
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, false
	}
	lower := strings.ToLower(trimmed)
	switch lower {
	case "default":
		return models.EmbyServerDefaultMonitorDelaySeconds, true
	case "0", "off", "none", "disabled":
		return 0, true
	}
	if n, err := strconv.Atoi(trimmed); err == nil && n >= 1 {
		return n, true
	}
	if d, err := time.ParseDuration(lower); err == nil && d >= time.Second {
		return int(d / time.Second), true
	}
	log.Printf("[Config] Warning: Ignoring invalid %s %q; keeping default (%ds).", name, raw, defaultSeconds)
	return 0, false
}

func parseShardCountEnv(name string) (int, bool) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return 0, false
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "auto") {
		return models.ShardCountAuto, true
	}
	switch strings.ToLower(trimmed) {
	case "0", "off", "none", "disabled", "false":
		return models.ShardCountDisabled, true
	}
	if n, err := strconv.Atoi(trimmed); err == nil && models.IsValidShardCount(n) {
		return n, true
	}
	log.Printf("[Config] Warning: Ignoring invalid %s %q (expected auto, 0/off, or power of 2 between 2 and %d); keeping default (auto).",
		name, raw, models.MaxShardCount)
	return 0, false
}

func parseShardMigrateWindowEnv(name string) (string, bool) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return "", false
	}
	trimmed := strings.TrimSpace(raw)
	if _, enabled, err := models.ParseTimeWindow(trimmed); err != nil {
		log.Printf("[Config] Warning: Ignoring invalid %s %q (%v); keeping default (%s).",
			name, raw, err, models.DefaultShardMigrateWindow)
		return "", false
	} else if !enabled {
		return "", true
	}
	return trimmed, true
}
