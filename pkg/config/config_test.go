package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadV2ConfigFromEnvironment(t *testing.T) {
	t.Setenv("XC_URL", "https://dp.example.com/")
	t.Setenv("XC_USER", "alice")
	t.Setenv("XC_PASSWORD", "secret123")
	t.Setenv("XC_PLAYBACK_URL", "http://dispatcharr:9191/")
	t.Setenv("XC_FETCH_BY_CATEGORY", "true")
	t.Setenv("XC_STRIP_LANGUAGE_TAGS", "false")
	t.Setenv("OUTPUT_DIR", "/custom/data/strm")
	t.Setenv("DB_PATH", "/custom/db/fencerr.db")
	t.Setenv("PORT", "9090")
	t.Setenv("ADMIN_TOKEN", "adm-tok")
	t.Setenv("SYNC_INTERVAL", "2h")
	t.Setenv("RECONCILE_CRON", "0 3 * * *")
	t.Setenv("EMBY_URL", "http://emby.example.com/")
	t.Setenv("EMBY_API_KEY", "emby-token-456")
	t.Setenv("EMBY_BATCH_SIZE", "75")
	t.Setenv("EMBY_EPISODE_BATCH_SIZE", "200")
	t.Setenv("EMBY_BATCH_COOLDOWN", "45s")
	t.Setenv("EMBY_MONITOR_DELAY_SECONDS", "10")
	t.Setenv("AUTO_ACTIVATE_DAILY_LIMIT", "25")
	t.Setenv("AUTO_ACTIVATE_BATCH_SIZE", "3")
	t.Setenv("AUTO_ACTIVATE_INTERVAL", "30m")
	t.Setenv("AUTO_ACTIVATE_ORDER", "rating")
	t.Setenv("AUTO_ACTIVATE_PACE_DELAY", "7")
	t.Setenv("AUTO_ACTIVATE_COOLDOWN", "45s")
	t.Setenv("AUTO_ACTIVATE_PAUSE_ON_PLAYBACK", "false")
	t.Setenv("SERIES_FALLBACK_REFRESH_INTERVAL", "24h")
	t.Setenv("SERIES_FALLBACK_REFRESH_BATCH", "15")
	t.Setenv("EMBY_PLAYBACK_HEAL", "false")
	t.Setenv("EMBY_HEAL_COOLDOWN", "15m")
	t.Setenv("EMBY_HARD_PURGE_ON_REPEAT_FAIL", "true")

	cfg := LoadConfig()

	if cfg.XCURL != "https://dp.example.com" {
		t.Errorf("XCURL = %q; want %q", cfg.XCURL, "https://dp.example.com")
	}
	if cfg.XCUser != "alice" || cfg.XCPassword != "secret123" {
		t.Errorf("Unexpected XC creds: %q / %q", cfg.XCUser, cfg.XCPassword)
	}
	if cfg.GetPlaybackBaseURL() != "http://dispatcharr:9191" {
		t.Errorf("GetPlaybackBaseURL() = %q; want %q", cfg.GetPlaybackBaseURL(), "http://dispatcharr:9191")
	}
	if !cfg.XCFetchByCategory || cfg.XCStripLanguageTags {
		t.Errorf("Unexpected XC flags: byCat=%v stripLang=%v", cfg.XCFetchByCategory, cfg.XCStripLanguageTags)
	}
	if cfg.Port != 9090 || cfg.AdminToken != "adm-tok" {
		t.Errorf("Unexpected server config: port=%d token=%q", cfg.Port, cfg.AdminToken)
	}
	if cfg.DBPath != "/custom/db/fencerr.db" || cfg.ResolveDBPath() != "/custom/db/fencerr.db" {
		t.Errorf("Unexpected DB path: %q / %q", cfg.DBPath, cfg.ResolveDBPath())
	}
	if cfg.SyncInterval != 2*time.Hour || cfg.ReconcileCron != "0 3 * * *" {
		t.Errorf("Unexpected schedules: sync=%v reconcileCron=%q", cfg.SyncInterval, cfg.ReconcileCron)
	}
	if cfg.EmbyURL != "http://emby.example.com" || cfg.EmbyBatchSize != 75 || cfg.EmbyEpisodeBatchSize != 200 ||
		cfg.EmbyBatchCooldown != 45*time.Second || cfg.EmbyMonitorDelaySeconds != 10 {
		t.Errorf("Unexpected Emby config: url=%q batch=%d epBatch=%d cooldown=%v monitorDelay=%d",
			cfg.EmbyURL, cfg.EmbyBatchSize, cfg.EmbyEpisodeBatchSize, cfg.EmbyBatchCooldown, cfg.EmbyMonitorDelaySeconds)
	}
	if cfg.AutoActivateDailyLimit != 25 || cfg.AutoActivateBatchSize != 3 ||
		cfg.AutoActivateInterval != 30*time.Minute || cfg.AutoActivateOrder != "rating" ||
		cfg.AutoActivatePaceDelay != 7*time.Second || cfg.AutoActivateCooldown != 45*time.Second ||
		cfg.AutoActivatePauseOnPlayback {
		t.Errorf("Unexpected auto-activate config: %+v", cfg)
	}
	if cfg.SeriesFallbackRefreshInterval != 24*time.Hour || cfg.SeriesFallbackRefreshBatch != 15 {
		t.Errorf("Unexpected fallback refresh config: %v / %d", cfg.SeriesFallbackRefreshInterval, cfg.SeriesFallbackRefreshBatch)
	}
	if cfg.EmbyPlaybackHeal || cfg.EmbyHealCooldown != 15*time.Minute || !cfg.EmbyHardPurgeOnRepeatFail {
		t.Errorf("Unexpected Emby heal config: heal=%v cd=%v hard=%v", cfg.EmbyPlaybackHeal, cfg.EmbyHealCooldown, cfg.EmbyHardPurgeOnRepeatFail)
	}
}

func TestSkimmarrPrehydrateDefaults(t *testing.T) {
	// 1. Without SKIMMARR_URL -> PrehydrateCount defaults to 0
	cfgNoSkim := LoadConfig()
	if cfgNoSkim.SkimmarrURL != "" || cfgNoSkim.PrehydrateCount != 0 {
		t.Errorf("Expected empty SkimmarrURL and PrehydrateCount=0, got %q / %d", cfgNoSkim.SkimmarrURL, cfgNoSkim.PrehydrateCount)
	}

	// 2. With SKIMMARR_URL and no PREHYDRATE_COUNT -> auto-defaults to 1
	t.Setenv("SKIMMARR_URL", "http://skimmarr:8080/")
	cfgWithSkim := LoadConfig()
	if cfgWithSkim.SkimmarrURL != "http://skimmarr:8080" || cfgWithSkim.PrehydrateCount != 1 {
		t.Errorf("Expected SkimmarrURL normalized & PrehydrateCount=1, got %q / %d", cfgWithSkim.SkimmarrURL, cfgWithSkim.PrehydrateCount)
	}

	// 3. Explicit PREHYDRATE_COUNT=0 overrides auto-default
	t.Setenv("PREHYDRATE_COUNT", "0")
	cfgZero := LoadConfig()
	if cfgZero.PrehydrateCount != 0 {
		t.Errorf("Expected explicit PREHYDRATE_COUNT=0, got %d", cfgZero.PrehydrateCount)
	}

	// 4. Explicit PREHYDRATE_COUNT=3
	t.Setenv("PREHYDRATE_COUNT", "3")
	cfgThree := LoadConfig()
	if cfgThree.PrehydrateCount != 3 {
		t.Errorf("Expected explicit PREHYDRATE_COUNT=3, got %d", cfgThree.PrehydrateCount)
	}
}

func TestURLPortNormalizationAndDBPathResolution(t *testing.T) {
	t.Setenv("PORT", "9199")
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{"http://fencerr/", "http://fencerr"},
		{"https://fencerr.example.com/", "https://fencerr.example.com"},
		{"http://192.168.1.50:9199/", "http://192.168.1.50:9199"},
		{"https://media.example.com/fencerr/", "https://media.example.com/fencerr"},
	} {
		t.Setenv("URL", tc.raw)
		cfg := LoadConfig()
		if cfg.URL != tc.want {
			t.Errorf("LoadConfig(URL=%q, PORT=9199).URL = %q; want %q", tc.raw, cfg.URL, tc.want)
		}
	}
	t.Setenv("URL", "")
	if cfgDefault := LoadConfig(); cfgDefault.URL != "http://localhost:9199" {
		t.Errorf("LoadConfig(URL='', PORT=9199).URL = %q; want http://localhost:9199", cfgDefault.URL)
	}

	t.Setenv("OUTPUT_DIR", t.TempDir())
	cfg2 := LoadConfig()
	gotDB := cfg2.ResolveDBPath()
	if filepath.Base(gotDB) != "fencerr.db" {
		t.Errorf("ResolveDBPath() basename = %q; want fencerr.db", filepath.Base(gotDB))
	}
}

func TestAdultContentDefaultsAndParsing(t *testing.T) {
	cfgDefault := DefaultConfig()
	if !cfgDefault.IsAdultContentDisabled() {
		t.Fatalf("Default IsAdultContentDisabled() should be true")
	}
	if cfgDefault.EmbyBatchSize != 50 || cfgDefault.EmbyBatchCooldown != 30*time.Second || cfgDefault.EmbyMonitorDelaySeconds != 10 {
		t.Fatalf("Unexpected Emby defaults: batch=%d cooldown=%v monitorDelay=%d",
			cfgDefault.EmbyBatchSize, cfgDefault.EmbyBatchCooldown, cfgDefault.EmbyMonitorDelaySeconds)
	}

	t.Setenv("ADULT_CONTENT", "enabled")
	t.Setenv("ADULT_GROUP_FILTER", "18+, Mature , XXX ")
	cfg := LoadConfig()
	if cfg.IsAdultContentDisabled() {
		t.Errorf("Expected IsAdultContentDisabled() = false when enabled")
	}
	if len(cfg.AdultGroupFilter) != 3 || cfg.AdultGroupFilter[1] != "mature" {
		t.Errorf("Unexpected AdultGroupFilter: %v", cfg.AdultGroupFilter)
	}
}

func TestDetectDeprecatedEnvVars(t *testing.T) {
	t.Setenv("DISPATCHARR_API_KEY", "legacy-key")
	t.Setenv("STREAMCACHE_URL", "http://streamcache:8080")

	warnings := DetectDeprecatedEnvVars()
	if len(warnings) != 2 {
		t.Fatalf("Expected 2 deprecation warnings, got %d: %v", len(warnings), warnings)
	}
	joined := strings.Join(warnings, "\n")
	if !strings.Contains(joined, "DISPATCHARR_API_KEY") || !strings.Contains(joined, "SKIMMARR_URL") {
		t.Errorf("Warnings missing expected hints: %s", joined)
	}
}

func unsetEnvForTest(t *testing.T, key string) {
	t.Helper()
	prev, had := os.LookupEnv(key)
	_ = os.Unsetenv(key)
	t.Cleanup(func() {
		if had {
			_ = os.Setenv(key, prev)
		} else {
			_ = os.Unsetenv(key)
		}
	})
}

func TestIngestOrderAndAutoActivateInheritance(t *testing.T) {
	// 1. Unset INGEST_ORDER -> default "recent,year,rating", AutoActivateOrder inherits
	unsetEnvForTest(t, "INGEST_ORDER")
	unsetEnvForTest(t, "AUTO_ACTIVATE_ORDER")
	cfg := LoadConfig()
	if cfg.IngestOrder != "recent,year,rating" {
		t.Fatalf("unset INGEST_ORDER = %q; want 'recent,year,rating'", cfg.IngestOrder)
	}
	if cfg.AutoActivateOrder != "" || cfg.EffectiveAutoActivateOrder() != "recent,year,rating" {
		t.Fatalf("expected AutoActivateOrder to inherit default, got raw=%q eff=%q", cfg.AutoActivateOrder, cfg.EffectiveAutoActivateOrder())
	}

	// 2. Explicitly empty INGEST_ORDER="" -> provider listing order ("")
	t.Setenv("INGEST_ORDER", "")
	cfg = LoadConfig()
	if cfg.IngestOrder != "" || cfg.EffectiveAutoActivateOrder() != "" {
		t.Fatalf("empty INGEST_ORDER = %q (eff=%q); want empty provider order", cfg.IngestOrder, cfg.EffectiveAutoActivateOrder())
	}

	// 3. "none" / "provider" -> provider listing order ("")
	for _, dis := range []string{"none", "provider"} {
		t.Setenv("INGEST_ORDER", dis)
		cfg = LoadConfig()
		if cfg.IngestOrder != "" {
			t.Errorf("INGEST_ORDER=%q -> %q; want empty", dis, cfg.IngestOrder)
		}
	}

	// 4. Custom CSV normalization & dedup & invalid token stripping
	t.Setenv("INGEST_ORDER", " year , RATING , year , bogus ")
	cfg = LoadConfig()
	if cfg.IngestOrder != "year,rating" {
		t.Fatalf("normalized INGEST_ORDER = %q; want 'year,rating'", cfg.IngestOrder)
	}
	if cfg.EffectiveAutoActivateOrder() != "year,rating" {
		t.Fatalf("EffectiveAutoActivateOrder() = %q; want 'year,rating'", cfg.EffectiveAutoActivateOrder())
	}

	// 5. Invalid-only non-empty value keeps default
	t.Setenv("INGEST_ORDER", "bogus_only")
	cfg = LoadConfig()
	if cfg.IngestOrder != "recent,year,rating" {
		t.Fatalf("invalid-only INGEST_ORDER = %q; want default 'recent,year,rating'", cfg.IngestOrder)
	}

	// 6. AUTO_ACTIVATE_ORDER overrides INGEST_ORDER, including "none" -> "provider"
	t.Setenv("INGEST_ORDER", "year,rating")
	t.Setenv("AUTO_ACTIVATE_ORDER", "alphabetical,year")
	cfg = LoadConfig()
	if cfg.AutoActivateOrder != "alphabetical,year" || cfg.EffectiveAutoActivateOrder() != "alphabetical,year" {
		t.Fatalf("AUTO_ACTIVATE_ORDER override failed: raw=%q eff=%q", cfg.AutoActivateOrder, cfg.EffectiveAutoActivateOrder())
	}

	t.Setenv("AUTO_ACTIVATE_ORDER", "none")
	cfg = LoadConfig()
	if cfg.AutoActivateOrder != "provider" || cfg.EffectiveAutoActivateOrder() != "provider" {
		t.Fatalf("AUTO_ACTIVATE_ORDER='none' override failed: raw=%q eff=%q", cfg.AutoActivateOrder, cfg.EffectiveAutoActivateOrder())
	}

	t.Setenv("AUTO_ACTIVATE_ORDER", "")
	cfg = LoadConfig()
	if cfg.AutoActivateOrder != "" || cfg.EffectiveAutoActivateOrder() != "year,rating" {
		t.Fatalf("empty AUTO_ACTIVATE_ORDER should inherit INGEST_ORDER: raw=%q eff=%q", cfg.AutoActivateOrder, cfg.EffectiveAutoActivateOrder())
	}
}

func TestEmbyMonitorDelaySecondsParsing(t *testing.T) {
	unsetEnvForTest(t, "EMBY_MONITOR_DELAY_SECONDS")
	if got := LoadConfig().EmbyMonitorDelaySeconds; got != 10 {
		t.Fatalf("unset EMBY_MONITOR_DELAY_SECONDS = %d; want default 10", got)
	}

	for _, val := range []string{"default", "DEFAULT", " default "} {
		t.Setenv("EMBY_MONITOR_DELAY_SECONDS", val)
		if got := LoadConfig().EmbyMonitorDelaySeconds; got != 90 {
			t.Errorf("EMBY_MONITOR_DELAY_SECONDS=%q = %d; want 90", val, got)
		}
	}

	for _, val := range []string{"0", "off", "none", "disabled"} {
		t.Setenv("EMBY_MONITOR_DELAY_SECONDS", val)
		if got := LoadConfig().EmbyMonitorDelaySeconds; got != 0 {
			t.Errorf("EMBY_MONITOR_DELAY_SECONDS=%q = %d; want 0 (unmanaged)", val, got)
		}
	}

	t.Setenv("EMBY_MONITOR_DELAY_SECONDS", "15")
	if got := LoadConfig().EmbyMonitorDelaySeconds; got != 15 {
		t.Errorf("EMBY_MONITOR_DELAY_SECONDS=15 = %d; want 15", got)
	}

	t.Setenv("EMBY_MONITOR_DELAY_SECONDS", "20s")
	if got := LoadConfig().EmbyMonitorDelaySeconds; got != 20 {
		t.Errorf("EMBY_MONITOR_DELAY_SECONDS=20s = %d; want 20", got)
	}

	t.Setenv("EMBY_MONITOR_DELAY_SECONDS", "bogus")
	if got := LoadConfig().EmbyMonitorDelaySeconds; got != 10 {
		t.Errorf("invalid EMBY_MONITOR_DELAY_SECONDS = %d; want fallback default 10", got)
	}
}

func TestShardingConfigParsing(t *testing.T) {
	unsetEnvForTest(t, "SHARD_COUNT")
	unsetEnvForTest(t, "SHARD_MIGRATE_WINDOW")
	cfg := LoadConfig()
	if cfg.ShardCount != -1 {
		t.Errorf("default ShardCount = %d; want -1 (auto)", cfg.ShardCount)
	}
	if cfg.ShardCountExplicit {
		t.Errorf("default ShardCountExplicit = true; want false")
	}
	if cfg.ShardMigrateWindow != "02:00-05:00" {
		t.Errorf("default ShardMigrateWindow = %q; want 02:00-05:00", cfg.ShardMigrateWindow)
	}

	for _, off := range []string{"0", "off", "NONE", "disabled"} {
		t.Setenv("SHARD_COUNT", off)
		loaded := LoadConfig()
		if loaded.ShardCount != 0 || !loaded.ShardCountExplicit {
			t.Errorf("SHARD_COUNT=%q = (%d, explicit=%v); want (0, true)", off, loaded.ShardCount, loaded.ShardCountExplicit)
		}
	}

	for _, val := range []string{"16", "32", "64"} {
		t.Setenv("SHARD_COUNT", val)
		got := LoadConfig().ShardCount
		if (val == "16" && got != 16) || (val == "32" && got != 32) || (val == "64" && got != 64) {
			t.Errorf("SHARD_COUNT=%q = %d", val, got)
		}
	}

	for _, bad := range []string{"15", "24", "1", "512", "bogus"} {
		t.Setenv("SHARD_COUNT", bad)
		if got := LoadConfig().ShardCount; got != -1 {
			t.Errorf("invalid SHARD_COUNT=%q = %d; want fallback -1 (auto)", bad, got)
		}
	}

	t.Setenv("SHARD_COUNT", "auto")
	t.Setenv("SHARD_MIGRATE_WINDOW", "01:30-04:30")
	if got := LoadConfig().ShardMigrateWindow; got != "01:30-04:30" {
		t.Errorf("SHARD_MIGRATE_WINDOW=01:30-04:30 -> %q", got)
	}

	t.Setenv("SHARD_MIGRATE_WINDOW", "off")
	if got := LoadConfig().ShardMigrateWindow; got != "" {
		t.Errorf("SHARD_MIGRATE_WINDOW=off -> %q; want empty", got)
	}

	t.Setenv("SHARD_MIGRATE_WINDOW", "invalid")
	if got := LoadConfig().ShardMigrateWindow; got != "02:00-05:00" {
		t.Errorf("invalid SHARD_MIGRATE_WINDOW -> %q; want default 02:00-05:00", got)
	}
}
