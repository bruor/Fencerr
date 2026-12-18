# Fencerr Architecture, Safety & Migration Reference

This document records Fencerr's v2 XC-first design principles, Emby self-healing mechanics, XC server & companion-plugin safety constraints, security invariants, and v1 (`dp2strm`) upgrade internals for maintainers and coding agents.

---

## 1. v2 XC-First Design Principles

Fencerr (`module dp2strm`) is a single CGO-free Go binary (`modernc.org/sqlite` backed by `fencerr.db`) paired with an optional standalone Dispatcharr companion plugin (`integrations/dispatcharr/`).

- **Pure Xtream Codes (`player_api.php`) Catalog & Playback:** Fetches categories, VOD movies, and series directly from `XC_URL` (`XC_USER`, `XC_PASSWORD`), optionally category-by-category (`XC_FETCH_BY_CATEGORY=true`). Requires zero Dispatcharr Admin REST API keys or page-scraping workers.
- **Extensionless `.strm` Links + `302 Found` Proxy:** Emits `/play/movie/<id>[/<variant>]` and `/play/series/<id>/<season>/<episode>` URLs inside `.strm` files, resolving live upstream URLs dynamically from SQLite + current config (`resolveVariantURL`) at playback time so host/credential changes apply immediately without rewriting `.strm` files on disk.
- **Unified Two-Topology Routing:**
  - **Topology A (Dispatcharr + Optional Skimmarr Plugin):** `XC_URL` points at Dispatcharr and `SKIMMARR_URL` is left empty. Fencerr issues direct `302` redirects to Dispatcharr's XC endpoints (`/movie/...`, `/series/...`), letting Dispatcharr's Skimmarr plugin handle VOD caching, Redis session tracking, stream-limit enforcement, and failover.
  - **Topology B (Direct XC + Standalone Skimmarr):** `XC_URL` points at the upstream XC provider and `SKIMMARR_URL` is set (e.g. `http://skimmarr:8080`). Fencerr wraps redirects to `<SKIMMARR_URL>/stream?url=<escaped_xc_url>&user=<XC_USER>&next_url=...`, attaching up to `PREHYDRATE_COUNT` upcoming episodes for completion-gated prehydration plus optional flat VOD metadata hints (`media_type`, `title`, `year`, `season`, `episode`, `series_id`, `quality`, and aligned `next_ep` coordinates).

---

## 2. Zero-Bloat Disk Layout & Two-Pass Series Activation

- **Zero-Bloat & Zero-Churn Disk Layout:** Fencerr never generates `movie.nfo`, `tvshow.nfo`, episode `.nfo` files, or downloaded posters/fanart. Folder names embed `[tmdbid=...]` / `[imdbid=...]` tags so Emby scrapes metadata natively. `WriteSTRMFileDetailed` and `writeNFOData` skip rewriting and skip `os.Chtimes` when file contents are unchanged so Linux `inotify` (`IN_ATTRIB`) watchers are never flooded.
- **Pass-1 Staging (`WriteSeriesShell`):** Newly discovered TV series receive only a minimal `Season 01/<Show> - S01E01.strm` placeholder and a temporary S01E01 instruction `.nfo` titled `▶ Play Episode 1 to Load Full Series`.
- **Pass-2 Activation (`ResolveSeriesStreamVariants` + `waitForSeriesActivation`):**
  - Playing Episode 1 (VIP priority, coalesced via singleflight `activeSeries[seriesID]`) or gradual drip auto-activation calls `get_series_info` once, saves all episode variants to `stream_variants`, immediately unblocks the `302` playback redirect, and asynchronously removes the temporary S01E01 `.nfo` and writes real season/episode `.strm` files. VIP activation triggers `TriggerTargetedEmbySeriesRefresh`; drip auto-activation batches refresh stale `S01E01` placeholder metadata via `RefreshStaleActivationPlaceholders` once the Emby library sync completes (even for 1-episode series), and `ReconcileDiskState` cleans stray `.nfo` files and gently paces Season 1 placeholder refreshes on any previously activated shows still stuck with placeholder copy.
  - Targeted VIP refresh (`TriggerTargetedEmbySeriesRefresh`) resolves the Emby series ID, waits for playback via `WaitForPlaybackSessionTarget` (matching `SeriesId`, folder path, provider IDs, or exact/year-stripped title), notifies Emby via `NotifyMediaUpdated` (`POST /Library/Media/Updated`, which Emby requires alongside `EnableRealtimeMonitor=true` for near-real-time episode file discovery), scans via `ScanItemByID` (`Recursive=true`, `MetadataRefreshMode=Default`, `ReplaceAllMetadata=false`), clears S01E01 placeholder metadata via `RefreshSeriesEpisodes` (`Recursive=false`, `FullRefresh`, `ReplaceAllMetadata=true`), and lets `WaitForSeriesEpisodesIndexed` extend and hold the VIP lock behind any active un-cancellable `VirtualFolders` refresh before nudging `ScanItemByID` once clear.
  - **Lightweight `update_episodes` Path:** Activated-series episode drops NEVER run recursive `FullRefresh&ReplaceAllMetadata=true` across existing episodes or wait `ACTIVATION_REFRESH_DELAY`. When `EnableRealtimeMonitor=true` on the TV library, `TriggerEmbyEpisodeUpdateRefresh` notifies only the newly created episode `.strm` subpaths via `NotifySeriesSubpathsUpdated` (coalescing to Season folders when >50 files); when RTM is disabled, it calls `ScanItemByID` (`Default` mode).
  - **0-Episode Backoff:** If upstream returns `0` episodes for a series, Fencerr preserves the placeholder and applies a **7-day backoff** (`activation_retry_after`) before retrying.

---

## 3. Global Queue Prioritization (`INGEST_ORDER`), Drip Auto-Activation & `last_modified` Episode Diffing

- **Global Queue Ordering (`INGEST_ORDER`):** Strict queue tier ordering is `PriorityVIP (100) > PriorityReconcile (50) > PriorityAiring (30) > PriorityBatch (10) > PriorityAutoActivate (5)`. Within each tier, `INGEST_ORDER` defaults to `recent,year,rating` (CSV subset/permutation of `recent`, `year`, `rating`; explicitly empty `""` or `none`/`provider` falls back to upstream XC listing order). Applies globally to Pass-1 catalog staging (`StageCatalog`), disk reconciliation (`ReconcileDiskState`), episode updates (`update_episodes`), rediscovery, and drip auto-activation (`EffectiveAutoActivateOrder`, optionally overridden via `AUTO_ACTIVATE_ORDER` including `alphabetical`). Standard XC timestamps (`added` for movies, `last_modified` for series), release `year`, and `rating` are bit-packed into `sync_queue.sort_key` and indexed (`priority DESC, sort_key DESC, id ASC`) so workers pull highest-ranked items live while staging runs, and `PriorityReconcile` (`50`) alternates 1-for-1 between top-ranked movies and series (only `PriorityVIP = 100` bypasses round-robin). Startup normalizes any legacy queued non-VIP `activate` priorities down to `PriorityAutoActivate (5)` and refreshes `sort_key` on existing pending queue tasks when settings change.
- **Drip Auto-Activation (`worker.go`, `activator.go`):** When `AUTO_ACTIVATE_DAILY_LIMIT > 0`, `EnqueueDripBatch` runs strictly as an idle background job—deferring whenever catalog staging is active or any higher-priority (`> PriorityAutoActivate`) or pending drip tasks remain queued—so unactivated shows activate only once ingestion/updates complete. Activation order uses `EffectiveAutoActivateOrder()` (`AUTO_ACTIVATE_ORDER` if set, else global `INGEST_ORDER`), constrained by `AUTO_ACTIVATE_BATCH_SIZE`, `AUTO_ACTIVATE_INTERVAL`, `AUTO_ACTIVATE_PACE_DELAY`, and `AUTO_ACTIVATE_COOLDOWN`.
- **Active-Viewer Yield:** When `AUTO_ACTIVATE_PAUSE_ON_PLAYBACK=true` and Emby reports active playback sessions, background drip tasks pause and requeue (`15s` check loop) so upstream connections stay free for viewers.
- **`last_modified` Delta Sync & 24h TTL Recheck Guard:** `StageCatalog` tracks each series' upstream `last_modified` stamp and only queues `update_episodes` when it increases. If upstream bumped `last_modified` while Dispatcharr's 24-hour episode cache still returned the old episode list, Fencerr stores the new `last_modified` stamp and sets `pending_recheck_after` to `prevLastRefreshed + 24h` so intermediate syncs stay silent and recheck once the TTL expires. An optional `SERIES_FALLBACK_REFRESH_INTERVAL` provides rolling periodic checks when desired.
- **Adaptive Single-Shard Batch Ingestion & Telemetry:** `DiscoverLibraries` detects each library's Emby `ItemId`, `Guid`, full `Locations` list, `EnableRealtimeMonitor` flag, and Emby's global `LibraryMonitorDelaySeconds` (`GET /System/Configuration`, with `EMBY_MONITOR_DELAY_SECONDS` defaulting to `10` for `.strm` responsiveness, `=default` restoring Emby's built-in `90s` default, and `=0` leaving Emby unmanaged, all via raw-map `json.Number` round-trip). `InitializeSharding` resolves `SHARD_COUNT` (`auto` -> `16`/`32`/`64` from local Linux `fs.inotify.max_user_instances` with 2-Emby-server headroom and SQLite `active_shard_count` persistence, or explicit `0`/`16`/`32`/`64` override for remote Emby hosts or expansion), creates `<OUTPUT_DIR>/Movie Shards/00..N-1` and `TV Shards/00..N-1`, registers missing shard `Locations` on Emby via `POST /Library/VirtualFolders/Paths` (`RefreshLibrary=false`), and backfills pending unwritten queue tasks (`BackfillUnwrittenQueueShards`) while leaving existing legacy folders in place (`""`). `embyWorkerLoop` and `RunOnce` use anchor-first single-shard batching (`PopNextTaskForBatch` indexed by `(status, priority DESC, item_type, shard, sort_key DESC, id ASC)`): the #1 global item sets the batch's `(item_type, shard)`, and remaining batch slots drain strictly from that single shard so Emby only walks ~`1/SHARD_COUNT` of the library per batch. When RTM is active, Fencerr waits closed-loop on `VirtualFolders.RefreshProgress`, `TotalRecordCount` delta, and `HasItemAtShardPath` (inspecting `MediaSources` and child `Episodes` for merged/auto-grouped Emby items, excluding migrated folders from `batchSample` and gating early sample exits behind `effectiveMonitorDelay`), with automatic fallback to `TriggerLibraryRefresh` (`POST /Items/{libraryID}/Refresh`) if RTM does not trigger within `monitorDelay + 60s` grace; when RTM is disabled, Fencerr triggers `TriggerLibraryRefresh` directly. Completed batches rest `EMBY_BATCH_COOLDOWN` (`30s`), expose Emby & sharding telemetry on `/status`, and exclude VIP-interrupted scans from `avgScanDuration`.
- **Playback-Gated Overnight Copy-First Resharding (`pkg/syncer/reshard.go`):** During `SHARD_MIGRATE_WINDOW` (default `02:00-05:00` in `TZ`, `off` to disable), whenever the queue has no higher-priority work and Emby reports **zero** active playback sessions (`!HasActivePlayback`), Fencerr reshard batches copy local `.strm` files (plus `S01E01` NFO for unactivated series; zero XC API calls and unactivated legacy series activated during daytime stay in-place until moved overnight) into one target shard per batch, wait for Emby verification via `HasItemAtShardPath`, and record `legacy_path` in SQLite. Immediately after the migration window closes (still gated on zero active playback, within `PostWindowCleanupGrace = 60m`, or immediately if all copy candidates finish early), `flushPendingLegacyCleanup` verifies each target shard folder contains `.strm` content on disk and deletes verified legacy folders in one coalesced bulk sweep per library. Power-of-2 shard counts (`16 -> 32 -> 64`) keep 50% of already-sharded items in place and reorg the remaining 50% through the same copy-first pipeline.

---

## 4. Two-Layer Emby Stale-Metadata & Playback Self-Healing (`pkg/emby/healer.go`)

- **Layer 1 (Proactive):** When a movie or activated episode stream URL or container extension shifts upstream, `InvalidateItem` touches the `.strm` mtime and—when the item is already indexed in Emby—sends an Emby directory `Modified` notification and triggers a single-item `FullRefresh` (`RefreshItemByID`, `Recursive=false`). Unindexed folders skip `NotifyMediaUpdated` to avoid triggering Emby root-library scans. After series activation completes, `VerifyActivationMetadata` inspects Season 1 in Emby and forces an item refresh if residual placeholder title/overview wording (`IsActivationPlaceholderTitle` / `IsActivationPlaceholderOverview`) or a short bumper runtime (`<= 15s`) remains cached.
- **Layer 2 (Reactive):** After any non-`HEAD` `/play/` redirect, `ObservePlayback` watches Emby sessions for ~`18s` (polling every `1s`; clearing counters if playback advances `>= 3s`, matching file paths, folder paths, provider IDs, or exact/year-stripped titles). Healing is suppressed while a VIP activation is actively in progress for that series (`SetSkipHealFunc` / `IsSeriesVIPActivationInProgress`). Failures corroborated by empty `MediaSources`/`MediaStreams`, container extension mismatch, residual placeholder/bumper metadata, rapid retry bursts (`>= 2` hits in `15s` with no progress), or recent Emby FFmpeg failure logs trigger:
  1. Upstream XC URL refresh,
  2. Cooldown-guarded (`EMBY_HEAL_COOLDOWN`) **Soft Heal** (touch `.strm` + Emby `Modified` + single-item `FullRefresh`),
  3. Opt-in **Hard Purge** (`EMBY_HARD_PURGE_ON_REPEAT_FAIL=true`) if a prior Soft Heal already failed and an upstream probe returns HTTP `200`/`206` (temporarily moves `.strm` aside, notifies `Deleted`, waits `3s`, restores + notifies `Created` + refreshes item).

---

## 5. XC Server & Companion Plugin Safety Guidelines

> **Mandatory Reference:** Read and preserve these rules before modifying XC catalog polling, drip activation pacing, deletion logic, or the Dispatcharr companion plugin. They protect both Dispatcharr instances and upstream IPTV providers from rate limits, connection storms, and false deletions.

1. **Never Bulk-Poll `get_series_info`:** Do not enumerate episodes for unactivated series in tight or unbounded loops during catalog staging. Keep Pass-1 lightweight (`get_vod_streams` / `get_series`), require explicit playback or gated drip activation (`AUTO_ACTIVATE_PACE_DELAY`, `AUTO_ACTIVATE_DAILY_LIMIT`, `AUTO_ACTIVATE_BATCH_SIZE`, `AUTO_ACTIVATE_PAUSE_ON_PLAYBACK`, 7-day backoff on 0-episode shows) before calling `get_series_info`.
2. **Respect HTTP `429` Circuit Breakers & Safe Deletion Gates:**
   - Keep `CIRCUIT_BREAKER_ENABLED=true` behavior intact: an HTTP `429` immediately trips the circuit breaker and halts further XC requests for the current pass.
   - Never run disappeared-item soft/hard deletion if the catalog fetch was incomplete or if the circuit breaker tripped (`movieFetchComplete` / `seriesFetchComplete` guards + `MASS_DELETE_GUARDRAIL_PCT` + `RETENTION_GRACE_DAYS`).
3. **Diff-Driven Episode Updates Only:** Activated series must rely on `last_modified` change detection (plus the 24h TTL recheck guard and explicit opt-in `SERIES_FALLBACK_REFRESH_INTERVAL`) rather than periodically re-fetching every active show.
4. **Companion Plugin (`integrations/dispatcharr/`) Zero-Background-Polling Invariant:**
   - The plugin must **never** spawn background refresh threads, Celery sweeps, or periodic upstream XC calls.
   - On `xc_get_series` / `xc_get_series_info`, read timestamps strictly from local Dispatcharr DB rows (`M3USeriesRelation.custom_properties["basic_data"]["last_modified"]`), chunked safely (`RELATION_QUERY_CHUNK_SIZE = 2000`) and bounded by `MAX_FUTURE_SKEW_SECS = 86400` (`24h` clock-skew guard).
   - Bypass Dispatcharr's 24h `last_episode_refresh` cache **only once per update** during an actual client `get_series_info` request when `upstream_ts > max(last_episode_refresh, _fencerr_refreshed_last_modified)`, and record `_fencerr_refreshed_last_modified` immediately afterward.
   - When updating plugin hooks or manifests, check upstream Dispatcharr [`Plugins.md`](https://github.com/Dispatcharr/Dispatcharr/blob/main/Plugins.md) for current `manifest_version: 2` capabilities and hook signatures.
5. **Credential Hygiene & Admin Auth:** Always redact XC URLs/credentials via `xc.RedactURL` before writing logs or surfacing `/debug/logs`. Keep `/sync`, `/stage`, `/status`, `/debug/logs`, `/debug/queue`, and `/debug/pprof/*` protected behind `requireAdminAuth` (`ADMIN_TOKEN` via `X-Admin-Token` or `Authorization: Bearer` using constant-time comparison), while `/healthz` and `/play/*` stay open for container healthchecks and Emby playback.

---

## 6. Upgrading from v1 (`dp2strm` → Fencerr v2)

Existing v1 (`dp2strm`) deployments upgrade automatically on first v2 startup (`pkg/db/db.go` & `pkg/db/migrations.go`):

1. **Database Rename (`MigrateLegacyDBFile`):** When `DB_PATH` resolves to a filename `fencerr.db` (default `/data/db/fencerr.db` if `/data/db` exists, else `<OUTPUT_DIR>/fencerr.db`) and a sibling `dp2strm.db` exists without `fencerr.db`, Fencerr checkpoints the WAL (`PRAGMA wal_checkpoint(TRUNCATE);`), removes stale `-wal`/`-shm` sidecars, and renames `dp2strm.db` → `fencerr.db`.
2. **In-Place v1 → v2 Schema Migration (`migrateV1ToV2`):**
   - Adds new v2 metadata/recheck columns to `movie_state` and `series_state`.
   - Deduplicates historical state rows (preserving `is_activated = 1` on winning rows) and migrates `soft_deleted_items` into `movie_state.deleted_at` / `series_state.deleted_at` before dropping `soft_deleted_items` and `removal_audit`.
   - Updates legacy `sync_queue` `pass1` actions to `write_movie` / `write_series_shell` and drops obsolete v1 columns (`status`, `next_episode_air_date`, `dispatcharr_updated_at`, `last_tapped_at`).
   - Clears stale v1 `/proxy/vod/` targets from `stream_variants` and resets `last_modified = 0` on affected activated series so the first XC staging pass refreshes clean stream URLs automatically.
3. **Deprecated v1 Environment Variables (`DetectDeprecatedEnvVars`):** Legacy v1 env vars are ignored in v2 with startup log warnings:

| Removed v1 Variable | v2 Replacement / Notes |
| :--- | :--- |
| `DISPATCHARR_URL` | Use `XC_URL` |
| `DISPATCHARR_XC_USER` / `DISPATCHARR_XC_PASSWORD` | Use `XC_USER` / `XC_PASSWORD` |
| `DISPATCHARR_API_KEY`, `DISPATCHARR_WORKERS`, `PAGE_WORKERS`, `PAGE_SIZE`, `DISPATCHARR_ORDERING` | Removed (no Dispatcharr Admin REST API or page scraping in v2) |
| `STREAMCACHE_URL` | Use `SKIMMARR_URL` (leave empty for Dispatcharr + Skimmarr plugin) |
| `STREAMCACHE_DISPATCHARR_URL` | Use `XC_PLAYBACK_URL` |
| `FETCH_AHEAD_COUNT`, `PREFETCH_COUNT` | Use `PREHYDRATE_COUNT` |
| `PREFETCH_DELAY` | Removed (Skimmarr handles completion-gated prehydration via `next_url`) |
| `ENABLE_NFO`, `GENERATE_NFO` | Removed (Emby scrapes TMDB/TVDB; only the S01E01 activation `.nfo` remains) |
| `ACTIVE_SERIES_REFRESH_INTERVAL` | Replaced by `last_modified` diffing + optional `SERIES_FALLBACK_REFRESH_INTERVAL` |
| `BATCH_SIZE` | Use `--batch-size` CLI flag with `--sync-once` or `AUTO_ACTIVATE_DAILY_LIMIT` |
| `EMBY_PACE_DELAY`, `EMBY_BATCH_IDLE_DELAY` | Replaced by `EMBY_BATCH_SIZE` / `EMBY_EPISODE_BATCH_SIZE` scan batching |
