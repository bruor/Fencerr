# Fencerr (`dp2strm` v2)

Fencerr is a lightweight, high-performance **XC-first** VOD and TV series `.strm` bridge written in Go (`CGO_ENABLED=0`) with embedded SQLite state (`fencerr.db`). It exposes huge Xtream Codes (XC) or Dispatcharr VOD libraries to **Emby** immediately without hammering your provider or crashing Emby's metadata indexer.

---

## Core Architecture (v2 XC-First)

1. **Pure Xtream Codes Catalog & Playback (Zero Admin API Key Required):**
   - Fetches movies and series directly from any XC-compatible endpoint (`player_api.php`) using `XC_URL`, `XC_USER`, and `XC_PASSWORD` (no Dispatcharr Admin API key or pagination scraping needed).
   - Emits extensionless Emby `.strm` links pointing to Fencerr's local HTTP `302 Found` redirect router (`/play/movie/...`, `/play/series/...`).
   - Supports **two deployment topologies** natively:
     - **Topology A (Dispatcharr + Skimmarr Plugin):** Point `XC_URL` at Dispatcharr and leave `SKIMMARR_URL` empty. Fencerr issues `302` redirects to Dispatcharr's XC endpoints (`/movie/...`, `/series/...`), and the Skimmarr plugin inside Dispatcharr tracks users/sessions and handles provider failover.
     - **Topology B (Direct XC + Standalone Skimmarr):** Point `XC_URL` at your XC provider and set `SKIMMARR_URL=http://skimmarr:8080`. Fencerr wraps redirects to `<SKIMMARR_URL>/stream?url=<escaped_xc_url>&user=<XC_USER>&next_url=...` with sequential episode prehydration (`PREHYDRATE_COUNT`).
2. **Zero-Bloat Disk Output & Friendly Series Activation:**
   - **No content NFOs or downloaded artwork:** Emby scrapes posters, fanart, and metadata directly via `[tmdbid=...]` folder IDs.
   - **Two-Pass Series Activation:** Newly discovered TV series initially get a lightweight `Season 01 / <Show> - S01E01.strm` placeholder and a temporary S01E01 instruction `.nfo` titled **`▶ Play Episode 1 to Load Full Series`**. Playing Episode 1 (or any auto-activated show) immediately resolves all episodes, removes the placeholder NFO, and writes real season `.strm` files.
3. **Gradual Drip Series Auto-Activation:**
   - Optionally configure `AUTO_ACTIVATE_DAILY_LIMIT` and `AUTO_ACTIVATE_BATCH_SIZE` so Fencerr steadily activates queued unactivated shows over time (`recent`, `rating`, or `alphabetical`) while pausing automatically during active Emby playback (`AUTO_ACTIVATE_PAUSE_ON_PLAYBACK=true`) and backing off for 7 days on upstream 0-episode shows.
4. **Upstream `last_modified` Episode Diffing (+ Companion Dispatcharr Plugin):**
   - Tracks upstream `last_modified` per series to only call `get_series_info` when a series updates, with a built-in **24-hour TTL recheck guard** for Dispatcharr's episode cache and an optional `SERIES_FALLBACK_REFRESH_INTERVAL`.
   - Includes a standalone **Dispatcharr Companion Plugin** in [`integrations/dispatcharr/`](integrations/dispatcharr/README.md) (`Fencerr-<version>.zip`) that exposes real upstream `last_modified` timestamps on Dispatcharr's XC endpoints and triggers immediate episode refreshes inside Dispatcharr when upstream series update.
5. **Two-Layer Emby Stale-Metadata & Playback Self-Healing:**
   - **Layer 1 (Proactive):** Touches `.strm` mtimes and notifies Emby (`Modified` + targeted `FullRefresh`) when an existing movie/episode stream URL or container extension shifts upstream, and verifies after activation that Emby cleared placeholder metadata / bumper durations.
   - **Layer 2 (Reactive):** Watches Emby sessions for ~18 seconds after a non-`HEAD` `/play/` redirect. On quick stalls/failures, refreshes upstream XC URLs, triggers a targeted Emby **Soft Heal** (with per-item cooldown), and optionally performs an opt-in **Hard Purge** on repeat failures (`EMBY_HARD_PURGE_ON_REPEAT_FAIL=true`).

---

## Automatic Upgrade Migration (`dp2strm.db` -> `fencerr.db`)

Existing v1 deployments upgrade automatically on first v2 startup:
- If `DB_PATH` is unset and `dp2strm.db` exists beside `fencerr.db` (default `/data/db/fencerr.db` when `/data/db` exists, else `<OUTPUT_DIR>/fencerr.db`), Fencerr checkpoints the WAL cleanly and renames `dp2strm.db` -> `fencerr.db`.
- v1 tables are migrated in place to the v2 schema (`series_activation` -> `series_state`, preserving `is_activated`; `soft_deleted_items` -> `deleted_at`; `series_episode_targets` -> unified `stream_variants`; dropping legacy artwork/NFO sync columns).
- **Important:** Legacy v1 `DISPATCHARR_*`, `STREAMCACHE_*`, `ENABLE_NFO`, `GENERATE_NFO`, `PREFETCH_*`, and `BATCH_SIZE` environment variables are ignored in v2 (startup logs explicit replacement hints). Update your `.env` / `docker-compose.yml` to the v2 variables below.

---

## Configuration Reference

### XC Source & Skimmarr Routing
| Variable | Default | Description |
| :--- | :---: | :--- |
| `XC_URL` | `""` | Base URL of your Dispatcharr or XC provider (e.g. `http://dispatcharr:9191`). |
| `XC_USER` | `""` | XC username (automatically redacted in logs). |
| `XC_PASSWORD` | `""` | XC password (automatically redacted in logs). |
| `XC_PLAYBACK_URL` | `""` | Optional override base URL for emitted media playback URLs (defaults to `XC_URL`). |
| `XC_FETCH_BY_CATEGORY` | `false` | Fetch catalog category-by-category instead of monolithic unfiltered XC calls. |
| `XC_STRIP_LANGUAGE_TAGS` | `true` | Strip language prefixes/tags (e.g. `[EN]`, `EN -`) while cleaning titles. |
| `SKIMMARR_URL` | `""` | Optional standalone Skimmarr URL (e.g. `http://skimmarr:8080`). Leave empty for Topology A. |
| `PREHYDRATE_COUNT` | `1` (if `SKIMMARR_URL` set, else `0`) | Number of upcoming episodes attached as `&next_url=` for Skimmarr prehydration. |

### Paths, Proxy & Security
| Variable | Default | Description |
| :--- | :---: | :--- |
| `OUTPUT_DIR` | `/data/strm` | Root folder containing `Movies/` and `TV Shows/`. |
| `DB_PATH` | `/data/db/fencerr.db` (if `/data/db` exists, else `<OUTPUT_DIR>/fencerr.db`) | SQLite database path. Automatically migrates sibling `dp2strm.db`. |
| `PORT` | `8080` | HTTP playback proxy listen port. |
| `URL` | `http://localhost:<PORT>` | Base URL written into `.strm` files pointing back to Fencerr. |
| `ADMIN_TOKEN` | `""` | Optional bearer / `X-Admin-Token` secret protecting `/sync`, `/stage`, `/status`, `/debug/*`. |

### Scheduling, Content Filtering & Retention
| Variable | Default | Description |
| :--- | :---: | :--- |
| `TZ` | `UTC` | IANA timezone (e.g. `America/Toronto`). |
| `SYNC_INTERVAL` | `4h` | Interval between catalog staging passes (ignored if `SYNC_CRON` is valid). |
| `SYNC_CRON` | `""` | Optional 5-field cron expression (e.g. `0 */4 * * *`). |
| `SKIP_STARTUP_SYNC` | `false` | Skip the initial staging pass on startup. |
| `RECONCILE_INTERVAL` | `24h` | Disk state & grace-period purge interval (ignored if `RECONCILE_CRON` is valid). |
| `RECONCILE_CRON` | `""` | Optional cron expression for disk reconciliation. |
| `ADULT_CONTENT` | `disabled` | Set to `enabled` to allow adult items and adult categories. |
| `ADULT_GROUP_FILTER` | `18+,adult,porn,xxx,nutflix` | Comma-separated case-insensitive substrings filtered when adult content is disabled. |
| `RETENTION_GRACE_DAYS` | `7` | Grace period in days before disappeared upstream titles are purged from disk (`0` prunes immediately). |
| `MASS_DELETE_GUARDRAIL_PCT` | `25` | Aborts mass deletion if removed items exceed this percentage of the catalog. |
| `CIRCUIT_BREAKER_ENABLED` | `true` | Halts current XC pass cleanly on HTTP `429`. |

### Emby Integration, Drip Activation & Self-Healing
| Variable | Default | Description |
| :--- | :---: | :--- |
| `EMBY_URL` | `""` | Emby server base URL (e.g. `http://emby:8096`). |
| `EMBY_API_KEY` | `""` | Emby API key for targeted scans, active-playback checks, and healing. |
| `EMBY_MEDIA_PATH` | `""` | Path prefix as seen by Emby if different from `OUTPUT_DIR` (for `Modified` notifications). |
| `EMBY_TV_LIBRARY` | `""` | Optional TV library name override. |
| `EMBY_MOVIES_LIBRARY` | `""` | Optional Movies library name override. |
| `EMBY_BATCH_SIZE` | `25` | New Pass-1 items flushed per coordinated Emby library scan. |
| `EMBY_EPISODE_BATCH_SIZE` | `150` | New episode `.strm` files flushed per Emby scan (for drip / bulk episode updates). |
| `ACTIVATION_REFRESH_DELAY` | `10s` | Delay after episode activation before targeted Emby series refresh runs. |
| `AUTO_ACTIVATE_DAILY_LIMIT` | `0` | Max series auto-activated per 24h (`0` = disabled; play-to-activate only). |
| `AUTO_ACTIVATE_BATCH_SIZE` | `5` | Max series queued per drip tick. |
| `AUTO_ACTIVATE_INTERVAL` | `1h` | Interval between drip candidate evaluations. |
| `AUTO_ACTIVATE_ORDER` | `recent` | Drip ordering: `recent`, `rating`, or `alphabetical`. |
| `AUTO_ACTIVATE_PACE_DELAY` | `5s` | Delay between consecutive auto-activation `get_series_info` fetches. |
| `AUTO_ACTIVATE_COOLDOWN` | `30s` | Delay after a drip scan finishes before triggering the next one. |
| `AUTO_ACTIVATE_PAUSE_ON_PLAYBACK` | `true` | Defer drip auto-activation batches when Emby reports an active playback session. |
| `SERIES_FALLBACK_REFRESH_INTERVAL` | `0` | Optional rolling fallback refresh interval for activated series (`0` = rely on `last_modified`). |
| `SERIES_FALLBACK_REFRESH_BATCH` | `25` | Max activated series checked per rolling fallback tick. |
| `EMBY_PLAYBACK_HEAL` | `true` | Enable Layer 2 playback failure monitoring & automated Soft Heal. |
| `EMBY_HEAL_COOLDOWN` | `10m` | Minimum cooldown between heals for the same movie/episode. |
| `EMBY_HARD_PURGE_ON_REPEAT_FAIL` | `false` | Opt-in: unlink & re-add `.strm` if consecutive failures persist despite valid upstream probing. |

---

## Development & Verification

```bash
# Run full Go test suite with race detector
go test -v -race ./...

# Build static CGO-free binary
CGO_ENABLED=0 go build -o fencerr ./cmd/dp2strm

# Run Dispatcharr companion plugin tests
cd integrations/dispatcharr && python3 -m unittest discover -s tests -v
```
