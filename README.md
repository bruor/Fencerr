# Fencerr — XC-First Media Library Bridge for Emby

**Fencerr** connects huge Xtream Codes (XC) or [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) Movie and TV libraries to **Emby** in minutes — without downloading media, bloating disks with artwork/NFO files, hammering your IPTV provider, or overwhelming Emby's metadata scanner.

> [!NOTE]
> Upgrading from v1 (`dp2strm`)? Fencerr automatically checkpoints and renames `dp2strm.db` → `fencerr.db` and migrates your existing activation and library state on startup. See [Upgrading from v1](docs/ARCHITECTURE.md#6-upgrading-from-v1-dp2strm--fencerr-v2) for legacy environment variable mappings.

---

## How Fencerr Fits Into the Ecosystem

**Fencerr** works straight out of the box against **any** XC provider on its own, or as the Emby library layer alongside **[Dispatcharr](https://github.com/Dispatcharr/Dispatcharr)**, **[Skimmarr](https://github.com/bruor/Skimmarr)**, and **[Trimarr](https://github.com/bruor/Trimarr)**:

```mermaid
flowchart LR
    Emby["Emby Server & Apps"] <-->|"Reads .strm files & triggers /play"| Fencerr["Fencerr (This Repo)"]
    Emby <-.->|"Optional: scan batching & self-healing API"| Fencerr

    Fencerr -->|"Catalog sync & 302 playback"| XCOrDP

    subgraph XCOrDP["XC Source (Choose Dispatcharr or Direct Provider)"]
        Dispatcharr["Dispatcharr (Optional)"]
        FencerrPlug["Fencerr Plugin (Optional)"]
        SkimmarrPlug["Skimmarr Plugin (Optional)"]
        TrimarrPlug["Trimarr Plugin (Optional)"]
    end

    Fencerr -.->|"Optional: SKIMMARR_URL wrapping + next_url"| Skimmarr["Skimmarr (Optional VOD Cache)"]
    Dispatcharr <-->|"Optional: In-line VOD caching & prehydration"| Skimmarr
    XCOrDP -->|"Upstream XC / Media"| Providers["Upstream IPTV Providers"]

    style Fencerr stroke:#2563eb,stroke-width:3px
    style Dispatcharr stroke-dasharray: 5 5
    style FencerrPlug stroke-dasharray: 5 5
    style SkimmarrPlug stroke-dasharray: 5 5
    style TrimarrPlug stroke-dasharray: 5 5
    style Skimmarr stroke-dasharray: 5 5
```

### Deployment Scenarios

| Scenario | Components Used | Best For |
| :--- | :--- | :--- |
| **Recommended Full Stack** | Emby + **Fencerr** (`SKIMMARR_URL` empty) + Dispatcharr (**Fencerr Plugin**, [Skimmarr](https://github.com/bruor/Skimmarr) Plugin, [Trimarr](https://github.com/bruor/Trimarr)) + Skimmarr | Unified multi-provider catalog, accurate upstream episode updates, zero-rebuffer VOD caching & next-episode prehydration, and balanced provider credentials. |
| **Partial — Direct XC + Standalone Skimmarr** | Emby + **Fencerr** (`SKIMMARR_URL` set) + [Skimmarr](https://github.com/bruor/Skimmarr) → Upstream XC | Emby VOD caching, fast seeking, and `&next_url=` episode prehydration **without** running Dispatcharr. |
| **Partial — Dispatcharr Only** | Emby + **Fencerr** (`SKIMMARR_URL` empty) + Dispatcharr (+ optional **Fencerr Plugin**) | Clean Emby `.strm` libraries, two-pass series activation, and Emby self-healing **without** a VOD caching proxy. |
| **Standalone — Direct XC Only** | Emby + **Fencerr** → Upstream XC Provider | Minimal single-container setup exposing an XC provider directly to Emby with zero external dependencies. |

> [!TIP]
> **Using Dispatcharr with native XC apps (TiviMate, Smarters, IPTVX) instead of Emby?** The standalone **[Fencerr Dispatcharr Plugin](integrations/dispatcharr/README.md)** can also be installed inside Dispatcharr on its own — without running the Fencerr Go container — to expose upstream `last_modified` timestamps and refresh episodes on demand when new episodes air.

---

## How Two-Pass Series Activation Works

Fetching episode lists for thousands of TV shows up front would flood your IPTV provider with thousands of API calls and take hours before anything appears in Emby. **Fencerr** solves this with **Two-Pass Series Activation**:

```mermaid
flowchart LR
    Sync["1. Catalog Sync (get_series)"] --> Shell["2. Write Lightweight Placeholder: Season 01 / S01E01.strm + Play Episode 1 NFO"]
    Shell --> Decision{"3. Trigger: User Plays S01E01 or Drip Auto-Activate"}
    Decision --> Resolve["4. Fetch Episodes Once (get_series_info) & Write Real Season .strm Files"]
    Resolve --> Play["5. Immediate 302 Redirect + Targeted Emby Series Refresh"]

    style Shell stroke-dasharray: 5 5
    style Play stroke:#2563eb,stroke-width:3px
```

1. **Instant Library Indexing:** Every discovered show gets a lightweight `Season 01 / <Show> - S01E01.strm` file plus a temporary instruction `.nfo` titled **`▶ Play Episode 1 to Load Full Series`**.
2. **Instant Activation on Play (or Gradual Drip):** When anyone presses Play on Episode 1 — or when optional drip auto-activation gradually works through your backlog — Fencerr fetches the show's real episodes, removes the placeholder `.nfo`, writes every season's `.strm` files, starts playback immediately via `302 Found`, and tells Emby to refresh the show.

---

## Key Capabilities

- **Zero Admin API Keys Required:** Syncs purely over standard Xtream Codes (`player_api.php`) endpoints — no Dispatcharr Admin REST keys or slow page scraping.
- **Zero-Bloat Disk Layout:** Writes only `.strm` files (plus the temporary S01E01 activation `.nfo`). Emby scrapes posters, fanart, and metadata cleanly via `[tmdbid=...]` folder names.
- **Gradual Drip Series Auto-Activation:** Optionally activate unactivated shows slowly over time (`AUTO_ACTIVATE_DAILY_LIMIT`), globally ordered via `INGEST_ORDER` (default `recent,year,rating`, or overridable via `AUTO_ACTIVATE_ORDER` including `alphabetical`), automatically pausing while someone is watching in Emby.
- **Accurate Episode Drops (`last_modified` Diffing):** Tracks upstream `last_modified` stamps so Fencerr only fetches episode lists when a series actually updates — enhanced by the optional [Dispatcharr Companion Plugin](integrations/dispatcharr/README.md).
- **Two-Layer Emby Self-Healing:** Automatically nudges Emby when stream URLs or containers change, clears residual placeholder metadata, and watches active playback starts to recover from stale `.strm` entries.
- **Built-In Rate-Limit & Catalog Guardrails:** Trips a circuit breaker on HTTP `429` responses, waits through a configurable grace period before purging disappeared titles, and aborts accidental mass deletions (`MASS_DELETE_GUARDRAIL_PCT`).

---

## Quick Start (Docker Compose)

A full annotated template is available in [`docker-compose.yml`](docker-compose.yml). Minimal setup:

```yaml
services:
  fencerr:
    build: .
    container_name: fencerr
    restart: unless-stopped
    ports:
      - "8080:8080"
    volumes:
      - ./data/strm:/data/strm
      - ./data/db:/data/db
    environment:
      - XC_URL=http://dispatcharr:9191 # Or your direct XC provider URL
      - XC_USER=your_xc_username
      - XC_PASSWORD=your_xc_password
      - URL=http://fencerr:8080       # Address Emby uses to reach Fencerr
      - OUTPUT_DIR=/data/strm
      - EMBY_URL=http://emby:8096       # Recommended: enables targeted scans & self-healing
      - EMBY_API_KEY=your_emby_api_key
      # - SKIMMARR_URL=http://skimmarr:8080 # Only set for Direct XC + Standalone Skimmarr (leave empty with Dispatcharr + Skimmarr plugin)
      # - ADMIN_TOKEN=change-me
```

Point your Emby **Movies** library at `/data/strm/Movies` and **TV Shows** library at `/data/strm/TV Shows`, and ensure Emby mounts the **parent** `./data/strm` directory rather than only `/Movies` and `/TV Shows` directly. On startup (when `EMBY_URL` and `EMBY_API_KEY` are configured under `SHARD_COUNT=auto`, or on manual explicit `SHARD_COUNT`), Fencerr creates `Movie Shards/00..N-1` and `TV Shards/00..N-1` alongside `Movies/` and `TV Shows/`, verifies Emby's view via `GET /Environment/DirectoryContents` (matching an ephemeral probe file in `OUTPUT_DIR` across multi-library / multi-location Emby setups with ~32s `2s -> 5s -> 10s -> 15s` NAS cache backoff), auto-registers missing shard locations on your Emby libraries with `RefreshLibrary=false` (even when Emby's volume is mounted `:ro`), and writes all new additions directly into small shard buckets so VIP activations never wait behind multi-minute parent-folder scans.

### Standalone / Multi-Media-Center Mode (No Emby API)

You can leave `EMBY_URL` and `EMBY_API_KEY` unset to run Fencerr with manual Emby, Jellyfin, Plex, or multiple media servers sharing `OUTPUT_DIR`:

- **Explicit Sharding:** `SHARD_COUNT=auto` requires Emby API credentials to register folders automatically, so set `SHARD_COUNT=16`, `32`, or `64` explicitly to create `Movie Shards/00..N-1` and `TV Shards/00..N-1`. Add those shard folders to each media server library. If migrating an existing unsharded library, keep `SHARD_MIGRATE_WINDOW=off` until the shard folders are added to every server, because no-Emby resharding queues legacy folder cleanup without API index verification.
- **Batch Pacing & Cooldowns:** `EMBY_BATCH_SIZE` (`50`), `EMBY_EPISODE_BATCH_SIZE` (`150`), `EMBY_BATCH_COOLDOWN` (`30s`), and `AUTO_ACTIVATE_COOLDOWN` (`30s`) still apply by default without Emby so file watchers and metadata scrapers across multiple media servers are not flooded all at once. Set cooldowns to `0` if you want full local disk speed.
- **Background Full-Show Population:** Set `AUTO_ACTIVATE_DAILY_LIMIT` (default `0` = play-to-activate only) to populate full episode `.strm` lists in the background (`PREHYDRATE_COUNT` only configures standalone Skimmarr playback pre-buffering). When drip budget has headroom, inline direct-activation writes full episode `.strm` files without temporary `S01E01` placeholder `.nfo` files.

### Linux Host Tuning (Emby Real-Time Monitoring, Sharding & inotify Limits)

Keeping **Enable real time monitoring** turned **ON** on your Emby **Movies** and **TV Shows** libraries is recommended when using Fencerr so Emby's `LibraryMonitor` picks up on-demand VIP series activations (`POST /Library/Media/Updated`) in near real time.

Fencerr automatically inspects per-library `EnableRealtimeMonitor` and `LibraryMonitorDelaySeconds` from Emby at startup and adapts its ingestion pipeline accordingly:
- **When Real-Time Monitoring is ON:** Fencerr groups reconciles, additions, and queued deletions into unified single-shard batches (`EMBY_BATCH_SIZE`, default `50`, with inline direct-activation of new shows when episode/drip budgets have headroom and single-shard post-bulk drip activation), pauses RTM pickup timeouts if another library is actively scanning, falls back strictly to the affected shard `Folder` `ItemId` refresh (never scanning all 65 locations) if `inotify` doesn't fire, and rests `EMBY_BATCH_COOLDOWN` (`30s`) between batches. Fencerr sets `EMBY_MONITOR_DELAY_SECONDS=10` by default via `/System/Configuration`.
- **When Real-Time Monitoring is OFF:** Fencerr targets only the affected shard `Folder` `ItemId` (`POST /Items/{folderId}/Refresh`) per batch instead of scanning all library locations.
- **Overnight Copy-First Resharding (`SHARD_MIGRATE_WINDOW=02:00-05:00`):** Existing unsharded `Movies/` / `TV Shows/` items (and affected items when expanding `16 -> 32 -> 64`) stay untouched during daytime hours so VIP activations stay instant. Overnight inside `SHARD_MIGRATE_WINDOW` (strictly when **zero** Emby playback sessions are active), Fencerr copies local `.strm` files shard-by-shard with zero XC API calls, verifies Emby indexed the shard path, and removes verified legacy folders in one bulk sweep right after the window closes (`05:00+`, still playback-gated).
- **Shard-Scoped `.strm` Base-URL Changes:** If `URL` changes, Fencerr automatically rewrites movie variants, unactivated shells, and activated episode `.strm` files in place (zero XC calls, `mtime` preserved) — at full disk speed when RTM is OFF, or one shard/location at a time with chunked `inotify` settle pauses (no forced refreshes) when RTM is ON.

> [!WARNING]
> **Emby Server-Wide Monitor Delay (`EMBY_MONITOR_DELAY_SECONDS=10`):** Because Fencerr libraries consist of tiny `.strm` files, Fencerr lowers Emby's server-wide `LibraryMonitorDelaySeconds` from `90` to `10` by default so VIP series activations and batches ingest promptly. If the same Emby server also watches folders where large local video files are copied slowly over minutes, set `EMBY_MONITOR_DELAY_SECONDS=default` to restore Emby's built-in `90s` default (at the cost of increased reconciliation and VIP activation time), or set it to `0` (`off`/`none`) to leave Emby's setting unmanaged. A one-time Emby restart may be needed for active file watchers to pick up a changed delay.

Because `.strm` catalogs contain tens of thousands of directories on Linux (including Docker/Ubuntu container hosts, which inherit kernel `inotify` limits from the host), default kernel limits can be exhausted—causing Emby to miss file changes or throw watcher errors.

Apply higher persistent limits on the **Linux host** running Emby (e.g., `/etc/sysctl.d/99-emby-inotify.conf`). Because each registered shard `Location` opens a .NET `FileSystemWatcher` (`inotify` instance) inside Emby, keep `max_user_instances` sized for your shard tier:

| `fs.inotify.max_user_instances` (Linux host) | `SHARD_COUNT=auto` Tier | ~Instances / Emby Server | Dual Emby Servers on Same Host |
| :--- | :---: | :---: | :---: |
| `< 256` (stock kernel `128`) or unreadable | **`16`** (`00..15`) | ~42 | ~84 (fits stock `128`) |
| `256 – 511` | **`32`** (`00..31`) | ~74 | ~148 (needs `>= 256` per host) |
| `>= 512` | **`64`** (`00..63`) | ~138 | ~276 (needs `>= 512`) |

> [!TIP]
> **Remote Emby Host or Expanding Shards:** Fencerr persists `active_shard_count` in SQLite so reboots never shrink shards silently. If Emby runs on a different host than Fencerr (or if you raise host `max_user_instances` later and want to expand `16 -> 32 -> 64`), set `SHARD_COUNT=32` or `64` explicitly (powers of 2 keep 50% of already-sharded items in place and smoothly migrate the other half overnight).

```bash
sudo tee /etc/sysctl.d/99-emby-inotify.conf >/dev/null <<'EOF'
fs.inotify.max_user_watches = 524288
fs.inotify.max_user_instances = 512
fs.inotify.max_queued_events = 65536
EOF

sudo sysctl --system
sysctl fs.inotify.max_user_watches fs.inotify.max_user_instances fs.inotify.max_queued_events
```

Restart the Emby server/container after applying these limits so its file watcher re-initializes cleanly.

### HTTP Endpoints & CLI Flags

- **Playback & Health (Open for Emby / Docker):** `GET /play/movie/<id>[/<variant>]`, `GET /play/series/<id>/<season>/<episode>`, `GET /healthz`
- **Management & Diagnostics (Protected by `ADMIN_TOKEN` via `X-Admin-Token` or `Authorization: Bearer` when set):** `POST /sync`, `POST /stage`, `/status`, `/debug/logs`, `/debug/queue`, `/debug/pprof/`
- **CLI Flags:** `--sync-once` (run one catalog pass and exit), `--dry-run`, `--batch-size <N>` (cap items processed during `--sync-once`)

---

## Configuration Reference

### Essential Configuration

| Variable | Default | Description |
| :--- | :---: | :--- |
| `XC_URL` | `""` | Base URL of your Dispatcharr server or direct XC provider (e.g. `http://dispatcharr:9191`). |
| `XC_USER` | `""` | Xtream Codes username (automatically redacted from logs). |
| `XC_PASSWORD` | `""` | Xtream Codes password (automatically redacted from logs). |
| `URL` | `http://localhost:<PORT>` | Base URL written inside `.strm` files pointing Emby back to Fencerr (e.g. `http://fencerr:8080`). |
| `OUTPUT_DIR` | `/data/strm` | Root folder where `Movies/` and `TV Shows/` are written. |
| `EMBY_URL` | `""` | Emby server base URL (e.g. `http://emby:8096`). Enables targeted library scans, viewer detection, and playback healing. |
| `EMBY_API_KEY` | `""` | Emby API key paired with `EMBY_URL`. |
| `SKIMMARR_URL` | `""` | Optional standalone Skimmarr proxy URL (e.g. `http://skimmarr:8080`). **Leave empty** when routing through Dispatcharr + the Skimmarr plugin. |
| `ADMIN_TOKEN` | `""` | Optional bearer / `X-Admin-Token` secret securing `/sync`, `/stage`, `/status`, and `/debug/*`. |

### Advanced & Tuning Configuration

<details>
<summary><strong>XC Source &amp; Playback Routing</strong> — <em>Category chunking, title cleaning, split playback URLs, and prehydration</em></summary>

> **When to tune these:** Enable `XC_FETCH_BY_CATEGORY` if a huge provider times out on single unfiltered catalog calls; use `XC_PLAYBACK_URL` if Emby/Skimmarr reach streams on a different hostname than Fencerr syncs from; adjust `PREHYDRATE_COUNT` when using standalone Skimmarr (`SKIMMARR_URL`).

| Variable | Default | Description |
| :--- | :---: | :--- |
| `XC_PLAYBACK_URL` | `""` (uses `XC_URL`) | Override base URL used in playback redirects while keeping catalog API sync on `XC_URL`. |
| `XC_FETCH_BY_CATEGORY` | `false` | Fetch movies and series category-by-category instead of unfiltered bulk XC calls. |
| `XC_STRIP_LANGUAGE_TAGS` | `true` | Strip noisy language prefixes/tags (e.g. `[EN]`, `EN -`) when cleaning folder and file names. |
| `PREHYDRATE_COUNT` | `1` (if `SKIMMARR_URL` set, else `0`) | Number of upcoming sequential episodes attached as `&next_url=` for standalone Skimmarr prehydration. |

</details>

<details>
<summary><strong>Server &amp; Database Paths</strong> — <em>Custom listen port or SQLite location</em></summary>

> **When to tune these:** Change `PORT` if running Fencerr directly on a host with port conflicts, or set `DB_PATH` if storing `fencerr.db` outside `/data/db` or `OUTPUT_DIR`.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `PORT` | `8080` | HTTP listen port for the `/play/*` redirect proxy and status endpoints. |
| `DB_PATH` | `/data/db/fencerr.db` (if `/data/db` exists, else `<OUTPUT_DIR>/fencerr.db`) | Explicit SQLite state file path (auto-migrates a sibling `dp2strm.db`). |

</details>

<details>
<summary><strong>Scheduling, Content Filtering &amp; Retention</strong> — <em>Sync frequency, adult filtering, and deletion safety</em></summary>

> **When to tune these:** Switch to `SYNC_CRON` / `RECONCILE_CRON` for exact off-peak schedules, relax or tighten `RETENTION_GRACE_DAYS` / `MASS_DELETE_GUARDRAIL_PCT` if your provider drops and restores categories frequently, or toggle `ADULT_CONTENT`.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `TZ` | `UTC` | IANA timezone used for cron schedules and logs (e.g. `America/Toronto`). |
| `SYNC_INTERVAL` | `4h` | Duration between catalog staging passes (ignored if `SYNC_CRON` is set). |
| `SYNC_CRON` | `""` | Optional 5-field cron expression for catalog staging (e.g. `0 */4 * * *`). |
| `SKIP_STARTUP_SYNC` | `false` | Skip the initial staging pass on container startup. |
| `RECONCILE_INTERVAL` | `24h` | Interval between disk reconciliation and expired soft-delete cleanup sweeps (ignored if `RECONCILE_CRON` is set). |
| `RECONCILE_CRON` | `""` | Optional 5-field cron expression for disk reconciliation. |
| `ADULT_CONTENT` | `disabled` | Set to `enabled` to include adult movies/series and adult categories. |
| `ADULT_GROUP_FILTER` | `18+,adult,porn,xxx,nutflix` | Comma-separated case-insensitive substrings filtered out when `ADULT_CONTENT=disabled`. |
| `RETENTION_GRACE_DAYS` | `7` | Days a disappeared upstream item stays soft-deleted before disk removal (`0` prunes immediately). |
| `MASS_DELETE_GUARDRAIL_PCT` | `5` | Aborts mass deletion if disappeared items exceed this percentage of the catalog. |
| `CIRCUIT_BREAKER_ENABLED` | `true` | Immediately halts the current XC pass on HTTP `429` rate-limit responses. |

</details>

<details>
<summary><strong>Emby Library Pacing &amp; Drip Series Activation</strong> — <em>Container path mapping, scan batching, and gradual show expansion</em></summary>

> **When to tune these:** Set `EMBY_MEDIA_PATH` if Emby mounts `/data/strm` under a different container path (required for targeted `Modified` updates); set `AUTO_ACTIVATE_DAILY_LIMIT` > `0` to gradually populate full episode lists in the background while keeping provider load gentle; raise `SERIES_FALLBACK_REFRESH_INTERVAL` only if using an upstream server that doesn't update `last_modified`.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `EMBY_MEDIA_PATH` | `""` | Path prefix as seen inside Emby if different from `OUTPUT_DIR`. |
| `EMBY_TV_LIBRARY` | `""` | Optional TV Shows library name override when auto-detection needs disambiguation. |
| `EMBY_MOVIES_LIBRARY` | `""` | Optional Movies library name override when auto-detection needs disambiguation. |
| `EMBY_BATCH_SIZE` | `50` | New movies or Pass-1 series placeholders written per single-library/shard batch before syncing/cooling down (also applies without Emby). |
| `EMBY_EPISODE_BATCH_SIZE` | `150` | New episode `.strm` files written before flushing a batch (also applies without Emby). |
| `EMBY_BATCH_COOLDOWN` | `30s` | Rest window between completed batches so watchers, metadata APIs, SQLite, and VIP activations stay responsive (also applies without Emby; `0` disables). |
| `EMBY_MONITOR_DELAY_SECONDS` | `10` | Sets Emby's server-wide `LibraryMonitorDelaySeconds` via `/System/Configuration` (fast `.strm` indexing). Use `default` to restore Emby's `90s` default (slower reconciliation), or `0`/`off`/`none` for read-only mode. |
| `SHARD_COUNT` | `auto` | Power-of-2 shard count (`16`, `32`, `64`, ..., or `0`/`off` to disable) for `Movie Shards/00..N-1` & `TV Shards/00..N-1`. `auto` requires `EMBY_URL`/`EMBY_API_KEY` (otherwise stays on legacy roots unless set explicitly) and picks `16` (`<256`), `32` (`256-511`), or `64` (`>=512`) from Linux `max_user_instances`; override explicitly when Emby runs on another host. |
| `SHARD_MIGRATE_WINDOW` | `02:00-05:00` | Daily `HH:MM-HH:MM` window (in `TZ`, or `off`) for playback-gated copy-first resharding of legacy/expanded folders; bulk legacy cleanup runs immediately after the window ends (still playback-gated). |
| `INGEST_ORDER` | `recent,year,rating` | Global CSV priority hierarchy (`recent`, `year`, `rating`) applied across initial staging, disk reconciliation, and drip auto-activation. Set empty (`""`) or `provider`/`none` to preserve upstream XC listing order. |
| `ACTIVATION_REFRESH_DELAY` | `10s` | Wait time after episode activation before triggering Emby's targeted series refresh. |
| `AUTO_ACTIVATE_DAILY_LIMIT` | `0` | Max series auto-activated per 24h (`0` disables background drip; play-to-activate only). |
| `AUTO_ACTIVATE_BATCH_SIZE` | `5` | Max unactivated shows queued per drip evaluation tick. |
| `AUTO_ACTIVATE_INTERVAL` | `1h` | How often Fencerr checks for drip auto-activation candidates. |
| `AUTO_ACTIVATE_ORDER` | `""` (inherits `INGEST_ORDER`) | Optional drip-only ordering override: CSV of `recent`, `year`, `rating`, `alphabetical` (or `provider`/`none`). |
| `AUTO_ACTIVATE_PACE_DELAY` | `5s` | Minimum pause between consecutive `get_series_info` calls during drip activation. |
| `AUTO_ACTIVATE_COOLDOWN` | `30s` | Cooldown after a drip batch finishes before starting the next batch (also applies without Emby; `0` disables). |
| `AUTO_ACTIVATE_PAUSE_ON_PLAYBACK` | `true` | Pause background drip activation whenever Emby reports active playback. |
| `SERIES_FALLBACK_REFRESH_INTERVAL` | `0` (`disabled`) | Optional rolling fallback refresh interval for activated series when upstream omits `last_modified`. |
| `SERIES_FALLBACK_REFRESH_BATCH` | `25` | Max activated series checked per rolling fallback tick. |

</details>

<details>
<summary><strong>Emby Stale-Metadata &amp; Playback Self-Healing</strong> — <em>Automatic recovery for failed streams and stuck placeholder metadata</em></summary>

> **When to tune these:** Keep defaults on for automatic Soft Heal recovery; enable `EMBY_HARD_PURGE_ON_REPEAT_FAIL` only if Emby stubbornly caches stale container metadata across repeated Soft Heals even though upstream probes succeed.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `EMBY_PLAYBACK_HEAL` | `true` | Monitor playback starts (~18s) and trigger upstream refresh + Soft Heal on quick stalls or stale metadata. |
| `EMBY_HEAL_COOLDOWN` | `10m` | Minimum interval between recovery attempts on the same movie or episode. |
| `EMBY_HARD_PURGE_ON_REPEAT_FAIL` | `false` | Opt-in: temporarily remove and re-add the `.strm` entry if consecutive playback failures persist while upstream is healthy. |

</details>

---

## Dispatcharr Companion Plugin

Fencerr includes an optional standalone plugin for Dispatcharr in [`integrations/dispatcharr/`](integrations/dispatcharr/README.md) (`Fencerr-<version>.zip`). It fixes Dispatcharr's `last_modified` reporting on `get_series` / `get_series_info` and refreshes newly updated episodes on demand without background polling.

---

## Architecture & Development

For technical internals — including v2 XC-first routing, Emby self-healing layers, XC polling safety rules, and v1 migration details — see [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

```bash
# Run full Go test suite with race detector
go test -v -race ./...

# Build static CGO-free binary
CGO_ENABLED=0 go build -o fencerr ./cmd/fencerr

# Run Dispatcharr companion plugin tests
cd integrations/dispatcharr && python3 -m unittest discover -s tests -v
```
