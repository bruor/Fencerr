# Fencerr Development Roadmap

## Completed in v2 (`v2-xc-rearchitecture`)

- [x] **XC-First Source Architecture (`pkg/source/xc`):** Removed Dispatcharr Admin REST API (`DISPATCHARR_API_KEY`) and pagination scraping; syncs directly from XC `player_api.php` endpoints with optional category chunking (`XC_FETCH_BY_CATEGORY`).
- [x] **Unified Topology A & Topology B Playback (`pkg/proxy`):** Direct XC `302` redirects for Dispatcharr + Skimmarr plugin deployments, and `<SKIMMARR_URL>/stream?url=...&user=...&next_url=...` wrapping for Direct XC + standalone Skimmarr deployments.
- [x] **Security Hardening:** Full credential scrubbing in logs and `/debug/logs` via `xc.RedactURL`, plus constant-time `ADMIN_TOKEN` enforcement on `/sync`, `/stage`, `/status`, `/debug/*`.
- [x] **Zero-Bloat Disk Layout:** Dropped `pkg/artwork` and content `.nfo` generation (`movie.nfo`, `tvshow.nfo`, episode `.nfo`) while keeping the temporary S01E01 placeholder `.nfo` with clear non-technical user wording (`▶ Play Episode 1 to Load Full Series`).
- [x] **Database Rename & Automatic v1 -> v2 Migration (`pkg/db`):** WAL checkpoint + rename `dp2strm.db` -> `fencerr.db`, in-place table migration preserving `is_activated` and soft-delete state.
- [x] **Gradual Drip Series Auto-Activation & `last_modified` Episode Diffing (`pkg/syncer`):** Paced/daily-capped auto-activation (`recent`/`rating`/`alphabetical`), active-viewer pause, 7-day backoff on 0-episode shows, and 24-hour TTL recheck guard.
- [x] **Emby Stale-Metadata & Playback Healing (`pkg/emby/healer.go`):** Layer 1 proactive mtime + Emby `Modified`/`FullRefresh` invalidation and Layer 2 playback failure detection with cooldown-guarded Soft Heal and opt-in Hard Purge.
- [x] **Standalone Dispatcharr Companion Plugin (`integrations/dispatcharr/`):** `manifest_version: 2` plugin exposing upstream `last_modified` on `xc_get_series` / `xc_get_series_info` and triggering immediate refreshes when upstream series update inside Dispatcharr's 24h TTL.

## Next / Future Ideas

- [ ] Optional standalone Web UI dashboard served behind `ADMIN_TOKEN` showing catalog stats, drip-activation quota, and recent playback heals.
- [ ] Optional webhooks / health notifications for repeated failed upstream probes.
- [ ] Register `Fencerr` plugin release feed with Dispatcharr plugin directory once v2 merges to `main`.
