# Fencerr (`dp2strm` v2) Workspace Rules

Fencerr is a standalone Go application (`module dp2strm`, CGO-free SQLite `fencerr.db`) plus an independently versioned standalone Dispatcharr companion plugin under `integrations/dispatcharr/`.

## Repository Layout
- `cmd/fencerr/`: Main application entrypoint (`Fencerr`).
- `pkg/`: Core Go packages:
  - `pkg/source/xc`: Pure Xtream Codes API client, URL builder, and credential redactor (`RedactURL`).
  - `pkg/config`, `pkg/models`: v2 env configuration, deprecation warnings, DB path resolution (`fencerr.db`), priority constants.
  - `pkg/db`: SQLite engine, automatic `dp2strm.db` -> `fencerr.db` rename & v1 -> v2 schema migration, media state, stream variants, priority queue.
  - `pkg/syncer`: Unified catalog stager, `.strm` + temporary `S01E01` placeholder `.nfo` writer, drip auto-activator, worker pool, reconciler, and Emby progress tracker.
  - `pkg/emby`: Emby API client and 2-layer metadata/playback healer (`healer.go`).
  - `pkg/proxy`: HTTP `302 Found` playback router (Topology A direct XC / Topology B Skimmarr wrapping), `ADMIN_TOKEN` middleware, log ring buffer.
  - `pkg/sanitizer`, `pkg/nfo`, `pkg/versioning`, `pkg/strm`, `pkg/assets`.
- `integrations/dispatcharr/`: Standalone Dispatcharr companion plugin (`manifest_version: 2`, `Fencerr-<version>.zip`), exposing upstream `last_modified` and triggering immediate episode refreshes when `last_modified` bumps.
- `.github/workflows/dispatcharr-plugin-release.yml`: Plugin test & manifest-driven release workflow (`plugin-v<version>`).
- `docs/ARCHITECTURE.md`: v2 XC-first design invariants, Emby self-healing layers, XC server & companion-plugin safety guidelines, and v1 (`dp2strm`) migration details.

## Development Guidelines
- Keep the Go build 100% CGO-free (`modernc.org/sqlite` pure-Go SQLite driver) so static Alpine Docker builds continue to work.
- Read and follow `docs/ARCHITECTURE.md` (especially Section 5: *XC Server & Companion Plugin Safety Guidelines*) before changing any XC polling, drip-activation pacing, deletion logic, or episode-refresh logic, and keep it up to date with architectural changes.
- Always scrub XC URLs with `xc.RedactURL` before logging; keep `/sync`, `/stage`, `/status`, and `/debug/*` gated by `requireAdminAuth`.
- Do not write content `.nfo` or artwork files; keep only the temporary `S01E01` placeholder `.nfo` for unactivated series.
- Maintain independent versioning for `integrations/dispatcharr/` (`plugin.json` `version` == `Plugin.version` in `plugin.py`).
- **Manifest-driven plugin releases:** `.github/workflows/dispatcharr-plugin-release.yml` uploads `Fencerr-<version>.zip` as a workflow artifact on branch pushes and only creates a new `plugin-v<version>` GitHub Release on `main` when `plugin-v<version>` does not already exist on `origin`. Always bump `version` (`X.Y.Z`) in both `integrations/dispatcharr/plugin.json` and `integrations/dispatcharr/plugin.py` when shipping plugin changes for release.
- Import Dispatcharr modules via `importlib.import_module(...)` (never `sys.modules.get(...)` before importing) to avoid partial-module races during concurrent worker/leader startup.

## Verification Commands
- **Go tests (with race detector)**: `go test -v -race ./...`
- **CGO-free binary build**: `CGO_ENABLED=0 go build ./cmd/fencerr`
- **Dispatcharr plugin tests**: `cd integrations/dispatcharr && python3 -m unittest discover -s tests -v`
