# Fencerr (`dp2strm`) Workspace Rules

Fencerr is a standalone Go application (`module dp2strm`) that bridges Dispatcharr with Emby and optional Streamcache/Skimmarr caching proxies via `.strm` files, NFO generation, SQLite state, and an HTTP `302 Found` playback router.

## Repository Layout
- `cmd/dp2strm/`: Main application entrypoint.
- `pkg/`: Core packages (`client`, `config`, `db`, `emby`, `models`, `nfo`, `proxy`, `sanitizer`, `strm`, `syncer`, `artwork`, `assets`, `versioning`).
- `DISPATCHARR_API_SAFETY.md`: Mandatory API safety and rate/pagination constraints for interacting with Dispatcharr.

## Development Guidelines
- Keep the build 100% CGO-free (uses `modernc.org/sqlite` pure-Go SQLite driver) so static Alpine Docker builds continue to work.
- Read and follow `DISPATCHARR_API_SAFETY.md` before changing any Dispatcharr API polling, probing, or batching logic.
- Fencerr supports optional Streamcache/Skimmarr configuration (`STREAMCACHE_URL`, `STREAMCACHE_DISPATCHARR_URL`, `FETCH_AHEAD_COUNT`, `PREFETCH_DELAY`), but operates as an independent service.

## Verification Commands
- **Run tests**: `go test ./...`
- **Build binary**: `go build ./cmd/dp2strm`
