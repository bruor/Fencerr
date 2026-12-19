---
trigger: model_decision
description: Directional Go architecture, modularity, safety, and testing guidelines for Fencerr (use when adding features, refactoring pkg/emby or pkg/syncer, or writing/updating Go tests).
---

# Fencerr Go Design & Testing Guidelines

Use these as directional principles when evolving Fencerr—prefer incremental improvements when touching an area rather than unrequested full rewrites:

1. **Modularity & Clean Seams:**
   - Prefer small, cohesive collaborators over expanding large files (`pkg/emby/emby.go`) or adding more fields and mutexes to `pkg/syncer.Syncer`. When modifying complex flows (resharding, URL migration, VIP locking, Emby batch sync), look for clean boundaries to extract.
   - Reuse existing helpers rather than duplicating folder-matching, movie-variant filename, or URL-normalization logic across packages.
   - Keep `pkg/db` focused on persistence without pulling higher-level business logic downward; keep configuration parsing inside `pkg/config` (avoid scattered `os.Getenv` reads in workers).

2. **SQLite, Concurrency & Lifecycle:**
   - SQLite runs with `SetMaxOpenConns(1)`. Batch bulk catalog writes in transactions and use SQL aggregates (`COUNT(*)`) for status endpoints so live `/play/*` redirects are not starved.
   - Guard long-running passes (`StageCatalog`, reconciler) against concurrent overlap, track spawned goroutines, and respect `ctx.Done()` in waits and shutdown paths (avoid unbounded `Cond.Wait()` or timeout-less `Server.Shutdown`).

3. **Input, Path & Playback Safety:**
   - Treat upstream XC metadata as untrusted: sanitize path components against `"."`, `".."`, and excessive lengths; handle quirky XC JSON shapes (including 2D episode arrays and flexible `category_ids`); and verify `OUTPUT_DIR` containment before any `os.RemoveAll`.
   - Do not synthesize authenticated XC redirects for arbitrary or deleted IDs that are not validated in SQLite. Preserve explicit `https://` reverse-proxy `URL` values without appending internal `:PORT`.

4. **Real-World Testing Direction:**
   - Favor real `modernc.org/sqlite`, `t.TempDir()`, and `httptest.NewServer` with realistic external shapes (for example, Emby Movie `Item.Path` is the `.strm` file path, not the parent folder).
   - Never branch production logic on test-only timing heuristics (e.g., `pollInterval < 500ms`); inject explicit clock/interval options instead.
   - Prefer channels/conditions over `time.Sleep` waits, cover failure and concurrency paths (HTTP 429 circuit-breaker deletion guards, malformed XC payloads, concurrent staging/worker/proxy flows), and always verify with `go vet ./...` and `go test -race ./...`.
