---
trigger: model_decision
description: Guidelines for developing, editing, testing, or packaging Dispatcharr Python plugins (manifest_version 2, capability declarations, hook verification, and self-contained ZIP packaging).
---

# Dispatcharr Plugin Development Rules

Follow these rules whenever creating, modifying, testing, or packaging the Dispatcharr companion plugin under `integrations/dispatcharr/` (`plugin.json`, `plugin.py`, `tests/`):

1. **Verify against Dispatcharr upstream:**
   - Before writing or changing runtime hooks, monkey-patches, Django model/view imports, or `plugin.json` fields/actions/capabilities, verify exact signatures and behavior against Dispatcharr's `Plugins.md` and `apps/plugins/` / `apps/` source (use the sibling `../Dispatcharr/` checkout if present locally).
   - Never assume undocumented internal method signatures without checking Dispatcharr source.

2. **Manifest v2, Capabilities & Manifest-Driven Releases:**
   - Declare `"manifest_version": 2` in `integrations/dispatcharr/plugin.json` and list all required capabilities accurately (e.g. `proxy_internals`, `outbound_network`, `user_data`, `background_tasks`, `filesystem_write`).
   - Use pure numeric dotted semver strings (`X.Y.Z`) so Dispatcharr's `version_utils.get_plugin_status()` can accurately compare installed vs. repository versions.
   - Keep `version` identical between `integrations/dispatcharr/plugin.json` and `Plugin.version` in `integrations/dispatcharr/plugin.py`.
   - **Manifest-driven release rule:** `.github/workflows/dispatcharr-plugin-release.yml` tests and packages `Fencerr-<version>.zip` as a workflow artifact on pushes, and publishes a GitHub Release (`plugin-v<version>`) on `main` only when that tag does not already exist on `origin`. Before committing/pushing plugin code changes intended for release, increment `version` in **both** `integrations/dispatcharr/plugin.json` and `integrations/dispatcharr/plugin.py`.

3. **Self-Contained ZIP Packaging:**
   - The companion plugin is distributed as `Fencerr-<version>.zip` (`build/fencerr/` containing `plugin.json`, `plugin.py`, `README.md`, and optional `logo.png`).
   - Keep runtime dependencies self-contained: use only the Python standard library or packages already bundled by Dispatcharr (such as `django`, `requests`). Do not rely on `external_dependencies` to auto-install third-party packages.

4. **Lifecycle, Multi-Worker & Safety:**
   - Always implement `stop(context)` to cleanly unhook/restore wrapped Dispatcharr functions (only overwriting an attribute if it is still your wrapper) and clear module-level references on disable, reload, or delete. Keep `stop()` fast, read settings from `context` rather than querying the DB inside the locked disable/delete transaction, and avoid closing DB connections.
   - Always import Dispatcharr modules via `importlib.import_module(...)` rather than reading `sys.modules.get(...)` before importing, so Python's per-module import lock waits for any concurrent startup initialization across `PluginManager` / `plugin-leader-election` threads and never returns a partially initialized module.
   - Remember Dispatcharr v0.34+ multi-worker realities: manual `run()` actions execute on **Celery workers** (not HTTP/uWSGI proxy workers), Dispatcharr's UI does not render `action.params` (buttons send `{}`), and sibling workers unload deleted plugins without calling `stop()`—so `is_enabled()` should fail closed if `PluginConfig` is queryable and absent.
   - Read settings dynamically from `PluginConfig`, but snapshot/cache per request rather than querying inside hot loops or log helpers. Keep DB queries lightweight on large libraries (avoid pulling full JSONB blobs unnecessarily).
   - Log through `context.get("logger")` in `run()` actions when provided, and never log credentials or stream passwords.

5. **Testing Against Reality:**
   - Keep unit tests aligned with real Dispatcharr signatures, UI action contracts, and edge cases (chunking, error paths, disabled/deleted `PluginConfig`) rather than hand-rolled mocks that encode plugin assumptions.
