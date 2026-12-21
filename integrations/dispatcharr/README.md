# Fencerr Dispatcharr Companion Plugin

Standalone [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) plugin (`manifest_version: 2`) that improves Xtream Codes (XC) series update detection for **[Fencerr](../../README.md)** and **any standalone XC player** (TiviMate, Smarters, IPTVX, etc.) with **zero background polling**.

---

## What It Solves

1. **Accurate `last_modified` across all active providers on `get_series` & `get_series_info`:**
   Dispatcharr stores each upstream provider's series update timestamp in `M3USeriesRelation.custom_properties["basic_data"]["last_modified"]`, while its XC API endpoints normally expose Dispatcharr's internal row `updated_at` timestamp instead. When enabled, this plugin overlays the latest valid upstream `last_modified` timestamp across all active providers for each series using lean local Dispatcharr database reads only, so **Fencerr** and other XC clients reliably detect when new episodes arrive from any provider.
2. **Targeted Client-Driven Episode Refresh (Primary & Secondary Providers):**
   Dispatcharr caches per-series episode lists for 24 hours (`last_episode_refresh`) and normally only checks the highest-priority provider on `get_series_info`. The plugin never triggers background refreshes on its own; only when a connected XC client requests `get_series_info` and `refresh_on_modified` is enabled does it refresh:
   - the **primary** provider once by clearing `last_episode_refresh` when its upstream `last_modified` advances past its watermark, and
   - any **secondary** active XC provider whose upstream `last_modified` advances past its own watermark (or is strictly newer than the primary/refreshed baseline on first fetch), so newly added episodes appear immediately without waiting 24 hours.

---

## Settings

| Setting | Default | Description |
| :--- | :---: | :--- |
| `enabled` | `true` | Enable latest valid upstream `last_modified` overlay across active providers on XC `get_series` and `get_series_info` responses. |
| `refresh_on_modified` | `true` | Allow client `get_series_info` calls to bypass Dispatcharr's 24-hour episode cache once per provider when upstream `last_modified` advances past its refresh watermark (including secondary active XC providers). |
| `log_level` | `standard` | `minimal`, `standard`, or `verbose` logging inside Dispatcharr logs (`[Fencerr]`). |

---

## UI Diagnostic Actions

- **Check Hook Status (`status_check`):** Confirms the plugin is enabled and verifies runtime hooks (`xc_get_series`, `xc_get_series_info`) are active on the executing worker.
- **Inspect Series Timestamp State (`inspect_series`):** Summarizes active series/providers (or, given a specific `series_id` via API, returns per-provider upstream `last_modified`, `last_episode_refresh`, `_fencerr_refreshed_last_modified`, and whether an immediate refresh would trigger).

---

## Zero-Restart Lifecycle (Dispatcharr v0.35+)

- Installing, enabling, updating, disabling, and uninstalling through Dispatcharr's UI require **no Dispatcharr restart**: the plugin only declares `proxy_internals` (`requires_restart: false`), and sibling HTTP/Celery workers automatically converge within ~10 seconds via Dispatcharr's `.reload_state.json` refresh loop.
- Hook ownership uses weak references, native OS locking, exact function identity checks, and `weakref.finalize` teardown so disabled, removed, or replaced plugin instances cleanly unhook themselves across every worker without leaving stale wrappers behind.

---

## Installation

1. Download `Fencerr-<version>.zip` from the [Fencerr GitHub Releases](https://github.com/bruor/Fencerr/releases).
2. Upload the `.zip` archive in Dispatcharr (**Settings → Plugins → Import Plugin**) and enable **Fencerr**.
3. Run **Check Hook Status** in the plugin card to confirm `xc_get_series` and `xc_get_series_info` are active.

---

## Running Plugin Tests

```bash
python3 -m unittest discover -s tests -v
```
