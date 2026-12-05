# Fencerr Dispatcharr Companion Plugin

Standalone [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) plugin (`manifest_version: 2`) that improves Xtream Codes (XC) series update detection for **[Fencerr](../../README.md)** and **any standalone XC player** (TiviMate, Smarters, IPTVX, etc.) with **zero background polling**.

---

## What It Solves

1. **Accurate `last_modified` on `get_series` & `get_series_info`:**
   Dispatcharr stores the upstream provider's series update timestamp in `M3USeriesRelation.custom_properties["basic_data"]["last_modified"]`, while its XC API endpoints normally expose Dispatcharr's internal row `updated_at` timestamp instead. When enabled, this plugin overlays the real upstream `last_modified` timestamp using local Dispatcharr database reads only, so **Fencerr** and other XC clients reliably detect when new episodes arrive.
2. **Client-Driven Episode Refresh When Upstream Updates:**
   Dispatcharr caches per-series episode lists for 24 hours (`last_episode_refresh`). The plugin never triggers background refreshes on its own; only when a connected XC client requests `get_series_info` for a series whose upstream `last_modified` is newer than the last refresh watermark — and `refresh_on_modified` is enabled — does it bypass that 24-hour window once so Dispatcharr fetches the newly added episodes immediately.

---

## Settings

| Setting | Default | Description |
| :--- | :---: | :--- |
| `enabled` | `true` | Enable upstream `last_modified` overlay on XC `get_series` and `get_series_info` responses. |
| `refresh_on_modified` | `true` | Allow client `get_series_info` calls to bypass Dispatcharr's 24-hour episode cache once when upstream `last_modified` advances past the last refresh watermark. |
| `log_level` | `standard` | `minimal`, `standard`, or `verbose` logging inside Dispatcharr logs (`[Fencerr]`). |

---

## UI Diagnostic Actions

- **Check Hook Status (`status_check`):** Confirms the plugin is enabled and verifies runtime hooks (`xc_get_series`, `xc_get_series_info`) are active.
- **Inspect Series Timestamp State (`inspect_series`):** Given a Dispatcharr `series_id`, compares the upstream `last_modified` value against `last_episode_refresh` and `_fencerr_refreshed_last_modified` to show whether an immediate refresh would trigger.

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
