# Fencerr Dispatcharr Plugin

Standalone Dispatcharr companion plugin that improves Xtream Codes (XC) series update detection for **Fencerr** and any other XC client (TiviMate, Smarters, IPTVX, etc.).

## What It Solves

1. **Accurate `last_modified` on `get_series` & `get_series_info`:**
   Dispatcharr stores the upstream provider's series update timestamp in `M3USeriesRelation.custom_properties["basic_data"]["last_modified"]`, yet the XC API endpoints expose Dispatcharr's internal row `updated_at` timestamp instead. When enabled, this plugin overlays the upstream `last_modified` timestamp so XC clients reliably see when new episodes drop.
2. **Immediate Episode Refreshes When Upstream Updates:**
   Dispatcharr caches detailed episode lists per series for 24 hours (`last_episode_refresh`). When `refresh_on_modified` is enabled and an XC client calls `get_series_info` for a series whose upstream `last_modified` is newer than the last refresh watermark, the plugin bypasses that 24-hour TTL once so Dispatcharr fetches the newly added episodes immediately.

## Settings

| Setting | Default | Description |
| :--- | :---: | :--- |
| `enabled` | `true` | Enable upstream `last_modified` overlay on XC series endpoints. |
| `refresh_on_modified` | `true` | Trigger an immediate Dispatcharr episode refresh when upstream `last_modified` advances past the last refresh watermark. |
| `log_level` | `standard` | `minimal`, `standard`, or `verbose` logging inside Dispatcharr logs. |

## Installation

1. Download `Fencerr-<version>.zip` from GitHub Releases.
2. Upload the `.zip` archive in Dispatcharr (**Settings -> Plugins -> Upload Plugin**) and enable **Fencerr**.
3. Use the built-in **Check Hook Status** action to confirm `xc_get_series` and `xc_get_series_info` are active.
