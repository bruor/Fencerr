import importlib
import logging
import time
from functools import wraps

logger = logging.getLogger(__name__)

# Module-level pointer to the active plugin instance.
ACTIVE_PLUGIN = None

DEFAULT_SETTINGS = {
    "enabled": True,
    "refresh_on_modified": True,
    "log_level": "standard",
}

LOG_LEVEL_TIERS = {
    "minimal": 0,
    "standard": 1,
    "verbose": 2,
}

# Maximum acceptable future clock skew (seconds) for upstream last_modified timestamps.
MAX_FUTURE_SKEW_SECS = 86400
# PostgreSQL/SQLite safe chunk size for series_id__in lookups.
RELATION_QUERY_CHUNK_SIZE = 2000


def _active_log_level() -> str:
    if ACTIVE_PLUGIN is not None:
        try:
            raw = ACTIVE_PLUGIN.get_setting("log_level", "standard")
            lvl = str(raw or "standard").strip().lower()
            if lvl in LOG_LEVEL_TIERS:
                return lvl
        except Exception:
            pass
    return "standard"


def _fencerr_log(
    tier: str,
    level: int,
    message: str,
    *,
    context_logger=None,
    exc_info: bool = False,
) -> None:
    """Emit a `[Fencerr]` log line respecting the plugin's `log_level` setting."""
    target = context_logger or logger
    configured = _active_log_level()
    configured_rank = LOG_LEVEL_TIERS.get(configured, 1)
    tier_rank = LOG_LEVEL_TIERS.get(tier, 1)

    if level < logging.WARNING and configured_rank < tier_rank:
        if tier == "verbose" and configured == "standard":
            target.debug(f"[Fencerr] {message}")
        return

    if tier == "verbose" and configured == "verbose" and level < logging.WARNING:
        target.info(f"[Fencerr][verbose] {message}", exc_info=exc_info)
        return

    target.log(level, f"[Fencerr] {message}", exc_info=exc_info)


def _coerce_bool(val, default: bool = False) -> bool:
    if isinstance(val, bool):
        return val
    if val is None:
        return default
    raw = str(val).strip().lower()
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    return default


def _parse_int(val):
    """Parse an int or numeric string cleanly; return None if invalid."""
    if val is None or isinstance(val, bool):
        return None
    try:
        return int(float(str(val).strip()))
    except (ValueError, TypeError):
        return None


def _parse_upstream_last_modified(custom_properties, now_ts=None):
    """
    Extract and validate M3USeriesRelation.custom_properties['basic_data']['last_modified'].
    Rejects missing, non-positive, or far-future timestamps (> now + 24h) to avoid bogus triggers.
    """
    if not isinstance(custom_properties, dict):
        return None
    basic_data = custom_properties.get("basic_data")
    if not isinstance(basic_data, dict):
        return None
    ts = _parse_int(basic_data.get("last_modified"))
    if ts is None or ts <= 0:
        return None
    ref_now = int(time.time()) if now_ts is None else int(now_ts)
    if ts > ref_now + MAX_FUTURE_SKEW_SECS:
        return None
    return ts


class Plugin:
    name = "Fencerr"
    version = "1.0.1"
    description = (
        "Improves Dispatcharr's Xtream Codes (XC) series update detection for Fencerr and any "
        "standalone XC client by exposing upstream last_modified timestamps on get_series/get_series_info "
        "and optionally allowing client get_series_info requests to bypass the 24-hour cache once when a "
        "series has updated upstream (zero background polling)."
    )
    author = "bruor"
    help_url = "https://github.com/bruor/Fencerr"

    fields = [
        {
            "id": "enabled",
            "label": "Enable Fencerr XC Enhancer",
            "type": "boolean",
            "default": True,
            "help_text": "Master switch to expose upstream last_modified timestamps on XC get_series and get_series_info responses.",
            "description": "Master switch to expose upstream last_modified timestamps on XC get_series and get_series_info responses.",
        },
        {
            "id": "refresh_on_modified",
            "label": "Refresh Episodes Immediately When Upstream Updates",
            "type": "boolean",
            "default": True,
            "help_text": "When an XC client calls get_series_info for a series whose upstream last_modified is newer than Dispatcharr's last episode refresh, bypass the 24-hour cache window once so new episodes appear immediately.",
            "description": "Bypass Dispatcharr's 24-hour episode cache window once whenever upstream last_modified advances past the last refresh watermark.",
        },
        {
            "id": "log_level",
            "type": "select",
            "label": "Plugin Log Level",
            "description": "Minimal: errors, startup/stop, and immediate refreshes. Standard: adds normal hook activity and actions. Verbose: logs detailed pass statistics at INFO level.",
            "help_text": "Controls Fencerr plugin logging verbosity inside Dispatcharr logs.",
            "default": "standard",
            "options": [
                {"label": "Minimal (Errors, Refreshes & Lifecycle)", "value": "minimal"},
                {"label": "Standard (Default)", "value": "standard"},
                {"label": "Verbose (Detailed XC Query Metrics)", "value": "verbose"},
            ],
        },
    ]

    actions = [
        {
            "id": "status_check",
            "label": "Check Hook Status",
            "description": "Verify Fencerr XC enhancer hook status and active settings.",
            "button_label": "Check Status",
            "button_variant": "filled",
            "button_color": "blue",
        },
        {
            "id": "inspect_series",
            "label": "Inspect Series Timestamp State",
            "description": "Inspect upstream last_modified vs Dispatcharr refresh state for a given Series ID.",
            "button_label": "Inspect Series",
            "button_variant": "outline",
            "button_color": "green",
            "params": [
                {
                    "id": "series_id",
                    "label": "Series ID",
                    "type": "string",
                    "default": "",
                    "placeholder": "e.g. 1234",
                    "description": "Internal Dispatcharr Series ID to inspect.",
                }
            ],
        },
    ]

    def __init__(self):
        global ACTIVE_PLUGIN
        ACTIVE_PLUGIN = self
        self._cached_settings = {}
        self._inject_hooks()
        _fencerr_log("minimal", logging.INFO, f"Plugin v{self.version} initialized.")

    @staticmethod
    def _import_module(module_path: str):
        """Import a Dispatcharr module cleanly via importlib so concurrent worker startup waits for import locks."""
        try:
            return importlib.import_module(module_path)
        except ImportError:
            return None

    @classmethod
    def _get_output_views_module(cls):
        return cls._import_module("apps.output.views")

    def _get_plugin_config(self):
        """Resolve the persisted PluginConfig row from Dispatcharr's database."""
        try:
            plugins_models = self._import_module("apps.plugins.models")
            if plugins_models is None:
                return None
            PluginConfig = getattr(plugins_models, "PluginConfig", None)
            if PluginConfig is None:
                return None

            if __name__.startswith("_dispatcharr_plugin_"):
                runtime_key = __name__[len("_dispatcharr_plugin_"):].split(".", 1)[0]
                cfg = PluginConfig.objects.filter(key=runtime_key).first()
                if cfg is not None:
                    return cfg

            if __name__.startswith("plugins."):
                runtime_key = __name__.split(".", 1)[1]
                cfg = PluginConfig.objects.filter(key=runtime_key).first()
                if cfg is not None:
                    return cfg

            cfg = PluginConfig.objects.filter(key__iexact="fencerr").first()
            if cfg is not None:
                return cfg

            return PluginConfig.objects.filter(name__iexact="fencerr").first()
        except Exception:
            return None

    def get_setting(self, key: str, default=None):
        """Read a live plugin setting dynamically from Dispatcharr's PluginConfig."""
        try:
            cfg = self._get_plugin_config()
            if cfg is not None and isinstance(getattr(cfg, "settings", None), dict):
                self._cached_settings = dict(cfg.settings)
                if key in cfg.settings:
                    return cfg.settings[key]
        except Exception:
            pass

        if key in self._cached_settings:
            return self._cached_settings[key]
        if default is not None:
            return default
        return DEFAULT_SETTINGS.get(key)

    def is_enabled(self) -> bool:
        """Return True only when both Dispatcharr's PluginConfig.enabled and settings['enabled'] are True."""
        cfg = self._get_plugin_config()
        if cfg is not None and hasattr(cfg, "enabled") and not bool(cfg.enabled):
            return False
        return _coerce_bool(self.get_setting("enabled", True), default=True)

    def _enrich_series_list(self, series_list, category_id=None) -> int:
        """
        Overlay Dispatcharr's M3USeriesRelation.updated_at `last_modified` values with the
        upstream provider's `custom_properties['basic_data']['last_modified']` when valid.
        """
        if not isinstance(series_list, list) or not series_list:
            return 0

        vod_models = self._import_module("apps.vod.models")
        if vod_models is None:
            return 0
        M3USeriesRelation = getattr(vod_models, "M3USeriesRelation", None)
        if M3USeriesRelation is None:
            return 0

        series_ids = []
        seen_ids = set()
        for item in series_list:
            if not isinstance(item, dict):
                continue
            sid = _parse_int(item.get("series_id"))
            if sid is not None and sid > 0 and sid not in seen_ids:
                seen_ids.add(sid)
                series_ids.append(sid)

        if not series_ids:
            return 0

        now_ts = int(time.time())
        winning_ts_by_series = {}

        for start in range(0, len(series_ids), RELATION_QUERY_CHUNK_SIZE):
            chunk = series_ids[start:start + RELATION_QUERY_CHUNK_SIZE]
            rel_filters = {
                "series_id__in": chunk,
                "m3u_account__is_active": True,
            }
            if category_id:
                rel_filters["category_id"] = category_id

            rows = (
                M3USeriesRelation.objects.filter(**rel_filters)
                .order_by("series_id", "-m3u_account__priority", "id")
                .values("series_id", "custom_properties")
            )
            for row in rows:
                sid = row.get("series_id") if isinstance(row, dict) else getattr(row, "series_id", None)
                if sid is None or sid in winning_ts_by_series:
                    continue
                cprops = row.get("custom_properties") if isinstance(row, dict) else getattr(row, "custom_properties", None)
                upstream_ts = _parse_upstream_last_modified(cprops, now_ts=now_ts)
                # Record first winning relation per series_id (None marks no valid upstream timestamp)
                winning_ts_by_series[sid] = upstream_ts

        updated_count = 0
        for item in series_list:
            if not isinstance(item, dict):
                continue
            sid = _parse_int(item.get("series_id"))
            if sid is None:
                continue
            upstream_ts = winning_ts_by_series.get(sid)
            if upstream_ts is not None:
                item["last_modified"] = str(upstream_ts)
                updated_count += 1
        return updated_count

    def _prepare_series_info_refresh(self, series_id):
        """
        Inspect the winning M3USeriesRelation for `series_id`. If `refresh_on_modified` is enabled
        and upstream `last_modified` exceeds `max(last_episode_refresh, _fencerr_refreshed_last_modified)`,
        clear `last_episode_refresh` so Dispatcharr refreshes episodes immediately.

        Returns `(winning_upstream_ts, triggered_rel_pk)`.
        """
        parsed_sid = _parse_int(series_id)
        if parsed_sid is None or parsed_sid <= 0:
            return None, None

        vod_models = self._import_module("apps.vod.models")
        if vod_models is None:
            return None, None
        M3USeriesRelation = getattr(vod_models, "M3USeriesRelation", None)
        if M3USeriesRelation is None:
            return None, None

        rel = (
            M3USeriesRelation.objects.filter(
                series_id=parsed_sid,
                m3u_account__is_active=True,
            )
            .order_by("-m3u_account__priority", "id")
            .first()
        )
        if rel is None:
            return None, None

        cprops = getattr(rel, "custom_properties", None) or {}
        now_ts = int(time.time())
        upstream_ts = _parse_upstream_last_modified(cprops, now_ts=now_ts)
        if upstream_ts is None:
            return None, None

        refresh_enabled = _coerce_bool(self.get_setting("refresh_on_modified", True), default=True)
        if not refresh_enabled:
            return upstream_ts, None

        last_refresh = getattr(rel, "last_episode_refresh", None)
        if last_refresh is None:
            # Dispatcharr's own xc_get_series_info already triggers a refresh when last_episode_refresh is None.
            return upstream_ts, None

        last_refresh_ts = int(last_refresh.timestamp())
        prev_refreshed_mod = _parse_int(cprops.get("_fencerr_refreshed_last_modified")) or 0
        watermark = max(last_refresh_ts, prev_refreshed_mod)
        if upstream_ts <= watermark:
            return upstream_ts, None

        rel_pk = getattr(rel, "pk", None) or getattr(rel, "id", None)
        if rel_pk is None:
            return upstream_ts, None

        M3USeriesRelation.objects.filter(pk=rel_pk).update(last_episode_refresh=None)
        _fencerr_log(
            "minimal",
            logging.INFO,
            f"Series ID {parsed_sid}: upstream last_modified ({upstream_ts}) > watermark ({watermark}); triggered immediate episode refresh.",
        )
        return upstream_ts, rel_pk

    def _record_series_info_watermark(self, rel_pk, upstream_ts: int) -> None:
        """
        Persist `_fencerr_refreshed_last_modified = upstream_ts` only after Dispatcharr's
        `refresh_series_episodes` succeeded (indicated by non-None `last_episode_refresh`).
        """
        vod_models = self._import_module("apps.vod.models")
        if vod_models is None:
            return
        M3USeriesRelation = getattr(vod_models, "M3USeriesRelation", None)
        if M3USeriesRelation is None:
            return

        rel = M3USeriesRelation.objects.filter(pk=rel_pk).first()
        if rel is None or getattr(rel, "last_episode_refresh", None) is None:
            return

        cprops = dict(getattr(rel, "custom_properties", None) or {})
        cprops["_fencerr_refreshed_last_modified"] = int(upstream_ts)
        rel.custom_properties = cprops
        rel.save(update_fields=["custom_properties"])

    def _inject_hooks(self):
        """Dynamically wrap `apps.output.views.xc_get_series` and `xc_get_series_info`."""
        views_mod = self._get_output_views_module()
        if views_mod is None:
            _fencerr_log("minimal", logging.WARNING, "Could not import apps.output.views; XC hooks not injected.")
            return

        # 1. Hook xc_get_series(request, user, category_id=None)
        if hasattr(views_mod, "xc_get_series"):
            if not hasattr(views_mod, "_fencerr_orig_xc_get_series"):
                views_mod._fencerr_orig_xc_get_series = views_mod.xc_get_series
            orig_get_series = views_mod._fencerr_orig_xc_get_series

            @wraps(orig_get_series)
            def hooked_xc_get_series(request, user, category_id=None):
                result = orig_get_series(request, user, category_id)
                plugin = ACTIVE_PLUGIN or self
                if not plugin.is_enabled():
                    return result
                try:
                    enriched = plugin._enrich_series_list(result, category_id=category_id)
                    if enriched > 0:
                        _fencerr_log(
                            "verbose",
                            logging.INFO,
                            f"xc_get_series enriched {enriched}/{len(result)} series with upstream last_modified.",
                        )
                except Exception as exc:
                    _fencerr_log("minimal", logging.WARNING, f"Error enriching xc_get_series: {exc}")
                return result

            hooked_xc_get_series._is_fencerr_patched = True
            views_mod.xc_get_series = hooked_xc_get_series
            _fencerr_log("standard", logging.INFO, "Injected Fencerr hook on apps.output.views.xc_get_series.")

        # 2. Hook xc_get_series_info(request, user, series_id)
        if hasattr(views_mod, "xc_get_series_info"):
            if not hasattr(views_mod, "_fencerr_orig_xc_get_series_info"):
                views_mod._fencerr_orig_xc_get_series_info = views_mod.xc_get_series_info
            orig_get_series_info = views_mod._fencerr_orig_xc_get_series_info

            @wraps(orig_get_series_info)
            def hooked_xc_get_series_info(request, user, series_id):
                plugin = ACTIVE_PLUGIN or self
                enabled = plugin.is_enabled()
                upstream_ts = None
                triggered_rel_pk = None

                if enabled:
                    try:
                        upstream_ts, triggered_rel_pk = plugin._prepare_series_info_refresh(series_id)
                    except Exception as exc:
                        _fencerr_log("minimal", logging.WARNING, f"Error checking refresh trigger for series {series_id}: {exc}")

                result = orig_get_series_info(request, user, series_id)

                if enabled:
                    if triggered_rel_pk is not None and upstream_ts is not None:
                        try:
                            plugin._record_series_info_watermark(triggered_rel_pk, upstream_ts)
                        except Exception as exc:
                            _fencerr_log("minimal", logging.WARNING, f"Error recording refresh watermark for relation {triggered_rel_pk}: {exc}")

                    if upstream_ts is not None and isinstance(result, dict):
                        info_dict = result.get("info")
                        if isinstance(info_dict, dict):
                            info_dict["last_modified"] = str(upstream_ts)

                return result

            hooked_xc_get_series_info._is_fencerr_patched = True
            views_mod.xc_get_series_info = hooked_xc_get_series_info
            _fencerr_log("standard", logging.INFO, "Injected Fencerr hook on apps.output.views.xc_get_series_info.")

    def stop(self, context=None):
        """Called by Dispatcharr when disabling, reloading, or deleting the plugin."""
        global ACTIVE_PLUGIN
        ctx_logger = context.get("logger") if isinstance(context, dict) else None
        views_mod = self._get_output_views_module()

        if views_mod is not None:
            if hasattr(views_mod, "_fencerr_orig_xc_get_series"):
                views_mod.xc_get_series = views_mod._fencerr_orig_xc_get_series
                delattr(views_mod, "_fencerr_orig_xc_get_series")
                _fencerr_log("minimal", logging.INFO, "Restored original xc_get_series.", context_logger=ctx_logger)

            if hasattr(views_mod, "_fencerr_orig_xc_get_series_info"):
                views_mod.xc_get_series_info = views_mod._fencerr_orig_xc_get_series_info
                delattr(views_mod, "_fencerr_orig_xc_get_series_info")
                _fencerr_log("minimal", logging.INFO, "Restored original xc_get_series_info.", context_logger=ctx_logger)

        if ACTIVE_PLUGIN is self:
            ACTIVE_PLUGIN = None

        reason = context.get("reason") if isinstance(context, dict) else None
        _fencerr_log("minimal", logging.INFO, f"Plugin stopped (reason={reason or 'manual'}).", context_logger=ctx_logger)

    def run(self, action: str, params: dict = None, context: dict = None) -> dict:
        """Execute UI actions registered in plugin.json."""
        params = params or {}
        ctx_logger = context.get("logger") if isinstance(context, dict) else None

        if action == "status_check":
            views_mod = self._get_output_views_module()
            hooked_series = bool(views_mod is not None and getattr(getattr(views_mod, "xc_get_series", None), "_is_fencerr_patched", False))
            hooked_info = bool(views_mod is not None and getattr(getattr(views_mod, "xc_get_series_info", None), "_is_fencerr_patched", False))

            status = {
                "status": "ok" if (hooked_series and hooked_info) else "degraded",
                "version": self.version,
                "enabled": self.is_enabled(),
                "refresh_on_modified": _coerce_bool(self.get_setting("refresh_on_modified", True), default=True),
                "log_level": str(self.get_setting("log_level", "standard")),
                "hooks": {
                    "xc_get_series": hooked_series,
                    "xc_get_series_info": hooked_info,
                },
            }
            _fencerr_log("standard", logging.INFO, f"Status check: hooks={status['hooks']}", context_logger=ctx_logger)
            return status

        if action == "inspect_series":
            sid = _parse_int(params.get("series_id"))
            if sid is None or sid <= 0:
                return {"status": "error", "message": "Provide a valid numeric series_id."}

            vod_models = self._import_module("apps.vod.models")
            if vod_models is None:
                return {"status": "error", "message": "Dispatcharr apps.vod.models unavailable."}
            M3USeriesRelation = getattr(vod_models, "M3USeriesRelation", None)
            if M3USeriesRelation is None:
                return {"status": "error", "message": "M3USeriesRelation model unavailable."}

            rel = (
                M3USeriesRelation.objects.filter(series_id=sid, m3u_account__is_active=True)
                .order_by("-m3u_account__priority", "id")
                .first()
            )
            if rel is None:
                return {"status": "not_found", "series_id": sid, "message": "No active M3USeriesRelation found."}

            cprops = getattr(rel, "custom_properties", None) or {}
            upstream_ts = _parse_upstream_last_modified(cprops)
            last_refresh = getattr(rel, "last_episode_refresh", None)
            last_refresh_ts = int(last_refresh.timestamp()) if last_refresh is not None else None
            watermark = max(last_refresh_ts or 0, _parse_int(cprops.get("_fencerr_refreshed_last_modified")) or 0)
            would_trigger = bool(
                upstream_ts is not None
                and last_refresh_ts is not None
                and upstream_ts > watermark
            )

            return {
                "status": "ok",
                "series_id": sid,
                "upstream_last_modified": upstream_ts,
                "last_episode_refresh": last_refresh.isoformat() if last_refresh is not None else None,
                "refreshed_watermark": cprops.get("_fencerr_refreshed_last_modified"),
                "would_trigger_immediate_refresh": would_trigger,
            }

        return {"status": "error", "message": f"Unknown action: {action}"}
