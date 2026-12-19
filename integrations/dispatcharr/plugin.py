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


# Sentinel distinguishing an omitted _config parameter from an explicit None row.
_UNSET = object()


def _normalize_log_level(raw) -> str:
    lvl = str(raw or "standard").strip().lower()
    if lvl in LOG_LEVEL_TIERS:
        return lvl
    return "standard"


def _active_log_level(log_level=None) -> str:
    if log_level is not None:
        return _normalize_log_level(log_level)
    if ACTIVE_PLUGIN is not None:
        try:
            return _normalize_log_level(ACTIVE_PLUGIN.get_setting("log_level", "standard"))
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
    log_level: str = None,
) -> None:
    """Emit a `[Fencerr]` log line respecting the plugin's `log_level` setting."""
    target = context_logger or logger
    configured = _active_log_level(log_level)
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
    version = "1.0.2"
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
            "description": "Summarize active series upstream last_modified vs Dispatcharr refresh state (or inspect a specific series_id via API).",
            "button_label": "Inspect Series",
            "button_variant": "outline",
            "button_color": "green",
        },
    ]

    def __init__(self):
        global ACTIVE_PLUGIN
        ACTIVE_PLUGIN = self
        self._cached_settings = {}
        cfg, _ = self._lookup_plugin_config()
        if cfg is not None and isinstance(getattr(cfg, "settings", None), dict):
            self._cached_settings = dict(cfg.settings)
        init_log_level = _normalize_log_level(self._cached_settings.get("log_level", "standard"))
        self._inject_hooks(log_level=init_log_level)
        _fencerr_log("minimal", logging.INFO, f"Plugin v{self.version} initialized.", log_level=init_log_level)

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

    def _lookup_plugin_config(self):
        """
        Resolve the persisted PluginConfig row from Dispatcharr's database.
        Returns `(cfg, db_available)`. `db_available=True` with `cfg=None` means the
        PluginConfig row was deleted or is absent across workers (fail closed).
        """
        try:
            plugins_models = self._import_module("apps.plugins.models")
            if plugins_models is None:
                return None, False
            PluginConfig = getattr(plugins_models, "PluginConfig", None)
            if PluginConfig is None:
                return None, False

            if __name__.startswith("_dispatcharr_plugin_"):
                runtime_key = __name__[len("_dispatcharr_plugin_"):].split(".", 1)[0]
                cfg = PluginConfig.objects.filter(key=runtime_key).first()
                if cfg is not None:
                    return cfg, True

            if __name__.startswith("plugins."):
                runtime_key = __name__.split(".", 1)[1]
                cfg = PluginConfig.objects.filter(key=runtime_key).first()
                if cfg is not None:
                    return cfg, True

            cfg = PluginConfig.objects.filter(key__iexact="fencerr").first()
            if cfg is not None:
                return cfg, True

            return PluginConfig.objects.filter(name__iexact="fencerr").first(), True
        except Exception:
            return None, False

    def _get_plugin_config(self):
        """Resolve the persisted PluginConfig row from Dispatcharr's database."""
        cfg, _ = self._lookup_plugin_config()
        return cfg

    def _setting_from_config(self, cfg, key: str, default=None):
        if cfg is not None and isinstance(getattr(cfg, "settings", None), dict):
            self._cached_settings = dict(cfg.settings)
            if key in cfg.settings:
                return cfg.settings[key]
        if key in self._cached_settings:
            return self._cached_settings[key]
        if default is not None:
            return default
        return DEFAULT_SETTINGS.get(key)

    def _is_enabled_from_config(self, cfg, db_available: bool) -> bool:
        if cfg is None:
            if db_available:
                return False
            return _coerce_bool(self._setting_from_config(None, "enabled", True), default=True)
        if hasattr(cfg, "enabled") and not bool(cfg.enabled):
            return False
        return _coerce_bool(self._setting_from_config(cfg, "enabled", True), default=True)

    def get_setting(self, key: str, default=None, *, _config=_UNSET):
        """Read a live plugin setting dynamically from Dispatcharr's PluginConfig."""
        if _config is not _UNSET:
            return self._setting_from_config(_config, key, default)
        cfg, _ = self._lookup_plugin_config()
        return self._setting_from_config(cfg, key, default)

    def is_enabled(self, *, _config=_UNSET, _db_available=None) -> bool:
        """Return True only when both Dispatcharr's PluginConfig.enabled and settings['enabled'] are True."""
        if _config is not _UNSET:
            return self._is_enabled_from_config(_config, bool(_db_available))
        cfg, db_available = self._lookup_plugin_config()
        return self._is_enabled_from_config(cfg, db_available)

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

            qs = (
                M3USeriesRelation.objects.filter(**rel_filters)
                .order_by("series_id", "-m3u_account__priority", "id")
            )
            try:
                rows = list(qs.distinct("series_id").values("series_id", "custom_properties"))
            except (NotImplementedError, TypeError, AttributeError):
                rows = qs.values("series_id", "custom_properties")
            except Exception as exc:
                if exc.__class__.__name__ == "NotSupportedError" or "distinct" in str(exc).lower():
                    rows = qs.values("series_id", "custom_properties")
                else:
                    raise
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

    def _prepare_series_info_refresh(self, series_id, *, _config=_UNSET, log_level: str = None):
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

        refresh_enabled = _coerce_bool(self.get_setting("refresh_on_modified", True, _config=_config), default=True)
        if not refresh_enabled:
            return upstream_ts, None

        rel_pk = getattr(rel, "pk", None) or getattr(rel, "id", None)
        last_refresh = getattr(rel, "last_episode_refresh", None)
        if last_refresh is None:
            # Dispatcharr's own xc_get_series_info already triggers a refresh when last_episode_refresh is None.
            # Return rel_pk so the watermark is recorded once that initial refresh completes.
            return upstream_ts, rel_pk

        last_refresh_ts = int(last_refresh.timestamp())
        prev_refreshed_mod = _parse_int(cprops.get("_fencerr_refreshed_last_modified")) or 0
        watermark = max(last_refresh_ts, prev_refreshed_mod)
        if upstream_ts <= watermark:
            return upstream_ts, None

        if rel_pk is None:
            return upstream_ts, None

        M3USeriesRelation.objects.filter(pk=rel_pk).update(last_episode_refresh=None)
        _fencerr_log(
            "minimal",
            logging.INFO,
            f"Series ID {parsed_sid}: upstream last_modified ({upstream_ts}) > watermark ({watermark}); triggered immediate episode refresh.",
            log_level=log_level,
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

    def _inject_hooks(self, *, log_level: str = None):
        """Dynamically wrap `apps.output.views.xc_get_series` and `xc_get_series_info`."""
        views_mod = self._get_output_views_module()
        if views_mod is None:
            _fencerr_log("minimal", logging.WARNING, "Could not import apps.output.views; XC hooks not injected.", log_level=log_level)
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
                cfg, db_available = plugin._lookup_plugin_config()
                if not plugin._is_enabled_from_config(cfg, db_available):
                    return result
                req_log_level = _normalize_log_level(plugin._setting_from_config(cfg, "log_level", "standard"))
                try:
                    enriched = plugin._enrich_series_list(result, category_id=category_id)
                    if enriched > 0:
                        _fencerr_log(
                            "verbose",
                            logging.INFO,
                            f"xc_get_series enriched {enriched}/{len(result)} series with upstream last_modified.",
                            log_level=req_log_level,
                        )
                except Exception as exc:
                    _fencerr_log("minimal", logging.WARNING, f"Error enriching xc_get_series: {exc}", log_level=req_log_level)
                return result

            hooked_xc_get_series._is_fencerr_patched = True
            views_mod.xc_get_series = hooked_xc_get_series
            _fencerr_log("standard", logging.INFO, "Injected Fencerr hook on apps.output.views.xc_get_series.", log_level=log_level)

        # 2. Hook xc_get_series_info(request, user, series_id)
        if hasattr(views_mod, "xc_get_series_info"):
            if not hasattr(views_mod, "_fencerr_orig_xc_get_series_info"):
                views_mod._fencerr_orig_xc_get_series_info = views_mod.xc_get_series_info
            orig_get_series_info = views_mod._fencerr_orig_xc_get_series_info

            @wraps(orig_get_series_info)
            def hooked_xc_get_series_info(request, user, series_id):
                plugin = ACTIVE_PLUGIN or self
                cfg, db_available = plugin._lookup_plugin_config()
                enabled = plugin._is_enabled_from_config(cfg, db_available)
                req_log_level = _normalize_log_level(plugin._setting_from_config(cfg, "log_level", "standard")) if enabled else "standard"
                upstream_ts = None
                triggered_rel_pk = None

                if enabled:
                    try:
                        upstream_ts, triggered_rel_pk = plugin._prepare_series_info_refresh(
                            series_id,
                            _config=cfg,
                            log_level=req_log_level,
                        )
                    except Exception as exc:
                        _fencerr_log("minimal", logging.WARNING, f"Error checking refresh trigger for series {series_id}: {exc}", log_level=req_log_level)

                result = orig_get_series_info(request, user, series_id)

                if enabled:
                    if triggered_rel_pk is not None and upstream_ts is not None:
                        try:
                            plugin._record_series_info_watermark(triggered_rel_pk, upstream_ts)
                        except Exception as exc:
                            _fencerr_log("minimal", logging.WARNING, f"Error recording refresh watermark for relation {triggered_rel_pk}: {exc}", log_level=req_log_level)

                    if upstream_ts is not None and isinstance(result, dict):
                        info_dict = result.get("info")
                        if isinstance(info_dict, dict):
                            info_dict["last_modified"] = str(upstream_ts)

                return result

            hooked_xc_get_series_info._is_fencerr_patched = True
            views_mod.xc_get_series_info = hooked_xc_get_series_info
            _fencerr_log("standard", logging.INFO, "Injected Fencerr hook on apps.output.views.xc_get_series_info.", log_level=log_level)

    def stop(self, context=None):
        """Called by Dispatcharr when disabling, reloading, or deleting the plugin."""
        global ACTIVE_PLUGIN
        ctx_logger = context.get("logger") if isinstance(context, dict) else None
        cached_log_level = _normalize_log_level(self._cached_settings.get("log_level", "standard"))
        views_mod = self._get_output_views_module()

        if views_mod is not None:
            if hasattr(views_mod, "_fencerr_orig_xc_get_series"):
                if getattr(getattr(views_mod, "xc_get_series", None), "_is_fencerr_patched", False):
                    views_mod.xc_get_series = views_mod._fencerr_orig_xc_get_series
                    _fencerr_log("minimal", logging.INFO, "Restored original xc_get_series.", context_logger=ctx_logger, log_level=cached_log_level)
                delattr(views_mod, "_fencerr_orig_xc_get_series")

            if hasattr(views_mod, "_fencerr_orig_xc_get_series_info"):
                if getattr(getattr(views_mod, "xc_get_series_info", None), "_is_fencerr_patched", False):
                    views_mod.xc_get_series_info = views_mod._fencerr_orig_xc_get_series_info
                    _fencerr_log("minimal", logging.INFO, "Restored original xc_get_series_info.", context_logger=ctx_logger, log_level=cached_log_level)
                delattr(views_mod, "_fencerr_orig_xc_get_series_info")

        if ACTIVE_PLUGIN is self:
            ACTIVE_PLUGIN = None

        reason = context.get("reason") if isinstance(context, dict) else None
        _fencerr_log("minimal", logging.INFO, f"Plugin stopped (reason={reason or 'manual'}).", context_logger=ctx_logger, log_level=cached_log_level)

    def run(self, action: str, params: dict = None, context: dict = None) -> dict:
        """Execute UI actions registered in plugin.json."""
        params = params or {}
        ctx_logger = context.get("logger") if isinstance(context, dict) else None

        if action == "status_check":
            views_mod = self._get_output_views_module()
            hooked_series = bool(views_mod is not None and getattr(getattr(views_mod, "xc_get_series", None), "_is_fencerr_patched", False))
            hooked_info = bool(views_mod is not None and getattr(getattr(views_mod, "xc_get_series_info", None), "_is_fencerr_patched", False))
            cfg, db_available = self._lookup_plugin_config()
            req_log_level = _normalize_log_level(self._setting_from_config(cfg, "log_level", "standard"))

            status = {
                "status": "ok" if (hooked_series and hooked_info) else "degraded",
                "version": self.version,
                "enabled": self._is_enabled_from_config(cfg, db_available),
                "refresh_on_modified": _coerce_bool(self._setting_from_config(cfg, "refresh_on_modified", True), default=True),
                "log_level": req_log_level,
                "hooks": {
                    "xc_get_series": hooked_series,
                    "xc_get_series_info": hooked_info,
                },
                "note": "status_check executes inside Dispatcharr's Celery worker; HTTP web worker hook state may differ until workers reload.",
            }
            _fencerr_log("standard", logging.INFO, f"Status check: hooks={status['hooks']}", context_logger=ctx_logger, log_level=req_log_level)
            return status

        if action == "inspect_series":
            vod_models = self._import_module("apps.vod.models")
            if vod_models is None:
                return {"status": "error", "message": "Dispatcharr apps.vod.models unavailable."}
            M3USeriesRelation = getattr(vod_models, "M3USeriesRelation", None)
            if M3USeriesRelation is None:
                return {"status": "error", "message": "M3USeriesRelation model unavailable."}

            raw_sid = params.get("series_id")
            if raw_sid is None or str(raw_sid).strip() == "":
                qs = (
                    M3USeriesRelation.objects.filter(m3u_account__is_active=True)
                    .order_by("series_id", "-m3u_account__priority", "id")
                    .values("series_id", "custom_properties", "last_episode_refresh")
                )
                row_iter = qs.iterator(chunk_size=1000) if hasattr(qs, "iterator") else qs
                now_ts = int(time.time())
                active_relations = 0
                with_upstream_ts = 0
                pending_refresh = 0
                samples = []
                for row in row_iter:
                    active_relations += 1
                    r_sid = row.get("series_id") if isinstance(row, dict) else getattr(row, "series_id", None)
                    cprops = (row.get("custom_properties") if isinstance(row, dict) else getattr(row, "custom_properties", None)) or {}
                    last_refresh = row.get("last_episode_refresh") if isinstance(row, dict) else getattr(row, "last_episode_refresh", None)
                    upstream_ts = _parse_upstream_last_modified(cprops, now_ts=now_ts)
                    last_refresh_ts = int(last_refresh.timestamp()) if last_refresh is not None else None
                    watermark = max(last_refresh_ts or 0, _parse_int(cprops.get("_fencerr_refreshed_last_modified")) or 0)
                    would_trigger = bool(
                        upstream_ts is not None
                        and last_refresh_ts is not None
                        and upstream_ts > watermark
                    )
                    if upstream_ts is not None:
                        with_upstream_ts += 1
                    if would_trigger:
                        pending_refresh += 1
                    if len(samples) < 10:
                        samples.append({
                            "series_id": r_sid,
                            "upstream_last_modified": upstream_ts,
                            "last_episode_refresh": last_refresh.isoformat() if last_refresh is not None else None,
                            "refreshed_watermark": cprops.get("_fencerr_refreshed_last_modified"),
                            "would_trigger_immediate_refresh": would_trigger,
                        })
                return {
                    "status": "ok",
                    "mode": "summary",
                    "active_relations": active_relations,
                    "with_upstream_last_modified": with_upstream_ts,
                    "pending_immediate_refresh": pending_refresh,
                    "samples": samples,
                }

            sid = _parse_int(raw_sid)
            if sid is None or sid <= 0:
                return {"status": "error", "message": "Provide a valid numeric series_id."}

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
