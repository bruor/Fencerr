import importlib
import logging
import threading
import time
import weakref
from functools import wraps

logger = logging.getLogger(__name__)

# Weak module-level pointer to the active plugin instance so PluginManager._registry
# remains the sole strong owner (enabling deterministic teardown on unload).
_ACTIVE_PLUGIN_REF = None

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


def _get_active_plugin():
    ref = _ACTIVE_PLUGIN_REF
    return ref() if ref is not None else None


def _new_native_rlock():
    """Return a native OS RLock safe across gevent hubs and Dispatcharr's leader OS thread."""
    try:
        gevent_monkey = importlib.import_module("gevent.monkey")
        if gevent_monkey.is_module_patched("threading"):
            return gevent_monkey.get_original("threading", "RLock")()
    except Exception:
        pass
    return threading.RLock()


def _get_views_hook_lock(views_mod):
    lock = getattr(views_mod, "_fencerr_hook_lock", None)
    if lock is None:
        lock = _new_native_rlock()
        views_mod._fencerr_hook_lock = lock
    return lock


def _normalize_log_level(raw) -> str:
    lvl = str(raw or "standard").strip().lower()
    if lvl in LOG_LEVEL_TIERS:
        return lvl
    return "standard"


def _active_log_level(log_level=None) -> str:
    if log_level is not None:
        return _normalize_log_level(log_level)
    active = _get_active_plugin()
    if active is not None:
        try:
            return _normalize_log_level(active.get_setting("log_level", "standard"))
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


def _validate_upstream_last_modified(raw_val, now_ts=None):
    """Validate an extracted upstream last_modified timestamp (reject <=0 or >now+24h)."""
    ts = _parse_int(raw_val)
    if ts is None or ts <= 0:
        return None
    ref_now = int(time.time()) if now_ts is None else int(now_ts)
    if ts > ref_now + MAX_FUTURE_SKEW_SECS:
        return None
    return ts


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
    return _validate_upstream_last_modified(basic_data.get("last_modified"), now_ts=now_ts)


def _annotate_relation_timestamps(qs, *, include_watermark: bool = False):
    """
    Project only needed scalar JSONB keys via Django's KeyTransform/KeyTextTransform
    to avoid loading full custom_properties blobs across large VOD catalogs.
    Returns `(queryset, annotated_bool)`.
    """
    if not hasattr(qs, "annotate"):
        return qs, False
    try:
        json_mod = importlib.import_module("django.db.models.fields.json")
        KeyTextTransform = getattr(json_mod, "KeyTextTransform", None)
        KeyTransform = getattr(json_mod, "KeyTransform", None)
        if KeyTextTransform is None or KeyTransform is None:
            return qs, False
        annotations = {
            "fencerr_upstream_lm": KeyTextTransform(
                "last_modified", KeyTransform("basic_data", "custom_properties")
            ),
        }
        if include_watermark:
            annotations["fencerr_refreshed_lm"] = KeyTextTransform(
                "_fencerr_refreshed_last_modified", "custom_properties"
            )
        return qs.annotate(**annotations), True
    except (ImportError, AttributeError, TypeError, NotImplementedError):
        return qs, False
    except Exception:
        return qs, False


def _evaluate_series_relations(rel_entries):
    """
    Evaluate all active M3USeriesRelation entries for a single series (ordered highest
    account priority first, then ascending relation id).

    Returns a dict with:
      - `max_upstream_ts`: max valid upstream timestamp across all active relations (or None)
      - `primary_needs_clear`: True if primary has already been refreshed and upstream bumped
      - `primary_watermark_target`: `(pk, upstream_ts)` when primary watermark should be recorded
      - `secondary_refresh_targets`: list of secondary entries requiring `refresh_series_episodes`
    """
    if not rel_entries:
        return {
            "max_upstream_ts": None,
            "primary_needs_clear": False,
            "primary_watermark_target": None,
            "secondary_refresh_targets": [],
        }

    max_upstream_ts = max(
        (entry["upstream_ts"] for entry in rel_entries if entry["upstream_ts"] is not None),
        default=None,
    )

    primary = rel_entries[0]
    primary_last_refresh = primary["last_episode_refresh"]
    primary_last_refresh_ts = int(primary_last_refresh.timestamp()) if primary_last_refresh is not None else None
    primary_watermark = max(primary_last_refresh_ts or 0, primary["prev_watermark"] or 0)
    primary_needs_clear = bool(
        primary["upstream_ts"] is not None
        and primary_last_refresh_ts is not None
        and primary["upstream_ts"] > primary_watermark
    )
    primary_watermark_target = (
        (primary["pk"], primary["upstream_ts"])
        if (
            primary["upstream_ts"] is not None
            and primary["pk"] is not None
            and (primary_last_refresh_ts is None or primary_needs_clear)
        )
        else None
    )

    series_refreshed_watermark = max(
        (
            max(int(entry["last_episode_refresh"].timestamp()), entry["prev_watermark"] or 0)
            for entry in rel_entries
            if entry["last_episode_refresh"] is not None
        ),
        default=0,
    )
    primary_upstream_ts = primary["upstream_ts"]

    secondary_refresh_targets = []
    for entry in rel_entries[1:]:
        up_ts = entry["upstream_ts"]
        if up_ts is None:
            continue
        last_refresh = entry["last_episode_refresh"]
        if last_refresh is not None:
            entry_wm = max(int(last_refresh.timestamp()), entry["prev_watermark"] or 0)
            if up_ts > entry_wm:
                secondary_refresh_targets.append(entry)
        else:
            baseline_known = series_refreshed_watermark > 0 or primary_upstream_ts is not None
            baseline = max(series_refreshed_watermark, primary_upstream_ts or 0)
            if baseline_known and up_ts > baseline:
                secondary_refresh_targets.append(entry)

    return {
        "max_upstream_ts": max_upstream_ts,
        "primary_needs_clear": primary_needs_clear,
        "primary_watermark_target": primary_watermark_target,
        "secondary_refresh_targets": secondary_refresh_targets,
    }


def _restore_hooks(
    views_mod,
    own_series_hook,
    own_info_hook,
    log_level: str = "standard",
    *,
    context_logger=None,
) -> None:
    """
    Restore original Dispatcharr functions if and only if they are still owned by this
    plugin instance. Leaves newer Fencerr wrappers and third-party wrappers untouched.
    Never performs DB queries or logs while holding the hook lock.
    """
    if views_mod is None:
        return

    restored_names = []
    lock = _get_views_hook_lock(views_mod)
    with lock:
        for attr_name, orig_attr_name, own_hook in (
            ("xc_get_series", "_fencerr_orig_xc_get_series", own_series_hook),
            ("xc_get_series_info", "_fencerr_orig_xc_get_series_info", own_info_hook),
        ):
            if own_hook is None:
                continue
            current = getattr(views_mod, attr_name, None)
            if current is own_hook:
                orig = getattr(own_hook, "_fencerr_orig", None) or getattr(views_mod, orig_attr_name, None)
                if orig is not None:
                    setattr(views_mod, attr_name, orig)
                    restored_names.append(attr_name)
                if hasattr(views_mod, orig_attr_name):
                    delattr(views_mod, orig_attr_name)
            elif getattr(current, "_is_fencerr_patched", False):
                # A newer Fencerr instance already took over this hook; do not clobber it.
                continue
            else:
                # Third-party wrapper owns this attribute; leave it intact and drop stale pointer.
                if hasattr(views_mod, orig_attr_name):
                    delattr(views_mod, orig_attr_name)

    for attr_name in restored_names:
        _fencerr_log(
            "minimal",
            logging.INFO,
            f"Restored original {attr_name}.",
            context_logger=context_logger,
            log_level=log_level,
        )


def _row_value(row, key):
    return row.get(key) if isinstance(row, dict) else getattr(row, key, None)


def _entry_from_relation_row(row, *, annotated: bool, now_ts: int):
    if annotated:
        upstream_ts = _validate_upstream_last_modified(_row_value(row, "fencerr_upstream_lm"), now_ts=now_ts)
        prev_wm = _parse_int(_row_value(row, "fencerr_refreshed_lm")) or 0
    else:
        cprops = _row_value(row, "custom_properties") or {}
        upstream_ts = _parse_upstream_last_modified(cprops, now_ts=now_ts)
        prev_wm = (_parse_int(cprops.get("_fencerr_refreshed_last_modified")) or 0) if isinstance(cprops, dict) else 0
    return {
        "rel": None,
        "pk": _row_value(row, "id") or _row_value(row, "pk"),
        "upstream_ts": upstream_ts,
        "last_episode_refresh": _row_value(row, "last_episode_refresh"),
        "prev_watermark": prev_wm,
    }


def _entry_from_relation_obj(rel, *, now_ts: int):
    cprops = getattr(rel, "custom_properties", None) or {}
    if not isinstance(cprops, dict):
        cprops = {}
    return {
        "rel": rel,
        "pk": getattr(rel, "pk", None) or getattr(rel, "id", None),
        "upstream_ts": _parse_upstream_last_modified(cprops, now_ts=now_ts),
        "last_episode_refresh": getattr(rel, "last_episode_refresh", None),
        "prev_watermark": _parse_int(cprops.get("_fencerr_refreshed_last_modified")) or 0,
    }


def _summarize_series_group(series_id, entries):
    evaluation = _evaluate_series_relations(entries)
    primary = entries[0]
    last_refresh = primary["last_episode_refresh"]
    would_trigger = bool(evaluation["primary_needs_clear"] or evaluation["secondary_refresh_targets"])
    sample = {
        "series_id": series_id,
        "upstream_last_modified": evaluation["max_upstream_ts"],
        "last_episode_refresh": last_refresh.isoformat() if last_refresh is not None else None,
        "refreshed_watermark": primary["prev_watermark"] or None,
        "provider_count": len(entries),
        "would_trigger_immediate_refresh": would_trigger,
    }
    return evaluation, would_trigger, sample


class Plugin:
    name = "Fencerr"
    version = "1.0.3"
    description = (
        "Improves Dispatcharr's Xtream Codes (XC) series update detection for Fencerr and any "
        "standalone XC client by exposing the latest valid upstream last_modified timestamp across "
        "active providers on get_series/get_series_info and optionally triggering targeted on-demand "
        "episode refreshes once per timestamp bump (zero background polling)."
    )
    author = "bruor"
    help_url = "https://github.com/bruor/Fencerr"

    fields = [
        {
            "id": "enabled",
            "label": "Enable Fencerr XC Enhancer",
            "type": "boolean",
            "default": True,
            "help_text": "Master switch to expose the latest valid upstream last_modified timestamp across active providers on XC get_series and get_series_info responses.",
            "description": "Master switch to expose the latest valid upstream last_modified timestamp across active providers on XC get_series and get_series_info responses.",
        },
        {
            "id": "refresh_on_modified",
            "label": "Refresh Episodes Immediately When Upstream Updates",
            "type": "boolean",
            "default": True,
            "help_text": "When an XC client calls get_series_info for a series whose upstream last_modified has advanced on any active XC provider (primary or secondary), bypass Dispatcharr's 24-hour cache once for that provider so new episodes appear immediately.",
            "description": "Bypass Dispatcharr's 24-hour episode cache window once per provider whenever upstream last_modified advances past its refresh watermark (including secondary active XC providers).",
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
        global _ACTIVE_PLUGIN_REF
        self._views_mod = None
        self._hooked_xc_get_series = None
        self._hooked_xc_get_series_info = None
        self._finalizer = None
        self._cached_settings = {}
        _ACTIVE_PLUGIN_REF = weakref.ref(self)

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

    def _fetch_series_list_rows(self, M3USeriesRelation, chunk):
        base_qs = M3USeriesRelation.objects.filter(
            series_id__in=chunk,
            m3u_account__is_active=True,
        )
        annotated_qs, annotated = _annotate_relation_timestamps(base_qs, include_watermark=False)
        if annotated:
            try:
                return list(annotated_qs.values("series_id", "fencerr_upstream_lm")), True
            except Exception:
                pass
        return list(base_qs.values("series_id", "custom_properties")), False

    def _enrich_series_list(self, series_list, category_id=None) -> int:
        """
        Overlay Dispatcharr's M3USeriesRelation.updated_at `last_modified` values with the
        maximum valid upstream `custom_properties['basic_data']['last_modified']` across
        all active providers for each series.

        `category_id` is accepted for call compatibility but intentionally not re-applied:
        Dispatcharr's `xc_get_series` already normalized category filtering (including `*`,
        whitespace, `0`, and invalid values), and `xc_get_series_info` merges all active
        providers regardless of category.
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
        max_ts_by_series = {}

        for start in range(0, len(series_ids), RELATION_QUERY_CHUNK_SIZE):
            chunk = series_ids[start:start + RELATION_QUERY_CHUNK_SIZE]
            rows, annotated = self._fetch_series_list_rows(M3USeriesRelation, chunk)
            for row in rows:
                sid = _row_value(row, "series_id")
                if sid is None:
                    continue
                if annotated:
                    upstream_ts = _validate_upstream_last_modified(
                        _row_value(row, "fencerr_upstream_lm"),
                        now_ts=now_ts,
                    )
                else:
                    upstream_ts = _parse_upstream_last_modified(
                        _row_value(row, "custom_properties"),
                        now_ts=now_ts,
                    )
                if upstream_ts is None:
                    continue
                prev = max_ts_by_series.get(sid)
                if prev is None or upstream_ts > prev:
                    max_ts_by_series[sid] = upstream_ts

        updated_count = 0
        for item in series_list:
            if not isinstance(item, dict):
                continue
            sid = _parse_int(item.get("series_id"))
            if sid is None:
                continue
            upstream_ts = max_ts_by_series.get(sid)
            if upstream_ts is not None:
                item["last_modified"] = str(upstream_ts)
                updated_count += 1
        return updated_count

    def _prepare_series_info_refresh(self, series_id, *, _config=_UNSET, log_level: str = None):
        """
        Inspect all active M3USeriesRelation rows for `series_id`.

        - Computes the maximum valid upstream `last_modified` across all active providers.
        - If `refresh_on_modified` is enabled:
          - Primary (highest-priority) relation: clears `last_episode_refresh` when its
            upstream `last_modified` advances past `max(last_episode_refresh, watermark)` so
            Dispatcharr's own `xc_get_series_info` fetches it once immediately.
          - Secondary active XC relation(s): calls `apps.vod.tasks.refresh_series_episodes`
            directly when that provider's timestamp has advanced past its own watermark (or,
            if never refreshed before, is strictly newer than the primary/refreshed baseline).

        Returns `(max_upstream_ts, primary_watermark_target)`.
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

        qs = M3USeriesRelation.objects.filter(
            series_id=parsed_sid,
            m3u_account__is_active=True,
        )
        if hasattr(qs, "select_related"):
            qs = qs.select_related("series", "m3u_account")
        rels = list(qs.order_by("-m3u_account__priority", "id"))
        if not rels:
            return None, None

        now_ts = int(time.time())
        entries = [_entry_from_relation_obj(rel, now_ts=now_ts) for rel in rels]
        evaluation = _evaluate_series_relations(entries)
        max_upstream_ts = evaluation["max_upstream_ts"]

        refresh_enabled = _coerce_bool(
            self.get_setting("refresh_on_modified", True, _config=_config),
            default=True,
        )
        if not refresh_enabled:
            return max_upstream_ts, None

        primary = entries[0]
        if evaluation["primary_needs_clear"] and primary["pk"] is not None:
            primary_last_refresh_ts = int(primary["last_episode_refresh"].timestamp())
            primary_wm = max(primary_last_refresh_ts, primary["prev_watermark"] or 0)
            M3USeriesRelation.objects.filter(pk=primary["pk"]).update(last_episode_refresh=None)
            _fencerr_log(
                "minimal",
                logging.INFO,
                f"Series ID {parsed_sid}: primary upstream last_modified ({primary['upstream_ts']}) > watermark ({primary_wm}); triggered immediate episode refresh.",
                log_level=log_level,
            )

        secondary_targets = evaluation["secondary_refresh_targets"]
        if secondary_targets:
            vod_tasks = self._import_module("apps.vod.tasks")
            refresh_fn = getattr(vod_tasks, "refresh_series_episodes", None) if vod_tasks is not None else None
            if callable(refresh_fn):
                for entry in secondary_targets:
                    rel = entry["rel"]
                    rel_pk = entry["pk"]
                    account = getattr(rel, "m3u_account", None)
                    series_obj = getattr(rel, "series", None)
                    ext_id = getattr(rel, "external_series_id", None)
                    account_active = getattr(account, "is_active", True) if account is not None else False
                    account_type = str(getattr(account, "account_type", "XC") or "XC").upper() if account is not None else ""
                    if account is None or not account_active or account_type != "XC" or series_obj is None or not ext_id:
                        continue
                    try:
                        refresh_fn(account, series_obj, ext_id)
                        _fencerr_log(
                            "minimal",
                            logging.INFO,
                            f"Series ID {parsed_sid} (relation {rel_pk}): secondary upstream last_modified ({entry['upstream_ts']}) advanced; triggered targeted episode refresh.",
                            log_level=log_level,
                        )
                        if rel_pk is not None:
                            self._record_series_info_watermark(rel_pk, entry["upstream_ts"])
                    except Exception as exc:
                        _fencerr_log(
                            "minimal",
                            logging.WARNING,
                            f"Error refreshing secondary provider relation {rel_pk} for series {parsed_sid}: {exc}",
                            log_level=log_level,
                        )

        return max_upstream_ts, evaluation["primary_watermark_target"]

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
        """
        Dynamically wrap `apps.output.views.xc_get_series` and `xc_get_series_info`
        without capturing strong references to `self` so dropping the Plugin instance
        from PluginManager._registry deterministically triggers teardown.
        """
        views_mod = self._get_output_views_module()
        if views_mod is None:
            _fencerr_log("minimal", logging.WARNING, "Could not import apps.output.views; XC hooks not injected.", log_level=log_level)
            return

        plugin_ref = weakref.ref(self)
        hook_refs = {"series": None, "info": None}
        hooked_names = []
        hooked_series = None
        hooked_info = None

        lock = _get_views_hook_lock(views_mod)
        with lock:
            # 1. Hook xc_get_series(request, user, category_id=None)
            if hasattr(views_mod, "xc_get_series"):
                existing_series = views_mod.xc_get_series
                orig_get_series = (
                    getattr(existing_series, "_fencerr_orig", None)
                    or getattr(views_mod, "_fencerr_orig_xc_get_series", None)
                    or existing_series
                )
                views_mod._fencerr_orig_xc_get_series = orig_get_series

                @wraps(orig_get_series)
                def hooked_xc_get_series(request, user, category_id=None):
                    plugin = plugin_ref()
                    if plugin is None:
                        s_ref = hook_refs["series"]
                        i_ref = hook_refs["info"]
                        _restore_hooks(
                            views_mod,
                            s_ref() if s_ref is not None else None,
                            i_ref() if i_ref is not None else None,
                        )
                        return orig_get_series(request, user, category_id)
                    result = orig_get_series(request, user, category_id)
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
                hooked_xc_get_series._fencerr_orig = orig_get_series
                views_mod.xc_get_series = hooked_xc_get_series
                hooked_series = hooked_xc_get_series
                hook_refs["series"] = weakref.ref(hooked_xc_get_series)
                hooked_names.append("apps.output.views.xc_get_series")

            # 2. Hook xc_get_series_info(request, user, series_id)
            if hasattr(views_mod, "xc_get_series_info"):
                existing_info = views_mod.xc_get_series_info
                orig_get_series_info = (
                    getattr(existing_info, "_fencerr_orig", None)
                    or getattr(views_mod, "_fencerr_orig_xc_get_series_info", None)
                    or existing_info
                )
                views_mod._fencerr_orig_xc_get_series_info = orig_get_series_info

                @wraps(orig_get_series_info)
                def hooked_xc_get_series_info(request, user, series_id):
                    plugin = plugin_ref()
                    if plugin is None:
                        s_ref = hook_refs["series"]
                        i_ref = hook_refs["info"]
                        _restore_hooks(
                            views_mod,
                            s_ref() if s_ref is not None else None,
                            i_ref() if i_ref is not None else None,
                        )
                        return orig_get_series_info(request, user, series_id)

                    is_vod_enabled = getattr(views_mod, "is_vod_series_enabled", None)
                    if callable(is_vod_enabled) and not is_vod_enabled(user=user):
                        return orig_get_series_info(request, user, series_id)

                    cfg, db_available = plugin._lookup_plugin_config()
                    enabled = plugin._is_enabled_from_config(cfg, db_available)
                    req_log_level = _normalize_log_level(plugin._setting_from_config(cfg, "log_level", "standard")) if enabled else "standard"
                    max_upstream_ts = None
                    primary_watermark_target = None

                    if enabled:
                        try:
                            max_upstream_ts, primary_watermark_target = plugin._prepare_series_info_refresh(
                                series_id,
                                _config=cfg,
                                log_level=req_log_level,
                            )
                        except Exception as exc:
                            _fencerr_log("minimal", logging.WARNING, f"Error checking refresh trigger for series {series_id}: {exc}", log_level=req_log_level)

                    result = orig_get_series_info(request, user, series_id)

                    if enabled:
                        if primary_watermark_target is not None:
                            wm_pk, wm_ts = primary_watermark_target
                            try:
                                plugin._record_series_info_watermark(wm_pk, wm_ts)
                            except Exception as exc:
                                _fencerr_log("minimal", logging.WARNING, f"Error recording refresh watermark for relation {wm_pk}: {exc}", log_level=req_log_level)

                        if max_upstream_ts is not None and isinstance(result, dict):
                            info_dict = result.get("info")
                            if isinstance(info_dict, dict):
                                info_dict["last_modified"] = str(max_upstream_ts)

                    return result

                hooked_xc_get_series_info._is_fencerr_patched = True
                hooked_xc_get_series_info._fencerr_orig = orig_get_series_info
                views_mod.xc_get_series_info = hooked_xc_get_series_info
                hooked_info = hooked_xc_get_series_info
                hook_refs["info"] = weakref.ref(hooked_xc_get_series_info)
                hooked_names.append("apps.output.views.xc_get_series_info")

        self._views_mod = views_mod
        self._hooked_xc_get_series = hooked_series
        self._hooked_xc_get_series_info = hooked_info
        self._finalizer = weakref.finalize(
            self,
            _restore_hooks,
            views_mod,
            hooked_series,
            hooked_info,
            log_level or "standard",
        )
        self._finalizer.atexit = False

        for target_name in hooked_names:
            _fencerr_log("standard", logging.INFO, f"Injected Fencerr hook on {target_name}.", log_level=log_level)

    def stop(self, context=None):
        """Called by Dispatcharr when disabling, reloading, or deleting the plugin (0 DB queries)."""
        global _ACTIVE_PLUGIN_REF
        ctx_logger = context.get("logger") if isinstance(context, dict) else None
        ctx_settings = context.get("settings") if isinstance(context, dict) and isinstance(context.get("settings"), dict) else None
        raw_log_level = (
            ctx_settings.get("log_level", "standard")
            if ctx_settings is not None
            else self._cached_settings.get("log_level", "standard")
        )
        cached_log_level = _normalize_log_level(raw_log_level)

        if self._finalizer is not None and self._finalizer.alive:
            self._finalizer.detach()
            _restore_hooks(
                self._views_mod,
                self._hooked_xc_get_series,
                self._hooked_xc_get_series_info,
                cached_log_level,
                context_logger=ctx_logger,
            )

        if _get_active_plugin() is self:
            _ACTIVE_PLUGIN_REF = None

        reason = context.get("reason") if isinstance(context, dict) else None
        _fencerr_log("minimal", logging.INFO, f"Plugin stopped (reason={reason or 'manual'}).", context_logger=ctx_logger, log_level=cached_log_level)

    def _inspect_series_summary(self, M3USeriesRelation):
        base_qs = (
            M3USeriesRelation.objects.filter(m3u_account__is_active=True)
            .order_by("series_id", "-m3u_account__priority", "id")
        )
        annotated_qs, annotated = _annotate_relation_timestamps(base_qs, include_watermark=True)
        if annotated:
            try:
                qs = annotated_qs.values(
                    "id",
                    "series_id",
                    "last_episode_refresh",
                    "fencerr_upstream_lm",
                    "fencerr_refreshed_lm",
                )
                row_iter = qs.iterator(chunk_size=1000) if hasattr(qs, "iterator") else qs
                row_iter = iter(row_iter)
                first_row = next(row_iter, _UNSET)
            except Exception:
                annotated = False
                qs = base_qs.values("id", "series_id", "last_episode_refresh", "custom_properties")
                row_iter = iter(qs.iterator(chunk_size=1000) if hasattr(qs, "iterator") else qs)
                first_row = next(row_iter, _UNSET)
        else:
            qs = base_qs.values("id", "series_id", "last_episode_refresh", "custom_properties")
            row_iter = iter(qs.iterator(chunk_size=1000) if hasattr(qs, "iterator") else qs)
            first_row = next(row_iter, _UNSET)

        now_ts = int(time.time())
        active_relations = 0
        active_series = 0
        with_upstream_ts = 0
        pending_refresh = 0
        samples = []

        current_sid = _UNSET
        current_entries = []

        def flush_group():
            nonlocal active_series, with_upstream_ts, pending_refresh
            if not current_entries:
                return
            active_series += 1
            evaluation, would_trigger, sample = _summarize_series_group(current_sid, current_entries)
            if evaluation["max_upstream_ts"] is not None:
                with_upstream_ts += 1
            if would_trigger:
                pending_refresh += 1
            if len(samples) < 10:
                samples.append(sample)

        if first_row is not _UNSET:
            active_relations += 1
            current_sid = _row_value(first_row, "series_id")
            current_entries.append(_entry_from_relation_row(first_row, annotated=annotated, now_ts=now_ts))

        for row in row_iter:
            active_relations += 1
            r_sid = _row_value(row, "series_id")
            if r_sid != current_sid:
                flush_group()
                current_sid = r_sid
                current_entries = []
            current_entries.append(_entry_from_relation_row(row, annotated=annotated, now_ts=now_ts))

        flush_group()

        return {
            "status": "ok",
            "mode": "summary",
            "active_relations": active_relations,
            "active_series": active_series,
            "with_upstream_last_modified": with_upstream_ts,
            "pending_immediate_refresh": pending_refresh,
            "samples": samples,
        }

    def run(self, action: str, params: dict = None, context: dict = None) -> dict:
        """Execute UI actions registered in plugin.json."""
        params = params or {}
        ctx_logger = context.get("logger") if isinstance(context, dict) else None

        if action == "status_check":
            views_mod = self._get_output_views_module()
            hooked_series = bool(
                views_mod is not None
                and self._hooked_xc_get_series is not None
                and getattr(views_mod, "xc_get_series", None) is self._hooked_xc_get_series
            )
            hooked_info = bool(
                views_mod is not None
                and self._hooked_xc_get_series_info is not None
                and getattr(views_mod, "xc_get_series_info", None) is self._hooked_xc_get_series_info
            )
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
                "note": "status_check executes in a Celery worker; sibling HTTP web workers automatically converge within ~10s via Dispatcharr's plugin refresh loop (no restart required).",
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
                return self._inspect_series_summary(M3USeriesRelation)

            sid = _parse_int(raw_sid)
            if sid is None or sid <= 0:
                return {"status": "error", "message": "Provide a valid numeric series_id."}

            qs = M3USeriesRelation.objects.filter(series_id=sid, m3u_account__is_active=True)
            if hasattr(qs, "select_related"):
                qs = qs.select_related("m3u_account")
            rels = list(qs.order_by("-m3u_account__priority", "id"))
            if not rels:
                return {"status": "not_found", "series_id": sid, "message": "No active M3USeriesRelation found."}

            now_ts = int(time.time())
            entries = [_entry_from_relation_obj(rel, now_ts=now_ts) for rel in rels]
            evaluation = _evaluate_series_relations(entries)
            primary = entries[0]
            primary_last_refresh = primary["last_episode_refresh"]
            secondary_pks = {entry["pk"] for entry in evaluation["secondary_refresh_targets"]}
            would_trigger = bool(evaluation["primary_needs_clear"] or evaluation["secondary_refresh_targets"])

            providers = []
            for idx, entry in enumerate(entries):
                rel = entry["rel"]
                account = getattr(rel, "m3u_account", None)
                last_refresh = entry["last_episode_refresh"]
                providers.append({
                    "relation_id": entry["pk"],
                    "role": "primary" if idx == 0 else "secondary",
                    "account_name": getattr(account, "name", None) if account is not None else None,
                    "account_type": str(getattr(account, "account_type", "XC") or "XC").upper() if account is not None else None,
                    "upstream_last_modified": entry["upstream_ts"],
                    "last_episode_refresh": last_refresh.isoformat() if last_refresh is not None else None,
                    "refreshed_watermark": entry["prev_watermark"] or None,
                    "would_trigger_immediate_refresh": (
                        evaluation["primary_needs_clear"] if idx == 0 else entry["pk"] in secondary_pks
                    ),
                })

            return {
                "status": "ok",
                "series_id": sid,
                "upstream_last_modified": evaluation["max_upstream_ts"],
                "last_episode_refresh": primary_last_refresh.isoformat() if primary_last_refresh is not None else None,
                "refreshed_watermark": primary["prev_watermark"] or None,
                "would_trigger_immediate_refresh": would_trigger,
                "provider_count": len(entries),
                "providers": providers,
            }

        return {"status": "error", "message": f"Unknown action: {action}"}
