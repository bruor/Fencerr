import ast
import json
import sys
import types
import unittest
import weakref
from datetime import datetime, timezone
from pathlib import Path

PLUGIN_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PLUGIN_DIR))


class FakeAccount:
    def __init__(self, name="Provider", account_type="XC", is_active=True, priority=10):
        self.name = name
        self.account_type = account_type
        self.is_active = is_active
        self.priority = priority


class FakeSeries:
    def __init__(self, series_id, name=None):
        self.id = series_id
        self.pk = series_id
        self.name = name or f"Series {series_id}"


class FakeQuerySet:
    def __init__(self, rows):
        self._rows = list(rows)
        self._filters = {}
        self._order_fields = ()
        self._annotations = {}

    def filter(self, **kwargs):
        out = []
        for row in self._rows:
            matched = True
            for k, v in kwargs.items():
                if k == "series_id__in":
                    if row.series_id not in v:
                        matched = False
                        break
                elif k == "m3u_account__is_active":
                    if row.m3u_account_is_active != v:
                        matched = False
                        break
                elif k == "series_id":
                    if row.series_id != int(v):
                        matched = False
                        break
                elif k == "category_id":
                    # Mirror PostgreSQL integer column behavior against wildcards/whitespace.
                    try:
                        parsed = int(str(v).strip())
                    except (ValueError, TypeError):
                        raise ValueError(f"invalid input syntax for type integer: {v!r}")
                    if int(row.category_id) != parsed:
                        matched = False
                        break
                elif k == "pk":
                    if row.pk != v:
                        matched = False
                        break
            if matched:
                out.append(row)
        qs = self.__class__(out)
        qs._filters = kwargs
        qs._annotations = dict(self._annotations)
        return qs

    def select_related(self, *fields):
        return self

    def order_by(self, *fields):
        self._order_fields = fields

        def sort_key(r):
            parts = []
            for f in fields:
                if f == "series_id":
                    parts.append(r.series_id)
                elif f == "-m3u_account__priority":
                    parts.append(-r.priority)
                elif f == "id":
                    parts.append(r.pk)
            return tuple(parts)

        self._rows.sort(key=sort_key)
        return self

    def _eval_expr(self, row, expr):
        if isinstance(expr, tuple) and expr[0] == "key_text":
            _, key, source = expr
            base = self._eval_expr(row, source) if isinstance(source, tuple) else getattr(row, source, None)
            if isinstance(base, dict):
                val = base.get(key)
                return str(val) if val is not None else None
            return None
        if isinstance(expr, tuple) and expr[0] == "key":
            _, key, source = expr
            base = self._eval_expr(row, source) if isinstance(source, tuple) else getattr(row, source, None)
            return base.get(key) if isinstance(base, dict) else None
        return getattr(row, expr, None)

    def values(self, *fields):
        res = []
        for r in self._rows:
            d = {}
            for f in fields:
                if f in self._annotations:
                    d[f] = self._eval_expr(r, self._annotations[f])
                else:
                    d[f] = getattr(r, f)
            res.append(d)
        return res

    def iterator(self, chunk_size=1000):
        return iter(self._rows)

    def first(self):
        return self._rows[0] if self._rows else None

    def update(self, **kwargs):
        for r in self._rows:
            for k, v in kwargs.items():
                setattr(r, k, v)
        return len(self._rows)

    def __iter__(self):
        return iter(self._rows)


class FakeRelation:
    def __init__(
        self,
        pk,
        series_id,
        *,
        priority=10,
        active=True,
        category_id="20",
        custom_properties=None,
        last_episode_refresh=None,
        account_name=None,
        account_type="XC",
        external_series_id=None,
        m3u_account=None,
        series=None,
    ):
        self.pk = pk
        self.id = pk
        self.series_id = series_id
        self.priority = priority
        self.m3u_account_is_active = active
        self.category_id = category_id
        self.custom_properties = custom_properties if custom_properties is not None else {}
        self.last_episode_refresh = last_episode_refresh
        self.m3u_account = (
            m3u_account
            if m3u_account is not None
            else FakeAccount(
                name=account_name or f"Provider {pk}",
                account_type=account_type,
                is_active=active,
                priority=priority,
            )
        )
        self.series = series if series is not None else FakeSeries(series_id)
        self.external_series_id = external_series_id if external_series_id is not None else f"ext-{series_id}-{pk}"
        self.saved_fields = []

    def save(self, update_fields=None):
        self.saved_fields.append(update_fields)


def clear_test_modules():
    for mod_name in list(sys.modules.keys()):
        if (
            mod_name == "plugin"
            or mod_name == "apps"
            or mod_name.startswith("apps.")
            or mod_name == "django"
            or mod_name.startswith("django.")
        ):
            del sys.modules[mod_name]


def install_fake_dispatcharr(
    rows,
    plugin_settings=None,
    *,
    annotate_mode="supported",
    vod_series_enabled=True,
):
    settings = plugin_settings if plugin_settings is not None else {
        "enabled": True,
        "refresh_on_modified": True,
        "log_level": "standard",
    }

    apps_pkg = types.ModuleType("apps")
    apps_output_pkg = types.ModuleType("apps.output")
    views_mod = types.ModuleType("apps.output.views")
    apps_vod_pkg = types.ModuleType("apps.vod")
    vod_models_mod = types.ModuleType("apps.vod.models")
    vod_tasks_mod = types.ModuleType("apps.vod.tasks")
    apps_plugins_pkg = types.ModuleType("apps.plugins")
    plugins_models_mod = types.ModuleType("apps.plugins.models")

    calls = {
        "get_series": 0,
        "get_series_info": 0,
        "upstream_refreshes": 0,
        "primary_refreshes": [],
        "secondary_refreshes": [],
        "plugin_config_lookups": 0,
        "series_chunks": [],
        "annotate_calls": 0,
        "values_fields": [],
        "vod_series_enabled": vod_series_enabled,
        "secondary_refresh_fail_ids": set(),
        "secondary_refresh_skip_stamp_ids": set(),
    }

    class InstrumentedQuerySet(FakeQuerySet):
        def filter(self, **kwargs):
            if "series_id__in" in kwargs:
                calls["series_chunks"].append(list(kwargs["series_id__in"]))
            return super().filter(**kwargs)

        def annotate(self, **kwargs):
            calls["annotate_calls"] += 1
            if annotate_mode == "error":
                raise NotImplementedError("JSON transforms unsupported")
            if annotate_mode == "eval_error":
                qs = InstrumentedQuerySet(self._rows)
                qs._annotations = {"__fail__": True}
                return qs
            qs = InstrumentedQuerySet(self._rows)
            qs._annotations = dict(self._annotations)
            qs._annotations.update(kwargs)
            return qs

        def values(self, *fields):
            calls["values_fields"].append(fields)
            if "__fail__" in self._annotations:
                raise RuntimeError("JSON transform evaluation failed")
            return super().values(*fields)

    class InstrumentedManager:
        def __init__(self, backing_rows):
            self.rows = backing_rows

        def filter(self, **kwargs):
            return InstrumentedQuerySet(self.rows).filter(**kwargs)

    def fake_refresh_series_episodes(account, series, external_series_id, episodes_data=None):
        calls["upstream_refreshes"] += 1
        if external_series_id in calls["secondary_refresh_fail_ids"]:
            raise RuntimeError("provider timeout")
        calls["secondary_refreshes"].append({
            "account_name": account.name,
            "series_id": series.id,
            "external_series_id": external_series_id,
        })
        if external_series_id in calls["secondary_refresh_skip_stamp_ids"]:
            return
        for r in rows:
            if r.m3u_account is account and r.external_series_id == external_series_id:
                r.last_episode_refresh = datetime.now(timezone.utc)
                break

    vod_tasks_mod.refresh_series_episodes = fake_refresh_series_episodes

    def fake_is_vod_series_enabled(*, user=None):
        return bool(calls["vod_series_enabled"])

    views_mod.is_vod_series_enabled = fake_is_vod_series_enabled

    def orig_xc_get_series(request, user, category_id=None):
        calls["get_series"] += 1
        # Mirror Dispatcharr v0.35.0 _xc_normalize_category_id behavior
        norm_cat = None
        if category_id is not None:
            raw = str(category_id).strip()
            if raw in ("", "*"):
                norm_cat = None
            else:
                try:
                    parsed = int(raw)
                except ValueError:
                    return []
                if parsed < 0:
                    return []
                norm_cat = parsed

        out = []
        seen = set()
        for r in sorted(rows, key=lambda x: (-x.priority, x.pk)):
            if not r.m3u_account_is_active or r.series_id in seen:
                continue
            if norm_cat is not None and int(r.category_id) != norm_cat:
                continue
            seen.add(r.series_id)
            out.append({
                "series_id": r.series_id,
                "name": f"Series {r.series_id}",
                "last_modified": "1700000001",
            })
        return out

    def orig_xc_get_series_info(request, user, series_id):
        if not fake_is_vod_series_enabled(user=user):
            raise RuntimeError("Http404")
        calls["get_series_info"] += 1
        rel = (
            InstrumentedManager(rows)
            .filter(series_id=int(series_id), m3u_account__is_active=True)
            .order_by("-m3u_account__priority", "id")
            .first()
        )
        if rel is not None and rel.last_episode_refresh is None:
            calls["upstream_refreshes"] += 1
            calls["primary_refreshes"].append(rel.pk)
            rel.last_episode_refresh = datetime.now(timezone.utc)
        return {
            "seasons": [{"season_number": 1, "name": "Season 1"}],
            "info": {
                "name": f"Series {series_id}",
                "last_modified": "1700000001",
            },
            "episodes": {"1": [{"id": 1001, "episode_num": 1}]},
        }

    views_mod.xc_get_series = orig_xc_get_series
    views_mod.xc_get_series_info = orig_xc_get_series_info

    class FakeM3USeriesRelation:
        objects = InstrumentedManager(rows)

    vod_models_mod.M3USeriesRelation = FakeM3USeriesRelation

    class FakePluginCfgRow:
        def __init__(self, s, enabled=True):
            self.settings = s
            self.enabled = enabled

    cfg_row = FakePluginCfgRow(settings, enabled=True)
    row_holder = [cfg_row]

    class FakePluginConfig:
        _row_holder = row_holder

        class _Mgr:
            def filter(self, **kwargs):
                calls["plugin_config_lookups"] += 1

                class _QS:
                    def first(self):
                        return row_holder[0]
                return _QS()
        objects = _Mgr()

    plugins_models_mod.PluginConfig = FakePluginConfig

    sys.modules["apps"] = apps_pkg
    sys.modules["apps.output"] = apps_output_pkg
    sys.modules["apps.output.views"] = views_mod
    sys.modules["apps.vod"] = apps_vod_pkg
    sys.modules["apps.vod.models"] = vod_models_mod
    sys.modules["apps.vod.tasks"] = vod_tasks_mod
    sys.modules["apps.plugins"] = apps_plugins_pkg
    sys.modules["apps.plugins.models"] = plugins_models_mod

    if annotate_mode != "none":
        django_pkg = types.ModuleType("django")
        django_db = types.ModuleType("django.db")
        django_db_models = types.ModuleType("django.db.models")
        django_db_models_fields = types.ModuleType("django.db.models.fields")
        django_json = types.ModuleType("django.db.models.fields.json")
        django_json.KeyTransform = lambda key, source: ("key", key, source)
        django_json.KeyTextTransform = lambda key, source: ("key_text", key, source)
        sys.modules["django"] = django_pkg
        sys.modules["django.db"] = django_db
        sys.modules["django.db.models"] = django_db_models
        sys.modules["django.db.models.fields"] = django_db_models_fields
        sys.modules["django.db.models.fields.json"] = django_json

    return views_mod, calls, settings, cfg_row


class FencerrDispatcharrPluginTests(unittest.TestCase):
    def setUp(self):
        clear_test_modules()

    def test_manifest_and_plugin_metadata_in_sync(self):
        manifest = json.loads((PLUGIN_DIR / "plugin.json").read_text(encoding="utf-8"))
        install_fake_dispatcharr([])
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        try:
            self.assertEqual(manifest["manifest_version"], 2)
            self.assertEqual(manifest["version"], "1.0.3")
            self.assertEqual(manifest["name"], plugin_mod.Plugin.name)
            self.assertEqual(manifest["version"], plugin_mod.Plugin.version)
            self.assertIn("proxy_internals", manifest["capabilities"])
        finally:
            inst.stop()

    def test_xc_get_series_multiprovider_max_future_skew_and_category_wildcards(self):
        now_ts = int(datetime.now(timezone.utc).timestamp())
        older_primary_ts = now_ts - 900
        newer_secondary_ts = now_ts - 120
        valid_ts = now_ts - 300
        bogus_future_ts = now_ts + 365 * 86400

        rows = [
            # Series 101: lower priority secondary has NEWER valid timestamp -> max wins!
            FakeRelation(1, 101, priority=20, category_id="0", custom_properties={"basic_data": {"last_modified": str(older_primary_ts)}}),
            FakeRelation(2, 101, priority=5, category_id="99", custom_properties={"basic_data": {"last_modified": str(newer_secondary_ts)}}),
            # Series 102: bogus future timestamp on primary is ignored in favor of valid secondary
            FakeRelation(3, 102, priority=20, category_id="20", custom_properties={"basic_data": {"last_modified": str(bogus_future_ts)}}),
            FakeRelation(4, 102, priority=5, category_id="20", custom_properties={"basic_data": {"last_modified": str(valid_ts)}}),
            # Series 103: missing basic_data falls back to Dispatcharr updated_at
            FakeRelation(5, 103, priority=10, category_id="20", custom_properties={}),
        ]
        views_mod, calls, _settings, _cfg_row = install_fake_dispatcharr(rows)
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        try:
            for wildcard in (None, "", "*", "  "):
                series = views_mod.xc_get_series(None, object(), category_id=wildcard)
                by_id = {entry["series_id"]: entry for entry in series}
                self.assertEqual(by_id[101]["last_modified"], str(newer_secondary_ts))
                self.assertEqual(by_id[102]["last_modified"], str(valid_ts))
                self.assertEqual(by_id[103]["last_modified"], "1700000001")

            # category_id=0 and "0" both work and still consider secondary relation in category 99
            for zero_cat in (0, "0"):
                series_zero = views_mod.xc_get_series(None, object(), category_id=zero_cat)
                self.assertEqual(len(series_zero), 1)
                self.assertEqual(series_zero[0]["series_id"], 101)
                self.assertEqual(series_zero[0]["last_modified"], str(newer_secondary_ts))

            # Invalid category_id returns [] cleanly without querying enrichment
            self.assertEqual(views_mod.xc_get_series(None, object(), category_id="not-a-num"), [])
            self.assertEqual(calls["get_series"], 7)
        finally:
            inst.stop()

    def test_xc_get_series_info_primary_triggers_once_and_retriggers_on_new_bump(self):
        now_ts = int(datetime.now(timezone.utc).timestamp())
        initial_refresh = datetime.fromtimestamp(now_ts - 3600, tz=timezone.utc)
        bumped_ts = now_ts - 1200

        rel = FakeRelation(
            10,
            2001,
            priority=20,
            custom_properties={"basic_data": {"last_modified": str(bumped_ts)}},
            last_episode_refresh=initial_refresh,
        )
        views_mod, calls, settings, cfg_row = install_fake_dispatcharr([rel])
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        try:
            res1 = views_mod.xc_get_series_info(None, object(), 2001)
            self.assertEqual(calls["upstream_refreshes"], 1)
            self.assertEqual(res1["info"]["last_modified"], str(bumped_ts))
            self.assertEqual(rel.custom_properties.get("_fencerr_refreshed_last_modified"), bumped_ts)

            # Same timestamp does not re-trigger even with clock skew
            rel.last_episode_refresh = datetime.fromtimestamp(bumped_ts - 60, tz=timezone.utc)
            res2 = views_mod.xc_get_series_info(None, object(), 2001)
            self.assertEqual(calls["upstream_refreshes"], 1)
            self.assertEqual(res2["info"]["last_modified"], str(bumped_ts))

            # New bump triggers again
            newer_ts = now_ts - 30
            rel.custom_properties["basic_data"]["last_modified"] = str(newer_ts)
            res3 = views_mod.xc_get_series_info(None, object(), 2001)
            self.assertEqual(calls["upstream_refreshes"], 2)
            self.assertEqual(res3["info"]["last_modified"], str(newer_ts))
            self.assertEqual(rel.custom_properties.get("_fencerr_refreshed_last_modified"), newer_ts)

            # Disabled setting leaves endpoints untouched
            settings["enabled"] = False
            rel.custom_properties["basic_data"]["last_modified"] = str(now_ts)
            res4 = views_mod.xc_get_series_info(None, object(), 2001)
            self.assertEqual(calls["upstream_refreshes"], 2)
            self.assertEqual(res4["info"]["last_modified"], "1700000001")

            # Disabled PluginConfig.enabled across workers bypasses both hooks
            settings["enabled"] = True
            cfg_row.enabled = False
            self.assertEqual(views_mod.xc_get_series(None, object())[0]["last_modified"], "1700000001")
            res5 = views_mod.xc_get_series_info(None, object(), 2001)
            self.assertEqual(calls["upstream_refreshes"], 2)
            self.assertEqual(res5["info"]["last_modified"], "1700000001")
        finally:
            inst.stop()

    def test_xc_get_series_info_secondary_provider_targeted_refresh(self):
        now_ts = int(datetime.now(timezone.utc).timestamp())
        base_refresh = datetime.fromtimestamp(now_ts - 3600, tz=timezone.utc)
        primary_ts = now_ts - 4000
        secondary_ts = now_ts - 600

        primary = FakeRelation(
            1,
            2500,
            priority=20,
            account_name="PrimaryXC",
            external_series_id="p-2500",
            custom_properties={"basic_data": {"last_modified": str(primary_ts)}},
            last_episode_refresh=base_refresh,
        )
        secondary = FakeRelation(
            2,
            2500,
            priority=10,
            account_name="SecondaryXC",
            external_series_id="s-2500",
            custom_properties={"basic_data": {"last_modified": str(secondary_ts)}},
            last_episode_refresh=base_refresh,
        )
        non_xc = FakeRelation(
            3,
            2500,
            priority=5,
            account_name="StdM3U",
            account_type="STD",
            external_series_id="std-2500",
            custom_properties={"basic_data": {"last_modified": str(now_ts - 10)}},
            last_episode_refresh=base_refresh,
        )
        views_mod, calls, settings, _cfg_row = install_fake_dispatcharr([primary, secondary, non_xc])
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        try:
            # Unauthorized user must NOT trigger primary or secondary refresh
            calls["vod_series_enabled"] = False
            with self.assertRaises(RuntimeError):
                views_mod.xc_get_series_info(None, object(), 2500)
            self.assertEqual(calls["upstream_refreshes"], 0)
            self.assertEqual(primary.last_episode_refresh, base_refresh)
            self.assertEqual(secondary.last_episode_refresh, base_refresh)
            calls["vod_series_enabled"] = True

            # refresh_on_modified=False exposes max timestamp without refreshing any provider
            settings["refresh_on_modified"] = False
            res_no_refresh = views_mod.xc_get_series_info(None, object(), 2500)
            self.assertEqual(calls["upstream_refreshes"], 0)
            self.assertEqual(res_no_refresh["info"]["last_modified"], str(now_ts - 10))
            settings["refresh_on_modified"] = True

            # Enabled: ONLY SecondaryXC refreshes; PrimaryXC untouched; STD skipped
            res1 = views_mod.xc_get_series_info(None, object(), 2500)
            self.assertEqual(calls["primary_refreshes"], [])
            self.assertEqual(len(calls["secondary_refreshes"]), 1)
            self.assertEqual(calls["secondary_refreshes"][0]["external_series_id"], "s-2500")
            self.assertEqual(secondary.custom_properties.get("_fencerr_refreshed_last_modified"), secondary_ts)
            self.assertEqual(primary.custom_properties.get("_fencerr_refreshed_last_modified"), None)
            self.assertEqual(res1["info"]["last_modified"], str(now_ts - 10))

            # Repeat call with unchanged secondary timestamp does NOT refresh again (even with clock skew)
            secondary.last_episode_refresh = datetime.fromtimestamp(secondary_ts - 60, tz=timezone.utc)
            views_mod.xc_get_series_info(None, object(), 2500)
            self.assertEqual(len(calls["secondary_refreshes"]), 1)

            # Secondary bumps again past both last_episode_refresh and watermark -> refreshes once more
            secondary_ts2 = now_ts - 100
            secondary.custom_properties["basic_data"]["last_modified"] = str(secondary_ts2)
            views_mod.xc_get_series_info(None, object(), 2500)
            self.assertEqual(len(calls["secondary_refreshes"]), 2)
            self.assertEqual(secondary.custom_properties.get("_fencerr_refreshed_last_modified"), secondary_ts2)
        finally:
            inst.stop()

    def test_initial_activation_secondary_provider_gating(self):
        now_ts = int(datetime.now(timezone.utc).timestamp())
        # Case 1: primary and secondary both never refreshed, primary >= secondary -> skip secondary
        p1 = FakeRelation(1, 2601, priority=20, external_series_id="p-1", custom_properties={"basic_data": {"last_modified": str(now_ts - 500)}})
        s1 = FakeRelation(2, 2601, priority=10, external_series_id="s-1", custom_properties={"basic_data": {"last_modified": str(now_ts - 500)}})
        # Case 2: primary and secondary both never refreshed, secondary strictly newer -> refresh both
        p2 = FakeRelation(3, 2602, priority=20, external_series_id="p-2", custom_properties={"basic_data": {"last_modified": str(now_ts - 900)}})
        s2 = FakeRelation(4, 2602, priority=10, external_series_id="s-2", custom_properties={"basic_data": {"last_modified": str(now_ts - 200)}})
        # Case 3: primary has no timestamp and neither refreshed -> skip secondary
        p3 = FakeRelation(5, 2603, priority=20, external_series_id="p-3", custom_properties={})
        s3 = FakeRelation(6, 2603, priority=10, external_series_id="s-3", custom_properties={"basic_data": {"last_modified": str(now_ts - 200)}})
        # Case 4: secondary refresh fails to populate last_episode_refresh -> watermark NOT recorded
        p4 = FakeRelation(7, 2604, priority=20, external_series_id="p-4", custom_properties={"basic_data": {"last_modified": str(now_ts - 900)}}, last_episode_refresh=datetime.fromtimestamp(now_ts - 3600, tz=timezone.utc))
        s4 = FakeRelation(8, 2604, priority=10, external_series_id="s-4", custom_properties={"basic_data": {"last_modified": str(now_ts - 200)}})

        views_mod, calls, _settings, _cfg = install_fake_dispatcharr([p1, s1, p2, s2, p3, s3, p4, s4])
        calls["secondary_refresh_skip_stamp_ids"].add("s-4")
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        try:
            views_mod.xc_get_series_info(None, object(), 2601)
            self.assertEqual(calls["primary_refreshes"], [1])
            self.assertEqual(calls["secondary_refreshes"], [])

            res2 = views_mod.xc_get_series_info(None, object(), 2602)
            self.assertEqual(calls["primary_refreshes"], [1, 3])
            self.assertEqual([c["external_series_id"] for c in calls["secondary_refreshes"]], ["s-2"])
            self.assertEqual(res2["info"]["last_modified"], str(now_ts - 200))

            views_mod.xc_get_series_info(None, object(), 2603)
            self.assertEqual(calls["primary_refreshes"], [1, 3, 5])
            self.assertEqual([c["external_series_id"] for c in calls["secondary_refreshes"]], ["s-2"])

            views_mod.xc_get_series_info(None, object(), 2604)
            self.assertIsNone(s4.custom_properties.get("_fencerr_refreshed_last_modified"))
        finally:
            inst.stop()

    def test_zero_restart_sibling_unload_without_stop(self):
        views_mod, _calls, _settings, _cfg = install_fake_dispatcharr([])
        orig_series = views_mod.xc_get_series
        orig_info = views_mod.xc_get_series_info
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        ref = weakref.ref(inst)
        self.assertIsNot(views_mod.xc_get_series, orig_series)
        self.assertIsNot(views_mod.xc_get_series_info, orig_info)

        # Simulate sibling worker dropping PluginManager._registry["fencerr"].instance without calling stop()
        del inst
        self.assertIsNone(ref(), "Plugin instance must have no strong reference cycles")
        self.assertIs(views_mod.xc_get_series, orig_series)
        self.assertIs(views_mod.xc_get_series_info, orig_info)
        self.assertFalse(hasattr(views_mod, "_fencerr_orig_xc_get_series"))
        self.assertFalse(hasattr(views_mod, "_fencerr_orig_xc_get_series_info"))

    def test_zero_restart_inplace_update_and_failed_update_no_clobber(self):
        views_mod, calls, _settings, _cfg = install_fake_dispatcharr([])
        orig_series = views_mod.xc_get_series
        orig_info = views_mod.xc_get_series_info
        import plugin as plugin_mod

        inst1 = plugin_mod.Plugin()
        ref1 = weakref.ref(inst1)
        # In-place update instantiates inst2 BEFORE dropping inst1 (without calling stop())
        inst2 = plugin_mod.Plugin()
        hook2_series = views_mod.xc_get_series
        hook2_info = views_mod.xc_get_series_info

        del inst1
        self.assertIsNone(ref1())
        self.assertIs(views_mod.xc_get_series, hook2_series)
        self.assertIs(views_mod.xc_get_series_info, hook2_info)
        self.assertIs(views_mod._fencerr_orig_xc_get_series, orig_series)
        self.assertIs(views_mod._fencerr_orig_xc_get_series_info, orig_info)

        status = inst2.run("status_check")
        self.assertEqual(status["status"], "ok")
        self.assertTrue(status["hooks"]["xc_get_series"])
        self.assertTrue(status["hooks"]["xc_get_series_info"])

        # Dropping inst2 (e.g. failed update replaces registry with placeholder) restores originals cleanly
        del inst2
        self.assertIs(views_mod.xc_get_series, orig_series)
        self.assertIs(views_mod.xc_get_series_info, orig_info)
        self.assertFalse(hasattr(views_mod, "_fencerr_orig_xc_get_series"))
        self.assertFalse(hasattr(views_mod, "_fencerr_orig_xc_get_series_info"))
        self.assertGreaterEqual(calls["plugin_config_lookups"], 1)

    def test_dead_plugin_ref_self_restores_on_call(self):
        views_mod, _calls, _settings, _cfg = install_fake_dispatcharr([])
        orig_series = views_mod.xc_get_series
        orig_info = views_mod.xc_get_series_info
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        inst._finalizer.detach()
        hooked_series = views_mod.xc_get_series
        hooked_info = views_mod.xc_get_series_info
        del inst

        self.assertEqual(hooked_series(None, object()), [])
        self.assertIs(views_mod.xc_get_series, orig_series)
        self.assertIs(views_mod.xc_get_series_info, orig_info)

        # Also verify info hook self-restores cleanly if called directly
        inst2 = plugin_mod.Plugin()
        inst2._finalizer.detach()
        hooked_info2 = views_mod.xc_get_series_info
        del inst2
        res = hooked_info2(None, object(), 1)
        self.assertIsInstance(res, dict)
        self.assertIs(views_mod.xc_get_series, orig_series)
        self.assertIs(views_mod.xc_get_series_info, orig_info)

    def test_actions_inspect_multiprovider_and_clean_stop_zero_db(self):
        now_ts = int(datetime.now(timezone.utc).timestamp())
        old_refresh = datetime.fromtimestamp(now_ts - 3600, tz=timezone.utc)
        rows = [
            FakeRelation(
                5,
                3001,
                priority=20,
                account_name="PrimaryXC",
                custom_properties={"basic_data": {"last_modified": str(now_ts - 4000)}},
                last_episode_refresh=old_refresh,
            ),
            FakeRelation(
                6,
                3001,
                priority=10,
                account_name="SecondaryXC",
                custom_properties={"basic_data": {"last_modified": str(now_ts - 100)}},
                last_episode_refresh=old_refresh,
            ),
            FakeRelation(
                7,
                3002,
                priority=20,
                account_name="PrimaryXC",
                custom_properties={"basic_data": {"last_modified": str(now_ts - 5000)}},
                last_episode_refresh=old_refresh,
            ),
        ]
        views_mod, calls, _, _ = install_fake_dispatcharr(rows)
        orig_series = views_mod.xc_get_series
        orig_info = views_mod.xc_get_series_info

        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        status = inst.run("status_check")
        self.assertEqual(status["status"], "ok")
        self.assertEqual(status["version"], "1.0.3")
        self.assertTrue(status["hooks"]["xc_get_series"])
        self.assertTrue(status["hooks"]["xc_get_series_info"])
        self.assertIn("no restart required", status["note"])

        inspected = inst.run("inspect_series", {"series_id": "3001"})
        self.assertEqual(inspected["status"], "ok")
        self.assertEqual(inspected["provider_count"], 2)
        self.assertEqual(inspected["upstream_last_modified"], now_ts - 100)
        self.assertTrue(inspected["would_trigger_immediate_refresh"])
        self.assertFalse(inspected["providers"][0]["would_trigger_immediate_refresh"])
        self.assertTrue(inspected["providers"][1]["would_trigger_immediate_refresh"])

        summary = inst.run("inspect_series", {})
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["mode"], "summary")
        self.assertEqual(summary["active_relations"], 3)
        self.assertEqual(summary["active_series"], 2)
        self.assertEqual(summary["with_upstream_last_modified"], 2)
        self.assertEqual(summary["pending_immediate_refresh"], 1)

        # Calling stop() twice is idempotent and makes 0 DB queries
        calls["plugin_config_lookups"] = 0
        inst.stop({"reason": "unload", "settings": {"log_level": "minimal"}})
        inst.stop({"reason": "unload"})
        self.assertEqual(calls["plugin_config_lookups"], 0)
        self.assertIs(views_mod.xc_get_series, orig_series)
        self.assertIs(views_mod.xc_get_series_info, orig_info)
        self.assertFalse(hasattr(views_mod, "_fencerr_orig_xc_get_series"))
        self.assertFalse(hasattr(views_mod, "_fencerr_orig_xc_get_series_info"))

    def test_stop_does_not_clobber_unpatched_or_newer_wrapper(self):
        views_mod, calls, _, _ = install_fake_dispatcharr([])
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()

        def other_plugin_wrapper(request, user, category_id=None):
            return []

        views_mod.xc_get_series = other_plugin_wrapper
        views_mod.xc_get_series_info = other_plugin_wrapper
        calls["plugin_config_lookups"] = 0
        inst.stop({"reason": "reload"})

        self.assertIs(views_mod.xc_get_series, other_plugin_wrapper)
        self.assertIs(views_mod.xc_get_series_info, other_plugin_wrapper)
        self.assertFalse(hasattr(views_mod, "_fencerr_orig_xc_get_series"))
        self.assertFalse(hasattr(views_mod, "_fencerr_orig_xc_get_series_info"))
        self.assertEqual(calls["plugin_config_lookups"], 0)

    def test_chunking_lean_jsonb_annotation_and_fallback(self):
        now_ts = int(datetime.now(timezone.utc).timestamp())
        rows = [
            FakeRelation(
                i,
                i,
                priority=10,
                custom_properties={"basic_data": {"last_modified": str(now_ts - 120)}},
            )
            for i in range(1, 2506)
        ]
        # Annotated lean JSONB path with >2000 series IDs
        views_mod, calls, _, _ = install_fake_dispatcharr(rows, annotate_mode="supported")
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        try:
            res = views_mod.xc_get_series(None, object())
            self.assertEqual(len(res), 2505)
            self.assertEqual([len(c) for c in calls["series_chunks"]], [2000, 505])
            self.assertEqual(calls["annotate_calls"], 2)
            self.assertEqual(calls["values_fields"], [("series_id", "fencerr_upstream_lm"), ("series_id", "fencerr_upstream_lm")])
        finally:
            inst.stop()

        # Fallback path when annotation raises at evaluation time
        clear_test_modules()
        rows_fb = [
            FakeRelation(1, 10, priority=5, custom_properties={"basic_data": {"last_modified": str(now_ts - 100)}}),
            FakeRelation(2, 10, priority=20, custom_properties={"basic_data": {"last_modified": str(now_ts - 500)}}),
        ]
        views_mod, calls_fb, _, _ = install_fake_dispatcharr(rows_fb, annotate_mode="eval_error")
        import plugin as plugin_mod2

        inst2 = plugin_mod2.Plugin()
        try:
            res_fb = views_mod.xc_get_series(None, object())
            self.assertEqual(res_fb[0]["last_modified"], str(now_ts - 100))
            self.assertIn(("series_id", "custom_properties"), calls_fb["values_fields"])
        finally:
            inst2.stop()

    def test_single_cfg_lookup_and_fail_closed(self):
        now_ts = int(datetime.now(timezone.utc).timestamp())
        upstream_ts = now_ts - 100
        rel = FakeRelation(
            1,
            4001,
            custom_properties={"basic_data": {"last_modified": str(upstream_ts)}},
            last_episode_refresh=None,
        )
        views_mod, calls, settings, _ = install_fake_dispatcharr([rel])
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        try:
            calls["plugin_config_lookups"] = 0
            res = views_mod.xc_get_series_info(None, object(), 4001)
            self.assertEqual(calls["upstream_refreshes"], 1)
            self.assertEqual(rel.custom_properties.get("_fencerr_refreshed_last_modified"), upstream_ts)
            self.assertEqual(res["info"]["last_modified"], str(upstream_ts))
            self.assertEqual(calls["plugin_config_lookups"], 1)

            calls["plugin_config_lookups"] = 0
            views_mod.xc_get_series(None, object())
            self.assertEqual(calls["plugin_config_lookups"], 1)

            # Deleted PluginConfig row fails closed across workers
            sys.modules["apps.plugins.models"].PluginConfig._row_holder[0] = None
            self.assertFalse(inst.is_enabled())
            res_closed = views_mod.xc_get_series(None, object())
            self.assertEqual(res_closed[0]["last_modified"], "1700000001")
            res_info_closed = views_mod.xc_get_series_info(None, object(), 4001)
            self.assertEqual(calls["upstream_refreshes"], 1)
            self.assertEqual(res_info_closed["info"]["last_modified"], "1700000001")
        finally:
            calls["plugin_config_lookups"] = 0
            inst.stop()
            self.assertEqual(calls["plugin_config_lookups"], 0)

    def test_dispatcharr_upstream_signature_contracts(self):
        dispatcharr_root = PLUGIN_DIR.parent.parent.parent / "Dispatcharr"
        views_path = dispatcharr_root / "apps" / "output" / "views.py"
        vod_utils_path = dispatcharr_root / "apps" / "vod" / "utils.py"
        vod_tasks_path = dispatcharr_root / "apps" / "vod" / "tasks.py"
        if not views_path.is_file():
            self.skipTest("Sibling Dispatcharr checkout not present")

        views_tree = ast.parse(views_path.read_text(encoding="utf-8"))
        views_sigs = {
            node.name: ast.unparse(node.args)
            for node in ast.walk(views_tree)
            if isinstance(node, ast.FunctionDef)
            and node.name in ("xc_get_series", "xc_get_series_info", "_xc_normalize_category_id")
        }
        self.assertEqual(views_sigs.get("xc_get_series"), "request, user, category_id=None")
        self.assertEqual(views_sigs.get("xc_get_series_info"), "request, user, series_id")
        self.assertEqual(views_sigs.get("_xc_normalize_category_id"), "category_id")

        utils_tree = ast.parse(vod_utils_path.read_text(encoding="utf-8"))
        utils_sigs = {
            node.name: ast.unparse(node.args)
            for node in ast.walk(utils_tree)
            if isinstance(node, ast.FunctionDef) and node.name == "is_vod_series_enabled"
        }
        self.assertEqual(utils_sigs.get("is_vod_series_enabled"), "*, user=None")

        tasks_tree = ast.parse(vod_tasks_path.read_text(encoding="utf-8"))
        tasks_sigs = {
            node.name: ast.unparse(node.args)
            for node in ast.walk(tasks_tree)
            if isinstance(node, ast.FunctionDef) and node.name == "refresh_series_episodes"
        }
        self.assertEqual(tasks_sigs.get("refresh_series_episodes"), "account, series, external_series_id, episodes_data=None")


if __name__ == "__main__":
    unittest.main()
