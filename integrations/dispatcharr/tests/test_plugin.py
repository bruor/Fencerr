import json
import os
import sys
import types
import unittest
from datetime import datetime, timezone
from pathlib import Path

PLUGIN_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PLUGIN_DIR))


class FakeQuerySet:
    def __init__(self, rows):
        self._rows = list(rows)
        self._filters = {}
        self._order_fields = ()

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
                    if str(row.category_id) != str(v):
                        matched = False
                        break
                elif k == "pk":
                    if row.pk != v:
                        matched = False
                        break
            if matched:
                out.append(row)
        qs = FakeQuerySet(out)
        qs._filters = kwargs
        return qs

    def order_by(self, *fields):
        self._order_fields = fields
        # Rows sorted by (series_id, -priority, id)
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

    def values(self, *fields):
        res = []
        for r in self._rows:
            d = {}
            for f in fields:
                d[f] = getattr(r, f)
            res.append(d)
        return res

    def first(self):
        return self._rows[0] if self._rows else None

    def update(self, **kwargs):
        for r in self._rows:
            for k, v in kwargs.items():
                setattr(r, k, v)
        return len(self._rows)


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
    ):
        self.pk = pk
        self.id = pk
        self.series_id = series_id
        self.priority = priority
        self.m3u_account_is_active = active
        self.category_id = category_id
        self.custom_properties = custom_properties if custom_properties is not None else {}
        self.last_episode_refresh = last_episode_refresh
        self.saved_fields = []

    def save(self, update_fields=None):
        self.saved_fields.append(update_fields)


class FakeManager:
    def __init__(self, rows):
        self.rows = rows

    def filter(self, **kwargs):
        return FakeQuerySet(self.rows).filter(**kwargs)


def install_fake_dispatcharr(rows, plugin_settings=None):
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
    apps_plugins_pkg = types.ModuleType("apps.plugins")
    plugins_models_mod = types.ModuleType("apps.plugins.models")

    calls = {"get_series": 0, "get_series_info": 0, "upstream_refreshes": 0}

    def orig_xc_get_series(request, user, category_id=None):
        calls["get_series"] += 1
        out = []
        seen = set()
        for r in sorted(rows, key=lambda x: (-x.priority, x.pk)):
            if not r.m3u_account_is_active or r.series_id in seen:
                continue
            if category_id and str(r.category_id) != str(category_id):
                continue
            seen.add(r.series_id)
            out.append({
                "series_id": r.series_id,
                "name": f"Series {r.series_id}",
                "last_modified": "1700000001",
            })
        return out

    def orig_xc_get_series_info(request, user, series_id):
        calls["get_series_info"] += 1
        rel = FakeManager(rows).filter(series_id=int(series_id), m3u_account__is_active=True).order_by("-m3u_account__priority", "id").first()
        if rel is not None and rel.last_episode_refresh is None:
            calls["upstream_refreshes"] += 1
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
        objects = FakeManager(rows)

    vod_models_mod.M3USeriesRelation = FakeM3USeriesRelation

    class FakePluginCfgRow:
        def __init__(self, s, enabled=True):
            self.settings = s
            self.enabled = enabled

    cfg_row = FakePluginCfgRow(settings, enabled=True)

    class FakePluginConfig:
        class _Mgr:
            def filter(self, **kwargs):
                class _QS:
                    def first(self):
                        return cfg_row
                return _QS()
        objects = _Mgr()

    plugins_models_mod.PluginConfig = FakePluginConfig

    sys.modules["apps"] = apps_pkg
    sys.modules["apps.output"] = apps_output_pkg
    sys.modules["apps.output.views"] = views_mod
    sys.modules["apps.vod"] = apps_vod_pkg
    sys.modules["apps.vod.models"] = vod_models_mod
    sys.modules["apps.plugins"] = apps_plugins_pkg
    sys.modules["apps.plugins.models"] = plugins_models_mod

    return views_mod, calls, settings, cfg_row


class FencerrDispatcharrPluginTests(unittest.TestCase):
    def setUp(self):
        for mod_name in list(sys.modules.keys()):
            if mod_name == "plugin" or mod_name == "apps" or mod_name.startswith("apps."):
                del sys.modules[mod_name]

    def test_manifest_and_plugin_metadata_in_sync(self):
        manifest = json.loads((PLUGIN_DIR / "plugin.json").read_text(encoding="utf-8"))
        install_fake_dispatcharr([])
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        try:
            self.assertEqual(manifest["manifest_version"], 2)
            self.assertEqual(manifest["name"], plugin_mod.Plugin.name)
            self.assertEqual(manifest["version"], plugin_mod.Plugin.version)
            self.assertIn("proxy_internals", manifest["capabilities"])
        finally:
            inst.stop()

    def test_xc_get_series_priority_and_future_skew_guard(self):
        now_ts = int(datetime.now(timezone.utc).timestamp())
        valid_ts = now_ts - 300
        lower_priority_ts = now_ts - 600
        bogus_future_ts = now_ts + 365 * 86400

        rows = [
            # Series 101: higher priority relation wins
            FakeRelation(1, 101, priority=5, custom_properties={"basic_data": {"last_modified": str(lower_priority_ts)}}),
            FakeRelation(2, 101, priority=20, custom_properties={"basic_data": {"last_modified": str(valid_ts)}}),
            # Series 102: bogus future timestamp > +24h should fall back to Dispatcharr updated_at
            FakeRelation(3, 102, priority=10, custom_properties={"basic_data": {"last_modified": str(bogus_future_ts)}}),
            # Series 103: missing basic_data falls back to Dispatcharr updated_at
            FakeRelation(4, 103, priority=10, custom_properties={}),
        ]
        views_mod, calls, _settings, _cfg_row = install_fake_dispatcharr(rows)
        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        try:
            series = views_mod.xc_get_series(None, object())
            by_id = {entry["series_id"]: entry for entry in series}
            self.assertEqual(by_id[101]["last_modified"], str(valid_ts))
            self.assertEqual(by_id[102]["last_modified"], "1700000001")
            self.assertEqual(by_id[103]["last_modified"], "1700000001")
            self.assertEqual(calls["get_series"], 1)
        finally:
            inst.stop()

    def test_xc_get_series_info_triggers_once_and_retriggers_on_new_bump(self):
        now_ts = int(datetime.now(timezone.utc).timestamp())
        initial_refresh = datetime.fromtimestamp(now_ts - 3600, tz=timezone.utc)
        bumped_ts = now_ts - 1200  # Newer than initial_refresh, well inside 24h TTL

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
            # First call: upstream_ts > last_episode_refresh -> bypasses 24h TTL once
            res1 = views_mod.xc_get_series_info(None, object(), 2001)
            self.assertEqual(calls["upstream_refreshes"], 1)
            self.assertEqual(res1["info"]["last_modified"], str(bumped_ts))
            self.assertEqual(rel.custom_properties.get("_fencerr_refreshed_last_modified"), bumped_ts)

            # Second call with SAME upstream_ts (even if clock skew makes last_refresh < bumped_ts): NO repeat refresh!
            rel.last_episode_refresh = datetime.fromtimestamp(bumped_ts - 60, tz=timezone.utc)
            res2 = views_mod.xc_get_series_info(None, object(), 2001)
            self.assertEqual(calls["upstream_refreshes"], 1)
            self.assertEqual(res2["info"]["last_modified"], str(bumped_ts))

            # Third call after provider bumps last_modified AGAIN: triggers new immediate refresh!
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

            # Disabled PluginConfig.enabled across other Gunicorn workers also bypasses both hooks
            settings["enabled"] = True
            cfg_row.enabled = False
            list_when_disabled = views_mod.xc_get_series(None, object())
            self.assertEqual(list_when_disabled[0]["last_modified"], "1700000001")
            res5 = views_mod.xc_get_series_info(None, object(), 2001)
            self.assertEqual(calls["upstream_refreshes"], 2)
            self.assertEqual(res5["info"]["last_modified"], "1700000001")
        finally:
            inst.stop()

    def test_actions_and_clean_stop_restore(self):
        now_ts = int(datetime.now(timezone.utc).timestamp())
        rel = FakeRelation(
            5,
            3001,
            custom_properties={"basic_data": {"last_modified": str(now_ts - 100)}},
            last_episode_refresh=datetime.fromtimestamp(now_ts - 500, tz=timezone.utc),
        )
        views_mod, _, _, _ = install_fake_dispatcharr([rel])
        orig_series = views_mod.xc_get_series
        orig_info = views_mod.xc_get_series_info

        import plugin as plugin_mod

        inst = plugin_mod.Plugin()
        status = inst.run("status_check")
        self.assertEqual(status["status"], "ok")
        self.assertTrue(status["hooks"]["xc_get_series"])
        self.assertTrue(status["hooks"]["xc_get_series_info"])

        inspected = inst.run("inspect_series", {"series_id": "3001"})
        self.assertEqual(inspected["status"], "ok")
        self.assertTrue(inspected["would_trigger_immediate_refresh"])

        # Re-initializing plugin preserves original function pointers cleanly
        inst2 = plugin_mod.Plugin()
        inst2.stop({"reason": "unload"})

        self.assertIs(views_mod.xc_get_series, orig_series)
        self.assertIs(views_mod.xc_get_series_info, orig_info)
        self.assertFalse(hasattr(views_mod, "_fencerr_orig_xc_get_series"))
        self.assertFalse(hasattr(views_mod, "_fencerr_orig_xc_get_series_info"))


if __name__ == "__main__":
    unittest.main()
