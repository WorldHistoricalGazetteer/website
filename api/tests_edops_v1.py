"""EDOPS v1 alpha (place#376): ``/api/profile``, the new "no basin" body, ``sources``, drought atlases.

Never calls the service; the answers are the ``v1a_*`` fixtures in ``scripts/fixtures/edop/``.

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 \\
        venv/bin/python manage.py test api.tests_edops_v1 --settings=whg.settings_localtest
"""
import json

from django.core.cache import caches
from django.test import SimpleTestCase, override_settings

from api import edop_client as edop
from api import edops_whgmodal as wm
from api.tests_edop_client import AREA, BASIN_T8, LOCMEM, NO_BASIN, FakeTransport, fixture_text

PROFILE = (200, fixture_text("v1a_profile_london_L8.json"))
SIG = (200, fixture_text("v1a_basin_london_ABCDET_1600-1700_L8.json"))
SEA = (404, fixture_text("v1a_404_no_basin.json"))
LONDON = (-0.1278, 51.5074)


class ByPath:
    """Answers by endpoint, so parallel calls cannot take each other's answer."""

    def __init__(self, signature, profile):
        self.signature, self.profile, self.calls = signature, profile, []

    def __call__(self, url, params, timeout):
        self.calls.append((url, dict(params)))
        return self.profile if url.endswith("/api/profile") else self.signature


@override_settings(CACHES=LOCMEM, EDOP_ENABLED=True, EDOP_PROFILE=True,
                   EDOP_BASE_URL="https://edopsv1a.computingplace.org")
class V1Tests(SimpleTestCase):
    def setUp(self):
        caches["default"].clear()

    def ask(self, answers=None, years=(1600, 1700)):
        t = answers or ByPath(SIG, PROFILE)
        (res,), (prof,) = edop.run_with_profiles([edop.basin_request(*LONDON, years=years)], transport=t)
        return res, prof, t

    def test_profile_is_asked_beside_the_signature_without_a_name(self):
        _res, prof, t = self.ask()
        self.assertEqual(prof["status"], "ok")
        paths = sorted(u.rsplit("/", 1)[1] for u, _ in t.calls)
        self.assertEqual(paths, ["profile", "signature"])
        (params,) = [p for u, p in t.calls if u.endswith("profile")]
        self.assertEqual(params, {"lat": 51.5074, "lon": -0.1278, "level": 8})

    def test_off_by_default_and_never_for_an_area(self):
        area = edop.area_request("POLYGON((0 0,1 0,1 1,0 0))")
        self.assertEqual(edop.profile_requests([area]), [None])
        with override_settings(EDOP_PROFILE=False):
            self.assertEqual(edop.profile_requests([edop.basin_request(*LONDON)]), [None])
        self.assertEqual(len([p for p in edop.profile_requests([edop.basin_request(*LONDON)]) if p]), 1)

    def test_both_no_basin_bodies_are_a_finding_not_an_outage(self):
        for answer in (SEA, NO_BASIN):
            caches["default"].clear()
            res = edop.fetch_signature(edop.basin_request(-30, 0), transport=FakeTransport(answer))
            self.assertEqual(res["status"], "no_basin")
        other = edop.fetch_signature(edop.basin_request(-31, 0), transport=FakeTransport((404, '{"detail":"Not Found"}')))
        self.assertEqual(other["status"], "unavailable")

    def test_modal_carries_edops_profile_level_note_and_licence(self):
        res, prof, _ = self.ask()
        w = wm.fetch_whgmodal(res, prof)
        p = w["profile"]
        self.assertEqual((p["generated_by"], p["level"], p["level_requested"]), ("edops-rules", 6, 8))
        self.assertIn("Level 6 parent", p["note"])
        self.assertIn("place", [s["scale"] for s in p["sections"]])
        self.assertTrue(any(r.get("href", "").startswith("https://") for s in p["sections"] for r in s["runs"]))
        self.assertIn("EDOPS", p["citation"])
        self.assertIn("CC BY-NC 4.0", w["licence"])
        self.assertIn("CC BY-NC 4.0", edop.attribution([res])["licence"])

    def test_a_link_that_is_not_https_is_dropped_and_its_text_kept(self):
        self.assertEqual(wm._safe_runs([{"t": "x", "href": "javascript:alert(1)"}]), [{"t": "x"}])

    def test_a_failed_profile_is_not_replaced_by_the_placeholder(self):
        res, prof, _ = self.ask(ByPath(SIG, (503, "")))
        p = wm.fetch_whgmodal(res, prof)["profile"]
        self.assertEqual((p["status"], p["sections"]), ("unavailable", []))

    def test_sources_come_from_edops_including_what_did_not_apply(self):
        res, prof, _ = self.ask()
        by_id = {s["id"]: s for s in wm.fetch_whgmodal(res, prof)["sources"]}
        self.assertEqual(by_id["geda"]["status"], "ok")
        self.assertEqual(by_id["lbda_v3"]["status"], "not_applied")       # London is outside it
        self.assertTrue(by_id["geda"]["licence"])

    def test_drought_atlas_is_its_own_series(self):
        res, prof, _ = self.ask()
        series = wm.fetch_whgmodal(res, prof)["series"]
        (d,) = series["drought"]
        self.assertEqual(d["id"], "geda")
        self.assertEqual(len(d["years"]), len(d["values"]))
        self.assertEqual((d["years"][0], d["years"][-1]), (1600, 1700))
        self.assertIsNotNone(series["timeline"])                          # LMR still there, separately

    def test_the_live_service_is_unchanged(self):
        with override_settings(EDOP_PROFILE=False):
            caches["default"].clear()
            res = edop.fetch_signature(edop.basin_request(*LONDON, years=(1600, 1700)),
                                       transport=FakeTransport(BASIN_T8))
            w = wm.fetch_whgmodal(res)
        self.assertEqual(w["profile"]["generated_by"], "whg-adapter-placeholder")
        self.assertNotIn("licence", w)
        self.assertEqual(w["series"]["drought"], [])
        self.assertNotIn("licence", edop.attribution([res]))

    def test_old_service_does_not_list_temporal_sources_when_none_were_asked(self):
        raw = {"signature_bands": {}, "meta": {"data_sources": {"basin": "B", "temporal_drought": "G",
                                                               "temporal_climate": "L"}}}
        self.assertEqual([s["id"] for s in wm._sources_block(raw["meta"], None)], ["basin"])

    def test_area_has_no_profile_and_says_so(self):
        with override_settings(EDOP_PROFILE=True):
            res = edop.fetch_signature(edop.area_request("POLYGON((0 0,1 0,1 1,0 0))"), transport=FakeTransport(AREA))
            p = wm.fetch_whgmodal(res, None)["profile"]
        self.assertEqual(p["status"], "not_offered")


@override_settings(CACHES=LOCMEM, EDOP_ENABLED=True, EDOP_PROFILE=True,
                   EDOP_BASE_URL="https://edopsv1a.computingplace.org")
class LocusPointsTests(SimpleTestCase):
    """A tight locus is sent as points (POST /api/profile), the signature at the medoid."""
    PTS = [[7.576916, 50.34635], [7.57883, 50.35357], [7.58401, 50.346249], [7.594395, 50.353328],
           [7.595885, 50.358468], [7.599486, 50.356728], [7.585528, 50.368806]]

    def setUp(self):
        caches["default"].clear()

    def plan(self, **kw):
        return edop.plan_locus([{"key": f"k{i}", "repr_point": p} for i, p in enumerate(self.PTS)])

    def test_plan_is_points_with_a_signature_at_the_medoid(self):
        plan = self.plan()
        self.assertEqual(plan["kind"], "locus_points")
        (req,) = plan["requests"]
        self.assertEqual((req["scope"], req["lon"], req["lat"]), ("basin", 7.594395, 50.353328))  # Karl's Koblenz medoid
        self.assertEqual(len(plan["profile_points"]), 7)
        self.assertEqual(edop.profile_requests(plan["requests"], plan),
                         [{"points": plan["profile_points"], "level": 8}])

    def test_without_profiles_a_tight_locus_is_still_an_area(self):
        with override_settings(EDOP_PROFILE=False):
            self.assertEqual(self.plan()["kind"], "area")

    def test_points_are_posted_and_a_different_medoid_re_asks_the_signature(self):
        plan = self.plan()
        body = {"locus": {"medoid": {"lon": 7.5, "lat": 50.3}}, "sections": [], "level_served": 8}
        t = ByPath(SIG, (200, json.dumps(body)))
        sigs, (prof,) = edop.run_with_profiles(plan["requests"], transport=t, plan=plan)
        profile_calls = [p for u, p in t.calls if u.endswith("/api/profile")]
        self.assertEqual(profile_calls, [{"points": plan["profile_points"], "level": 8}])
        sig_calls = [p for u, p in t.calls if u.endswith("/api/signature")]
        self.assertEqual(len(sig_calls), 2)                              # asked again, at EDOPS's medoid
        self.assertEqual((sig_calls[1]["lon"], sig_calls[1]["lat"]), (7.5, 50.3))

    def test_the_same_medoid_asks_the_signature_once(self):
        plan = self.plan()
        body = {"locus": {"medoid": {"lon": 7.594395, "lat": 50.353328}}, "sections": []}
        t = ByPath(SIG, (200, json.dumps(body)))
        edop.run_with_profiles(plan["requests"], transport=t, plan=plan)
        self.assertEqual(len([1 for u, _ in t.calls if u.endswith("/api/signature")]), 1)

    def test_modal_reports_what_was_set_aside(self):
        loc = {"points_received": 7, "points_used": [{}] * 6, "points_set_aside": [{}], "other_basins": [{}]}
        self.assertEqual(wm._locus_view(loc), {"points_received": 7, "points_used": 6,
                                               "points_set_aside": 1, "other_basins": 1})
        self.assertIsNone(wm._locus_view(None))

    def test_members_with_an_area_are_not_sent_but_unknown_geometry_stays(self):
        def m(key, x, y, hull=None):
            return {"key": key, "repr_point": [x, y], "hull_wkt": hull}
        sq = "POLYGON ((0 0, 0.6 0, 0.6 0.6, 0 0.6, 0 0))"
        plan = edop.plan_locus([m("town", 0, 0, "POINT (0 0)"), m("unknown", 0.1, 0),
                                m("county", 0.3, 0.3, sq), m("river", 0.05, 0, "LINESTRING (0 0, 0.1 0)")])
        self.assertEqual(plan["kind"], "locus_points")
        self.assertEqual(len(plan["profile_points"]), 2)
        self.assertNotIn([0.3, 0.3], plan["profile_points"])
        self.assertEqual(plan["areas_left_out"], 2)
        self.assertEqual(plan["groups"], [["town", "unknown", "county", "river"]])   # still all in the locus

    def test_posted_extent_flag_survives_into_the_plan(self):
        from places.gloss import member_from_hit
        hit = lambda pid, x, flag: {"place_id": pid, "title": pid, "namespace": "gn", "repr_point": [x, 0],
                                    **({"has_extent": flag} if flag is not None else {})}
        ms = [member_from_hit(hit("gn:1", 0, False)), member_from_hit(hit("gn:2", 0.1, True)),
              member_from_hit(hit("gn:3", 0.2, "yes"))]       # only a literal true counts
        plan = edop.plan_locus(ms)
        self.assertEqual((len(plan["profile_points"]), plan["areas_left_out"]), (2, 1))

    def test_only_areas_are_all_sent(self):
        sq = "POLYGON ((0 0, 0.2 0, 0.2 0.2, 0 0))"
        plan = edop.plan_locus([{"key": "a", "repr_point": [0, 0], "hull_wkt": sq},
                                {"key": "b", "repr_point": [0.2, 0], "hull_wkt": sq}])
        self.assertEqual((len(plan["profile_points"]), plan["areas_left_out"]), (2, 0))
