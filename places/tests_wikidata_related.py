"""Beta Wikidata People / Archaeology / Events (places/wikidata_related.py and its two
endpoints). Wikidata is never called: ``_requests_transport`` is replaced by a recording fake.

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 \\
        venv312/bin/python manage.py test places.tests_wikidata_related --settings=whg.settings_localtest
"""
import json
from unittest.mock import patch
from urllib.parse import unquote

from django.conf import settings
from django.contrib.auth import get_user_model
from django.core.cache import caches
from django.test import SimpleTestCase, TestCase, override_settings

from places import wikidata_related as wdr

LOCMEM = {**settings.CACHES, "default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache",
                                         "LOCATION": "wdrel-tests"}}


def b(item, label, **kw):
    row = {"item": {"value": f"http://www.wikidata.org/entity/{item}"}, "itemLabel": {"value": label}}
    row.update({k: {"value": v} for k, v in kw.items()})
    return row


RANK_ROWS = [b("Q692", "", sl="300"), b("Q692", "", sl="300"), b("Q999", "", sl="1"), b("Q55", "", sl="200")]
DETAIL_ROWS = [
    b("Q692", "William Shakespeare", itemDescription="English playwright", bpLabel="Stratford-upon-Avon",
      start="1564-04-23T00:00:00Z", end="1616-04-23T00:00:00Z", wp="https://en.wikipedia.org/wiki/William_Shakespeare"),
    b("Q692", "William Shakespeare", dpLabel="Stratford-upon-Avon", start="1564-04-23T00:00:00Z"),
    b("Q999", "Q999"),                                              # no label in any language
    b("Q55", "Socrates", bpLabel="Athens", start="-0469-01-01T00:00:00Z", end="-0399-01-01T00:00:00Z"),
]


class Fake:
    def __init__(self, rows=None, code=200, text=None, exc=None, detail=None):
        self.rows, self.code, self.text, self.exc, self.queries = rows or [], code, text, exc, []
        self.detail = detail

    def __call__(self, query, timeout=None):
        self.queries.append(query)
        if self.exc:
            raise self.exc
        rows = self.rows
        if "VALUES ?item" in query:                    # stage 2: label every ranked item
            rows = [dict(r, itemLabel=r.get("itemLabel", {"value": "Label"})) for r in self.detail or self.rows]
        body = self.text if self.text is not None else json.dumps({"results": {"bindings": rows}})
        return self.code, body


class PureTests(SimpleTestCase):
    def test_parse_langs_is_ordered_validated_and_always_ends_in_english(self):
        P = wdr.parse_langs
        self.assertEqual(P(None), ["en"])
        self.assertEqual(P("fr,de-CH,en"), ["fr", "de", "en"])
        self.assertEqual(P("pt-BR, es ,fr,it,de,ru"), ["pt", "es", "fr", "it", "en"])   # cap 5, English kept
        self.assertEqual(P("local,xx1,../etc,x"), ["en"])                              # nothing unsafe survives
        self.assertEqual(P("EN"), ["en"])
        self.assertEqual(P(["zh-Hans", "en"]), ["zh", "en"])
        self.assertEqual(P("en,fr"), ["en", "fr"])                                      # the caller's order is kept

    def test_detail_query_uses_the_listed_wikipedias_and_label_languages(self):
        d = wdr.build_detail_query("people", ["Q1"], ["fr", "en"])
        self.assertIn("isPartOf <https://fr.wikipedia.org/> } UNION { ?wp schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/>", d)
        self.assertIn('wikibase:language "fr,en,mul"', d)
        self.assertNotIn("de.wikipedia.org", d)

    def test_article_is_taken_in_the_earliest_listed_language_and_never_outside_the_list(self):
        ranked = [{"qid": "Q1", "sitelinks": 9}]
        rows = [b("Q1", "Platon", wp="https://en.wikipedia.org/wiki/Plato"),
                b("Q1", "Platon", wp="https://fr.wikipedia.org/wiki/Platon"),
                b("Q1", "Platon", wp="https://ru.wikipedia.org/wiki/x")]
        items, _ = wdr.decorate(ranked, rows, ["fr", "en"])
        self.assertEqual(items[0]["wikipedia_url"], "https://fr.wikipedia.org/wiki/Platon")
        items, _ = wdr.decorate(ranked, rows[:1], ["fr"])
        self.assertIsNone(items[0]["wikipedia_url"])                                    # en not asked for


    def test_circle_covers_every_point_plus_a_buffer(self):
        # A cluster spread over ~10 km: the circle must reach the farthest point and then some.
        pts = [(-0.20, 51.50), (-0.10, 51.50), (-0.15, 51.55)]
        c = wdr.circle_for(pts)
        far = max(wdr._haversine_km(c.lon, c.lat, x, y) for x, y in pts)
        self.assertGreater(c.radius_km, far + 1.9)           # buffer is at least 2 km
        self.assertFalse(c.capped)
        self.assertEqual(c.points, 3)

    def test_single_point_gets_the_minimum_radius_and_a_continent_is_capped(self):
        one = wdr.circle_for([(-79.9959, 40.4406)])           # Pittsburgh
        self.assertEqual((one.radius_km, one.capped), (wdr.MIN_RADIUS_KM, False))
        wide = wdr.circle_for([(-10.0, 50.0), (30.0, 50.0)])  # ~1400 km apart
        self.assertEqual((wide.radius_km, wide.capped), (wdr.MAX_RADIUS_KM, True))

    def test_coordinates_are_rounded_and_invalid_points_ignored(self):
        c = wdr.circle_for([(-1.826212, 51.178912)])
        self.assertEqual((c.lon, c.lat), (-1.826, 51.179))
        self.assertIsNone(wdr.circle_for([]))
        self.assertIsNone(wdr.circle_for([(500, 0), (0, 95)]))
        self.assertEqual(wdr.points_from_members([{"repr_point": [1, 2]}, {"repr_point": None}, {}, "x",
                                                   {"repr_point": [999, 2]}]), [(1.0, 2.0)])

    def test_build_query_carries_only_floats_and_a_fixed_shape(self):
        c = wdr.circle_for([(23.7275, 37.9838)])
        for kind in wdr.KINDS:
            q = wdr.build_query(kind, c)
            self.assertIn('"Point(23.727 37.984)"^^geo:wktLiteral', q)
            self.assertIn('wikibase:radius "3.0"', q)
            self.assertNotIn("SERVICE wikibase:label", q); self.assertNotIn("OPTIONAL", q); self.assertNotIn("BIND", q)
        self.assertIn("wdt:P19", wdr.build_query("people", c)); self.assertNotIn("wdt:P19", wdr.build_query("events", c))
        arch = wdr.build_query("archaeology", c)
        self.assertIn("wd:Q839954", arch); self.assertIn("wdt:P2596", arch)
        self.assertNotIn("VALUES ?cls", arch)               # no class list: it made the radius form time out
        self.assertIn("wdt:P276", wdr.build_query("events", c)); self.assertIn("wdt:P585", wdr.build_query("events", c))
        with self.assertRaises(ValueError):
            wdr.build_query("nope", c)

    def test_detail_query_refuses_anything_but_qids(self):
        d = wdr.build_detail_query("people", ["Q692", "Q55"])
        self.assertIn("VALUES ?item { wd:Q692 wd:Q55 }", d)
        for bad in (["Q1 } x"], [], ["q1"]):
            with self.assertRaises(ValueError):
                wdr.build_detail_query("people", bad)

    def test_rank_and_decorate_merge_roles_drop_unlabelled_and_read_bce(self):
        ranked, row_cap, item_cap = wdr.rank("people", RANK_ROWS)
        self.assertEqual([r["qid"] for r in ranked], ["Q692", "Q999", "Q55"])
        items, unlabelled = wdr.decorate(ranked, DETAIL_ROWS)
        self.assertEqual([i["qid"] for i in items], ["Q692", "Q55"])
        self.assertEqual(items[0]["roles"], ["born in Stratford-upon-Avon", "died in Stratford-upon-Avon"])
        self.assertEqual((items[0]["start"], items[0]["end"]), (1564, 1616))
        # the query service's years are astronomical; shown years are one earlier before 1 CE
        self.assertEqual((items[1]["start"], items[1]["end"]), (-470, -400))
        self.assertEqual(unlabelled, 1)
        self.assertEqual(items[0]["wikipedia_url"], "https://en.wikipedia.org/wiki/William_Shakespeare")
        self.assertIsNone(items[1]["wikipedia_url"])
        self.assertFalse(row_cap or item_cap)

    def test_a_ranked_item_stage_two_dropped_is_counted_not_shown(self):
        ranked, *_ = wdr.rank("events", [b("Q7", "", sl="5")])
        self.assertEqual(wdr.decorate(ranked, []), ([], 1))

    def test_a_non_wikipedia_url_is_not_passed_on(self):
        ranked, *_ = wdr.rank("people", [b("Q1", "", sl="1")])
        items, _ = wdr.decorate(ranked, [b("Q1", "X", wp="https://evil.example/wiki/X")])
        self.assertIsNone(items[0]["wikipedia_url"])


@override_settings(CACHES=LOCMEM)
class FetchTests(SimpleTestCase):
    def setUp(self):
        caches["default"].clear()

    CIRCLE = wdr.circle_for([(-0.1278, 51.5074)])

    def run_fetch(self, fake, kind="people", circle=CIRCLE):
        with patch.object(wdr, "_requests_transport", side_effect=fake), \
                patch.object(wdr, "_wp_transport", return_value=(200, json.dumps({"query": {"pages": []}}))):
            return wdr.fetch_related(kind, circle)

    def test_ok_is_shaped_and_cached(self):
        f = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        first = self.run_fetch(f)
        self.assertEqual((first["status"], first["cached"], len(first["items"])), ("ok", False, 2))
        self.assertEqual(len(f.queries), 2)                # stage 1 and stage 2
        self.assertTrue(first["query_url"].startswith("https://query.wikidata.org/#"))
        second = self.run_fetch(f)
        self.assertEqual((second["status"], second["cached"]), ("ok", True))
        self.assertEqual(len(f.queries), 2)                # the second view asked Wikidata nothing

    def test_a_different_circle_is_a_different_cache_entry(self):
        f = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        self.run_fetch(f)
        self.run_fetch(f, circle=wdr.circle_for([(23.7275, 37.9838)]))
        self.assertEqual(len(f.queries), 4)

    def test_changing_language_reuses_the_ranking_and_asks_only_stage_two(self):
        f = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        with patch.object(wdr, "_requests_transport", side_effect=f), patch.object(wdr, "_wp_transport", side_effect=RuntimeError):
            wdr.fetch_related("people", self.CIRCLE, ["en"])
            n = len(f.queries)
            wdr.fetch_related("people", self.CIRCLE, ["fr", "en"])
        self.assertEqual(len(f.queries) - n, 1)                 # stage 2 only: stage 1 came from the cache

    def test_extracts_are_attached_by_title_through_redirects_and_never_cached_when_degraded(self):
        detail = [b("Q692", "William Shakespeare", wp="https://en.wikipedia.org/wiki/William_Shakespeare")]
        f = Fake(RANK_ROWS[:1], detail=detail)
        calls = []

        def wp(lang, params, timeout):
            calls.append((lang, params["titles"]))
            return 200, json.dumps({"query": {"normalized": [{"from": "william Shakespeare", "to": "William Shakespeare"}],
                                              "redirects": [{"from": "William Shakespeare", "to": "Shakespeare"}],
                                              "pages": [{"title": "Shakespeare", "extract": "English playwright and poet."}]}})
        with patch.object(wdr, "_requests_transport", side_effect=f), patch.object(wdr, "_wp_transport", side_effect=wp):
            r = wdr.fetch_related("people", self.CIRCLE, ["en"])
        self.assertEqual(calls, [("en", "William Shakespeare")])
        self.assertEqual((r["items"][0]["extract"], r["items"][0]["extract_lang"]), ("English playwright and poet.", "en"))
        self.assertFalse(wdr.fetch_related("people", self.CIRCLE, ["en"])["cached"] is False)  # complete answer: cached
        caches["default"].clear()

        def down(lang, params, timeout):
            return 503, ""
        f2 = Fake(RANK_ROWS[:1], detail=detail)
        with patch.object(wdr, "_requests_transport", side_effect=f2), patch.object(wdr, "_wp_transport", side_effect=down):
            r = wdr.fetch_related("people", self.CIRCLE, ["en"])
            again = wdr.fetch_related("people", self.CIRCLE, ["en"])
        self.assertEqual(r["status"], "ok")
        self.assertNotIn("extract", r["items"][0])              # shown without, not an error
        self.assertFalse(again["cached"])                        # and not kept: the next ask tries again

    def test_no_location_means_no_call(self):
        f = Fake(RANK_ROWS)
        r = self.run_fetch(f, circle=None)
        self.assertEqual((r["status"], r["items"], f.queries), ("no_location", [], []))

    def test_failures_are_their_own_statuses_and_never_cached(self):
        class ReadTimeout(Exception):
            pass
        cases = [(Fake(exc=ReadTimeout()), "timeout"), (Fake(code=429, text=""), "busy"),
                 (Fake(code=500, text="java.util.concurrent.TimeoutException"), "timeout"),
                 (Fake(code=500, text="down"), "unavailable"), (Fake(text="not json"), "unavailable"),
                 (Fake(exc=ConnectionError()), "unavailable")]
        for fake, status in cases:
            r = self.run_fetch(fake)
            self.assertEqual((r["status"], r["items"]), (status, []), status)
            ok = Fake(RANK_ROWS, detail=DETAIL_ROWS)           # presence beside the absence: the next ask goes out again
            self.assertEqual(self.run_fetch(ok)["status"], "ok")
            caches["default"].clear()

    def test_a_gateway_error_is_retried_once_then_reported(self):
        class Flaky(Fake):
            calls = 0

            def __call__(self, query, timeout=None):
                Flaky.calls += 1
                if Flaky.calls == 1:
                    return 502, "bad gateway"
                return super().__call__(query, timeout)
        f = Flaky(RANK_ROWS, detail=DETAIL_ROWS)
        with patch("time.sleep"):
            self.assertEqual(self.run_fetch(f)["status"], "ok")
        self.assertEqual(Flaky.calls, 3)                     # 502, retry, then stage 2
        caches["default"].clear()
        always = Fake(code=502, text="bad gateway")
        with patch("time.sleep"):
            r = self.run_fetch(always)
        self.assertEqual((r["status"], len(always.queries)), ("unavailable", 2))

    def test_empty_is_ok_with_no_items_not_an_error(self):
        r = self.run_fetch(Fake([]), kind="events")
        self.assertEqual((r["status"], r["items"]), ("ok", []))

    def test_the_real_transport_refuses_under_test(self):
        r = wdr.fetch_related("people", FetchTests.CIRCLE)      # no patch: must not reach the network
        self.assertEqual(r["status"], "unavailable")


def wp_pages(*titles_dists, base_lat=51.5, base_lon=-0.1278):
    """A MediaWiki geosearch-generator answer: (title, degrees-north-of-centre) pairs."""
    return json.dumps({"query": {"pages": [
        {"title": t, "extract": f"About {t}.", "coordinates": [{"lat": base_lat + d, "lon": base_lon}]}
        for t, d in titles_dists]}})


@override_settings(CACHES=LOCMEM)
class NearbyTests(SimpleTestCase):
    CIRCLE = wdr.circle_for([(-0.1278, 51.5)])

    def setUp(self):
        caches["default"].clear()

    def test_params_cap_the_radius_at_wikipedias_limit_and_say_so(self):
        wide = wdr.circle_for([(-10.0, 50.0), (-9.5, 50.0)])
        self.assertGreater(wide.radius_km, wdr.NEARBY_MAX_RADIUS_KM)
        self.assertEqual(wdr.nearby_params(wide)["ggsradius"], 10000)
        self.assertEqual(wdr.nearby_params(self.CIRCLE)["ggscoord"], "51.500|-0.128")
        with patch.object(wdr, "_wp_transport", return_value=(200, wp_pages(("A", 0.01)))):
            r = wdr.fetch_nearby(wide, ["en"])
        self.assertEqual((r["radius_km"], r["radius_cut"]), (10.0, True))

    def test_nearest_first_with_distance_and_a_safe_url(self):
        pages = wp_pages(("Far Place", 0.04), ("Near (Place)", 0.005), ("Tower of London", 0.02))
        with patch.object(wdr, "_wp_transport", return_value=(200, pages)):
            r = wdr.fetch_nearby(self.CIRCLE, ["en"])
        self.assertEqual([i["title"] for i in r["items"]], ["Near (Place)", "Tower of London", "Far Place"])
        self.assertLess(r["items"][0]["dist_km"], r["items"][1]["dist_km"])
        self.assertEqual(r["items"][1]["url"], "https://en.wikipedia.org/wiki/Tower_of_London")
        self.assertEqual(r["items"][0]["url"], "https://en.wikipedia.org/wiki/Near_(Place)")

    def test_a_thin_first_language_is_topped_up_from_english_and_nothing_is_listed_twice(self):
        calls = []

        def wp(lang, params, timeout):
            calls.append(lang)
            return 200, wp_pages(("Londres", 0.01)) if lang == "fr" else wp_pages(("Londres", 0.011), ("Tower Bridge", 0.02))
        with patch.object(wdr, "_wp_transport", side_effect=wp):
            r = wdr.fetch_nearby(self.CIRCLE, ["fr", "en"])
        self.assertEqual(calls, ["fr", "en"])
        self.assertEqual([(i["title"], i["lang"]) for i in r["items"]], [("Londres", "fr"), ("Tower Bridge", "en")])

    def test_cached_complete_answers_only(self):
        n = []

        def wp(lang, params, timeout):
            n.append(lang)
            return 200, wp_pages(("A", 0.01))
        with patch.object(wdr, "_wp_transport", side_effect=wp):
            wdr.fetch_nearby(self.CIRCLE, ["en"])
            self.assertTrue(wdr.fetch_nearby(self.CIRCLE, ["en"])["cached"])
        self.assertEqual(len(n), 1)

    def test_failures_are_statuses_not_none_found_and_are_not_cached(self):
        for code, status in ((429, "busy"), (503, "unavailable")):
            caches["default"].clear()
            with patch.object(wdr, "_wp_transport", return_value=(code, "")):
                r = wdr.fetch_nearby(self.CIRCLE, ["en"])
            self.assertEqual((r["status"], r["items"]), (status, []))
        class ReadTimeout(Exception):
            pass
        with patch.object(wdr, "_wp_transport", side_effect=ReadTimeout()):
            self.assertEqual(wdr.fetch_nearby(self.CIRCLE, ["en"])["status"], "timeout")
        with patch.object(wdr, "_wp_transport", return_value=(200, wp_pages(("A", 0.01)))):
            self.assertEqual(wdr.fetch_nearby(self.CIRCLE, ["en"])["status"], "ok")     # presence beside the absences

    def test_empty_is_ok_and_no_location_calls_nothing(self):
        with patch.object(wdr, "_wp_transport", return_value=(200, json.dumps({"query": {"pages": []}}))):
            r = wdr.fetch_nearby(self.CIRCLE, ["en"])
        self.assertEqual((r["status"], r["items"]), ("ok", []))
        with patch.object(wdr, "_wp_transport", side_effect=AssertionError("must not be called")):
            self.assertEqual(wdr.fetch_nearby(None, ["en"])["status"], "no_location")


@override_settings(CACHES=LOCMEM)
class EndpointTests(TestCase):
    def setUp(self):
        caches["default"].clear()
        User = get_user_model()
        self.beta = User.objects.create_user(username="wd_beta", email="wd_beta@example.org", password="pw",
                                             given_name="W", surname="Beta", role="beta_tester")
        self.plain = User.objects.create_user(username="wd_plain", email="wd_plain@example.org", password="pw",
                                              given_name="W", surname="Plain")

    def post(self, kind, members, fake):
        with patch.object(wdr, "_requests_transport", side_effect=fake):
            return self.client.post(f"/atlas/locus/wikidata/{kind}/", json.dumps({"members": members}),
                                    content_type="application/json")

    def test_gated_to_beta_and_to_known_kinds(self):
        f = Fake(RANK_ROWS)
        members = [{"place_id": "wd:Q84", "title": "London", "repr_point": [-0.1278, 51.5074]}]
        self.assertEqual(self.post("people", members, f).status_code, 403)       # anonymous
        self.client.force_login(self.plain)
        self.assertEqual(self.post("people", members, f).status_code, 403)
        self.assertEqual(self.client.get("/atlas/place/1/wikidata/people/").status_code, 403)
        self.assertEqual(f.queries, [])
        self.client.force_login(self.beta)
        self.assertEqual(self.post("nonsense", members, f).status_code, 404)
        ok = self.post("people", members, f)
        self.assertEqual(ok.status_code, 200)                                    # presence beside the absences
        self.assertEqual(len(f.queries), 2)

    def test_locus_sends_a_circle_and_nothing_else(self):
        f = Fake(RANK_ROWS)
        self.client.force_login(self.beta)
        r = self.post("events", [
            {"place_id": "wd:Q84", "title": "London", "repr_point": [-0.20, 51.50], "namespace": "wd"},
            {"place_id": "gn:2643743", "title": "Secret Name", "repr_point": [-0.10, 51.55], "namespace": "gn"},
            {"place_id": "gn:9", "title": "No point here", "namespace": "gn"}], f).json()
        self.assertEqual(r["circle"]["points"], 2)                               # only the located members
        self.assertEqual(len(f.queries), 2)                                      # rank, then label
        q = "\n".join(f.queries)
        self.assertIn('Point(-0.150 51.525)', f.queries[0])                      # bbox centre, rounded
        for leaked in ("Secret Name", "2643743", "Q84", "London", "-0.20", "No point here"):
            self.assertNotIn(leaked, q)

    def test_nearby_through_the_locus_endpoint_sends_only_a_circle(self):
        seen = []

        def wp(lang, params, timeout):
            seen.append((lang, params))
            return 200, wp_pages(("Tower of London", 0.01))
        self.client.force_login(self.beta)
        with patch.object(wdr, "_wp_transport", side_effect=wp):
            r = self.client.post("/atlas/locus/wikidata/nearby/", json.dumps({"langs": ["fr", "en"], "members": [
                {"place_id": "gn:1", "title": "Secret Name", "repr_point": [-0.1278, 51.5], "namespace": "gn"}]}),
                content_type="application/json")
        self.assertEqual(r.status_code, 200)
        d = r.json()
        self.assertEqual((d["kind"], d["status"], d["items"][0]["title"]), ("nearby", "ok", "Tower of London"))
        self.assertEqual([x[0] for x in seen], ["fr", "en"])
        self.assertNotIn("Secret Name", json.dumps([x[1] for x in seen]))
        self.client.logout()
        self.assertEqual(self.client.post("/atlas/locus/wikidata/nearby/", "{}", content_type="application/json").status_code, 403)

    def test_locus_without_a_located_member_calls_nothing(self):
        f = Fake(RANK_ROWS)
        self.client.force_login(self.beta)
        r = self.post("people", [{"place_id": "gn:1", "title": "A"}], f).json()
        self.assertEqual((r["status"], f.queries), ("no_location", []))

    def test_record_missing_is_404(self):
        self.client.force_login(self.beta)
        self.assertEqual(self.client.get("/atlas/place/99999999/wikidata/people/").status_code, 404)


# ── the recipe's date window (Locus pages) ───────────────────────────────────────────────

EXAMPLE = {"start": 332, "end": 1010, "mode": "possibly", "undated": True}
ATHENS = wdr.circle_for([(23.7275, 37.9838)])


class WindowTests(SimpleTestCase):
    def test_parse_window_keeps_to_the_recipes_rules(self):
        self.assertIsNone(wdr.parse_window(None))
        self.assertEqual(wdr.parse_window(EXAMPLE), wdr.Window(332, 1010, "possibly", True))
        self.assertEqual(wdr.parse_window({"end": -399, "mode": "definitely"}),
                         wdr.Window(None, -399, "definitely", False))
        for bad in ({}, [], "332", {"mode": "possibly"}, {"start": 5, "end": 4, "mode": "possibly"},
                    {"start": "332 } x", "mode": "possibly"}, {"start": 1.5, "mode": "possibly"},
                    {"start": True, "mode": "possibly"}, {"start": 2 * 10 ** 10, "mode": "possibly"},
                    {"start": 1, "mode": "maybe"}, {"start": 1}, {"start": 1, "mode": "possibly", "x": 1},
                    {"start": 1, "mode": "possibly", "undated": "yes"}):
            with self.assertRaises(ValueError, msg=repr(bad)):
                wdr.parse_window(bad)

    def test_without_a_window_the_queries_are_unchanged(self):
        for kind in wdr.KINDS:
            q = wdr.build_query(kind, ATHENS)
            self.assertEqual(q, wdr.build_query(kind, ATHENS, None))
            self.assertNotIn("YEAR(", q)
            self.assertNotIn("OPTIONAL", q)
            self.assertNotIn("?dated", q)
        self.assertEqual(wdr.build_detail_query("archaeology", ["Q1"]),
                         wdr.build_detail_query("archaeology", ["Q1"], ["en"], None))
        self.assertNotIn("P571", wdr.build_detail_query("archaeology", ["Q1"]))

    def test_every_part_of_the_window_is_part_of_the_cache_key(self):
        windows = [None, wdr.Window(332, 1010, "possibly", True), wdr.Window(333, 1010, "possibly", True),
                   wdr.Window(332, 1011, "possibly", True), wdr.Window(332, 1010, "definitely", True),
                   wdr.Window(332, 1010, "possibly", False), wdr.Window(None, 1010, "possibly", True),
                   wdr.Window(332, None, "possibly", True)]
        for langs in (None, ["en"]):                                 # the ranking key and the answer key
            keys = [wdr.cache_key("people", ATHENS, langs, w) for w in windows]
            self.assertEqual(len(set(keys)), len(keys))
            self.assertEqual(wdr.cache_key("people", ATHENS, langs), keys[0])

    def test_people_possibly_assumes_a_lifespan_and_definitely_does_not(self):
        possibly = wdr.build_query("people", ATHENS, wdr.Window(332, 1010, "possibly", False))
        self.assertIn("wdt:P569 ?from", possibly)
        self.assertIn("wdt:P570 ?until", possibly)
        self.assertIn("COALESCE(YEAR(?from), YEAR(?until) - 120) <= 1010", possibly)
        self.assertIn("COALESCE(YEAR(?until), YEAR(?from) + 120) >= 332", possibly)
        self.assertIn("FILTER((BOUND(?from) || BOUND(?until)) &&", possibly)      # undated left out
        definitely = wdr.build_query("people", ATHENS, wdr.Window(332, 1010, "definitely", False))
        self.assertIn("COALESCE(YEAR(?from), YEAR(?until)) <= 1010", definitely)
        self.assertNotIn("120", definitely)

    def test_undated_is_kept_only_when_the_recipe_says_so_and_ranked_after_dated(self):
        for kind, undated in (("people", "FILTER((!BOUND(?from) && !BOUND(?until)) ||"),
                              ("archaeology", "FILTER(!BOUND(?from) ||")):
            kept = wdr.build_query(kind, ATHENS, wdr.Window(332, 1010, "possibly", True))
            self.assertIn(undated, kept)
            self.assertIn("ORDER BY DESC(?dated) DESC(?sl)", kept)
            left = wdr.build_query(kind, ATHENS, wdr.Window(332, 1010, "possibly", False))
            self.assertNotIn("!BOUND(?from) && !BOUND(?until)", left)
            self.assertNotIn("?dated", left)

    def test_archaeology_open_sides_and_events_dates(self):
        a = wdr.build_query("archaeology", ATHENS, wdr.Window(332, 1010, "possibly", False))
        self.assertIn("wdt:P571|wdt:P580 ?from", a)
        self.assertIn("wdt:P576|wdt:P582 ?until", a)
        self.assertIn("FILTER(BOUND(?from) && YEAR(?from) <= 1010 && (!BOUND(?until) || YEAR(?until) >= 332))", a)
        e = wdr.build_query("events", ATHENS, wdr.Window(332, 1010, "possibly", True))
        self.assertIn("YEAR(?when) <= 1010 && COALESCE(YEAR(?until), YEAR(?when)) >= 332", e)
        self.assertNotIn("!BOUND", e)                                            # no undated events
        self.assertNotIn("?dated", e)
        self.assertEqual(e, wdr.build_query("events", ATHENS, wdr.Window(332, 1010, "definitely", False)))
        self.assertIn("P571", wdr.build_detail_query("archaeology", ["Q1"], ["en"],
                                                     wdr.Window(1, 2, "possibly", False)))

    def test_open_window_ends_add_no_condition(self):
        q = wdr.build_query("people", ATHENS, wdr.Window(None, 1010, "definitely", False))
        self.assertIn("<= 1010", q)
        self.assertNotIn(">=", q)
        q = wdr.build_query("people", ATHENS, wdr.Window(332, None, "definitely", False))
        self.assertIn(">= 332", q)
        self.assertNotIn("<=", q)

    def test_bce_years_are_converted_to_the_query_services_numbering_and_back(self):
        # Measured live 2026-12-02: Socrates died 399 BCE; the query service reads -398.
        q = wdr.build_query("people", ATHENS, wdr.Window(-500, -399, "definitely", False))
        self.assertIn("<= -398", q)
        self.assertIn(">= -499", q)
        ranked = [{"qid": "Q913", "sitelinks": 1}]
        rows = [b("Q913", "Socrates", start="-0469-01-01T00:00:00Z", end="-0398-02-10T00:00:00Z")]
        for widest in (True, False):                # windowed or not, the same years (place#369)
            items, _ = wdr.decorate(ranked, rows, ["en"], widest=widest)
            self.assertEqual((items[0]["start"], items[0]["end"]), (-470, -399))

    def test_a_geological_window_and_year(self):
        w = wdr.parse_window({"start": -201300000, "end": -145000000, "mode": "definitely"})
        q = wdr.build_query("archaeology", ATHENS, w)
        self.assertIn("<= -145000000", q)       # deep time is never shifted by a year
        self.assertIn(">= -201300000", q)
        self.assertEqual(wdr.window_label(w), "201,300,000 BCE–145,000,000 BCE")
        self.assertEqual(wdr._year("-201299999-01-01T00:00:00Z"), -201299999)

    def test_the_note_says_what_was_filtered_on(self):
        note = wdr.date_filter_note("people", wdr.Window(-500, 1010, "possibly", True))
        self.assertIn("500 BCE–1010", note)
        self.assertIn("within 120 years", note)
        self.assertIn("are included", note)
        self.assertIn("left out", wdr.date_filter_note("archaeology", wdr.Window(1, 2, "definitely", False)))
        events = wdr.date_filter_note("events", wdr.Window(1, 2, "possibly", True))
        self.assertIn("make no difference", events)
        self.assertIn("none without a date is listed", events)


@override_settings(CACHES=LOCMEM)
class WindowFetchTests(SimpleTestCase):
    def setUp(self):
        caches["default"].clear()

    def fetch(self, fake, window, kind="people"):
        with patch.object(wdr, "_requests_transport", side_effect=fake), \
                patch.object(wdr, "_wp_transport", return_value=(200, json.dumps({"query": {"pages": []}}))):
            return wdr.fetch_related(kind, ATHENS, window=window)

    def test_a_windowed_answer_and_an_unwindowed_one_never_share_a_cache_entry(self):
        f = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        plain = self.fetch(f, None)
        dated = self.fetch(f, wdr.parse_window(EXAMPLE))
        self.assertEqual((plain["cached"], dated["cached"], len(f.queries)), (False, False, 4))
        self.assertNotIn("window", plain)
        self.assertNotIn("date_filter", plain)
        self.assertEqual(dated["window"], EXAMPLE)
        self.assertIn("332–1010", dated["date_filter"])
        self.assertIn("YEAR", f.queries[2])
        self.assertIn("YEAR", unquote(dated["query_url"]))
        again = self.fetch(f, wdr.parse_window(EXAMPLE))
        self.assertEqual((again["cached"], len(f.queries)), (True, 4))

    def test_a_timeout_with_a_window_is_a_timeout_and_still_says_what_was_asked(self):
        class ReadTimeout(Exception):
            pass
        r = self.fetch(Fake(exc=ReadTimeout()), wdr.parse_window(EXAMPLE))
        self.assertEqual((r["status"], r["items"]), ("timeout", []))
        self.assertIn("date window", r["date_filter"])


@override_settings(CACHES=LOCMEM)
class WindowEndpointTests(TestCase):
    MEMBERS = [{"place_id": "gn:1", "title": "Porto", "namespace": "gn", "repr_point": [-8.611, 41.15],
                "temporal_range": [1100, 2000]}]

    def setUp(self):
        caches["default"].clear()
        self.client.force_login(get_user_model().objects.create_user(
            username="wd_w", email="wd_w@example.org", password="pw", given_name="W", surname="Beta",
            role="beta_tester"))

    def post(self, url, body, fake=None):
        with patch.object(wdr, "_requests_transport", side_effect=fake or Fake([])), \
                patch.object(wdr, "_wp_transport", return_value=(200, wp_pages(("A", 0.0)))):
            return self.client.post(url, json.dumps(body), content_type="application/json")

    def test_the_posted_window_filters_the_search_and_a_bad_one_is_refused(self):
        f = Fake([])
        r = self.post("/atlas/locus/wikidata/people/", {"members": self.MEMBERS, "temporal": EXAMPLE}, f)
        self.assertEqual((r.status_code, r.json()["window"]), (200, EXAMPLE))
        self.assertIn("YEAR(?from)", f.queries[0])
        bad = Fake([])
        r = self.post("/atlas/locus/wikidata/people/",
                      {"members": self.MEMBERS, "temporal": {"start": "1} x", "mode": "possibly"}}, bad)
        self.assertEqual((r.status_code, r.json()["error"], bad.queries), (400, "invalid temporal", []))
        r = self.post("/atlas/locus/gloss/",
                      {"members": self.MEMBERS, "temporal": {"start": 2, "end": 1, "mode": "possibly"}})
        self.assertEqual(r.status_code, 400)

    def test_nearby_takes_the_posted_window(self):
        r = self.post("/atlas/locus/wikidata/nearby/", {"members": self.MEMBERS, "temporal": EXAMPLE})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["window"], EXAMPLE)
        r = self.post("/atlas/locus/wikidata/nearby/", {"members": self.MEMBERS})
        self.assertNotIn("window", r.json())
        r = self.post("/atlas/locus/wikidata/nearby/", {"members": self.MEMBERS, "temporal": {"mode": "x"}})
        self.assertEqual(r.status_code, 400)

    def test_the_dates_card_keeps_the_searched_window_apart_from_the_records_dates(self):
        def dates(body):
            g = self.post("/atlas/locus/gloss/", body).json()["gloss"]
            return g, next((x for x in g["facets"] if x["key"] == "dates"), None)
        g, plain = dates({"members": self.MEMBERS})
        self.assertNotIn("searched", plain)
        self.assertNotIn("searched", g["facts"])
        g2, windowed = dates({"members": self.MEMBERS, "temporal": EXAMPLE})
        self.assertEqual(windowed["text"], plain["text"])                    # what the records say: unchanged
        self.assertEqual(g2["sentences"], g["sentences"])
        self.assertNotIn("332", windowed["text"])
        self.assertEqual(windowed["searched"], "332 CE to 1010, “possibly” (anything a record's dates "
                                               "do not rule out); undated records included.")
        undated = [{k: v for k, v in self.MEMBERS[0].items() if k != "temporal_range"}]
        _, none_dated = dates({"members": undated, "temporal": {"end": -399, "mode": "definitely"}})
        self.assertEqual(none_dated["text"], "No date is known from the records.")
        self.assertIn("up to 399 BCE", none_dated["searched"])
        self.assertIn("not included", none_dated["searched"])
        self.assertIsNone(dates({"members": undated})[1])                    # no window, no card: as before


def geo_pages(*articles):
    """A geosearch answer with Wikidata items: (title, qid-or-None) pairs, nearest first."""
    pages = []
    for i, (title, qid) in enumerate(articles):
        page = {"title": title, "coordinates": [{"lat": 37.984 + i * 0.001, "lon": 23.727}]}
        if qid:
            page["pageprops"] = {"wikibase_item": qid}
        pages.append(page)
    return json.dumps({"query": {"pages": pages}})


def date_row(qid, prop, value):
    if prop == "P31":
        value = "http://www.wikidata.org/entity/Q5"
    return {"item": {"value": f"http://www.wikidata.org/entity/{qid}"},
            "p": {"value": f"http://www.wikidata.org/prop/direct/{prop}"}, "v": {"value": value}}


def t(year):
    return f"{'-' if year < 0 else ''}{abs(year):04d}-01-01T00:00:00Z"


class WindowTestRules(SimpleTestCase):
    """``window_test``: years are the query service's (astronomical), the window ours."""

    def check(self, facts, start, end, mode="possibly"):
        return wdr.window_test(facts, wdr.Window(start, end, mode, False))[0]

    def test_people_and_the_assumed_lifespan(self):
        born = {"human": True, "P569": [1000]}
        self.assertTrue(self.check(born, 1100, 1200))
        self.assertFalse(self.check(born, 1121, 1200))
        self.assertFalse(self.check(born, 1100, 1200, "definitely"))
        died = {"human": True, "P570": [1000]}
        self.assertTrue(self.check(died, 880, 890))
        self.assertFalse(self.check(died, 800, 879))

    def test_other_things_an_open_side_possibly_but_not_definitely(self):
        built = {"human": False, "P571": [1000]}
        self.assertTrue(self.check(built, 1900, 2000))
        self.assertFalse(self.check(built, 1900, 2000, "definitely"))
        self.assertFalse(self.check(built, 800, 999))
        gone = {"P571": [100], "P576": [200]}
        self.assertFalse(self.check(gone, 300, 400))
        self.assertTrue(self.check(gone, 150, 400, "definitely"))
        self.assertTrue(self.check({"P585": [1066]}, 1000, 1100))
        self.assertFalse(self.check({"P585": [1066]}, 1100, 1200))

    def test_an_end_with_no_start_is_undated_for_places_not_people(self):
        for mode in ("possibly", "definitely"):
            self.assertIsNone(self.check({"human": False, "P576": [2013]}, 332, 1010, mode), mode)
        self.assertTrue(self.check({"human": True, "P570": [1000]}, 880, 890))

    def test_the_bce_boundary(self):
        # astronomical -398 is 399 BCE
        died = {"P585": [-398]}
        self.assertTrue(self.check(died, -399, -399))
        self.assertFalse(self.check(died, -398, -398))

    def test_undated_and_birth_dates_of_non_humans(self):
        for facts in (None, {"human": False}, {"human": False, "P569": [1000]}, {"human": True, "P571": [1000]}):
            self.assertIsNone(self.check(facts, 1, 2))

    def test_query_refuses_anything_but_qids(self):
        self.assertIn("VALUES ?item { wd:Q1 wd:Q2 }", wdr.build_nearby_dates_query(["Q1", "Q2"]))
        for bad in ([], ["Q1 } x"]):
            with self.assertRaises(ValueError):
                wdr.build_nearby_dates_query(bad)


@override_settings(CACHES=LOCMEM)
class NearbyWindowTests(SimpleTestCase):
    WINDOW = {"start": -500, "end": 100, "mode": "possibly", "undated": False}
    ROWS = [date_row("Q1", "P571", t(-446)), date_row("Q2", "P571", t(1834)), date_row("Q3", "P31", None),
            date_row("Q3", "P569", t(-469)), date_row("Q3", "P570", t(-398))]
    ARTICLES = (("Parthenon", "Q1"), ("New Museum", "Q2"), ("Socrates", "Q3"), ("A Street", "Q4"), ("No Item", None))

    def setUp(self):
        caches["default"].clear()
        self.wp_calls = []

    def wp(self, lang, params, timeout):
        self.wp_calls.append(params)
        if params.get("generator") == "geosearch":
            return 200, geo_pages(*self.ARTICLES)
        return 200, json.dumps({"query": {"pages": [{"title": x, "extract": f"About {x}."}
                                                     for x in params["titles"].split("|")]}})

    def fetch(self, window=None, fake=None, wp=None, langs=("en",)):
        fake = fake if fake is not None else Fake(self.ROWS)
        w = wdr.parse_window(window or self.WINDOW)
        with patch.object(wdr, "_requests_transport", side_effect=fake), \
                patch.object(wdr, "_wp_transport", side_effect=wp or self.wp):
            return wdr.fetch_nearby(ATHENS, list(langs), window=w), fake

    def test_only_what_passes_is_listed_and_the_counts_say_what_was_left_out(self):
        r, fake = self.fetch()
        self.assertEqual((r["status"], [i["title"] for i in r["items"]]), ("ok", ["Parthenon", "Socrates"]))
        self.assertEqual(r["filter"], {"checked": 5, "outside": 1, "undated": 2, "pool_cut": False, "passed": 2})
        self.assertEqual((r["items"][1]["start"], r["items"][1]["end"]), (-470, -399))
        self.assertEqual(r["items"][0]["extract"], "About Parthenon.")
        self.assertIn("date window", r["date_filter"])
        self.assertEqual(len(fake.queries), 1)                          # one date lookup, serial
        self.assertIn("wd:Q4", fake.queries[0])
        self.assertNotIn("100", fake.queries[0].split("VALUES")[0])     # the window is not sent
        search = self.wp_calls[0]
        self.assertEqual((search["ggslimit"], search["ppprop"]), (wdr.NEARBY_POOL, "wikibase_item"))
        self.assertNotIn("exchars", search)
        self.assertNotIn("New Museum", self.wp_calls[1]["titles"])      # summaries for the kept only

    def test_undated_are_kept_after_the_dated_only_when_the_recipe_says_so(self):
        r, _ = self.fetch({**self.WINDOW, "undated": True})
        self.assertEqual([(i["title"], i["dated"]) for i in r["items"]],
                         [("Parthenon", True), ("Socrates", True), ("A Street", False), ("No Item", False)])

    def test_a_failed_date_lookup_is_never_none_found_nor_unfiltered_and_is_not_cached(self):
        class ReadTimeout(Exception):
            pass
        for fake, status in ((Fake(exc=ReadTimeout()), "timeout"), (Fake(code=429), "busy"),
                             (Fake(code=500, text="boom"), "unavailable")):
            r, _ = self.fetch(fake=fake)
            self.assertEqual((r["status"], r["items"], r["failed_step"]), (status, [], "dates"))
            self.assertIn("date window", r["date_filter"])
        r, _ = self.fetch()                                             # presence beside the absences
        self.assertEqual((r["status"], len(r["items"]), r["cached"]), ("ok", 2, False))

    def test_a_failure_in_the_second_language_with_nothing_to_show_is_a_failure(self):
        def wp(lang, params, timeout):
            if lang == "en":
                return 503, ""
            return 200, geo_pages(("Nea", "Q2"))
        r, _ = self.fetch(wp=wp, langs=("el", "en"))
        self.assertEqual((r["status"], r["items"]), ("unavailable", []))

    def test_the_window_is_part_of_the_cache_key_and_the_same_item_is_listed_once(self):
        a, fake = self.fetch()
        again, _ = self.fetch(fake=fake)
        self.assertEqual((again["cached"], len(fake.queries)), (True, 1))
        other, _ = self.fetch({**self.WINDOW, "start": 1800, "end": 1900, "mode": "definitely"}, fake=fake)
        self.assertEqual((other["cached"], [i["title"] for i in other["items"]]), (False, ["New Museum"]))
        two, f2 = self.fetch(fake=Fake(self.ROWS), langs=("el", "en"))
        self.assertEqual([i["title"] for i in two["items"]], ["Parthenon", "Socrates"])
        self.assertEqual(len(f2.queries), 1)                            # nothing new to date in English

    def test_without_a_window_the_search_is_as_before(self):
        self.assertEqual(wdr.nearby_params(ATHENS)["ggslimit"], wdr.NEARBY_LIMIT)
        self.assertNotIn("ppprop", wdr.nearby_params(ATHENS))
