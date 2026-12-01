"""Beta Wikidata People / Archaeology / Events (places/wikidata_related.py and its two
endpoints). Wikidata is never called: ``_requests_transport`` is replaced by a recording fake.

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 \\
        venv312/bin/python manage.py test places.tests_wikidata_related --settings=whg.settings_localtest
"""
import json
from unittest.mock import patch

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
        self.assertEqual((items[1]["start"], items[1]["end"]), (-469, -399))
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
