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
    b("Q692", "William Shakespeare", itemDescription="English playwright", bornhere="born",
      start="1564-04-23T00:00:00Z", end="1616-04-23T00:00:00Z", wp="https://en.wikipedia.org/wiki/William_Shakespeare"),
    b("Q692", "William Shakespeare", diedhere="died", start="1564-04-23T00:00:00Z"),
    b("Q999", "Q999"),                                              # no label in any language
    b("Q55", "Socrates", bornhere="born", start="-0469-01-01T00:00:00Z", end="-0399-01-01T00:00:00Z"),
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
    def test_qids_from_members_takes_only_wd_records_and_validates(self):
        got = wdr.qids_from_members([
            {"key": "wd:Q84"}, {"place_id": "wd:q84"}, {"key": "gn:2643743"}, {"key": "whg:5"},
            {"key": "wd:Q1 } UNION { ?x ?y ?z"}, {"key": "wd:Q0"}, {"key": "wd:Q12"}, "junk", {"key": "wd:Q5"}])
        self.assertEqual(got, ["Q84", "Q12", "Q5"])

    def test_build_query_refuses_anything_but_qids(self):
        q = wdr.build_query("people", ["Q84", "Q12"])
        self.assertIn("VALUES ?place { wd:Q84 wd:Q12 }", q)
        for bad in (["Q84 } SELECT * WHERE {"], ["q84"], [], ["Q1", "x"]):
            with self.assertRaises(ValueError):
                wdr.build_query("people", bad)
        with self.assertRaises(ValueError):
            wdr.build_query("nope", ["Q1"])

    def test_each_kind_is_its_own_query(self):
        qs = {k: wdr.build_query(k, ["Q84"], ["Q839954", "Q123"]) for k in wdr.KINDS}
        self.assertIn("wdt:P19", qs["people"]); self.assertNotIn("wdt:P19", qs["events"])
        self.assertIn("wd:Q839954 wd:Q123", qs["archaeology"]); self.assertNotIn("wd:Q839954", qs["people"])
        self.assertIn("wdt:P276", qs["events"]); self.assertIn("wdt:P585", qs["events"])
        # stage 1 is minimal: labels, optionals and BIND are what made it time out
        for q in qs.values():
            self.assertNotIn("SERVICE wikibase:label", q); self.assertNotIn("OPTIONAL", q); self.assertNotIn("BIND", q)
        d = wdr.build_detail_query("people", ["Q692", "Q55"], ["Q84"])
        self.assertIn("VALUES ?item { wd:Q692 wd:Q55 }", d); self.assertIn("VALUES ?bp { wd:Q84 }", d)
        with self.assertRaises(ValueError):
            wdr.build_detail_query("people", ["Q1 } x"], ["Q84"])

    def test_rank_and_decorate_merge_roles_drop_unlabelled_and_read_bce(self):
        ranked, row_cap, item_cap = wdr.rank("people", RANK_ROWS)
        self.assertEqual([r["qid"] for r in ranked], ["Q692", "Q999", "Q55"])
        items, unlabelled = wdr.decorate(ranked, DETAIL_ROWS)
        self.assertEqual([i["qid"] for i in items], ["Q692", "Q55"])
        self.assertEqual(items[0]["roles"], ["born", "died"])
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

    def run_fetch(self, fake, kind="people", qids=("Q84",)):
        with patch.object(wdr, "_requests_transport", side_effect=fake):
            return wdr.fetch_related(kind, list(qids))

    def test_ok_is_shaped_and_cached(self):
        f = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        first = self.run_fetch(f)
        self.assertEqual((first["status"], first["cached"], len(first["items"])), ("ok", False, 2))
        self.assertEqual(len(f.queries), 2)                # stage 1 and stage 2
        self.assertTrue(first["query_url"].startswith("https://query.wikidata.org/#"))
        second = self.run_fetch(f)
        self.assertEqual((second["status"], second["cached"]), ("ok", True))
        self.assertEqual(len(f.queries), 2)                # the second view asked Wikidata nothing

    def test_archaeology_asks_for_the_class_set_once_a_week(self):
        class T(Fake):
            def __call__(self, query, timeout=None):
                self.queries.append(query)
                if "P279*" in query:
                    return 200, json.dumps({"results": {"bindings": [b("Q839954", "x"), b("Q111", "x")]}})
                return super().__call__(query, timeout)
        f = T([b("Q5", "", sl="9")], detail=[b("Q5", "Older Parthenon")])
        r = self.run_fetch(f, kind="archaeology")
        self.assertEqual([i["label"] for i in r["items"]], ["Older Parthenon"])
        stage1 = [q for q in f.queries if "VALUES ?cls" in q][0]
        self.assertIn("wd:Q111", stage1)
        self.run_fetch(f, kind="archaeology", qids=("Q1524",))
        self.assertEqual(len([q for q in f.queries if "P279*" in q]), 1)

    def test_no_qid_means_no_call(self):
        f = Fake(RANK_ROWS)
        r = self.run_fetch(f, qids=())
        self.assertEqual((r["status"], r["items"], f.queries), ("no_wikidata", [], []))

    def test_failures_are_their_own_statuses_and_never_cached(self):
        class ReadTimeout(Exception):
            pass
        cases = [(Fake(exc=ReadTimeout()), "timeout"), (Fake(code=429, text=""), "busy"),
                 (Fake(code=500, text="java.util.concurrent.TimeoutException"), "timeout"),
                 (Fake(code=503, text="down"), "unavailable"), (Fake(text="not json"), "unavailable"),
                 (Fake(exc=ConnectionError()), "unavailable")]
        for fake, status in cases:
            r = self.run_fetch(fake)
            self.assertEqual((r["status"], r["items"]), (status, []), status)
            ok = Fake(RANK_ROWS, detail=DETAIL_ROWS)           # presence beside the absence: the next ask goes out again
            self.assertEqual(self.run_fetch(ok)["status"], "ok")
            caches["default"].clear()

    def test_empty_is_ok_with_no_items_not_an_error(self):
        r = self.run_fetch(Fake([]), kind="events")
        self.assertEqual((r["status"], r["items"]), ("ok", []))

    def test_the_real_transport_refuses_under_test(self):
        r = wdr.fetch_related("people", ["Q84"])      # no patch: must not reach the network
        self.assertEqual(r["status"], "unavailable")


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
        members = [{"place_id": "wd:Q84", "title": "London"}]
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

    def test_locus_sends_only_the_qids_of_the_wd_members(self):
        f = Fake(RANK_ROWS)
        self.client.force_login(self.beta)
        r = self.post("events", [
            {"place_id": "wd:Q84", "title": "London", "repr_point": [-0.1, 51.5], "namespace": "wd"},
            {"place_id": "gn:2643743", "title": "Secret Name", "repr_point": [-0.12, 51.51], "namespace": "gn"},
            {"place_id": "wd:Q1 } injected", "title": "Bad"}], f).json()
        self.assertEqual(r["qids"], ["Q84"])
        self.assertEqual(len(f.queries), 2)                                     # rank, then label
        q = "\n".join(f.queries)
        self.assertIn("wd:Q84", f.queries[0])
        for leaked in ("Secret Name", "2643743", "51.51", "injected", "London"):
            self.assertNotIn(leaked, q)

    def test_locus_without_a_wikidata_member_calls_nothing(self):
        f = Fake(RANK_ROWS)
        self.client.force_login(self.beta)
        r = self.post("people", [{"place_id": "gn:1", "title": "A"}], f).json()
        self.assertEqual((r["status"], f.queries), ("no_wikidata", []))

    def test_record_missing_is_404(self):
        self.client.force_login(self.beta)
        self.assertEqual(self.client.get("/atlas/place/99999999/wikidata/people/").status_code, 404)
