"""Leaving a record out of a locus, and the two cluster checks (place#375).

Run locally (never in the prod container):

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 [WHG_BROWSER_TESTS=1] \\
        venv/bin/python manage.py test search.tests_locus_review --settings=whg.settings_localtest

Every "it is gone" is paired with the same data showing it present without the
exclusion, so a resolver or page that loaded nothing cannot pass.
"""
import copy
import json
import os
import shutil
import subprocess
import unittest

from django.conf import settings
from django.test import SimpleTestCase, override_settings

from places import locus_recipe as lr
from search import clustering as C
from search.tests_locus import GATEWAY, HITS, FakeGateway, _Resp, recipe, SIMPLE
from search.tests_locus_browser import HAVE_PLAYWRIGHT, LocusBrowserTests, _poll

JS = os.path.join(settings.BASE_DIR, "whg", "webpack", "js")

# Two Wikidata records about 40 km apart, both linked to one OSM identifier that is
# not itself in the results: the shape of the Dąbrowa case that raised the issue.
FAR = {**copy.deepcopy(HITS[1]), "place_id": "wd:Q99", "title": "Berlin Far", "repr_point": [14.0, 52.51]}
REVIEW_HITS = [copy.deepcopy(HITS[0]), copy.deepcopy(HITS[1]), FAR]
EDGES = [{"a": "osm:r1", "b": "wd:Q64", "relation_type": "sameAs"},
         {"a": "osm:r1", "b": "wd:Q99", "relation_type": "sameAs"}]
DATA = {"hits": REVIEW_HITS, "edges": EDGES, "toponym_stoplist": []}


def review_recipe(**extra):
    return {**recipe(SIMPLE, members=("gn:1", "wd:Q64")), **extra}


def node(script, payload):
    exe = shutil.which("node")
    if not exe:
        raise unittest.SkipTest("node is not available")
    src = (f"import * as R from {json.dumps(os.path.join(JS, 'locus_review.js'))};"
           f"import {{ resolveRecipe }} from {json.dumps(os.path.join(JS, 'locus_resolve.js'))};"
           f"const P = {json.dumps(payload)};{script}")
    done = subprocess.run([exe, "--input-type=module", "-e", src], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


class ExclusionResolveTests(SimpleTestCase):
    def test_both_resolvers_drop_the_record_and_its_links(self):
        for exclude in ([], ["wd:Q99"]):
            r = lr.parse_recipe(review_recipe(exclude=exclude))
            py = C.resolve_recipe(r, copy.deepcopy(DATA))
            js = node("const o = resolveRecipe(P.r, P.d);"
                      "console.log(JSON.stringify({sel: o.selection.cluster.memberIds, hits: o.hits.length}));",
                      {"r": r, "d": DATA})
            self.assertEqual(sorted(py["selection"]["cluster"]["memberIds"]), sorted(js["sel"]))
            self.assertEqual(len(py["hits"]), js["hits"])
            if exclude:
                self.assertEqual(js["hits"], 2)
                self.assertNotIn("wd:Q99", js["sel"])
                self.assertNotIn("osm:r1", js["sel"] if len(js["sel"]) == 1 else [])
            else:
                self.assertIn("wd:Q99", js["sel"])   # the link pulls it in until it is left out

    def test_warnings(self):
        out = node("console.log(JSON.stringify({far: R.farApart(P.d.hits), shared: R.sharedIdentifiers(P.d.hits, P.d.edges),"
                   "near: R.farApart(P.d.hits.slice(0, 2)), alone: R.sharedIdentifiers(P.d.hits.slice(0, 2), P.d.edges)}));",
                   {"d": DATA})
        self.assertEqual({out["far"]["a"]["place_id"], out["far"]["b"]["place_id"]} - {"gn:1", "wd:Q64"}, {"wd:Q99"})
        self.assertGreater(out["far"]["km"], 10)
        self.assertEqual(out["shared"], [{"identifier": "osm:r1", "namespace": "wd", "records": ["wd:Q64", "wd:Q99"]}])
        self.assertIsNone(out["near"])
        self.assertEqual(out["alone"], [])

    def test_leave_out_and_put_back(self):
        r = lr.parse_recipe(review_recipe())
        out = node("const a = R.leaveOut(P.r, 'wd:Q64', ['gn:1','wd:Q64']);"
                   "const only = R.leaveOut({...P.r, members: ['wd:Q64']}, 'wd:Q64', ['wd:Q64','gn:1']);"
                   "console.log(JSON.stringify({a, only, back: R.putBack(R.leaveOut(P.r, 'wd:Q99', []), 'wd:Q99')}));", {"r": r})
        self.assertEqual((out["a"]["members"], out["a"]["exclude"]), (["gn:1"], ["wd:Q64"]))
        self.assertEqual((out["only"]["members"], out["only"]["exclude"]), (["gn:1"], ["wd:Q64"]))
        self.assertEqual(lr.canonical_bytes(out["back"]), lr.canonical_bytes(r))


class ReviewGateway(FakeGateway):
    def __call__(self, url, json=None, **kwargs):
        resp = super().__call__(url, json=json, **kwargs)
        if url.endswith("/api/search"):
            payload = resp.json()
            payload["edges"] = copy.deepcopy(EDGES)
            return _Resp(200, payload)
        return resp


@unittest.skipUnless(HAVE_PLAYWRIGHT and os.environ.get("WHG_BROWSER_TESTS"), "set WHG_BROWSER_TESTS=1")
@override_settings(CRC_GATEWAY_URL=GATEWAY, CRC_GATEWAY_TIMEOUT=2, V4_LANDING_ENABLED=False)
class ReviewBrowserTests(LocusBrowserTests):
    # Only this class's own test runs; the inherited ones run in tests_locus_browser.
    test_card_token_agrees_with_the_server_and_the_page_resolves_it = None
    test_the_harness_can_fail = None

    def setUp(self):
        super().setUp()
        self.gateway.hits = REVIEW_HITS
        self.gateway.__class__ = ReviewGateway

    def _open(self, page, url):
        page.goto(url)
        state = _poll(page, "window.__whgLocus && window.__whgLocus.resolved !== undefined && window.__whgLocus", 60)
        self.assertTrue(state and state["resolved"], state)
        return state

    def test_leave_out_and_put_back_on_the_page(self):
        page = self._context().new_page()
        errors = []
        page.on("pageerror", lambda e: errors.append(str(e)))
        start = lr.encode_recipe_token(review_recipe())
        state = self._open(page, f"{self.live_server_url}/atlas/locus/?r={start}")
        self.assertIn("wd:Q99", state["selectedIds"])
        warn = page.inner_text(".locus-warnings")
        self.assertIn("far apart", warn)
        self.assertIn("shared identifier", warn)
        self.assertIn("osm:r1", warn)
        self.assertEqual(page.locator(".locus-left-out").count(), 0)
        # One numbered disc per member, numbered as the rows are, none hiding another
        # (gn:1 and wd:Q64 are a few hundred metres apart).
        discs = _poll(page, "(() => { const d = Array.from(document.querySelectorAll('#locus_map .locus-disc'));"
                            " return d.length === 3 && d.map(e => { const r = e.getBoundingClientRect();"
                            " return {n: e.textContent, pid: e.dataset.pid, x: r.x, y: r.y}; }); })()", 30)
        self.assertTrue(discs, "the three discs never appeared")
        rows = page.evaluate("Array.from(document.querySelectorAll('#locus_result li[data-member]'))"
                             ".map(li => [li.querySelector('.locus-num').textContent, li.dataset.member])")
        self.assertEqual(sorted([d["n"], d["pid"]] for d in discs), sorted(rows))
        for i, a in enumerate(discs):
            for b in discs[i + 1:]:
                self.assertGreaterEqual(max(abs(a["x"] - b["x"]), abs(a["y"] - b["y"])), 20, discs)
        page.hover("#locus_result li[data-member='wd:Q99']")
        self.assertEqual(page.evaluate("Array.from(document.querySelectorAll('.locus-disc.is-active')).map(e => e.dataset.pid)"), ["wd:Q99"])
        page.screenshot(path=os.path.join(os.environ.get("WHG_BROWSER_SHOTS", "/tmp"), "locus-review.png"), full_page=True)

        page.click(".locus-cluster-members .locus-leave-out[data-pid='wd:Q99']")
        page.wait_for_url(lambda u: start not in u)
        state = _poll(page, "window.__whgLocus && window.__whgLocus.excluded && window.__whgLocus.excluded.length && window.__whgLocus", 60)
        self.assertEqual(state["excluded"], ["wd:Q99"])
        self.assertEqual(sorted(state["selectedIds"]), ["gn:1", "wd:Q64"])
        self.assertEqual(state["hitCount"], 2)
        self.assertTrue(_poll(page, "document.querySelectorAll('#locus_map .locus-disc').length === 2", 30))
        self.assertEqual(page.locator(".locus-warnings").count(), 0)
        left = page.inner_text(".locus-left-out")
        self.assertIn("Berlin Far", left)
        text = page.inner_text("#locus_result")
        self.assertIn("currently returns 3 records, 1 of them left out", text)
        page.screenshot(path=os.path.join(os.environ.get("WHG_BROWSER_SHOTS", "/tmp"), "locus-left-out.png"), full_page=True)

        page.click(".locus-put-back")
        page.wait_for_url(lambda u: start in u)   # putting it back is the original recipe, byte for byte
        self.assertEqual(errors, [])
