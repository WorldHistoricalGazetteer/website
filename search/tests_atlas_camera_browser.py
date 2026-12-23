"""Browser test: the Atlas camera moves no more than a selection needs (place#407),
and frames a gazetteer the same way whatever was on the map before (place#409).

Headless Playwright against a Django live server with the CRC gateway faked
in-process and the tileserver answered by the harness, as
``search.tests_atlas_popup_position_browser``. Run locally:

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 WHG_BROWSER_TESTS=1 \\
        WHG_ATLAS_BUNDLE_DIR=<webpack output> python manage.py test search.tests_atlas_camera_browser \\
        --settings=whg.settings_localtest --noinput

Without WHG_ATLAS_BUNDLE_DIR the bundles in static/webpack are tested.
"""
import json
import os
import unittest
from unittest.mock import patch

from django.conf import settings
from django.contrib.auth import get_user_model
from django.test import LiveServerTestCase, override_settings
from utils.livetest import drain_live_server_threads, stub_type_vocab

from search.tests_atlas_actions import Gateway
from search.tests_atlas_actions_browser import _bundle_router
from search.tests_atlas_toponym_deeplink import BUNDLE_DIR
from search.tests_locus import GATEWAY, POST, _Resp
from search.tests_locus_browser import _CORS, GL_ARGS, _poll, _tiles_route

try:
    from playwright.sync_api import sync_playwright
    HAVE_PLAYWRIGHT = True
except ImportError:  # pragma: no cover
    HAVE_PLAYWRIGHT = False


def _hit(n, title, lng, lat):
    return {"place_id": f"tm:{n}", "title": title, "namespace": "tm", "repr_point": [lng, lat]}


# Two villages about 4 km apart, and one far away.
HITS = [_hit(1, "Near", 0.79, 51.03), _hit(2, "Nearby", 0.83, 51.05), _hit(3, "Faraway", -2.0, 54.5)]

BOUNDS = {
    "tm": [-7.7, 48.8, 3.1, 55.9],        # Britain
    "pl": [-26.2, -34.0, 51.0, 38.1],     # Africa
    "dgsd": [-69.16, 11.98, -68.64, 12.39],   # one small island
}

VIEW = """(() => { const m = window.heroMapInstance, c = m.getCenter();
    return {zoom: m.getZoom(), center: [c.lng, c.lat], moving: m.isMoving()}; })()"""


def _tiles(route, request):
    """The tileserver: a tilejson for each gazetteer above, no tiles."""
    name = request.url.split("?")[0].rsplit("/data/", 1)[-1]
    ns = name[:-len(".json")] if name.endswith(".json") else None
    if ns in BOUNDS:
        route.fulfill(status=200, content_type="application/json", headers=_CORS, body=json.dumps({
            "tiles": [f"https://tiles.whgazetteer.org/data/{ns}/{{z}}/{{x}}/{{y}}.pbf"],
            "minzoom": 0, "maxzoom": 10, "bounds": BOUNDS[ns],
            "vector_layers": [{"id": ns, "fields": {}}]}))
    else:
        _tiles_route(route, request)


@unittest.skipUnless(HAVE_PLAYWRIGHT, "playwright is not importable here")
@unittest.skipUnless(os.environ.get("WHG_BROWSER_TESTS") == "1", "set WHG_BROWSER_TESTS=1 to run browser tests")
@override_settings(CRC_GATEWAY_URL=GATEWAY, CRC_GATEWAY_TIMEOUT=2)
class AtlasCameraTests(LiveServerTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls._prev_async_unsafe = os.environ.get("DJANGO_ALLOW_ASYNC_UNSAFE")
        os.environ["DJANGO_ALLOW_ASYNC_UNSAFE"] = "true"
        cls._pw = sync_playwright().start()
        cls.browser = cls._pw.chromium.launch(args=GL_ARGS)

    @classmethod
    def tearDownClass(cls):
        try:
            cls.browser.close()
            cls._pw.stop()
            if cls._prev_async_unsafe is None:
                os.environ.pop("DJANGO_ALLOW_ASYNC_UNSAFE", None)
            else:
                os.environ["DJANGO_ALLOW_ASYNC_UNSAFE"] = cls._prev_async_unsafe
        finally:
            super().tearDownClass()
            drain_live_server_threads()

    def setUp(self):
        stub_type_vocab(self)
        from api.models import GazetteerRegistryEntry
        beta = get_user_model().objects.create_user(
            username="camera_beta", email="cam@example.org", password="pw",
            given_name="Bea", surname="Tester", role="beta_tester")
        for ns in BOUNDS:
            GazetteerRegistryEntry.objects.update_or_create(id=ns, defaults=dict(
                name=f"Gazetteer {ns}", namespace=ns, entry_class="authority", status="published",
                h3_coverage=[], temporal_extent=[], core=False, no_explore=False, gazetteer_type="standard"))
        gateway = Gateway(hits=HITS)
        for target, side in ((POST, gateway), ("api.crc_client.requests.get", lambda *a, **k: _Resp(200))):
            p = patch(target, side_effect=side)
            p.start()
            self.addCleanup(p.stop)
        ctx = self.browser.new_context(viewport={"width": 1280, "height": 800})
        self.addCleanup(ctx.close)
        self.client.force_login(beta)
        ctx.add_cookies([{"name": settings.SESSION_COOKIE_NAME,
                          "value": self.client.cookies[settings.SESSION_COOKIE_NAME].value,
                          "url": self.live_server_url}])
        ctx.add_init_script("try { localStorage.setItem('whg.debug', '1');"
                            " localStorage.setItem('whg_atlas_tour_seen', 'true');"
                            " localStorage.setItem('whg_atlas_welcome_dismissed', 'true');"
                            " localStorage.setItem('whg-beta-diag-ack', '1'); } catch (e) {}")
        ctx.route("https://tiles.whgazetteer.org/**", _tiles)
        ctx.route("**/types/tree/**", lambda route, request: route.fulfill(status=503, body=""))
        for host in ("https://errors.whgazetteer.org/**", "https://analytics.whgazetteer.org/**"):
            ctx.route(host, lambda route, request: route.fulfill(status=204, body=""))
        if BUNDLE_DIR:
            ctx.route("**/static/webpack/*", _bundle_router(BUNDLE_DIR))
        self.page = ctx.new_page()

    # ── harness ────────────────────────────────────────────────────────────
    def _open(self, query):
        self.page.goto(f"{self.live_server_url}/atlas/?{query}")
        booted = _poll(self.page, "window.__whgAtlas && (window.__whgAtlas.booted || window.__whgAtlas.error)"
                                  " && window.__whgAtlas", 90)
        self.assertTrue(booted and booted.get("booted"), f"the Atlas never booted: {booted}")
        self.assertTrue(_poll(self.page, "document.querySelectorAll('.placelist-row').length >= 3", 25),
                        "the Place List never filled")
        return self._settled()

    def _settled(self):
        """The view once it has held still for a second (long enough for a
        framing that waits on a request to have started)."""
        last, still = None, 0
        for _ in range(100):
            v = self.page.evaluate(VIEW)
            still = still + 1 if v == last and not v["moving"] else 0
            if still >= 5:
                return v
            last = v
            self.page.wait_for_timeout(200)
        self.fail(f"the map never settled: {last}")

    def _jump(self, lng, lat, zoom):
        self.page.evaluate("([c, z]) => window.heroMapInstance.jumpTo({center: c, zoom: z})", [[lng, lat], zoom])
        return self._settled()

    def _row(self, idx):
        """Click a Place List row; its popup must open, so the click is known to have landed."""
        self.page.click(f'.placelist-row[data-idx="{idx}"] .pl-row-title')
        self.assertTrue(_poll(self.page, "!!document.querySelector('.maplibregl-popup.whg-gazetteer-popup-anchor')", 10),
                        "no popup opened")
        view = self._settled()
        self.page.evaluate("document.querySelector('.whg-gazetteer-popup-anchor .maplibregl-popup-close-button').click()")
        return view

    def _choose(self, ns):
        self.page.evaluate("""(ns) => { const r = document.querySelector(
            `#gazetteers_offcanvas .authority-cb[value="${ns}"]`) || document.querySelector(`.authority-cb[value="${ns}"]`);
            r.checked = true; r.dispatchEvent(new Event('change', {bubbles: true})); }""", ns)
        return self._settled()

    def _shown(self, ns):
        """The box's middle, relative to the middle of the uncovered map, and its size, in px."""
        return self.page.evaluate("""(b) => {
            const m = window.heroMapInstance, r = m.getContainer().getBoundingClientRect();
            let top = r.top;
            document.querySelectorAll('#floating_search > *').forEach((el) => {
                const c = el.getBoundingClientRect(); if (c.height) top = Math.max(top, c.bottom); });
            const bottom = Math.min(r.bottom, innerHeight);
            const mid = m.project([(b[0] + b[2]) / 2, (b[1] + b[3]) / 2]);
            const w = m.project([b[0], (b[1] + b[3]) / 2]), e = m.project([b[2], (b[1] + b[3]) / 2]);
            const n = m.project([(b[0] + b[2]) / 2, b[3]]), s = m.project([(b[0] + b[2]) / 2, b[1]]);
            return {dx: mid.x - r.width / 2, dy: r.top + mid.y - (top + bottom) / 2,
                    width: e.x - w.x, height: s.y - n.y, room: [r.width, bottom - top]};
        }""", BOUNDS[ns])

    # ── place#407 ──────────────────────────────────────────────────────────
    def test_a_place_already_in_view_does_not_move_the_map(self):
        self._open("gazetteer=tm")
        before = self._jump(0.81, 51.04, 12.5)
        for idx in (0, 1):
            after = self._row(idx)
            self.assertAlmostEqual(after["zoom"], before["zoom"], places=3)
            # The popup may nudge the map to be clear of the controls; it never crosses it.
            self.assertAlmostEqual(after["center"][0], before["center"][0], delta=0.03)
            self.assertAlmostEqual(after["center"][1], before["center"][1], delta=0.03)

    def test_a_place_out_of_view_is_brought_in_at_the_same_zoom(self):
        self._open("gazetteer=tm")
        self._jump(0.81, 51.04, 12.5)
        after = self._row(2)
        self.assertAlmostEqual(after["zoom"], 12.5, delta=0.05)
        self.assertAlmostEqual(after["center"][0], -2.0, delta=0.1)
        self.assertAlmostEqual(after["center"][1], 54.5, delta=0.1)

    def test_from_too_far_out_a_place_is_flown_in_to(self):
        self._open("gazetteer=tm")
        self._jump(-2.3, 52.4, 4)
        self.assertAlmostEqual(self._row(0)["zoom"], 9, places=2)

    def test_an_area_clicked_on_the_map_does_not_move_it(self):
        self._open("gazetteer=tm")
        self.page.evaluate("document.querySelector('.search-mode-toggle .btn[data-search-mode=\"areas\"]').click()")
        before = self._jump(0.81, 51.04, 6)
        # What heroMap dispatches when a boundary is clicked.
        self.page.evaluate("""document.dispatchEvent(new CustomEvent('boundary-click', {detail: {
            namespace: 'osm', id: 'camera-test', name: 'Camera test area', geometry: {type: 'Polygon',
            coordinates: [[[0, 50], [2, 50], [2, 52], [0, 52], [0, 50]]]}}}))""")
        self.assertTrue(_poll(self.page, "document.body.innerText.includes('Camera test area')", 5),
                        "the area was never selected")
        self.assertEqual(self._settled(), before)

    # ── place#409 ──────────────────────────────────────────────────────────
    def test_a_gazetteer_is_framed_alike_whatever_came_before(self):
        first = self._open("gazetteer=tm")
        for ns in ("pl", "dgsd", "tm"):
            view = self._choose(ns)
            s = self._shown(ns)
            with self.subTest(gazetteer=ns, view=view, shown=s):
                self.assertLess(abs(s["dx"]), 12)
                self.assertLess(abs(s["dy"]), 12)
                self.assertLess(s["width"], s["room"][0])
                self.assertLess(s["height"], s["room"][1])
                if ns != "dgsd":   # fills a fair part of the map
                    self.assertGreater(max(s["width"] / s["room"][0], s["height"] / s["room"][1]), 0.5)
                self.assertLessEqual(view["zoom"], 7.001)   # an island still shows its surroundings
        self.assertAlmostEqual(view["zoom"], first["zoom"], places=2)

    def test_the_last_of_two_quick_choices_wins(self):
        self._open("gazetteer=tm")
        pick = """(ns) => { const r = document.querySelector(`.authority-cb[value="${ns}"]`);
            r.checked = true; r.dispatchEvent(new Event('change', {bubbles: true})); }"""
        # The first choice's tileset answers after the second's.
        self.page.evaluate("""() => { const f = window.fetch;
            window.fetch = (u, o) => (String(u && u.url || u).includes('/data/pl.json')
                ? new Promise((r) => setTimeout(r, 1500)).then(() => f(u, o)) : f(u, o)); }""")
        self.page.evaluate(pick, "pl")
        self.page.evaluate(pick, "dgsd")
        self.page.wait_for_timeout(2500)
        self._settled()
        s = self._shown("dgsd")
        self.assertLess(max(abs(s["dx"]), abs(s["dy"])), 12, s)
        self.assertEqual(self.page.evaluate("['pl', 'dgsd'].map((id) => !!window.heroMapInstance.getSource(id))"),
                         [False, True])

    def test_a_shared_zoom_keeps_the_gazetteer_centred(self):
        view = self._open("gazetteer=pl&z=1.97")
        self.assertAlmostEqual(view["zoom"], 1.97, places=2)
        s = self._shown("pl")
        self.assertLess(max(abs(s["dx"]), abs(s["dy"])), 12, s)

    def test_a_shared_zoom_closer_than_the_framing_cap_is_kept(self):
        view = self._open("gazetteer=pl&z=9.00")
        self.assertAlmostEqual(view["zoom"], 9.0, places=2)


if __name__ == "__main__":
    unittest.main()
