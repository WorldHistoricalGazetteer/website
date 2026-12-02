"""Browser test: choosing a PeriodO period fills the Atlas Date Range (place#366).

Headless Playwright (bundled chromium, no window) against a Django live server,
with the CRC gateway faked in-process. Run locally:

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 WHG_BROWSER_TESTS=1 \\
        venv/bin/python manage.py test search.tests_atlas_period_browser \\
        --settings=whg.settings_localtest --noinput
"""
import json
import os
import time
import unittest
from unittest.mock import patch

from django.conf import settings
from django.contrib.auth import get_user_model
from django.test import LiveServerTestCase, override_settings
from utils.livetest import drain_live_server_threads, stub_type_vocab

from search.tests_atlas_actions import CLIO, Gateway
from search.tests_locus import GATEWAY, POST, _Resp
from search.tests_locus_browser import GL_ARGS, SHOT_DIR, _poll, _tiles_route

try:
    from playwright.sync_api import sync_playwright
    HAVE_PLAYWRIGHT = True
except ImportError:  # pragma: no cover
    HAVE_PLAYWRIGHT = False

BRONZE = {"_source": {"place_id": "po:p0bronze", "title": "Bronze Age Britain (ca. 2500 - ca. 800 BC/BCE)",
                      "ccodes": ["GB", "IE"]}, "_score": 2.0}
TUDOR = {"_source": {"place_id": "po:p0tudor", "title": "Tudor", "ccodes": ["GB"]}, "_score": 1.0}
MIS = {"_source": {"place_id": "po:p0mis", "title": "MIS 56", "ccodes": []}, "_score": 0.5}
# Astronomical years, as PeriodO records them (-2499 = 2500 BCE).
BOUNDS = {"place:po:p0bronze": (-2499, -799), "place:po:p0tudor": (1485, 1603),
          "place:po:p0mis": (-201300000, -145000001)}


def _extend(ids, properties, **kwargs):
    return {i: {"whg:temporal_objects": [{"str": json.dumps({"begin": BOUNDS[i][0], "end": BOUNDS[i][1]})}]}
            for i in ids}


@unittest.skipUnless(HAVE_PLAYWRIGHT, "playwright is not importable here")
@unittest.skipUnless(os.environ.get("WHG_BROWSER_TESTS") == "1", "set WHG_BROWSER_TESTS=1 to run browser tests")
@override_settings(CRC_GATEWAY_URL=GATEWAY, CRC_GATEWAY_TIMEOUT=2)
class AtlasPeriodTests(LiveServerTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls._prev = os.environ.get("DJANGO_ALLOW_ASYNC_UNSAFE")
        os.environ["DJANGO_ALLOW_ASYNC_UNSAFE"] = "true"
        cls._pw = sync_playwright().start()
        cls.browser = cls._pw.chromium.launch(args=GL_ARGS)

    @classmethod
    def tearDownClass(cls):
        try:
            cls.browser.close()
            cls._pw.stop()
            if cls._prev is None:
                os.environ.pop("DJANGO_ALLOW_ASYNC_UNSAFE", None)
            else:
                os.environ["DJANGO_ALLOW_ASYNC_UNSAFE"] = cls._prev
        finally:
            super().tearDownClass()
            drain_live_server_threads()

    def setUp(self):
        stub_type_vocab(self)
        self.beta = get_user_model().objects.create_user(
            username="period_beta", email="pb@example.org", password="pw",
            given_name="Bea", surname="Tester", role="beta_tester")
        for target, kwargs in (
                (POST, {"side_effect": Gateway(hits=[CLIO])}),
                ("api.crc_client.requests.get", {"side_effect": lambda *a, **k: _Resp(200)}),
                ("api.reconcile.crc_reconcile_search", {"return_value": [BRONZE, TUDOR, MIS]}),
                ("api.reconcile.crc_extend", {"side_effect": _extend})):
            p = patch(target, **kwargs)
            p.start()
            self.addCleanup(p.stop)
        os.makedirs(SHOT_DIR, exist_ok=True)

    def _page(self, path, user=None, width=1280, height=860):
        ctx = self.browser.new_context(viewport={"width": width, "height": height})
        self.addCleanup(ctx.close)
        if user:
            self.client.force_login(user)
            ctx.add_cookies([{"name": settings.SESSION_COOKIE_NAME,
                              "value": self.client.cookies[settings.SESSION_COOKIE_NAME].value,
                              "url": self.live_server_url}])
        ctx.add_init_script("try { localStorage.setItem('whg.debug', '1');"
                            " localStorage.setItem('whg_atlas_tour_seen', 'true');"
                            " localStorage.setItem('whg_atlas_welcome_dismissed', 'true');"
                            " localStorage.setItem('whg-beta-diag-ack', '1'); } catch (e) {}")
        ctx.route("https://tiles.whgazetteer.org/**", _tiles_route)
        ctx.route("**/types/tree/**", lambda route, request: route.fulfill(status=503, body=""))
        for host in ("https://errors.whgazetteer.org/**", "https://analytics.whgazetteer.org/**"):
            ctx.route(host, lambda route, request: route.fulfill(status=204, body=""))
        page = ctx.new_page()
        self.errors, self.searches = [], []
        page.on("pageerror", lambda e: self.errors.append(str(e)))
        page.on("request", lambda r: self.searches.append(json.loads(r.post_data or "{}"))
                if r.url.endswith("/atlas/search/") else None)
        page.goto(self.live_server_url + path)
        booted = _poll(page, "window.__whgAtlas && (window.__whgAtlas.booted || window.__whgAtlas.error)"
                             " && window.__whgAtlas", 90)
        self.assertTrue(booted and booted.get("booted"), f"the Atlas never booted: {booted} {self.errors}")
        page.add_style_tag(content="#map_loading_overlay, .toast-container, #atlas_notice_container"
                                   " { display: none !important; }")
        return page

    def _state(self, page):
        return page.evaluate("""() => {
            const t = (id) => document.getElementById(id);
            const value = t('temporal_period_value'), actions = t('temporal_period_actions');
            return {from: t('temporal_from_label').textContent, to: t('temporal_to_label').textContent,
                    fromSlider: t('temporal_from_slider').value, toSlider: t('temporal_to_slider').value,
                    mode: document.querySelector('#temporal_control .temporal-mode-toggle .btn.active')
                        .dataset.temporalMode,
                    chosen: value.classList.contains('is-empty') ? null : value.textContent,
                    link: actions.querySelector('a') && actions.querySelector('a').href};
        }""")

    def _pick(self, page, label):
        page.click("#temporal_period_btn")
        page.fill("#temporal_period_input", "bro")
        page.click(f".temporal-period-hit:has-text('{label}')", timeout=15000)

    def _search_window(self, start, end, timeout_s=20):
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if any(b.get("temporal") and (b.get("start"), b.get("end")) == (start, end) for b in self.searches):
                return True
            self.page.wait_for_timeout(250)
        return False

    def test_anonymous_has_no_period_button(self):
        page = self._page("/atlas/")
        self.assertEqual(page.locator("#temporal_control").count(), 1)
        self.assertEqual(page.locator("#temporal_period_btn").count(), 0)

    def test_choose_change_and_remove_a_period(self):
        page = self.page = self._page("/atlas/Isfahan", user=self.beta)
        self.assertEqual(self._state(page)["mode"], "off")
        page.click("#temporal_period_btn")
        page.fill("#temporal_period_input", "bro")
        first = page.locator(".temporal-period-hit").first
        first.wait_for(timeout=15000)
        # The record's years, not the ones the label parser would give (-800 to 2500).
        self.assertIn("2500 BCE to 800 BCE", first.inner_text())
        page.screenshot(path=os.path.join(SHOT_DIR, "period-list.png"))
        first.click()
        s = self._state(page)
        self.assertEqual((s["from"], s["to"], s["mode"]), ("2500 BCE", "800 BCE", "possibly"))
        self.assertEqual((s["fromSlider"], s["toSlider"]), ("-2000", "-800"))
        self.assertTrue(s["chosen"].startswith("Bronze Age Britain"))
        self.assertEqual(s["link"], "https://n2t.net/ark:/99152/p0bronze")
        # The true years reach the search, beyond the slider's range.
        self.assertTrue(self._search_window(-2500, -800), self.searches)
        page.screenshot(path=os.path.join(SHOT_DIR, "period-chosen.png"))

        # Removing the period brings the window back inside the slider.
        page.click(".temporal-period-remove")
        s = self._state(page)
        self.assertEqual((s["from"], s["to"], s["chosen"]), ("2000 BCE", "800 BCE", None))

        # A mode already chosen is kept.
        page.click('[data-temporal-mode="definitely"]')
        self._pick(page, "Tudor")
        s = self._state(page)
        self.assertEqual((s["from"], s["to"], s["mode"], s["chosen"]), ("1485", "1603", "definitely", "Tudor"))

        # Off keeps the period; moving a handle ends the period.
        page.click('[data-temporal-mode="off"]')
        self.assertEqual(self._state(page)["chosen"], "Tudor")
        page.click('[data-temporal-mode="possibly"]')
        page.evaluate("""() => { const s = document.getElementById('temporal_from_slider');
            s.value = 1500; s.dispatchEvent(new Event('input')); }""")
        s = self._state(page)
        self.assertEqual((s["from"], s["to"], s["chosen"]), ("1500", "1603", None))

        # So does locking to a year, and a period replaces a lock.
        self._pick(page, "Tudor")
        page.click("#temporal_lock_btn")
        self.assertIsNone(self._state(page)["chosen"])
        self._pick(page, "Tudor")
        self.assertFalse(page.evaluate(
            "document.getElementById('temporal_control').classList.contains('temporal-locked')"))
        self.assertEqual(self._state(page)["to"], "1603")
        self.assertEqual(self.errors, [])

    def test_long_years_stay_in_the_box_and_the_list_is_on_top(self):
        page = self._page("/atlas/", user=self.beta)
        # Ordinary years and their lock sit on the same line as the modes.
        tops = page.evaluate("""['.temporal-mode-toggle', '.temporal-years'].map(s => {
            const r = document.querySelector('#temporal_control ' + s).getBoundingClientRect();
            return r.top + r.height / 2; })""")
        self.assertLess(abs(tops[0] - tops[1]), 6, tops)
        page.click("#temporal_period_btn")
        page.fill("#temporal_period_input", "bro")
        page.locator(".temporal-period-hit").first.wait_for(timeout=15000)
        # Every point across the list belongs to the list, not to the slider under it.
        covered = page.evaluate("""() => { const p = document.getElementById('temporal_period_panel');
            const r = p.getBoundingClientRect(), bad = [];
            for (let x = r.left + 12; x < r.right - 12; x += 8) for (let y = r.top + 6; y < r.bottom - 6; y += 4) {
                const e = document.elementFromPoint(x, y); if (!p.contains(e)) bad.push(e && (e.id || e.className)); }
            return bad.slice(0, 5); }""")
        self.assertEqual(covered, [])
        page.click(".temporal-period-hit:has-text('MIS 56')")
        self.assertEqual(self._state(page)["mode"], "possibly", self.errors)
        outside = page.evaluate("""() => { const box = document.getElementById('temporal_control').getBoundingClientRect();
            return ['temporal_from_label', 'temporal_to_label', 'temporal_lock_btn', 'temporal_period_btn', 'temporal_period_actions']
                .filter(id => { const r = document.getElementById(id).getBoundingClientRect();
                                return r.left < box.left - 0.5 || r.right > box.right + 0.5; }); }""")
        self.assertEqual(outside, [])
        page.screenshot(path=os.path.join(SHOT_DIR, "period-long.png"))
        from places.locus_recipe import YEAR_ABS_MAX
        self.assertGreater(YEAR_ABS_MAX, 201300000)

    def test_phone_width(self):
        page = self._page("/atlas/", user=self.beta, width=390, height=844)
        self._pick(page, "Bronze Age")
        box = page.locator("#temporal_control").bounding_box()
        self.assertLessEqual(box["x"] + box["width"], 391)
        page.screenshot(path=os.path.join(SHOT_DIR, "period-phone.png"))
