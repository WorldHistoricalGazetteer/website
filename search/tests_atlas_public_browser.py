"""Browser test: a signed-out visitor searches the public Atlas (place#371).

Headless Playwright against a Django live server with the CRC gateway faked. The same page
with the switch off is the control. Run locally:

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 WHG_BROWSER_TESTS=1 \\
        venv/bin/python manage.py test search.tests_atlas_public_browser \\
        --settings=whg.settings_localtest --noinput
"""
import os
from unittest.mock import patch
from urllib.parse import quote

from django.test import override_settings

from search.tests_atlas_actions import CLIO
from search.tests_atlas_period_browser import AtlasPeriodTests as _Harness
from search.tests_locus import GATEWAY
from search.tests_locus_browser import SHOT_DIR, _tiles_route


@override_settings(CRC_GATEWAY_URL=GATEWAY, CRC_GATEWAY_TIMEOUT=2)
class AtlasPublicBrowserTests(_Harness):
    def test_signed_out_search_shows_results_and_the_locus_link_but_no_link_buttons(self):
        with override_settings(ATLAS_PUBLIC=True):
            page = self._page(f"/atlas/{quote(CLIO['title'])}")
            page.wait_for_selector("#atlas_search_results .cluster-card", timeout=30000)
            self.assertIn(CLIO["title"], page.inner_text("#atlas_search_results"))
            self.assertEqual(len(self.searches), 1)
            self.assertEqual(page.locator("#atlas_search_results .whg-link-btn").count(), 0)
            locus = page.locator("#atlas_search_results a[href*='/atlas/locus/']")
            self.assertGreater(locus.count(), 0)
            self.assertTrue(page.locator("#atlas_test_badge").is_visible())
            self.assertEqual(page.locator("#temporal_period_btn").count(), 1)
            self._assert_fits(page, "atlas")
            # the link leads to a Locus page that answers, signed out
            page.goto(self.live_server_url + locus.first.get_attribute("href"))
            page.wait_for_function("window.__whgLocus && 'resolved' in window.__whgLocus", timeout=60000)
            self.assertTrue(page.evaluate("window.__whgLocus.resolved"), page.inner_text("#locus_result"))
            self.assertTrue(page.locator(".atlas-test-report").is_visible())
            page.wait_for_selector("#locus_about:not([hidden]) .enr-body, #locus_about:not([hidden])", timeout=30000)
            self._assert_fits(page, "locus")
            self.assertEqual(self.errors, [])

    def _assert_fits(self, page, name):
        """No sideways scrolling at desktop and phone widths; screenshots for a human."""
        for width, height in ((1280, 860), (375, 760)):
            page.set_viewport_size({"width": width, "height": height})
            page.wait_for_timeout(600)
            over = page.evaluate("document.documentElement.scrollWidth - window.innerWidth")
            self.assertLessEqual(over, 0, f"{name} @{width} scrolls sideways by {over}px")
            self.assertTrue(page.locator(".atlas-test-report >> visible=true").count(), f"{name} @{width}")
            page.screenshot(path=os.path.join(SHOT_DIR, f"public-{name}-{width}.png"))
        page.set_viewport_size({"width": 1280, "height": 860})

    def test_signed_out_record_page_loads_its_sections(self):
        from datasets.models import Dataset
        from django.contrib.gis.geos import Point
        from places.models import Place, PlaceGeom
        with patch("datasets.signals.doi"):
            ds = Dataset.objects.create(owner=self.beta, label="pub_browser", title="Public gazetteer",
                                        description="D", creator="X", public=True, ds_status="indexed",
                                        uri_base="https://example.org/places/")
        place = Place.objects.create(title="Browser Town", src_id="b1", dataset=ds, ccodes=["GB"])
        PlaceGeom.objects.create(place=place, geom=Point(-0.1, 51.5, srid=4326),
                                 jsonb={"type": "Point", "coordinates": [-0.1, 51.5]})
        with override_settings(ATLAS_PUBLIC=True):
            page = self._record_page(f"/atlas/place/{place.pk}/")
            page.wait_for_function("window.__whgRecord && window.__whgRecord.concordance !== 'loading'",
                                   timeout=60000)
            self.assertIn(page.evaluate("window.__whgRecord.concordance"), ("ready", "empty"))
            page.wait_for_selector("#record_gloss .enr-gloss", timeout=30000)
            page.wait_for_selector("#record_environment .wd-open", timeout=30000)
            self.assertEqual(page.locator("#record_public_links button").count(), 0)
            self._assert_fits(page, "record")
            self.assertEqual(self.errors, [])

    def _record_page(self, path):
        ctx = self.browser.new_context(viewport={"width": 1280, "height": 860})
        self.addCleanup(ctx.close)
        ctx.route("https://tiles.whgazetteer.org/**", _tiles_route)
        for host in ("https://errors.whgazetteer.org/**", "https://analytics.whgazetteer.org/**"):
            ctx.route(host, lambda route, request: route.fulfill(status=204, body=""))
        page = ctx.new_page()
        self.errors = []
        page.on("pageerror", lambda e: self.errors.append(str(e)))
        page.goto(self.live_server_url + path)
        return page

    def test_signed_out_with_the_switch_off_is_told_why(self):
        with override_settings(ATLAS_PUBLIC=False):
            page = self._page(f"/atlas/{quote(CLIO['title'])}")
            page.wait_for_selector("#atlas_search_results:has-text('beta feature')", timeout=30000)
            self.assertEqual(self.searches, [])


# Only this module's tests, not the harness's own.
for _name in [n for n in dir(_Harness) if n.startswith("test_")]:
    setattr(AtlasPublicBrowserTests, _name, None)
del _Harness
