"""Browser test: a signed-out visitor searches the public Atlas (place#371).

Headless Playwright against a Django live server with the CRC gateway faked. The same page
with the switch off is the control. Run locally:

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 WHG_BROWSER_TESTS=1 \\
        venv/bin/python manage.py test search.tests_atlas_public_browser \\
        --settings=whg.settings_localtest --noinput
"""
from urllib.parse import quote

from django.test import override_settings

from search.tests_atlas_actions import CLIO
from search.tests_atlas_period_browser import AtlasPeriodTests as _Harness
from search.tests_locus import GATEWAY


@override_settings(CRC_GATEWAY_URL=GATEWAY, CRC_GATEWAY_TIMEOUT=2)
class AtlasPublicBrowserTests(_Harness):
    def test_signed_out_search_shows_results_without_beta_controls(self):
        with override_settings(ATLAS_PUBLIC=True):
            page = self._page(f"/atlas/{quote(CLIO['title'])}")
            page.wait_for_selector("#atlas_search_results .cluster-card", timeout=30000)
            self.assertIn(CLIO["title"], page.inner_text("#atlas_search_results"))
            self.assertEqual(len(self.searches), 1)
            for selector in (".whg-link-btn", "a[href*='/atlas/locus/']", "a[href*='/atlas/place/']"):
                self.assertEqual(page.locator(f"#atlas_search_results {selector}").count(), 0, selector)
            self.assertEqual(page.locator("#temporal_period_btn").count(), 1)
            self.assertEqual(self.errors, [])

    def test_signed_out_with_the_switch_off_is_told_why(self):
        with override_settings(ATLAS_PUBLIC=False):
            page = self._page(f"/atlas/{quote(CLIO['title'])}")
            page.wait_for_selector("#atlas_search_results:has-text('beta feature')", timeout=30000)
            self.assertEqual(self.searches, [])


# Only this module's tests, not the harness's own.
for _name in [n for n in dir(_Harness) if n.startswith("test_")]:
    setattr(AtlasPublicBrowserTests, _name, None)
del _Harness
