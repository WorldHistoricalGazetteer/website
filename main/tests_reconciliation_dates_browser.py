"""Map your Data in HEADLESS Chromium: BCE dates on the date panel (place#369). Opt-in, with the
same switches and prerequisites as ``datasets.tests_feed_browser``."""
import json
import unittest

from django.contrib.auth import get_user_model
from django.urls import reverse

from datasets.tests_feed_browser import RUN, MapBrowserBase
from utils.livetest import stub_type_vocab


@unittest.skipUnless(RUN, "set WHG_BROWSER_TESTS=1 to drive Map your Data in headless Chromium")
class ReconciliationDateTests(MapBrowserBase):
    def setUp(self):
        stub_type_vocab(self)
        self.user = get_user_model().objects.create_user(username="myd_dates", email="myd@example.org", password="pw",
                                                         given_name="M", surname="Dates", role="beta_tester")

    def panel(self, name, text):
        page = self.new_page()
        errors = []
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.goto(self.live_server_url + reverse("reconciliation"))
        page.wait_for_load_state("load")
        page.set_input_files("#recon-file", files=[{"name": name, "mimeType": "text/plain", "buffer": text.encode()}])
        shown = self.wait_for(page, "(document.querySelector('#recon-dates') || {}).innerText?.includes('Sample:')")
        self.assertTrue(shown, f"errors={errors}")
        return page, page.inner_text("#recon-dates"), errors

    def test_written_bc_is_stored_as_iso_and_glossed(self):
        page, text, errors = self.panel("t.csv", "title,date\nAthens,500 BC\nRome,753 BC\n")
        self.assertIn("-0499-01-01 … -0499-12-31", text)
        self.assertIn("(500 BCE)", text)
        page.click("#recon-date-insert")
        self.assertTrue(self.wait_for(page, "document.body.innerText.includes('date_start_iso')"), f"errors={errors}")
        self.assertIn("-0752-01-01", page.inner_text("body"))
        self.assertEqual(errors, [])

    def test_a_linked_places_when_is_already_iso(self):
        feature = {"type": "Feature", "properties": {"title": "Athens"}, "geometry": None,
                   "when": {"timespans": [{"start": {"in": "-0499"}, "end": {"in": "-0398"}}]}}
        _, text, errors = self.panel("t.json", json.dumps({"type": "FeatureCollection", "features": [feature]}))
        self.assertIn("-0499-01-01 … -0398-12-31", text)
        self.assertIn("(500 BCE to 399 BCE)", text)
        self.assertEqual(errors, [])
