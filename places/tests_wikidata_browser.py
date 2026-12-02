"""The beta Wikidata People / Archaeology / Events buttons, driven in HEADLESS Chromium.

Opt-in, reusing ``places.tests_enrichment_browser``'s fixtures:

    WHG_BROWSER_TESTS=1 GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 \\
        venv312/bin/python manage.py test places.tests_wikidata_browser --settings=whg.settings_localtest

Needs the committed bundles rebuilt (``npm run build:prod``). Wikidata is never called
(a fake transport). ``test_harness_can_fail`` runs the same checks with the page's bundle
blocked and requires them to fail.
"""
import json
from unittest.mock import patch

from places import tests_enrichment_browser as base
from places import wikidata_related as wdr
from places.tests_wikidata_related import DETAIL_ROWS, RANK_ROWS, Fake

GATEWAY_WD = {"place_id": "wd:Q84", "title": "London", "namespace": "wd", "repr_point": [-0.12, 51.5],
              "names": [{"label": "London"}], "types": [{"label": "P"}], "ccodes": ["GB"],
              "geometries": [{"type": "Point", "coordinates": [-0.12, 51.5]}]}


def wp_fake(lang, params, timeout):
    return 200, json.dumps({"query": {"pages": [
        {"title": "William Shakespeare", "extract": "English playwright, poet and actor."}]}})


class WikidataBrowserTests(base.EnrichmentBrowserTests):
    def setUp(self):
        super().setUp()
        from places.models import PlaceLink
        PlaceLink.objects.create(place=self.A, jsonb={"type": "exactMatch", "identifier": "wd:Q84"})
        base.GATEWAY_DB["wd:Q84"] = GATEWAY_WD
        self.addCleanup(base.GATEWAY_DB.pop, "wd:Q84", None)

    def checks(self, page, pk, wait_ms=30000):
        r = {}
        page.goto(f"{self.live_server_url}/atlas/place/{pk}/")
        r["gloss_ready"] = self.wait_for(page, "window.__whgEnrichment && window.__whgEnrichment.gloss === 'ready'", wait_ms)
        r["three_buttons"] = self.wait_for(page, "document.querySelectorAll('#record_environment .wd-open').length === 3", 3000 if wait_ms < 5000 else 10000)
        r["enabled"] = page.evaluate("() => { const b = Array.from(document.querySelectorAll('#record_environment .wd-open')); return b.length === 3 && b.every(x => !x.disabled); }")
        r["idle_before_click"] = page.evaluate("() => (window.__whgWikidata || {}).fetches === 0 || !window.__whgWikidata")
        try:
            page.click("#record_environment [data-wd-kind='people']", timeout=4000)
        except Exception:  # noqa: BLE001 — a missing button is a finding
            return r, {}
        r["ready"] = self.wait_for(page, "window.__whgWikidata && window.__whgWikidata.people === 'ready'", wait_ms)
        d = page.evaluate("""() => {
            const m = document.querySelector('.wd-modal');
            const items = Array.from(m.querySelectorAll('.wd-item'));
            const a = items[0] && items[0].querySelector('a.wd-label');
            return {n: items.length, first: items[0] && items[0].innerText, href: a && a.href,
                    blank: a && a.target, rel: a && a.rel, roles: Array.from(m.querySelectorAll('.wd-role')).map(e => e.innerText),
                    foot: (m.querySelector('.wd-foot') || {}).innerText || '',
                    run: (m.querySelector('.wd-foot a[href^="https://query.wikidata.org/"]') || {}).href || '', title: m.querySelector('.modal-title').innerText};
        }""")
        r["two_people"] = d["n"] == 2 and "William Shakespeare" in (d["first"] or "") and "b. 1564" in d["first"]
        r["outbound_new_tab"] = d["href"] == "https://en.wikipedia.org/wiki/William_Shakespeare" and d["blank"] == "_blank" and "noopener" in (d["rel"] or "")
        r["roles"] = d["roles"][:2] == ["born in Stratford-upon-Avon", "died in Stratford-upon-Avon"]
        r["foot"] = "CC0" in d["foot"] and "Searched within" in d["foot"] and d["run"].startswith("https://query.wikidata.org/#")
        r["title"] = "People" in d["title"]
        r["extract"] = "English playwright, poet and actor." in (d["first"] or "") and "CC BY-SA" in d["foot"]
        return r, d

    def test_people_modal_on_the_record_page(self):
        t = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        page = self.new_page()
        with patch.object(wdr, "_requests_transport", side_effect=t), patch.object(wdr, "_wp_transport", side_effect=wp_fake), \
                patch("api.crc_client.crc_fetch_places", side_effect=base.fake_fetch):
            results, d = self.checks(page, self.A.pk)
            self.shot(page, "record_wikidata_people", ".wd-modal .modal-content")
            page.keyboard.press("Escape")
            self.shot(page, "record_wikidata_card", "#record_environment")
        failed = {k: v for k, v in results.items() if not v}
        self.assertEqual(failed, {}, f"{failed}; dom={d}; errors={self.errors}")
        self.assertEqual(len(t.queries), 2)
        self.assertIn("wikibase:around", t.queries[0])
        self.assertEqual([u for u in self.external if "wikidata" in u], [])     # the page never calls Wikidata itself
        self.assertEqual(self.errors, [])

    def test_nearby_articles_live_in_the_elsewhere_card_and_wait_for_a_click(self):
        t = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        asked = []

        def wp(lang, params, timeout):
            asked.append((lang, params.get("generator")))
            if params.get("generator") == "geosearch":
                return 200, json.dumps({"query": {"pages": [
                    {"title": "Tower of London", "extract": "A historic castle.", "coordinates": [{"lat": 51.508, "lon": -0.076}]}]}})
            return wp_fake(lang, params, timeout)
        page = self.new_page()
        with patch.object(wdr, "_requests_transport", side_effect=t), patch.object(wdr, "_wp_transport", side_effect=wp), \
                patch("api.crc_client.crc_fetch_places", side_effect=base.fake_fetch):
            page.goto(f"{self.live_server_url}/atlas/place/{self.A.pk}/")
            self.assertTrue(self.wait_for(page, "!!document.querySelector('#record_elsewhere:not([hidden]) .wd-nearby-show')", 30000))
            self.assertEqual([a for a in asked if a[1] == "geosearch"], [])           # nothing asked before the click
            page.click("#record_elsewhere .wd-nearby-show")
            self.assertTrue(self.wait_for(page, "window.__whgWikidata && window.__whgWikidata.nearby === 'ready'", 30000))
            d = page.evaluate("""() => { const a = document.querySelector('#record_nearby .wd-nearby-list a.wd-label');
                const ul = document.querySelector('#record_nearby .wd-nearby-list'); const cs = getComputedStyle(ul);
                return {t: a && a.innerText, href: a && a.href, blank: a && a.target,
                        scrolls: cs.overflowY === 'auto' && cs.maxHeight !== 'none' && parseFloat(cs.maxHeight) <= window.innerHeight * 0.61,
                        text: document.querySelector('#record_nearby').innerText}; }""")
        self.assertEqual((d["t"], d["blank"]), ("Tower of London", "_blank"))
        self.assertTrue(d["scrolls"], "the nearby list has no vertical limit")
        self.assertEqual(d["href"], "https://en.wikipedia.org/wiki/Tower_of_London")
        self.assertIn("CC BY-SA 4.0", d["text"]); self.assertIn("A historic castle.", d["text"])
        self.assertEqual(len([a for a in asked if a[1] == "geosearch"]), 1)
        self.assertEqual(self.errors, [])

    def test_language_preference_then_browser_languages_then_english(self):
        t = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        page = self.new_page()
        # Profile/localStorage preference German; browser says French.
        page.add_init_script("""try { localStorage.setItem('whg_lang', 'de');
            Object.defineProperty(navigator, 'languages', { get: () => ['fr-FR', 'fr'] }); } catch (e) {}""")
        with patch.object(wdr, "_requests_transport", side_effect=t), patch.object(wdr, "_wp_transport", side_effect=wp_fake), \
                patch("api.crc_client.crc_fetch_places", side_effect=base.fake_fetch):
            page.goto(f"{self.live_server_url}/atlas/place/{self.A.pk}/")
            self.assertTrue(self.wait_for(page, "document.querySelectorAll('#record_environment .wd-open:not(:disabled)').length === 3", 30000))
            page.click("#record_environment [data-wd-kind='people']")
            self.assertTrue(self.wait_for(page, "window.__whgWikidata && window.__whgWikidata.people === 'ready'", 30000))
        self.assertIn('wikibase:language "de,fr,en,mul"', t.queries[1])
        for lg in ("de", "fr", "en"):
            self.assertIn(f"isPartOf <https://{lg}.wikipedia.org/>", t.queries[1])
        self.assertLess(t.queries[1].index("de.wikipedia.org"), t.queries[1].index("fr.wikipedia.org"))
        self.assertEqual(self.errors, [])

    def test_locus_page_buttons_ask_about_the_wikidata_member_only(self):
        from django.test import override_settings
        from search.tests_locus import FakeGateway, token
        t = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        page = self.new_page()
        page.add_init_script("try { localStorage.setItem('whg.debug', '1'); } catch (e) {}")
        with override_settings(CRC_GATEWAY_URL="http://gateway.invalid", CRC_GATEWAY_TIMEOUT=2), \
                patch("api.crc_client.requests.post", side_effect=FakeGateway()), \
                patch.object(wdr, "_requests_transport", side_effect=t), patch.object(wdr, "_wp_transport", side_effect=wp_fake), \
                patch("api.edop_client._requests_transport", side_effect=RuntimeError("EDOPS not wanted")):
            page.goto(f"{self.live_server_url}/atlas/locus/?r={token()}")
            self.assertTrue(self.wait_for(page, "document.querySelectorAll('#locus_result .wd-open:not(:disabled)').length === 3", 45000),
                            f"errors={self.errors}")
            self.assertEqual(t.queries, [])                                   # nothing asked until a click
            page.click("#locus_result [data-wd-kind='events']")
            self.assertTrue(self.wait_for(page, "window.__whgWikidata && window.__whgWikidata.events === 'ready'", 30000))
            n = page.evaluate("document.querySelectorAll('.wd-modal .wd-item').length")
            self.shot(page, "locus_wikidata_events", ".wd-modal .modal-content")
            page.keyboard.press("Escape")
            self.shot(page, "locus_cluster_card", "#locus_result .locus-cluster")
        self.assertEqual(n, 2)
        self.assertEqual(len(t.queries), 2)
        self.assertIn("wikibase:around", t.queries[0])                        # a circle round the cluster
        self.assertNotIn("Q64", "".join(t.queries)); self.assertNotIn("gn:1", "".join(t.queries))
        self.assertEqual(self.errors, [])

    def test_locus_page_with_a_date_window_shows_it_and_filters_on_it(self):
        from django.test import override_settings
        from search.tests_locus import FakeGateway, SIMPLE, token
        window = {"start": 332, "end": 1010, "mode": "possibly", "undated": True}
        t = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        page = self.new_page()
        with override_settings(CRC_GATEWAY_URL="http://gateway.invalid", CRC_GATEWAY_TIMEOUT=2), \
                patch("api.crc_client.requests.post", side_effect=FakeGateway()), \
                patch.object(wdr, "_requests_transport", side_effect=t), patch.object(wdr, "_wp_transport", side_effect=wp_fake), \
                patch("api.edop_client._requests_transport", side_effect=RuntimeError("EDOPS not wanted")):
            page.goto(f"{self.live_server_url}/atlas/locus/?r={token({**SIMPLE, 'temporal': window})}")
            self.assertTrue(self.wait_for(page, "!!document.querySelector('[data-facet=\"dates\"] .rs-facet-searched')", 45000),
                            f"errors={self.errors}")
            card = page.evaluate("document.querySelector('[data-facet=\"dates\"]').innerText")
            self.assertTrue(self.wait_for(page, "document.querySelectorAll('#locus_result .wd-open:not(:disabled)').length === 3", 10000))
            page.click("#locus_result [data-wd-kind='people']")
            self.assertTrue(self.wait_for(page, "window.__whgWikidata && window.__whgWikidata.people === 'ready'", 30000))
            note = page.evaluate("document.querySelector('.wd-modal .wd-datefilter').innerText")
            self.shot(page, "locus_wikidata_window", ".wd-modal .modal-content")
            page.keyboard.press("Escape")
            self.shot(page, "locus_dates_card", "[data-facet='dates']")
            nearby = page.evaluate("(document.querySelector('#locus_elsewhere .wd-nearby-dated') || {}).innerText || ''")
        self.assertIn("1200", card)                                  # the records' own dates...
        self.assertIn("332 CE to 1010", card)                        # ...and, apart from them, the search
        self.assertIn("332–1010", note)
        self.assertIn("YEAR(?from)", t.queries[0])
        self.assertIn("Filtered by the recipe", nearby)
        self.assertEqual(self.errors, [])

    def test_nearby_on_a_locus_page_says_what_the_date_window_left_out(self):
        from django.test import override_settings
        from search.tests_locus import FakeGateway, SIMPLE, token
        from places.tests_wikidata_related import date_row, geo_pages, t
        window = {"start": -500, "end": 100, "mode": "possibly", "undated": False}
        dates = Fake([date_row("Q1", "P571", t(-446)), date_row("Q2", "P571", t(1834))])

        def wp(lang, params, timeout):
            if params.get("generator") == "geosearch":
                return 200, geo_pages(("Parthenon", "Q1"), ("New Museum", "Q2"), ("A Street", "Q4"))
            return 200, json.dumps({"query": {"pages": [{"title": "Parthenon", "extract": "A temple."}]}})
        fail = Fake(code=429)
        calls = []

        def lookup(query, timeout=None):                    # busy once, then an answer
            calls.append(query)
            return (fail if len(calls) == 1 else dates)(query, timeout)
        page = self.new_page()
        with override_settings(CRC_GATEWAY_URL="http://gateway.invalid", CRC_GATEWAY_TIMEOUT=2), \
                patch("api.crc_client.requests.post", side_effect=FakeGateway()), \
                patch.object(wdr, "_requests_transport", side_effect=lookup), \
                patch.object(wdr, "_wp_transport", side_effect=wp), \
                patch("api.edop_client._requests_transport", side_effect=RuntimeError("EDOPS not wanted")):
            page.goto(f"{self.live_server_url}/atlas/locus/?r={token({**SIMPLE, 'temporal': window})}")
            self.assertTrue(self.wait_for(page, "!!document.querySelector('#locus_elsewhere .wd-nearby-show:not(:disabled)')",
                                          45000), f"errors={self.errors}")
            page.click("#locus_elsewhere .wd-nearby-show")
            self.assertTrue(self.wait_for(page, "window.__whgWikidata && window.__whgWikidata.nearby === 'error'", 30000))
            failed = page.evaluate("document.querySelector('#locus_elsewhere .wd-nearby-body').innerText")
            page.click("#locus_elsewhere .wd-nearby-show")
            self.assertTrue(self.wait_for(page, "window.__whgWikidata && window.__whgWikidata.nearby === 'ready'", 30000))
            shown = page.evaluate("document.querySelector('#locus_elsewhere .wd-nearby-body').innerText")
            self.shot(page, "locus_nearby_window", "#locus_elsewhere")
        self.assertIn("could not be checked", failed)
        self.assertNotIn("Parthenon", failed)
        for words in ("500 BCE–100", "Checked 3 articles; 1 is kept.", "1 with no date", "1 outside the window",
                      "Parthenon", "447 BCE", "A temple."):
            self.assertIn(words, shown)
        self.assertNotIn("New Museum", shown)
        self.assertEqual(self.errors, [])

    def test_buttons_follow_whether_the_group_has_a_location(self):
        from places.models import Place, PlaceName
        nowhere = Place.objects.create(title="Nowhere", src_id="N1", dataset=self.A.dataset, ccodes=["GB"])
        PlaceName.objects.create(place=nowhere, toponym="Nowhere", jsonb={"toponym": "Nowhere"})
        t = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        page = self.new_page()
        with patch.object(wdr, "_requests_transport", side_effect=t), patch.object(wdr, "_wp_transport", side_effect=wp_fake), \
                patch("api.crc_client.crc_fetch_places", side_effect=base.fake_fetch):
            page.goto(f"{self.live_server_url}/atlas/place/{nowhere.pk}/")
            self.assertTrue(self.wait_for(page, "window.__whgEnrichment && window.__whgEnrichment.gloss === 'ready'", 30000))
            self.assertTrue(self.wait_for(page, "document.querySelectorAll('#record_environment .wd-open:disabled').length === 3", 5000))
            page.goto(f"{self.live_server_url}/atlas/place/{self.Lonely.pk}/")        # has a point
            self.assertTrue(self.wait_for(page, "window.__whgEnrichment && window.__whgEnrichment.gloss === 'ready'", 30000))
            self.assertTrue(self.wait_for(page, "document.querySelectorAll('#record_environment .wd-open:not(:disabled)').length === 3", 5000))
        self.assertEqual(t.queries, [])
        self.assertEqual(self.errors, [])

    def test_harness_can_fail(self):
        t = Fake(RANK_ROWS, detail=DETAIL_ROWS)
        page = self.new_page(block="atlas_record.bundle.js")
        with patch.object(wdr, "_requests_transport", side_effect=t), patch.object(wdr, "_wp_transport", side_effect=wp_fake), \
                patch("api.crc_client.crc_fetch_places", side_effect=base.fake_fetch):
            results, d = self.checks(page, self.A.pk, wait_ms=3000)
        self.assertEqual({k: v for k, v in results.items() if v and k not in ("idle_before_click",)}, {},
                         "checks passed on a page with no bundle")
        self.assertEqual(t.queries, [])


# Inherit the fixtures, not the base class's own tests (they would run a second time here).
_OURS = {"test_people_modal_on_the_record_page", "test_locus_page_buttons_ask_about_the_wikidata_member_only", "test_language_preference_then_browser_languages_then_english", "test_nearby_articles_live_in_the_elsewhere_card_and_wait_for_a_click", "test_buttons_follow_whether_the_group_has_a_location",
         "test_harness_can_fail", "test_locus_page_with_a_date_window_shows_it_and_filters_on_it"}
for _name in [n for n in dir(base.EnrichmentBrowserTests) if n.startswith("test_") and n not in _OURS]:
    setattr(WikidataBrowserTests, _name, None)
