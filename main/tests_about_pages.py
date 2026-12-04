"""The About menu and its pages: /about/, /principles/ (switch-gated draft), /people_overview/,
and the permanent redirects from the retired v1/v2 siblings (/licensing/, /credits/, /system/).

Each absence asserted here is paired with a presence in the same response, so a page that failed
to render cannot pass for one that rendered without the thing.
"""
import re

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.urls import reverse

from sitemap.views import StaticViewSitemap

# The funders named under "Funding and awards" (NEH, ISHI, World History Center, KNAW HuC, Asian
# Studies Center, CREEES, DH Awards): their logos live on /about/, not /people_overview/.
FUNDER_LOGOS = ("neh_logo_horizontal_rgb.jpg", "ishi_logo.png", "pitt_shield_white.png", "whc_logo250.png", "logo-knaw-humanities-cluster.png",
                "logo-asc-pitt.png", "logo-creees-pitt.png", "dhaward.png")


def about_menu_hrefs(html):
    """The hrefs of the About dropdown, in order (base_webpack.html, ul#aboutDropdownMenu)."""
    m = re.search(r'<ul class="dropdown-menu[^"]*" id="aboutDropdownMenu">(.*?)</ul>', html, re.S)
    assert m, "About dropdown not found in the page"
    return re.findall(r'class="dropdown-item"\s+href="([^"]+)"', m.group(1))


class AboutPagesTests(TestCase):
    def setUp(self):
        User = get_user_model()
        self.staff = User.objects.create_user(username="ab_staff", email="ab-staff@example.org", password="pw",
                                              given_name="Sam", surname="Staff", is_staff=True)
        self.user = User.objects.create_user(username="ab_user", email="ab-user@example.org", password="pw",
                                             given_name="Una", surname="User")

    # -- status codes and redirects ---------------------------------------------------------------

    def test_about_and_people_pages_render(self):
        for name, path in (("about", "/about/"), ("credits", "/people_overview/"), ("licenses", "/licenses/")):
            self.assertEqual(reverse(name), path)
            self.assertEqual(self.client.get(path).status_code, 200, path)

    def test_retired_siblings_redirect_permanently(self):
        for old, new in (("/licensing/", "/licenses/"), ("/licences/", "/licenses/"), ("/credits/", "/people_overview/"), ("/system/", "/about/")):
            resp = self.client.get(old)
            self.assertEqual(resp.status_code, 301, old)
            self.assertEqual(resp["Location"], new, old)
            self.assertEqual(self.client.get(resp["Location"]).status_code, 200, new)

    # -- the About page ---------------------------------------------------------------------------

    def test_about_page_is_current_and_carries_funding(self):
        html = self.client.get("/about/").content.decode()
        self.assertIn('id="funding"', html)
        self.assertIn("Funding and awards", html)
        # No logo in the page body (it is in the menu bar already; the SVG had no intrinsic size and
        # filled its whole column).
        self.assertNotIn('alt="The World Historical Gazetteer"', html)
        self.assertIn("PW‑253719‑17", html)
        self.assertIn("Digital Humanities Advancement Grant", html)
        self.assertIn("Best DH Tool or Suite of Tools Award", html)
        self.assertIn("Our mission", html)
        self.assertNotIn("2019", html)  # the stale "Version 1 beta launched in October, 2019" text
        for name in ("credits", "publications", "licenses", "software-licenses"):
            self.assertIn(f'href="{reverse(name)}"', html, name)
        # Fragments (no base template) open as modals, never as bare pages.
        for name in ("terms_of_use", "privacy_policy", "license"):
            self.assertIn(f'data-whg-modal="{reverse(name)}"', html, name)
            self.assertNotIn(f'href="{reverse(name)}"', html, name)
        self.assertIn('href="https://docs.whgazetteer.org/"', html)

    def test_ishi_and_university_logos_and_the_crcd_credit(self):
        import os
        from django.conf import settings
        html = self.client.get("/about/").content.decode()
        # ISHI has its own logo (the tree), separate from the University's shield.
        self.assertIn("ishi_logo.png", html)
        self.assertNotIn("images/ishi.png", html)
        # The University's WHITE shield is only legible on Pitt Royal Blue.
        self.assertRegex(html, r'background-color: #003594;[^>]*>\s*<img[^>]*pitt_shield_white\.png')
        # The Center for Research Computing and Data is credited for the infrastructure, with a link.
        self.assertRegex(html, r'<a href="https://crc\.pitt\.edu/"[^>]*>Center for Research Computing and Data</a>')
        self.assertIn("search and indexing infrastructure", html)
        # The ISHI original is 15 MB (10850 px square): the served copy must stay small.
        base = os.path.join(settings.BASE_DIR, "whg", "static", "images")
        self.assertLess(os.path.getsize(os.path.join(base, "ishi_logo.png")), 600_000)
        self.assertLess(os.path.getsize(os.path.join(base, "pitt_shield_white.png")), 50_000)

    def test_about_page_carries_funder_logos_under_funding(self):
        html = self.client.get("/about/").content.decode()
        section = re.search(r'<section id="funding".*?</section>', html, re.S)
        self.assertIsNotNone(section, "no #funding section")
        logos = re.search(r'<div id="funder_logos"[^>]*>(.*?)</div>', section.group(0), re.S)
        self.assertIsNotNone(logos, "no funder logos inside #funding")
        # After the text, not before it.
        self.assertLess(section.group(0).index("Best DH Tool or Suite of Tools Award"),
                        section.group(0).index('id="funder_logos"'))
        imgs = re.findall(r"<img\b[^>]*>", logos.group(1))
        self.assertEqual(sorted(re.search(r'src="[^"]*/([^"/]+)"', i).group(1) for i in imgs), sorted(FUNDER_LOGOS))
        for i in imgs:
            alt = re.search(r'alt="([^"]*)"', i)
            self.assertTrue(alt and len(alt.group(1)) > 5, f"no useful alt text: {i}")
            # Sized (no logo drawn at its natural size; the original ISHI tree was 10850 px wide).
            self.assertRegex(i, r'width="\d+"', i)
            self.assertLessEqual(int(re.search(r'width="(\d+)"', i).group(1)), 250, i)
        self.assertIn("#funder_logos img", html)  # the max-width/height:auto rule
        # The partner logo is not a funder: it floats in #vision_mission, above the funding text.
        self.assertLess(html.index("pelagioslogo_partner.svg"), html.index('id="funding"'))
        self.assertRegex(html, r'<img[^>]*pelagioslogo_partner\.svg[^>]*class="float-end[^"]*"')
        self.assertNotIn('class="col-lg-9"', html)  # no reserved column for it

    def test_people_overview_points_to_moved_funding(self):
        html = self.client.get("/people_overview/").content.decode()
        self.assertIn("Current Project Team", html)
        self.assertIn('id="funding-pointer"', html)
        self.assertIn('href="/about/#funding"', html)
        self.assertNotIn("Digital Humanities Advancement Grant", html)
        # Every logo has moved to /about/ (the funders' under Funding, the partner in #vision_mission).
        self.assertNotIn('id="credits_right"', html)
        self.assertNotIn("pelagioslogo_partner.svg", html)
        for logo in FUNDER_LOGOS:
            self.assertNotIn(logo, html, logo)
        # The Getty and Flaticon credits stay.
        self.assertIn("Thesaurus of Geographic Names", html)
        self.assertIn("www.flaticon.com", html)

    # -- the menu ---------------------------------------------------------------------------------

    def test_menu_order_anonymous_switch_off(self):
        hrefs = about_menu_hrefs(self.client.get("/about/").content.decode())
        self.assertEqual(hrefs[:4], ["/about/", "/people_overview/", "/publications/", "/licenses/"])
        self.assertNotIn("/principles/", hrefs)

    def test_menu_offers_draft_principles_to_staff_only(self):
        self.client.force_login(self.user)
        self.assertNotIn("/principles/", about_menu_hrefs(self.client.get("/about/").content.decode()))
        self.client.force_login(self.staff)
        html = self.client.get("/about/").content.decode()
        hrefs = about_menu_hrefs(html)
        self.assertEqual(hrefs[:3], ["/about/", "/principles/", "/people_overview/"])
        self.assertRegex(html, r'href="/principles/">Principles <span class="badge[^"]*">draft</span>')

    @override_settings(PRINCIPLES_PAGE_ENABLED=True)
    def test_menu_offers_principles_to_everyone_when_enabled(self):
        html = self.client.get("/about/").content.decode()
        self.assertEqual(about_menu_hrefs(html)[:3], ["/about/", "/principles/", "/people_overview/"])
        self.assertIn('href="/principles/">Principles</a>', html)

    def test_about_toggle_lists_its_active_paths(self):
        html = self.client.get("/about/").content.decode()
        m = re.search(r'id="aboutDropdown"[^>]*data-active-paths="([^"]+)"', html, re.S)
        self.assertIsNotNone(m)
        self.assertEqual(m.group(1).split(), ["/about/", "/people_overview/", "/publications/", "/licenses/",
                                              "/principles/", "/announcements/"])

    # -- the Principles page ----------------------------------------------------------------------

    def test_principles_hidden_when_switch_off(self):
        self.assertEqual(reverse("principles"), "/principles/")
        self.assertEqual(self.client.get("/principles/").status_code, 404)
        self.client.force_login(self.user)
        self.assertEqual(self.client.get("/principles/").status_code, 404)

    def test_principles_staff_preview_is_marked_draft_and_noindex(self):
        self.client.force_login(self.staff)
        resp = self.client.get("/principles/")
        self.assertEqual(resp.status_code, 200)
        html = resp.content.decode()
        self.assertIn("Principles of the World Historical Gazetteer", html)
        self.assertIn('id="principles-draft-banner"', html)
        self.assertIn('<meta name="robots" content="noindex, nofollow">', html)
        # A multi-line {# #} is not a Django comment and would print its text into the page.
        self.assertNotIn("DRAFT transcription of", html)
        self.assertNotIn("{#", html)

    def test_principles_text_after_review(self):
        # The reviewed text drops the claims the review found untrue or internal (R1-R18).
        self.client.force_login(self.staff)
        html = self.client.get("/principles/").content.decode()
        for gone in ("Google Maps", "What WHG is", 'class="lead"', "Everything is open data", "rechewing",
                     "reambiguation", "licensing large-scale calls", "cluster of attestations", "Hard links"):
            self.assertNotIn(gone, html, gone)
        for kept in ("BSD", "first-class way to use WHG", "without lowering the bar", "plato.pelagios.org",
                     "/licenses/", "/about/#funding", "place/issues/352", "V4 requirements checklist",
                     "MCP server", "<strong>Aspiration:", "<li>a reference work</li>", 'id="ai"',
                     "Unchecked records are not accepted for publication."):
            self.assertIn(kept, html, kept)

    @override_settings(PRINCIPLES_PAGE_ENABLED=True)
    def test_principles_public_when_enabled(self):
        resp = self.client.get("/principles/")
        self.assertEqual(resp.status_code, 200)
        html = resp.content.decode()
        self.assertNotIn("DRAFT transcription of", html)
        self.assertIn("Principles of the World Historical Gazetteer", html)
        self.assertNotIn('id="principles-draft-banner"', html)
        self.assertNotIn('content="noindex', html)
        # ...and the About page links to it.
        self.assertIn('href="/principles/"', self.client.get("/about/").content.decode())

    # -- sitemap ----------------------------------------------------------------------------------

    def test_sitemap_static_entries_switch_off(self):
        sm = StaticViewSitemap()
        locs = [sm.location(i) for i in sm.items()]
        for path in ("/about/", "/people_overview/", "/licenses/", "/publications/"):
            self.assertIn(path, locs)
        self.assertNotIn("/principles/", locs)
        for retired in ("/licensing/", "/credits/", "/system/"):
            self.assertNotIn(retired, locs)

    @override_settings(PRINCIPLES_PAGE_ENABLED=True)
    def test_sitemap_lists_principles_when_enabled(self):
        sm = StaticViewSitemap()
        locs = [sm.location(i) for i in sm.items()]
        self.assertIn("/about/", locs)
        self.assertIn("/principles/", locs)
