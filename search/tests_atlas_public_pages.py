"""The Record and Locus pages opened to the public with ``ATLAS_PUBLIC`` (place#371).

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 \\
        venv/bin/python manage.py test search.tests_atlas_public_pages --settings=whg.settings_localtest

Every absence is paired, in the same test and from the same fixtures, with something the
public caller does get and with the beta tester getting the withheld thing. The gateway,
EDOPS and Wikidata are faked; nothing leaves the process.
"""
import json
import uuid
from unittest.mock import patch

from django.conf import settings
from django.core.cache import caches
from django.test import override_settings

from api.tests_edop_client import AREA, FakeTransport
from places.models import PlaceLink
from places.tests_enrichment_views import _PublicFixture, honest_fetch
from places.locus_recipe import retrieval_from_search_body
from search.tests_locus import GATEWAY, PARAMS, POST, SIMPLE, FakeGateway, token

LOCMEM = {**settings.CACHES, "default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache",
                                         "LOCATION": "atlas-public-pages"}}
HUGE = 10 ** 9
ROOMY = {kind: (HUGE, HUGE) for kind in ("search", "place", "boundaries", "geometry", "periods", "record",
                                         "locus", "concordance", "gloss", "environment", "edops", "wikidata")}
REPORT = 'data-whg-modal="/contact_modal/"'
HIT = {"namespace": "gn", "temporal_range": [1600, 1700], "ccodes": ["GB"]}
MEMBERS = [
    dict(HIT, place_id="gn:100", title="Gateway Town", repr_point=[0.2, 51.4]),
    dict(HIT, place_id="emb:7", title="Embargoed Town", namespace="emb", repr_point=[0.5, 51.6]),
]
RELATED = {"public": True, "status": "ok", "items": []}


class _Base(_PublicFixture):
    def setUp(self):
        super().setUp()
        self.assertTrue(self.beta.can_access_beta)
        self.assertFalse(self.plain.can_access_beta)
        # The throttles count in real caches shared between tests and runs.
        self.address = f"test-{uuid.uuid4().hex}"
        self.client.defaults["HTTP_X_REAL_IP"] = self.address
        self.client.defaults["REMOTE_ADDR"] = f"10.{uuid.uuid4().int % 250}.{uuid.uuid4().int % 250}.9"
        p = patch("api.crc_client.crc_clustering_params", return_value=(dict(PARAMS), None))
        p.start()
        self.addCleanup(p.stop)

    def as_(self, user):
        self.client.logout()
        if user is not None:
            self.client.force_login(user)

    def get(self, path, user=None, transport=None, **extra):
        self.as_(user)
        with patch("api.edop_client._requests_transport", side_effect=transport or FakeTransport(AREA)), \
                patch("api.crc_client.crc_fetch_places", side_effect=honest_fetch):
            return self.client.get(path, **extra)

    def post(self, path, body, user=None, transport=None):
        self.as_(user)
        with patch("api.edop_client._requests_transport", side_effect=transport or FakeTransport(AREA)), \
                patch("api.crc_client.crc_fetch_places", side_effect=honest_fetch):
            return self.client.post(path, json.dumps(body), content_type="application/json")

    def record(self, pk, suffix=""):
        return f"/atlas/place/{pk}/{suffix}"

    def public_users(self):
        return (None, self.plain)


@override_settings(CACHES=LOCMEM, EDOP_ENABLED=True, V4_LANDING_ENABLED=False, ATLAS_PUBLIC=False,
                   CRC_GATEWAY_URL=GATEWAY, ATLAS_PUBLIC_RATES=ROOMY)
class SwitchOffTests(_Base):
    def test_pages_and_everything_they_load_stay_beta_only(self):
        edops = FakeTransport(AREA)
        locus = f"/atlas/locus/?r={token()}"
        pk = self.A.pk
        for user, record_status, locus_status in ((None, 302, 302), (self.plain, 404, 404)):
            self.assertEqual(self.get(self.record(pk), user).status_code, record_status)
            self.assertEqual(self.get(locus, user).status_code, locus_status)
            for suffix in ("concordance/", "gloss/", "environment/", "wikidata/people/", "wikidata/nearby/"):
                r = self.get(self.record(pk, suffix), user, transport=edops)
                self.assertEqual(r.status_code, 403, suffix)
            for path in ("resolve/", "gloss/", "environment/", "wikidata/people/"):
                r = self.post(f"/atlas/locus/{path}", {"members": MEMBERS, "r": token()}, user, transport=edops)
                self.assertEqual(r.status_code, 403, path)
        self.assertEqual(edops.calls, [])
        page = self.get(self.record(pk), self.beta)
        self.assertContains(page, "/wikidata/nearby/")
        self.assertContains(page, "beta preview")
        self.assertNotContains(page, REPORT + ' data-subject="Atlas test')
        self.assertContains(self.get(locus, self.beta), 'id="locus_about"')
        self.assertEqual(self.get(self.record(pk, "environment/"), self.beta, transport=edops).status_code, 200)
        self.assertEqual(len(edops.calls), 1)

    def test_menu_links_are_for_beta_only(self):
        for user in self.public_users():
            page = self.get("/licenses/", user)
            self.assertNotContains(page, 'href="/atlas/')
            self.assertContains(page, "navbar-expand-lg")
        page = self.get("/licenses/", self.beta)
        self.assertContains(page, 'href="/atlas/')
        self.assertContains(page, "navbar-expand-xl")

    def test_v4_alone_does_not_open_wikidata_or_the_locus_page(self):
        with override_settings(V4_LANDING_ENABLED=True):
            page = self.get(self.record(self.A.pk))
            self.assertEqual(page.status_code, 200)                       # v4's own rule, unchanged
            self.assertContains(page, 'id="record_gloss"')
            self.assertNotContains(page, "wikidata")
            self.assertEqual(self.get(self.record(self.A.pk, "wikidata/people/")).status_code, 403)
            self.assertEqual(self.get(f"/atlas/locus/?r={token()}").status_code, 302)
            self.assertEqual(self.post("/atlas/locus/gloss/", {"members": MEMBERS}).status_code, 403)
        self.assertContains(self.get(self.record(self.A.pk), self.beta), "wikidata")


@override_settings(CACHES=LOCMEM, EDOP_ENABLED=True, V4_LANDING_ENABLED=False, ATLAS_PUBLIC=True,
                   CRC_GATEWAY_URL=GATEWAY, ATLAS_PUBLIC_RATES=ROOMY)
class RecordPublicTests(_Base):
    def test_page_for_signed_out_and_non_beta(self):
        from places.v4_landing import linking_open_to, v4_landing_enabled
        for user in self.public_users():
            page = self.get(self.record(self.A.pk), user)
            self.assertEqual(page.status_code, 200)
            for wanted in ('id="record_gloss"', 'id="record_environment"', "/wikidata/nearby/",
                           "/wikidata/people/", "test version", REPORT, 'id="record_public_links"'):
                self.assertContains(page, wanted)
            for unwanted in ("beta preview", "Sign in</a> to dispute", "may dispute it",
                             'id="atlas-report-snag"', 'rel="canonical"'):
                self.assertNotContains(page, unwanted)
            self.assertContains(page, 'href="/atlas/')                      # menu
        beta = self.get(self.record(self.A.pk), self.beta)
        self.assertContains(beta, "beta preview")
        self.assertContains(beta, 'id="atlas-report-snag"')
        self.assertContains(beta, "may dispute it")
        self.assertNotContains(beta, "Test version.</strong>")
        # nothing else of v4 comes with the switch
        self.assertFalse(v4_landing_enabled())
        self.assertFalse(linking_open_to(self.plain))

    def test_private_and_embargoed_records_are_404(self):
        for user in self.public_users():
            for place in (self.Priv, self.EmbRec):
                for suffix in ("", "concordance/", "gloss/", "environment/", "wikidata/people/"):
                    r = self.get(self.record(place.pk, suffix), user)
                    self.assertEqual(r.status_code, 404, (place.title, suffix))
            self.assertEqual(self.get(self.record(self.A.pk), user).status_code, 200)
        self.assertEqual(self.get(self.record(self.Priv.pk), self.beta).status_code, 200)   # its owner

    def test_sections_answer_and_nothing_hidden_is_shown_or_sent(self):
        for user in self.public_users():
            caches["default"].clear()
            for suffix in ("concordance/", "gloss/"):
                r = self.get(self.record(self.A.pk, suffix), user)
                self.assertEqual(r.status_code, 200, r.content)
                blob = r.content.decode()
                self.assertIn("gn:100", blob)
                for secret in self.SECRET:
                    self.assertNotIn(secret, blob, suffix)
            edops = FakeTransport(AREA)
            r = self.get(self.record(self.A.pk, "environment/"), user, transport=edops)
            self.assertEqual(r.status_code, 200, r.content)
            self.assertTrue(edops.calls)
            for xy in self.SECRET_XY:
                self.assertNotIn(f"{xy[0]} {xy[1]}", json.dumps(edops.calls))
            with patch("places.wikidata_related.fetch_related", return_value=dict(RELATED)) as asked:
                r = self.get(self.record(self.A.pk, "wikidata/people/"), user)
            self.assertEqual(r.status_code, 200, r.content)
            self.assertEqual(asked.call_count, 1)
        caches["default"].clear()
        beta = self.get(self.record(self.A.pk, "concordance/"), self.beta).content.decode()
        self.assertIn("emb:7", beta)

    def test_links_into_hidden_sources_are_not_listed_to_the_public(self):
        PlaceLink.objects.create(place=self.A, jsonb={"type": "closeMatch", "identifier": "emb:99"})
        for user in self.public_users():
            page = self.get(self.record(self.A.pk), user)
            self.assertContains(page, "gn:100")
            self.assertNotContains(page, "emb:99")
        self.assertContains(self.get(self.record(self.A.pk), self.beta), "emb:99")


@override_settings(CACHES=LOCMEM, EDOP_ENABLED=True, V4_LANDING_ENABLED=False, ATLAS_PUBLIC=True,
                   CRC_GATEWAY_URL=GATEWAY, ATLAS_PUBLIC_RATES=ROOMY)
class LocusPublicTests(_Base):
    def resolve(self, tok, user=None, gateway=None):
        gateway = gateway or FakeGateway()
        with patch(POST, side_effect=gateway):
            return self.post("/atlas/locus/resolve/", {"r": tok}, user), gateway

    def test_page(self):
        for user in self.public_users():
            page = self.get(f"/atlas/locus/?r={token()}", user)
            self.assertEqual(page.status_code, 200)
            for wanted in ('id="locus_about"', 'id="locus_environment_slot"', "test version", REPORT):
                self.assertContains(page, wanted)
            bad = self.get("/atlas/locus/?r=nonsense", user)
            self.assertContains(bad, REPORT, status_code=400)
        page = self.get(f"/atlas/locus/?r={token()}", self.beta)
        self.assertContains(page, 'id="locus_about"')
        self.assertNotContains(page, "Test version.</strong>")

    def test_resolve_answers_like_beta(self):
        retrieval = dict(SIMPLE, namespaces=["gn"])
        for user in (None, self.plain, self.beta):
            r, gateway = self.resolve(token(retrieval), user)
            self.assertEqual(r.status_code, 200, r.content)
            self.assertEqual([h["place_id"] for h in r.json()["hits"]], ["gn:1", "wd:Q64", "gn:2"])
            self.assertEqual(gateway.bodies[-1]["namespaces"], ["gn"])
            self.assertIn("record_urls", r.json())
            self.assertIn("recipe", r.json())

    def test_authority_members_link_to_the_sources_own_page(self):
        from api.models import GazetteerRegistryEntry
        from search.views import _record_urls_for_hits
        GazetteerRegistryEntry.objects.update_or_create(
            id="gn", defaults={"namespace": "gn", "web_item": "https://www.geonames.org/<id>"})
        urls = _record_urls_for_hits([{"place_id": p} for p in ("gn:12", "osm:n5", "ohm:r7", "po:x y")])
        self.assertEqual(urls, {
            "gn:12": "https://www.geonames.org/12",
            "osm:n5": "https://www.openstreetmap.org/node/5",
            "ohm:r7": "https://www.openhistoricalmap.org/relation/7",
            "po:x y": "/atlas/?place=po%3Ax%20y",   # no per-item page at the source
        })

    def test_search_echo_is_what_was_asked_so_a_locus_link_can_be_made(self):
        # Narrowed to a source list naming datasets: the gateway gets it, the echo does not.
        from datasets.models import Dataset
        # A real dataset: a pk with no row is withheld.
        source = f"whg:{Dataset.objects.get(label='pe325_a').pk}"
        narrowed = patch("search.views._visible_dataset_scope", return_value=[source])
        for user in self.public_users():
            for asked in ({}, {"namespaces": ["gn", "whg"]}):
                gateway = FakeGateway()
                with narrowed, patch(POST, side_effect=gateway):
                    r = self.post("/atlas/search/", {"qstr": "Berlin", "mode": "fuzzy", **asked}, user)
                self.assertEqual(r.status_code, 200, r.content)
                self.assertIn(source, gateway.bodies[-1]["namespaces"])
                echo = r.json()["request"]
                self.assertEqual(echo.get("namespaces"), asked.get("namespaces"))
                self.assertEqual(echo["query"], "Berlin")
                retrieval_from_search_body(echo)  # raises if a recipe cannot hold it

    def test_resolve_narrows_for_the_public_without_calling_it_drift(self):
        both = token(dict(SIMPLE, namespaces=["emb", "gn"], size=5000))
        for user in self.public_users():
            r, gateway = self.resolve(both, user)
            self.assertEqual(r.status_code, 200, r.content)
            self.assertEqual(gateway.bodies[-1]["namespaces"], ["gn"])
            self.assertEqual(gateway.bodies[-1]["size"], 500)
        r, gateway = self.resolve(both, self.beta)
        self.assertEqual(r.status_code, 200, r.content)
        self.assertEqual(sorted(gateway.bodies[-1]["namespaces"]), ["emb", "gn"])
        only = token(dict(SIMPLE, namespaces=["emb"]))
        r, gateway = self.resolve(only)
        self.assertEqual((r.status_code, r.json()["hits"], gateway.bodies), (200, [], []))
        self.assertIn("recipe", r.json())
        r, gateway = self.resolve(only, self.beta)
        self.assertTrue(r.json()["hits"])

    def test_posted_members_follow_the_anonymous_rule(self):
        for user in self.public_users():
            caches["default"].clear()
            edops = FakeTransport(AREA)
            gloss = self.post("/atlas/locus/gloss/", {"members": MEMBERS}, user)
            self.assertEqual(gloss.status_code, 200, gloss.content)
            self.assertEqual([m["key"] for m in gloss.json()["members"]], ["gn:100"])
            env = self.post("/atlas/locus/environment/", {"members": MEMBERS}, user, transport=edops)
            self.assertEqual(env.status_code, 200, env.content)
            self.assertNotIn("Embargoed", env.content.decode())
            self.assertTrue(edops.calls)
            self.assertNotIn("51.6", json.dumps(edops.calls))
            with patch("places.wikidata_related.fetch_related", return_value=dict(RELATED)) as asked:
                r = self.post("/atlas/locus/wikidata/people/", {"members": MEMBERS}, user)
            self.assertEqual((r.status_code, asked.call_count), (200, 1), r.content)
        gloss = self.post("/atlas/locus/gloss/", {"members": MEMBERS}, self.beta)
        self.assertEqual(len(gloss.json()["members"]), 2)


@override_settings(CACHES=LOCMEM, EDOP_ENABLED=True, V4_LANDING_ENABLED=False, ATLAS_PUBLIC=True,
                   CRC_GATEWAY_URL=GATEWAY, ATLAS_PUBLIC_RATES=ROOMY)
class ThrottleTests(_Base):
    def twice(self, kind, call):
        """With a budget of one: (first, second) for a public caller, both for beta."""
        rates = {**ROOMY, kind: (1, HUGE)}
        with override_settings(ATLAS_PUBLIC_RATES=rates):
            public = [call(None).status_code for _ in range(2)]
            beta = [call(self.beta).status_code for _ in range(2)]
        self.assertEqual((public, beta), ([200, 429], [200, 200]), kind)

    def test_every_opened_endpoint_is_throttled_for_the_public_only(self):
        pk = self.A.pk
        members = {"members": MEMBERS}

        def asked(path, body=None):
            def call(user):
                self.address = self.client.defaults["HTTP_X_REAL_IP"]
                with patch(POST, side_effect=FakeGateway()), \
                        patch("places.wikidata_related.fetch_related", return_value=dict(RELATED)):
                    return self.get(path, user) if body is None else self.post(path, body, user)
            return call

        for kind, path, body in (
                ("record", self.record(pk), None),
                ("concordance", self.record(pk, "concordance/"), None),
                ("gloss", self.record(pk, "gloss/"), None),
                ("environment", self.record(pk, "environment/"), None),
                ("edops", self.record(pk, "environment/"), None),
                ("wikidata", self.record(pk, "wikidata/people/"), None),
                ("locus", f"/atlas/locus/?r={token()}", None),
                ("search", "/atlas/locus/resolve/", {"r": token()}),
                ("gloss", "/atlas/locus/gloss/", members),
                ("environment", "/atlas/locus/environment/", members),
                ("edops", "/atlas/locus/environment/", members),
                ("wikidata", "/atlas/locus/wikidata/people/", members)):
            self.client.defaults["HTTP_X_REAL_IP"] = f"t-{uuid.uuid4().hex}"
            with self.subTest(kind=kind, path=path):
                self.twice(kind, asked(path, body))

    def test_a_spent_edops_budget_sends_nothing(self):
        edops = FakeTransport(AREA)
        with override_settings(ATLAS_PUBLIC_RATES={**ROOMY, "edops": (1, HUGE)}):
            self.assertEqual(self.get(self.record(self.A.pk, "environment/"), transport=edops).status_code, 200)
            caches["default"].clear()                     # so a second answer would have to ask again
            edops.calls.clear()
            r = self.get(self.record(self.A.pk, "environment/"), transport=edops)
            self.assertEqual((r.status_code, edops.calls), (429, []))
            r = self.get(self.record(self.A.pk, "environment/"), self.beta, transport=edops)
        self.assertEqual((r.status_code, len(edops.calls)), (200, 1))

    def test_outside_service_slot(self):
        from search.atlas_access import PUBLIC_MAX_OUTSIDE, public_slot
        held = [public_slot(outside=True) for _ in range(PUBLIC_MAX_OUTSIDE)]
        for slot in held:
            self.assertIsNone(slot.__enter__())
        try:
            self.assertEqual(self.get(self.record(self.A.pk, "environment/")).status_code, 429)
            self.assertEqual(self.get(self.record(self.A.pk, "gloss/")).status_code, 200)
            self.assertEqual(self.get(self.record(self.A.pk, "environment/"), self.beta).status_code, 200)
        finally:
            for slot in held:
                slot.__exit__(None, None, None)
        self.assertEqual(self.get(self.record(self.A.pk, "environment/")).status_code, 200)


class RecordLinkTests(_Base):
    """``record_url`` for the public Atlas's links to the Record page."""

    def urls(self, user):
        from search.views import _add_hit_record_urls
        from django.contrib.auth.models import AnonymousUser
        data = {"hits": [{"place_id": f"whg:{self.A.dataset.pk}:{self.A.src_id}", "namespace": "whg"},
                         {"place_id": f"whg:{self.Priv.dataset.pk}:{self.Priv.src_id}", "namespace": "whg"}]}
        _add_hit_record_urls(data, user or AnonymousUser())
        return [h.get("record_url") for h in data["hits"]]

    def popup(self, place, user=None):
        self.as_(user)
        return self.client.get(f"/entity/place:whg:{place.dataset.pk}:{place.src_id}/api",
                               {"variant": "popup"}, HTTP_X_CSRFTOKEN="test")

    def test_links_follow_the_switch_and_visibility(self):
        mine = f"/atlas/place/{self.A.pk}/"
        for on in (False, True):
            with override_settings(ATLAS_PUBLIC=on):
                for user in self.public_users():
                    self.assertEqual(self.urls(user), [mine if on else None, None])
                    shown = self.popup(self.A, user)
                    self.assertEqual(shown.status_code, 200, shown.content)
                    self.assertEqual(shown.json().get("record_url"), mine if on else None)
                    self.assertNotIn("record_url", self.popup(self.Priv, user).content.decode())
                self.assertEqual(self.urls(self.beta)[0], mine)
                self.assertEqual(self.popup(self.A, self.beta).json().get("record_url"), mine)


class AtlasNoteTests(_Base):
    def test_note_and_menu_follow_the_switch_and_the_viewer(self):
        badge = 'id="atlas_test_badge"'
        for on in (False, True):
            with override_settings(ATLAS_PUBLIC=on):
                for user in self.public_users():
                    page = self.get("/atlas/", user)
                    (self.assertContains if on else self.assertNotContains)(page, badge)
                    (self.assertContains if on else self.assertNotContains)(page, "panel=gazetteers")
                    self.assertContains(page, 'id="atlas_welcome"')
                    self.assertNotContains(page, 'id="atlas-report-snag"')
                page = self.get("/atlas/", self.beta)
                self.assertNotContains(page, badge)
                self.assertContains(page, "panel=gazetteers")
                self.assertContains(page, 'id="atlas-report-snag"')

    def test_the_report_route_opens_signed_out(self):
        r = self.get("/contact_modal/")
        self.assertContains(r, "cf-turnstile")
