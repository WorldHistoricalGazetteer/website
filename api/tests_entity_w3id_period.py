"""Follow-up to place#307: a period's LPF ``@id`` (and its ``broader`` link) is the
w3id IRI ``https://w3id.org/whg/id/period:<id>``, not ``https://whgazetteer.org/period/<id>``,
which was never a route.

Run locally (never in a prod container):

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 \\
        venv312/bin/python manage.py test api.tests_entity_w3id_period --settings=whg.settings_localtest

The IRI must resolve: w3id's generic ``id/(.+)`` rule sends it to ``/entity/period:<id>/``
(HTML) and ``/entity/period:<id>/api`` (JSON-LD), so both are exercised here for a signed-in
caller. Anonymous callers resolve periods too (owner decision 2026-11-29).
"""
from django.contrib.auth import get_user_model
from django.test import SimpleTestCase, TestCase
from django.urls import Resolver404, resolve

from api.serializers_api import PeriodFeatureSerializer
from api.views_entity import w3id_period_iri, w3id_place_iri
from periods.models import Authority, Period

BASE = "https://w3id.org/whg/id/period:"


class W3idPeriodIriTests(SimpleTestCase):

    def test_period_iri(self):
        self.assertEqual(w3id_period_iri("p0f65r2qmh2"), BASE + "p0f65r2qmh2")

    def test_prefix_not_doubled(self):
        self.assertEqual(w3id_period_iri("period:p0f65r2qmh2"), BASE + "p0f65r2qmh2")

    def test_place_helper_unchanged(self):
        self.assertEqual(w3id_place_iri("gn:1"), "https://w3id.org/whg/id/place:gn:1")
        self.assertEqual(w3id_place_iri("place:gn:1"), "https://w3id.org/whg/id/place:gn:1")

    def test_old_form_was_never_a_route(self):
        # Presence beside the absence: the entity route the IRI resolves to does exist.
        self.assertEqual(resolve("/entity/period:p0f65r2qmh2/api").url_name, "entity-api")
        with self.assertRaises(Resolver404):
            resolve("/period/p0f65r2qmh2")


class PeriodEntityW3idTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        auth = Authority.objects.create(id="p0f65r2")
        cls.broader = Period.objects.create(id="p0f65r2aaaa", authority=auth, chrononym="Bronze Age")
        cls.period = Period.objects.create(id="p0f65r2qmh2", authority=auth,
                                           chrononym="Early Bronze", broader="p0f65r2aaaa")
        cls.user = get_user_model().objects.create_user(
            username="p307_period", email="p307_period@example.org", password="pw",
            given_name="P", surname="Period")

    def test_serializer_id_and_broader(self):
        f = PeriodFeatureSerializer(self.period).data
        self.assertEqual(f["@id"], BASE + "p0f65r2qmh2")
        self.assertIn({"type": "seeAlso", "identifier": BASE + "p0f65r2aaaa"}, f["links"])
        self.assertNotIn("whgazetteer.org/period/", str(f))

    def test_iri_resolves_for_signed_in_client(self):
        self.client.force_login(self.user)
        r = self.client.get("/entity/period:p0f65r2qmh2/api", HTTP_ACCEPT="application/ld+json")
        self.assertEqual(r.status_code, 200, r.content[:300])
        self.assertEqual(r.json()["@id"], BASE + "p0f65r2qmh2")
        self.assertEqual(r.json()["properties"]["title"], "Early Bronze")
        # The broader link's IRI resolves too.
        r = self.client.get("/entity/period:p0f65r2aaaa/api", HTTP_ACCEPT="application/ld+json")
        self.assertEqual((r.status_code, r.json()["@id"]), (200, BASE + "p0f65r2aaaa"))
        # HTML arm: the detail route redirects to PeriodO.
        r = self.client.get("/entity/period:p0f65r2qmh2/", HTTP_ACCEPT="text/html")
        self.assertEqual((r.status_code, r["Location"]),
                         (302, "http://n2t.net/ark:/99152/p0f65r2qmh2"))
        # A missing period is a 404, not a 200.
        r = self.client.get("/entity/period:p0nope/api", HTTP_ACCEPT="application/ld+json")
        self.assertEqual(r.status_code, 404)

    def test_anonymous_resolves_periods(self):
        """Periods are public data (period_public_queryset), so the w3id IRI resolves for
        anonymous clients (place#307, owner decision 2026-11-29). Other non-place object
        types stay 401."""
        self.client.logout()
        r = self.client.get("/entity/period:p0f65r2aaaa/api", HTTP_ACCEPT="application/ld+json")
        self.assertEqual((r.status_code, r.json()["@id"]), (200, BASE + "p0f65r2aaaa"))
        r = self.client.get("/entity/period:p0f65r2qmh2/", HTTP_ACCEPT="text/html")
        self.assertEqual(r.status_code, 302)
        r = self.client.get("/entity/period:p0nope/api", HTTP_ACCEPT="application/ld+json")
        self.assertEqual(r.status_code, 404)
        for url in ("/entity/dataset:1/api", "/entity/collection:1/api"):
            r = self.client.get(url, HTTP_ACCEPT="application/ld+json")
            self.assertEqual(r.status_code, 401, url)
