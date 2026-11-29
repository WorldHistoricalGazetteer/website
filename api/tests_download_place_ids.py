"""place#307 follow-up: a PLACE in the LPF downloads is identified by its w3id IRI.

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 \\
        venv312/bin/python manage.py test api.tests_download_place_ids --settings=whg.settings_localtest

The streaming download keeps its top-level ``"id"`` (re-upload reads it as src_id) and gains
``properties.iri``. The Celery dataset download emitted ``/api/db/?id=<pk>`` (the
deprecated v3 API) for datasets on WHG's default uri_base. A contributor's own uri_base
is kept: those are their identifiers, not ours.
"""
import json
import zlib
from types import SimpleNamespace
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import RequestFactory, SimpleTestCase, TestCase

from collection.models import Collection, CollPlace
from datasets.models import Dataset
from places.models import Place, PlaceName
from utils.tasks import _download_place_iri

BASE = "https://w3id.org/whg/id/place:"


class StreamingLpfPlaceIdTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.owner = get_user_model().objects.create_user(
            username="dl307", email="dl307@example.org", password="pw",
            given_name="D", surname="L")
        with patch("datasets.signals.doi"):
            cls.ds = Dataset.objects.create(
                owner=cls.owner, label="dl307_ds", title="DL 307", description="D",
                creator="A Contributor", public=True, ds_status="indexed",
                uri_base="https://example.org/places/")
        cls.p = Place.objects.create(title="Placeville", src_id="abc", dataset=cls.ds, ccodes=["GB"])
        cls.nosrc = Place.objects.create(title="Nosrc", src_id="", dataset=cls.ds, ccodes=["GB"])
        for p in (cls.p, cls.nosrc):
            PlaceName.objects.create(place=p, toponym=p.title, jsonb={"toponym": p.title})
        cls.coll = Collection.objects.create(owner=cls.owner, title="C", collection_class="place",
                                             status="sandbox", keywords=["k"])
        CollPlace.objects.create(collection=cls.coll, place=cls.p, sequence=0)

    def stream(self, obj_type, obj, filetype="lpf"):
        from api.download_file import stream_live
        req = RequestFactory().get("/")
        req.user = self.owner
        raw = b"".join(stream_live(obj_type, obj, req, filetype=filetype))
        return zlib.decompressobj(31).decompress(raw).decode()

    def features(self, obj_type, obj):
        return {f["properties"]["title"]: f for f in json.loads(self.stream(obj_type, obj))["features"]}

    def test_dataset_download_ids_places_by_w3id(self):
        feats = self.features("dataset", self.ds)
        self.assertEqual(set(feats), {"Placeville", "Nosrc"})              # both were emitted
        f = feats["Placeville"]
        self.assertEqual(f["properties"]["iri"], f"{BASE}whg:{self.ds.id}:abc")
        self.assertEqual(f["id"], self.p.pk)                                # unchanged: re-upload reads it
        self.assertNotIn("@id", f)
        self.assertEqual(f["properties"]["src_id"], "abc")                  # contributor's own id, as loaded
        self.assertEqual(feats["Nosrc"]["properties"]["iri"], f"{BASE}whg:{self.nosrc.pk}")

    def test_collection_download_ids_places_by_w3id(self):
        feats = self.features("collection", self.coll)
        self.assertEqual(list(feats), ["Placeville"])
        self.assertEqual(feats["Placeville"]["properties"]["iri"], f"{BASE}whg:{self.ds.id}:abc")
        self.assertEqual(feats["Placeville"]["id"], self.p.pk)

    def test_never_a_served_url(self):
        for f in self.features("dataset", self.ds).values():
            iri = f["properties"]["iri"]
            self.assertTrue(iri.startswith(BASE), iri)
            self.assertNotIn("/entity/", iri)
            self.assertNotIn("/api/", iri)


class CeleryLpfPlaceIdTests(SimpleTestCase):
    def ds(self, uri_base):
        return SimpleNamespace(id=12, uri_base=uri_base)

    def place(self, src_id="abc"):
        return SimpleNamespace(id=9, src_id=src_id)

    def test_whg_default_uri_base_becomes_w3id(self):
        self.assertEqual(_download_place_iri(self.ds("https://whgazetteer.org/api/db/?id="), self.place()),
                         BASE + "whg:12:abc")

    def test_contributors_own_uri_base_is_kept(self):
        self.assertEqual(_download_place_iri(self.ds("https://example.org/places/"), self.place()),
                         "https://example.org/places/abc")

    def test_no_uri_base_or_src_id_falls_back_to_w3id(self):
        self.assertEqual(_download_place_iri(self.ds(None), self.place()), BASE + "whg:12:abc")
        self.assertEqual(_download_place_iri(self.ds("https://example.org/places/"), self.place("")),
                         BASE + "whg:9")
