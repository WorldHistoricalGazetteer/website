"""place#307: the LPF ``@id`` of a place is its w3id IRI, not the /entity/.../api URL."""
from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from api.views_entity import (_crc_place_to_lpf, _legacy_place_to_lpf,
                              w3id_place_iri)

BASE = "https://w3id.org/whg/id/place:"


class W3idIdTests(SimpleTestCase):
    def setUp(self):
        self.request = APIRequestFactory().get("/entity/place:gn:2988507/api")

    def _crc(self, pid, request="yes"):
        return _crc_place_to_lpf({"place_id": pid, "title": "X"},
                                 request=self.request if request else None)

    def test_geonames(self):
        self.assertEqual(self._crc("gn:2988507")["@id"], BASE + "gn:2988507")

    def test_authority_clio(self):
        self.assertEqual(self._crc("clio:42")["@id"], BASE + "clio:42")

    def test_same_without_request(self):
        self.assertEqual(self._crc("gn:2988507", request=None)["@id"], BASE + "gn:2988507")

    def test_whg_pid(self):
        f = _legacy_place_to_lpf({"id": 9, "dataset_id": 12, "src_id": "abc", "title": "T"},
                                 request=self.request)
        self.assertEqual(f["@id"], BASE + "whg:12:abc")

    def test_whg_pid_fallback_to_pk(self):
        f = _legacy_place_to_lpf({"id": 9, "title": "T"}, request=self.request)
        self.assertEqual(f["@id"], BASE + "whg:9")

    def test_never_the_served_url(self):
        for f in (self._crc("gn:1"), _legacy_place_to_lpf({"id": 1}, request=self.request)):
            self.assertNotIn("/entity/", f["@id"])
            self.assertTrue(f["@id"].startswith(BASE))

    def test_prefix_not_doubled(self):
        self.assertEqual(w3id_place_iri("place:gn:1"), BASE + "gn:1")
