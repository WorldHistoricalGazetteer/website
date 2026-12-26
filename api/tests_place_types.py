"""Every form an AAT type identifier takes comes out as ``aat:<id>`` (place#184, place#305)."""
from django.test import SimpleTestCase

from api.reconcile_helpers import place_types


class PlaceTypeIdentifierTests(SimpleTestCase):

    def test_bare_prefixed_and_uri_forms(self):
        for given in ("300008347", "aat:300008347", "http://vocab.getty.edu/aat/300008347"):
            self.assertEqual(place_types({"types": [{"identifier": given, "label": "town"}]}),
                             [{"identifier": "aat:300008347", "label": "town"}])
