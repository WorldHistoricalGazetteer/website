"""Every form an AAT type identifier takes comes out as ``aat:<id>`` (place#184, place#305)."""
from django.test import SimpleTestCase

from api.reconcile_helpers import place_types
from datasets.candidates import type_sanity


class PlaceTypeIdentifierTests(SimpleTestCase):

    def test_bare_prefixed_and_uri_forms(self):
        for given in ("300008347", "aat:300008347", "http://vocab.getty.edu/aat/300008347"):
            self.assertEqual(place_types({"types": [{"identifier": given, "label": "town"}]}),
                             [{"identifier": "aat:300008347", "label": "town"}])


class TypeSanityIdentifierTests(SimpleTestCase):
    """The non-place check reads a Wikidata type as a bare code or a URI (place#305)."""

    def test_denied_type_in_either_form(self):
        rules = {"settlement_fclasses": ["P"], "wd": {"deny_qids": ["Q23397"], "keep_qids": []}}
        for given in ("Q23397", "http://www.wikidata.org/entity/Q23397"):
            hit = {"place_id": "wd:Q1", "types": [{"identifier": given}]}
            self.assertEqual(type_sanity(hit, ["P"], rules=rules), (False, "wd:Q23397"))
