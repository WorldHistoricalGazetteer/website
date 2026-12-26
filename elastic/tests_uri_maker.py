"""A dataset with no ``uri_base`` can still be indexed."""
from types import SimpleNamespace
from unittest.mock import patch

from django.test import SimpleTestCase

from elastic.es_utils import uriMaker


class UriMakerTests(SimpleTestCase):

    def _uri(self, uri_base):
        place = SimpleNamespace(id=7, src_id='abc', dataset=SimpleNamespace(id=1))
        with patch('django.shortcuts.get_object_or_404', return_value=SimpleNamespace(uri_base=uri_base)):
            return uriMaker(place)

    def test_missing_base_falls_back_to_the_source_id(self):
        self.assertEqual(self._uri(None), 'abc')

    def test_bases_are_unchanged(self):
        self.assertEqual(self._uri('https://example.org/'), 'https://example.org/abc')
        self.assertEqual(self._uri('https://whgazetteer.org/api/db/?id='), 'https://whgazetteer.org/api/db/?id=7')
