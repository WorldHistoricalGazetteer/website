"""An unrestricted reconcile query credits every source searched, not only those that matched
(place#403). The gateway echoes `namespaces_searched: []` for such a request."""
from unittest.mock import patch

from django.test import TestCase

from api.dataset_access import _NOTHING_HIDDEN
from api.models import GazetteerRegistryEntry
from api.reconcile import normalise_query_params, reconcile_place_es


def _run(params, **meta_updates):
    def _fake(normalised_query, user=None, namespaces=None, meta=None):
        meta.update(meta_updates)
        return []

    with patch('api.reconcile.crc_reconcile_search', _fake), \
            patch('api.reconcile.es_search', return_value=[]), \
            patch('api.reconcile.hidden_datasets', return_value=_NOTHING_HIDDEN):
        return reconcile_place_es(normalise_query_params(dict(query='Kent', **params)))


class UnrestrictedNamespacesSearchedTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        GazetteerRegistryEntry.objects.all().delete()  # migrations seed some authorities
        rows = [('gn', 'authority', 'published', 10), ('gb', 'authority', 'published', 10),
                ('ukhc', 'authority', 'published', 10), ('empty', 'authority', 'published', 0),
                ('unrel', 'authority', 'pending', 10), ('secret', 'authority', 'embargoed', 10),
                ('whg:7', 'dataset', 'published', 10)]
        for pk, entry_class, status, count in rows:
            GazetteerRegistryEntry.objects.create(
                id=pk, name=pk, namespace=pk.split(':')[0], entry_class=entry_class,
                status=status, record_count=count)

    def test_every_searched_source_is_named_and_credited(self):
        res = _run({}, namespaces_searched=[], namespaces_excluded=['gb'])
        self.assertEqual(res['namespaces_searched'], ['gn', 'ukhc', 'whg'])

    def test_a_failed_gateway_claims_nothing_from_the_registry(self):
        res = _run({}, error='timeout')
        self.assertEqual(res.get('namespaces_searched'), ['whg'])

    def test_a_restricted_request_is_not_widened(self):
        res = _run({'namespaces': 'ukhc'}, namespaces_searched=['ukhc'])
        self.assertEqual(res['namespaces_searched'], ['ukhc'])

    def test_an_older_gateway_that_echoes_nothing_is_not_guessed_at(self):
        res = _run({})
        self.assertEqual(res['namespaces_searched'], ['whg'])
