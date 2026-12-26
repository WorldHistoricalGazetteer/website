"""The Analytics coverage panel arranges the gateway's index counts (place#179)."""
from unittest.mock import patch

from django.core.cache import cache
from django.template.loader import render_to_string
from django.contrib.auth.models import AnonymousUser
from django.test import RequestFactory, SimpleTestCase, TestCase, override_settings

from main.coverage import summarise

PAYLOAD = {
    'status': 'ready', 'generated_at': '2026-12-26T10:00:00Z', 'stale': False,
    'mode': 'evidence', 'mode_definition': 'Possibly alive, from dated evidence.',
    'periods': [{'key': 'c1', 'from': -100, 'to': 0}, {'key': 'c19', 'from': 1801, 'to': 1900}],
    'datasets': [
        {'dataset_id': 'whg:1', 'namespace': 'whg', 'total': 10, 'undated': 4,
         'periods': {'c19': 6},
         'countries': {'GB': {'total': 7, 'undated': 1, 'periods': {'c19': 6}},
                       'FR': {'total': 2, 'periods': {'c19': 2}}},
         'uncoded': {'total': 3}},
        {'dataset_id': 'whg:99', 'namespace': 'whg', 'total': 500, 'countries': {'US': {'total': 500}}},
        {'dataset_id': 'gn', 'namespace': 'gn', 'total': 100, 'undated': 100, 'countries': {}},
    ],
}
REGIONS = [('Northern Europe', ['GB']), ('Western Europe', ['FR']), ('Northern America', ['US'])]
COUNTRY_REGION = {c: label for label, codes in REGIONS for c in codes}


def _summary():
    return summarise(PAYLOAD, {'whg:1': 'One', 'whg:2': 'Two'}, {'GB': 200_000, 'US': 9_000_000},
                     {'GB': 'United Kingdom'}, COUNTRY_REGION, REGIONS)


class SummariseTests(SimpleTestCase):

    def test_only_public_contributed_datasets_are_counted(self):
        s = _summary()
        self.assertEqual((s['records'], s['no_country'], s['undated']), (10, 3, 4))
        self.assertEqual(s['country_records'], {'GB': 7, 'FR': 2})

    def test_a_public_dataset_missing_from_the_index_is_named_not_zeroed(self):
        s = _summary()
        self.assertEqual((s['datasets'], s['datasets_indexed'], s['not_indexed']), (2, 1, ['Two']))

    def test_region_by_period(self):
        by_label = {r['label']: r for r in _summary()['regions']}
        self.assertEqual(by_label['Northern Europe']['cells'], [0, 6])
        self.assertEqual(by_label['Northern Europe']['undated'], 1)
        self.assertEqual(by_label['Northern America']['records'], 0)

    def test_periods_and_undated_are_separate_buckets(self):
        h = _summary()['histogram']
        self.assertEqual([(r['label'], r['records']) for r in h],
                         [('100 BCE–0', 0), ('1801–1900', 6), ('Undated', 4)])

    def test_baseline_holds_reference_sources_only(self):
        self.assertEqual([b['name'] for b in _summary()['baseline']], ['gn'])
        self.assertEqual([(b['name'], b['records']) for b in _summary()['by_dataset']], [('One', 10)])


@override_settings(CACHES={'default': {'BACKEND': 'django.core.cache.backends.locmem.LocMemCache'}})
class CoveragePanelStateTests(TestCase):

    def test_computing_is_not_cached_and_has_no_figures(self):
        from main.views import _coverage_panel
        cache.clear()
        with patch('api.crc_client.crc_coverage', return_value=(None, 'computing')):
            self.assertEqual(_coverage_panel(None), (None, 'computing'))
        with patch('api.crc_client.crc_coverage', return_value=(PAYLOAD, 'ready')):
            data, state = _coverage_panel(None)
        self.assertEqual(state, 'ready')
        self.assertIsNotNone(data)

    def test_panel_renders(self):
        request = RequestFactory().get('/dashboard_admin/analytics/')
        request.user = AnonymousUser()
        html = render_to_string('main/plausible_analyser.html', {'coverage': _summary()}, request=request)
        self.assertIn('Region by period', html)
        self.assertIn('not in the search index', html)
