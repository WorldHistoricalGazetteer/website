"""PeriodO suggestions take their years from the record, not the label (place#366)."""
from unittest.mock import patch

from django.test import SimpleTestCase
from django.test.client import RequestFactory

from api.reconcile import PeriodSuggestView


def _hit(pid, title):
    return {'_source': {'place_id': f'po:{pid}', 'title': title, 'ccodes': ['GB']}, '_score': 1.0}


def _bounds(begin, end):
    return {'whg:temporal_objects': [{'str': '{"begin": %s, "end": %s}' % (begin, end)}]}


class PeriodSuggestYearsTests(SimpleTestCase):
    def _get(self, hits, extend):
        request = RequestFactory().get('/reconcile/periods/suggest', {'q': 'bronze'})
        with patch('api.reconcile.crc_reconcile_search', return_value=hits), \
                patch('api.reconcile.crc_extend', **extend) as ext, \
                patch.object(PeriodSuggestView, 'authentication_classes', []), \
                patch.object(PeriodSuggestView, 'throttle_classes', []):
            response = PeriodSuggestView.as_view()(request)
        import json
        return {r['id']: (r['start'], r['stop']) for r in json.loads(response.content)['result']}, ext

    def test_record_years_beat_a_misleading_label(self):
        got, _ = self._get(
            [_hit('a', 'Bronze Age Britain (ca. 2500 - ca. 800 BC/BCE)')],
            {'return_value': {'place:po:a': _bounds(-2499, -799)}})
        # PeriodO numbers years astronomically (-2499 is 2500 BC); the answer does not.
        self.assertEqual(got['place:po:a'], (-2500, -800))

    def test_the_whole_shortlist_is_asked_for_in_one_call(self):
        _, ext = self._get([_hit('a', 'A, 100-200'), _hit('b', 'B')], {'return_value': {}})
        self.assertEqual(ext.call_count, 1)
        self.assertEqual(sorted(ext.call_args.args[0]), ['place:po:a', 'place:po:b'])

    def test_label_years_remain_when_the_record_has_none(self):
        got, _ = self._get([_hit('a', 'Ming dynasty, 1368-1644')], {'return_value': {}})
        self.assertEqual(got['place:po:a'], (1368, 1644))

    def test_label_years_remain_when_the_extend_fails(self):
        got, _ = self._get([_hit('a', 'Ming dynasty, 1368-1644')], {'side_effect': RuntimeError('x')})
        self.assertEqual(got['place:po:a'], (1368, 1644))

    def test_a_one_sided_record_does_not_borrow_the_other_side_from_the_label(self):
        got, _ = self._get(
            [_hit('a', 'Odd (800 BC - AD 43)')],
            {'return_value': {'place:po:a': {'whg:temporal_objects': [{'str': '{"begin": 900}'}]}}})
        self.assertEqual(got['place:po:a'], (900, None))

    def test_year_zero_and_geological_record_years(self):
        got, _ = self._get([_hit('a', 'A'), _hit('b', 'B')], {'return_value': {
            'place:po:a': _bounds(-29, 0), 'place:po:b': _bounds(-201300000, -145000000)}})
        self.assertEqual(got['place:po:a'], (-30, -1))
        self.assertEqual(got['place:po:b'], (-201300000, -145000000))

    def test_the_asked_window_is_passed_to_the_client_as_asked(self):
        request = RequestFactory().get('/reconcile/periods/suggest', {'q': 'x', 'start': '-500', 'end': '200'})
        with patch('api.reconcile.crc_reconcile_search', return_value=[]) as search, \
                patch.object(PeriodSuggestView, 'authentication_classes', []), \
                patch.object(PeriodSuggestView, 'throttle_classes', []):
            PeriodSuggestView.as_view()(request)
        raw = search.call_args.args[0]['raw']
        # crc_client converts to the index's numbering; converting here too would shift twice
        self.assertEqual((raw['start'], raw['end']), (-500, 200))
