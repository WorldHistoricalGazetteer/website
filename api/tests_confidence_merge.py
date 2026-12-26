"""A WHG place matched by both the legacy index and the gateway keeps the gateway's `confidence`
(place#214)."""
from unittest.mock import patch

from django.test import SimpleTestCase

from api.dataset_access import _NOTHING_HIDDEN
from api.reconcile import normalise_query_params, reconcile_place_es


def _hit(pid, **extra):
    return {"_id": pid, "_score": 10.0, **extra,
            "_source": {"place_id": pid, "title": "Kent", "namespace": "whg", "names": []}}


class ConfidenceSurvivesDeduplicationTests(SimpleTestCase):

    def _run(self, legacy, gateway):
        with patch('api.reconcile.crc_reconcile_search', return_value=gateway), \
                patch('api.reconcile.es_search', return_value=legacy), \
                patch('api.reconcile.hidden_datasets', return_value=_NOTHING_HIDDEN), \
                patch('api.reconcile.hidden_namespaces', return_value=set()), \
                patch('api.reconcile._drop_withheld_hits', side_effect=lambda hits, hidden: hits), \
                patch('api.reconcile.whg_identity_keys',
                      side_effect=lambda hits: [h["_source"]["place_id"] for h in hits]):
            return reconcile_place_es(normalise_query_params({'query': 'Kent'}))['result']

    def test_the_duplicate_gives_its_confidence_to_the_kept_record(self):
        res = self._run([_hit('1')], [_hit('1', _confidence=91.7)])
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0]['confidence'], 91.7)

    def test_a_record_only_the_legacy_index_matched_has_none(self):
        res = self._run([_hit('1')], [_hit('2', _confidence=40.0)])
        by_id = {c['id']: c for c in res}
        self.assertEqual(len(by_id), 2)
        self.assertEqual(sum('confidence' in c for c in res), 1)
