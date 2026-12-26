"""The registry takes ``source_year`` from the inventory push (place#288)."""
from django.test import TestCase

from api.models import GazetteerRegistryEntry
from api.views_indexing import GazetteerInventoryView


class SourceYearPushTests(TestCase):

    def _push(self, **extra):
        ok, error = GazetteerInventoryView()._upsert_one(
            {'id': 'zz', 'namespace': 'zz', 'name': 'Zz', 'temporal_extent': [None, 1851], **extra})
        self.assertTrue(ok, error)
        return GazetteerRegistryEntry.objects.get(id='zz').source_year

    def test_stored_when_sent_and_cleared_when_not(self):
        self.assertEqual(self._push(source_year=1851), 1851)
        self.assertIsNone(self._push())
