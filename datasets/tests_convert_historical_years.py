"""``convert_historical_years``: stored BCE years gain 1, once, and can be put back (place#369)."""
from io import StringIO
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.test import TestCase

from datasets.models import Dataset
from places.models import Place, PlaceName, PlaceWhen


def when(start, end):
    return {"timespans": [{"start": {"in": start}, "end": {"latest": end}}]}


class ConvertHistoricalYearsTests(TestCase):
    def setUp(self):
        owner = get_user_model().objects.create_user(
            username="yr369", email="yr369@example.org", password="pw", given_name="Y", surname="R")
        with patch("datasets.signals.doi"):
            self.ds = Dataset.objects.create(owner=owner, label="yr369", title="Y", description="D")
        place = Place.objects.create(title="P", src_id="a", dataset=self.ds, ccodes=[], minmax=[-500, 14])
        self.when = PlaceWhen.objects.create(place=place, jsonb=when("-0500", -1))
        self.placeholder = PlaceWhen.objects.create(place=place, jsonb=when("-9999", "-99999"))
        self.name = PlaceName.objects.create(place=place, toponym="P",
                                             jsonb={"toponym": "P", "when": when("-44-03-15", "14")})

    def run_command(self, *args):
        call_command("convert_historical_years", *args, "--datasets", str(self.ds.id), stdout=StringIO())
        for row in (self.when, self.placeholder, self.name):
            row.refresh_from_db()

    def test_dry_run_then_apply_twice_then_restore(self):
        self.run_command()
        self.assertEqual(self.when.jsonb, when("-0500", -1))
        for _ in range(2):  # the second run must not add 1 again
            self.run_command("--apply")
            self.assertEqual(self.when.jsonb, when("-0499", 0))
            self.assertEqual(self.name.jsonb["when"], when("-0043-03-15", "14"))
            self.assertEqual(self.placeholder.jsonb, when("-9999", "-99999"))
        self.assertEqual(Place.objects.get(dataset=self.ds).minmax, [-500, 14])
        self.run_command("--restore")
        self.assertEqual(self.when.jsonb, when("-0500", -1))
