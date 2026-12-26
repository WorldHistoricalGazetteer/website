"""Year numbering and labels (place#369)."""
import shutil
import subprocess
from pathlib import Path
from unittest import skipUnless

from django.conf import settings
from django.test import SimpleTestCase

from utils import years
from utils.years import to_astronomical, to_historical, year_label


class YearTests(SimpleTestCase):
    def test_the_two_numberings(self):
        self.assertEqual([to_historical(y) for y in (-499, 0, 1, None)], [-500, -1, 1, None])
        self.assertEqual([to_astronomical(y) for y in (-500, -1, 1, None)], [-499, 0, 1, None])

    def test_labels_group_geological_years(self):
        self.assertEqual([year_label(y) for y in (-500, 800, -9999, -10000, -201300000, 12000)],
                         ["500 BCE", "800", "9999 BCE", "10,000 BCE", "201,300,000 BCE", "12,000"])

    def test_periodo_preview_years_are_astronomical(self):
        from api.serializers_api import PeriodPreviewSerializer as P
        # PeriodO writes 30 BCE as -0029 (periods/p0dataset.json)
        self.assertEqual([P.format_year(y) for y in (-29, 0, 800, 1500, -201299999, None)],
                         ["30 BCE", "1 BCE", "800 CE", "1500 CE", "201,299,999 BCE", "Unknown"])

    def test_gloss_and_recipe_labels(self):
        from datasets.candidates import _year as candidate
        from places.gloss import _year as gloss
        from search.locus import _year as locus
        self.assertEqual([gloss(y) for y in (-399, 332, 1010, -12000)],
                         ["399 BCE", "332 CE", "1010", "12,000 BCE"])
        self.assertEqual((locus(-12000), locus(None), candidate(-500), candidate(None)),
                         ("12,000 BCE", "…", "500 BCE", ""))


@skipUnless(shutil.which("node") and (Path(settings.BASE_DIR) / "node_modules" / "@js-temporal").exists(),
            "needs node and node_modules")
class BrowserDateParserTests(SimpleTestCase):
    def test_shipped_javascript_date_modules(self):
        run = subprocess.run(["node", "--no-warnings", str(Path(settings.BASE_DIR) / "scripts" / "check-dates.mjs")],
                             capture_output=True, text=True, timeout=120)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)


class DeepTimeTests(SimpleTestCase):
    def test_very_large_years_are_never_shifted(self):
        for y in (-575_000_000, -1_626_050, -100_000):
            self.assertEqual(to_historical(y), y)
            self.assertEqual(to_astronomical(y), y)
        self.assertEqual(to_historical(-99_999), -100_000)
        self.assertEqual(to_historical(-499), -500)


class GatewayRecordTests(SimpleTestCase):
    """Years are converted where they cross to and from the index (place#369)."""

    def test_converted_namespaces_come_back_historical(self):
        record = {"place_id": "pl:423025", "temporal_range": [-749, 2100], "temporal_core": [0, None],
                  "timespans": [{"start": -752, "end": None}],
                  "names": [{"label": "Roma", "timespans": [{"start": {"in": -499}}]}],
                  "geometries": [{"timespans": [[-499, 14]]}]}
        out = years.historical_record(record)
        self.assertEqual(out["temporal_range"], [-750, 2100])
        self.assertEqual(out["temporal_core"], [-1, None])
        self.assertEqual(out["timespans"], [{"start": -753, "end": None}])
        self.assertEqual(out["names"][0]["timespans"], [{"start": {"in": -500}}])
        self.assertEqual(out["geometries"][0]["timespans"], [[-500, 14]])
        self.assertEqual(record["temporal_range"], [-749, 2100])  # not changed in place

    def test_chgis_and_cliopatria_are_converted(self):
        for pid in ("chgis:1", "clio:2"):
            out = years.historical_record({"place_id": pid, "temporal_range": [-220, 10]})
            self.assertEqual(out["temporal_range"], [-221, 10])

    def test_placeholders_are_kept_for_contributed_records_only(self):
        for pid, expected in (("whg:5:a", [-9999, -501]), ("pl:1", [-10000, -501])):
            out = years.historical_record({"place_id": pid, "temporal_range": [-9999, -500]})
            self.assertEqual(out["temporal_range"], expected)

    def test_other_namespaces_are_read_as_they_are(self):
        for pid in ("gn:1", "osm:2"):
            record = {"place_id": pid, "temporal_range": [-749, 10]}
            self.assertEqual(years.historical_record(record), record)

    def test_search_sends_astronomical_and_reports_what_was_asked(self):
        from unittest.mock import patch
        from api import crc_client
        meta = {}
        with patch.object(crc_client, "_is_enabled", return_value=True), \
                patch.object(crc_client, "_gateway_url", return_value="http://gateway"), \
                patch.object(crc_client.requests, "post") as post:
            post.return_value.status_code = 200
            post.return_value.json.return_value = {
                "hits": [{"place_id": "wd:Q220", "temporal_range": [-752, None]}]}
            data, _ = crc_client.crc_search_status(
                {"qstr": "Roma", "temporal": True, "start": -500, "end": 14}, meta=meta)
        sent = post.call_args.kwargs["json"]
        self.assertEqual((sent["start_year"], sent["end_year"]), (-499, 14))
        self.assertEqual(meta["request"]["start_year"], -500)
        self.assertEqual(data["hits"][0]["temporal_range"], [-753, None])

    def test_reconcile_sends_astronomical(self):
        from unittest.mock import patch
        from api import crc_client
        with patch.object(crc_client, "_is_enabled", return_value=True), \
                patch.object(crc_client, "_gateway_url", return_value="http://gateway"), \
                patch.object(crc_client.requests, "post") as post:
            post.return_value.status_code = 200
            post.return_value.json.return_value = {"hits": []}
            crc_client.crc_reconcile_search(
                {"query_text": "Roma", "raw": {"start": -500, "end": -1}, "size": 1})
        sent = post.call_args.kwargs["json"]
        self.assertEqual((sent["start_year"], sent["end_year"]), (-499, 0))
