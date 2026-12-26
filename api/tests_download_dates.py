"""place#411: the TSV download keeps `earliest` / `latest` dates and says they are bounds,
and an upload of that file reads them back as bounds."""
import json
import tempfile
from pathlib import Path
from unittest.mock import patch

import jsonschema
from django.conf import settings
from django.contrib.auth import get_user_model
from django.test import RequestFactory, SimpleTestCase, TestCase

from datasets.models import Dataset
from places.models import Place, PlaceName, PlaceWhen
from utils.tsv_dates import apply_date_bounds, tsv_dates


def when(*timespans):
    return {"timespans": list(timespans)}


class TsvDatesTests(SimpleTestCase):
    def test_bounds_are_kept_and_named(self):
        # stored years are ISO 8601, the file's are historical (place#369)
        self.assertEqual(tsv_dates([when({"start": {"earliest": -26}, "end": {"latest": 476}})]),
                         ("-27", "earliest", "476", "latest"))

    def test_exact_dates_have_no_bound(self):
        self.assertEqual(tsv_dates([when({"start": {"in": "1086"}, "end": {"in": "1500"}})]),
                         ("1086", "", "1500", ""))

    def test_every_timespan_counts_and_years_compare_as_numbers(self):
        whens = [when({"start": {"in": "900"}, "end": {"in": "950"}},
                      {"start": {"latest": "-0499"}, "end": {"earliest": "1200"}}),
                 when({"start": {"earliest": "-0043"}})]
        self.assertEqual(tsv_dates(whens), ("-500", "latest", "1200", "earliest"))

    def test_year_zero_is_a_date(self):
        self.assertEqual(tsv_dates([when({"start": {"in": "0000"}})]), ("-1", "", "", ""))

    def test_nothing_to_report(self):
        for whens in (None, [], [{}], [{"timespans": None}], [when({"start": None})]):
            self.assertEqual(tsv_dates(whens), ("", "", "", ""))

    def _feature(self):
        return {"when": when({"start": {"in": "-27"}, "end": {"in": "476"}})}

    def test_upload_reads_the_bounds_back(self):
        feature = self._feature()
        self.assertEqual(apply_date_bounds(feature, {"start_bound": "Earliest", "end_bound": "latest"}), [])
        self.assertEqual(feature, {"when": when({"start": {"earliest": "-27"}, "end": {"latest": "476"}})})

    def test_upload_without_bound_columns_is_unchanged(self):
        feature = self._feature()
        self.assertEqual(apply_date_bounds(feature, {"start_bound": "", "title": "x"}), [])
        self.assertEqual(feature, self._feature())

    def test_an_unknown_bound_is_invalid_rather_than_loaded_as_exact(self):
        schema = json.loads(Path(settings.BASE_DIR, "validation/static/lpf_v2.0.jsonld").read_text())
        date = {"$ref": "#/definitions/time/definitions/dateObject"}
        validator = jsonschema.Draft7Validator({**date, "definitions": schema["definitions"]})
        feature = self._feature()
        self.assertEqual(len(apply_date_bounds(feature, {"start_bound": "circa"})), 1)
        timespan = feature["when"]["timespans"][0]
        self.assertFalse(validator.is_valid(timespan["start"]), timespan)
        self.assertTrue(validator.is_valid(timespan["end"]), timespan)  # positive control


class TsvDownloadDatesTests(TestCase):
    def test_the_download_writes_the_bounds(self):
        owner = get_user_model().objects.create_user(
            username="dl411", email="dl411@example.org", password="pw",
            given_name="D", surname="L")
        with patch("datasets.signals.doi"):
            ds = Dataset.objects.create(owner=owner, label="dl411_ds", title="DL 411",
                                        description="D", creator="C", public=True)
        place = Place.objects.create(title="Placeville", src_id="abc", dataset=ds, ccodes=["GB"])
        PlaceName.objects.create(place=place, toponym="Placeville", jsonb={"toponym": "Placeville"})
        PlaceWhen.objects.create(place=place, jsonb=when({"start": {"earliest": "-0026"}, "end": {"latest": "476"}}))

        from api.download_file import stream_live
        import zlib
        request = RequestFactory().get("/")
        request.user = owner
        raw = b"".join(stream_live("dataset", ds, request, filetype="tsv"))
        header, row = zlib.decompressobj(31).decompress(raw).decode().split("\n")[:2]
        cells = dict(zip(header.split("\t"), row.split("\t")))
        self.assertEqual([cells.get(k) for k in ("start", "start_bound", "end", "end_bound")],
                         ["-27", "earliest", "476", "latest"])

        # and back again, through the upload's own converter
        from validation.views import parse_to_LPF
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, "again.tsv")
            path.write_text(f"{header}\n{row}\n", encoding="utf-8")
            parse_to_LPF(str(path), ".tsv")
            [feature] = json.loads(path.with_suffix(".jsonld").read_text())["features"]
        self.assertEqual(feature["when"]["timespans"],
                         [{"start": {"earliest": "-0026"}, "end": {"latest": "476"}}])
