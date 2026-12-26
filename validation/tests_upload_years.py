"""LPF years are ISO 8601; the years a Place stores are historical (place#369)."""
from django.test import SimpleTestCase

from utils.tsv_dates import historical_date, iso_date, tsv_dates, years_to_iso
from validation.create_dataset import parse_dates


def _feature(start, end=None):
    span = {"start": {"in": start}}
    if end is not None:
        span["end"] = {"in": end}
    return {"when": {"timespans": [span]}}


class UploadYearTests(SimpleTestCase):
    def test_an_lpf_year_is_read_as_iso(self):
        self.assertEqual(parse_dates(_feature("-0499", "0014-08-19"))[1], [-500, 14])
        self.assertEqual(parse_dates(_feature("0000"))[1], [-1, -1])

    def test_a_delimited_year_is_converted_to_iso_and_read_back(self):
        for written, stored in (("-500", "-0499"), ("-500.0", "-0499"), ("-1", "0000"),
                                ("-44-03-15", "-0043-03-15"), ("14", "14"), ("c.500", "c.500")):
            self.assertEqual(iso_date(written), stored)
        feature = _feature("-500", "14")
        years_to_iso(feature)
        self.assertEqual(parse_dates(feature)[1], [-500, 14])
        self.assertEqual(tsv_dates([feature["when"]]), ("-500", "", "14", ""))
        self.assertEqual(historical_date("0000"), "-1")

    def test_long_negative_years_are_not_cut_short(self):
        self.assertEqual(parse_dates(_feature("-09999"))[1], [-10000, -10000])
        self.assertEqual(parse_dates(_feature("-201300000"))[1], [-201300000, -201300000])

    def test_the_feature_is_left_as_written(self):
        feature = _feature("-0499")
        parse_dates(feature)
        self.assertEqual(feature, _feature("-0499"))
