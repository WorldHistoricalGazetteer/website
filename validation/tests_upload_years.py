"""LPF years are ISO 8601; the years a Place stores are historical (place#369)."""
from django.test import SimpleTestCase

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

    def test_a_delimited_year_is_already_historical(self):
        self.assertEqual(parse_dates(_feature("-500", "14"), iso_years=False)[1], [-500, 14])

    def test_long_negative_years_are_not_cut_short(self):
        self.assertEqual(parse_dates(_feature("-10000"), iso_years=False)[1], [-10000, -10000])
        self.assertEqual(parse_dates(_feature("-201300000"))[1], [-201300000, -201300000])

    def test_the_feature_is_left_as_written(self):
        feature = _feature("-0499")
        parse_dates(feature)
        self.assertEqual(feature, _feature("-0499"))
