"""Year numbering and labels (place#369)."""
import shutil
import subprocess
from pathlib import Path
from unittest import skipUnless

from django.conf import settings
from django.test import SimpleTestCase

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
