"""place#328: remove_placeholder_links (dry run default; --apply --backup, one transaction)."""
import io
import json
import os
import tempfile
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import TestCase


class RemovePlaceholderLinksTests(TestCase):
    PLACEHOLDERS = ["wd:None", "WD:none", "gn:null", "tgn:NaN", "pl:undefined", "wd:", "nan", ""]
    REAL = ["wd:Q90", "gn:2988507", "wd:Nonesuch", "https://example.org/None", "viaf:none1"]

    @classmethod
    def setUpTestData(cls):
        from datasets.models import Dataset
        from places.models import Place, PlaceLink
        user = get_user_model().objects.create_user(
            username="ph328", email="ph328@example.org", password="pw", given_name="P", surname="H")
        cls.user = user
        with patch("datasets.signals.doi"):
            mk_ds = lambda label: Dataset.objects.create(
                owner=user, label=label, title=label, description="D", creator="X",
                public=True, ds_status="indexed", uri_base="https://example.org/p/")
            cls.ds_a, cls.ds_b = mk_ds("ph328_a"), mk_ds("ph328_b")
        pa = Place.objects.create(title="A", src_id="a", dataset=cls.ds_a, ccodes=[])
        pb = Place.objects.create(title="B", src_id="b", dataset=cls.ds_b, ccodes=[])
        mk = lambda p, ident, **kw: PlaceLink.objects.create(
            place=p, src_id=p.src_id, jsonb={"type": "closeMatch", "identifier": ident}, **kw)
        cls.bad_a = [mk(pa, i) for i in cls.PLACEHOLDERS]
        cls.bad_b = [mk(pb, "wd:None", task_id="T1", reviewer=user)]
        cls.missing = PlaceLink.objects.create(place=pb, src_id="b", jsonb={"type": "closeMatch"})
        cls.good = [mk(pa, i) for i in cls.REAL] + [mk(pb, "wd:Q1")]
        cls.bad_pks = {l.pk for l in cls.bad_a + cls.bad_b + [cls.missing]}
        cls.good_pks = {l.pk for l in cls.good}

    def run_cmd(self, *args):
        out = io.StringIO()
        call_command("remove_placeholder_links", *args, stdout=out)
        return out.getvalue()

    def _pks(self):
        from places.models import PlaceLink
        return set(PlaceLink.objects.values_list("pk", flat=True))

    def test_dry_run_lists_per_dataset_and_writes_nothing(self):
        before = self._pks()
        out = self.run_cmd()
        self.assertEqual(self._pks(), before)
        n = len(self.bad_pks)
        self.assertIn(f"Placeholder place_link rows: {n} of {n + len(self.good_pks)} links", out)
        self.assertRegex(out, r"ph328_a\s+8\s+13")
        self.assertRegex(out, r"ph328_b\s+2\s+3")
        self.assertIn("1 written by reconciliation review", out)
        self.assertIn("Dry run: nothing written", out)

    def test_selection_is_exactly_the_placeholders(self):
        from places.management.commands.remove_placeholder_links import placeholder_rows
        got = {r["pk"] for r in placeholder_rows()}
        self.assertEqual(got, self.bad_pks)          # every placeholder found ...
        self.assertFalse(got & self.good_pks)        # ... and no real identifier
        self.assertEqual({r["pk"] for r in placeholder_rows(["ph328_b"])},
                         {self.bad_b[0].pk, self.missing.pk})

    def test_apply_requires_backup_and_refuses_existing_path(self):
        with self.assertRaises(CommandError):
            self.run_cmd("--apply")
        fd, path = tempfile.mkstemp(suffix=".json")
        os.close(fd)
        with self.assertRaises(CommandError):
            self.run_cmd("--apply", "--backup", path)
        self.assertTrue(self.bad_pks <= self._pks())

    def test_apply_backs_up_exact_rows_deletes_only_them_and_is_idempotent(self):
        bk = os.path.join(tempfile.mkdtemp(), "ph.json")
        out = self.run_cmd("--apply", "--backup", bk)
        self.assertIn(f"Deleted {len(self.bad_pks)} placeholder place_link rows", out)
        remaining = self._pks()
        self.assertFalse(remaining & self.bad_pks)
        self.assertTrue(self.good_pks <= remaining)
        saved = json.load(open(bk))
        self.assertEqual(saved["count"], len(self.bad_pks))
        self.assertEqual({r["pk"] for r in saved["rows"]}, self.bad_pks)
        row = next(r for r in saved["rows"] if r["pk"] == self.bad_b[0].pk)
        self.assertEqual((row["place_id"], row["dataset"], row["type"], row["identifier"], row["task_id"]),
                         (self.bad_b[0].place_id, "ph328_b", "closeMatch", "wd:None", "T1"))
        self.assertEqual(row["json"], {"type": "closeMatch", "identifier": "wd:None"})
        # idempotent: nothing left, no second backup written
        bk2 = os.path.join(tempfile.mkdtemp(), "ph2.json")
        out2 = self.run_cmd("--apply", "--backup", bk2)
        self.assertIn("Placeholder place_link rows: 0 of", out2)
        self.assertIn("Nothing to delete", out2)
        self.assertFalse(os.path.exists(bk2))
        self.assertEqual(self._pks(), remaining)

    def test_apply_rolls_back_when_delete_count_does_not_match(self):
        from django.db.models import QuerySet
        bk = os.path.join(tempfile.mkdtemp(), "ph.json")
        real_delete = QuerySet.delete

        def short_delete(qs):
            n, per = real_delete(qs)
            return n - 1, {k: v - 1 for k, v in per.items()}

        with patch.object(QuerySet, "delete", short_delete):
            with self.assertRaises(CommandError):
                self.run_cmd("--apply", "--backup", bk)
        self.assertTrue(self.bad_pks <= self._pks())  # rolled back

    def test_dataset_filter_limits_apply(self):
        bk = os.path.join(tempfile.mkdtemp(), "ph.json")
        self.run_cmd("--apply", "--backup", bk, "--dataset", "ph328_b")
        remaining = self._pks()
        self.assertTrue({l.pk for l in self.bad_a} <= remaining)
        self.assertFalse({self.bad_b[0].pk, self.missing.pk} & remaining)
