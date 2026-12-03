"""The public tileserver must not serve tilesets of private, embargoed or deleted data
(``datasets.tilesets``, ``audit_tilesets``, ``server-admin/quarantine_tilesets.py``)."""
import importlib.util
import json
import tempfile
from datetime import timedelta
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from django.conf import settings
from django.contrib.auth import get_user_model
from django.core.management import CommandError, call_command
from django.test import SimpleTestCase, TestCase
from django.utils import timezone

from api.models import GazetteerRegistryEntry
from collection.models import Collection, CollDataset, CollPlace
from datasets.models import Dataset
from datasets.tilesets import forbidden_tilesets, served_keys
from places.models import Place


def data_json(*keys):
    """As tileserver-gl 4.7 serves it: ``id`` can be a bare number; the tile URL has the key."""
    return [{"id": k.split("-")[-1], "tiles": [f"https://tiles.example/data/{k}/{{z}}/{{x}}/{{y}}.pbf"]}
            for k in keys]


class ForbiddenTilesetTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        owner = get_user_model().objects.create_user(
            username="t_owner", email="t_owner@example.org", password="pw",
            given_name="O", surname="Owner")
        cls.ds, cls.place = {}, {}
        with patch("datasets.signals.doi"), patch("collection.signals.doi"):
            for key, public in (("pub", True), ("priv", False), ("emb", True)):
                cls.ds[key] = Dataset.objects.create(
                    owner=owner, label=f"tiles_{key}", title=key, description="D", creator="C",
                    public=public, uri_base="https://example.org/places/")
                cls.place[key] = Place.objects.create(title=key, src_id="1", dataset=cls.ds[key],
                                                      ccodes=["GB"])

            def coll(public, cls_="place"):
                return Collection.objects.create(owner=owner, title="C", public=public,
                                                 collection_class=cls_, keywords=["k"])

            cls.clean = coll(True)
            CollPlace.objects.create(collection=cls.clean, place=cls.place["pub"], sequence=0)
            cls.link_only = coll(False)
            CollPlace.objects.create(collection=cls.link_only, place=cls.place["pub"], sequence=0)
            cls.leaky_places = coll(True)
            CollPlace.objects.create(collection=cls.leaky_places, place=cls.place["priv"], sequence=0)
            cls.leaky_datasets = coll(True, "dataset")
            CollDataset.objects.create(collection=cls.leaky_datasets, dataset=cls.ds["priv"])
        GazetteerRegistryEntry.objects.create(
            id=f"whg:{cls.ds['emb'].pk}", name="E", namespace="whg", entry_class="dataset",
            status="embargoed", embargo_release_at=timezone.now() + timedelta(days=30))

    def test_dataset_keys(self):
        pub, priv, emb = (self.ds[k].pk for k in ("pub", "priv", "emb"))
        keys = [f"{p}-{n}" for p in ("datasets", "whg") for n in (pub, priv, emb, 999999)]
        self.assertEqual(set(forbidden_tilesets(keys)),
                         {f"{p}-{n}" for p in ("datasets", "whg") for n in (priv, emb, 999999)})

    def test_collection_keys(self):
        keys = [f"collections-{c.pk}" for c in
                (self.clean, self.link_only, self.leaky_places, self.leaky_datasets)]
        self.assertEqual(set(forbidden_tilesets(keys + ["collections-999999"])),
                         set(keys[1:]) | {"collections-999999"})

    def test_other_tilesets_are_never_judged(self):
        self.assertEqual(forbidden_tilesets(["gn", "osm_misc", "whg-ne-basic", "natural-earth-vector"]), {})

    def test_unpublishing_and_deleting_make_a_tileset_forbidden(self):
        pk = self.ds["pub"].pk
        self.assertEqual(forbidden_tilesets([f"whg-{pk}"]), {})
        Dataset.objects.filter(pk=pk).update(public=False)   # no signal: the audit still sees it
        self.assertIn(f"whg-{pk}", forbidden_tilesets([f"whg-{pk}"]))
        Place.objects.filter(dataset=self.ds["pub"]).delete()
        Dataset.objects.filter(pk=pk).delete()
        self.assertIn(f"whg-{pk}", forbidden_tilesets([f"whg-{pk}"]))

    def _run_audit(self, payload):
        with patch("datasets.management.commands.audit_tilesets.requests.get") as get:
            get.return_value.json.return_value = payload
            out = StringIO()
            call_command("audit_tilesets", stdout=out)
        self.assertEqual(get.call_args.kwargs["headers"], {"Origin": "https://whgazetteer.org"})
        return out.getvalue().splitlines()

    def test_command_lists_offenders_then_a_completion_line(self):
        pub, priv = self.ds["pub"].pk, self.ds["priv"].pk
        lines = self._run_audit(data_json("gn", f"datasets-{pub}", f"datasets-{priv}"))
        self.assertEqual(lines, [f"datasets-{priv}", "AUDIT-COMPLETE 1"])

    def test_command_fails_rather_than_report_nothing_wrong(self):
        for payload in ([], {"error": "x"}, [{"id": "892"}]):
            with self.subTest(payload=payload), self.assertRaises(CommandError):
                self._run_audit(payload)


class ServedKeyTests(SimpleTestCase):
    def test_key_comes_from_the_tile_url_not_the_id(self):
        self.assertEqual(served_keys(data_json("datasets-692", "whg-892", "gn")),
                         ["datasets-692", "whg-892", "gn"])


def _load_tool():
    path = Path(settings.BASE_DIR) / "server-admin" / "quarantine_tilesets.py"
    spec = importlib.util.spec_from_file_location("quarantine_tilesets", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class QuarantineToolTests(SimpleTestCase):
    def setUp(self):
        self.tool = _load_tool()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.data = {"gn": {"mbtiles": "gn.mbtiles"},
                     "datasets-1": {"mbtiles": "datasets/1.mbtiles", "tilejson": {"attribution": "A"}},
                     "whg-2": {"mbtiles": "whg-2.mbtiles"}}
        for entry in self.data.values():
            path = self.root / "tiles" / entry["mbtiles"]
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(entry["mbtiles"])
        (self.root / "configs").mkdir()
        self.config = self.root / "configs" / "config.json"
        self.config.write_text(json.dumps({"options": {"paths": {}}, "data": self.data}))

    def registered(self):
        return json.loads(self.config.read_text())["data"]

    def files(self):
        return sorted(str(p.relative_to(self.root / "tiles")) for p in (self.root / "tiles").rglob("*.mbtiles"))

    def run_tool(self, *args):
        with patch("sys.stdout", new_callable=StringIO):
            return self.tool.quarantine(self.root, *args[0], **args[1])

    def test_dry_run_changes_nothing(self):
        before = (self.config.read_text(), self.files())
        self.run_tool((["datasets-1"],), {})
        self.assertEqual((self.config.read_text(), self.files()), before)
        self.assertFalse((self.root / "quarantine").exists())

    def test_quarantine_then_restore(self):
        before = (self.registered(), self.files())
        manifest = self.run_tool((["datasets-1", "whg-2", "whg-3"],), {"apply": True})
        self.assertEqual(list(self.registered()), ["gn"])
        self.assertEqual(self.files(), ["gn.mbtiles"])
        self.assertEqual((manifest.parent / "datasets/1.mbtiles").read_text(), "datasets/1.mbtiles")
        with patch("sys.stdout", new_callable=StringIO):
            self.tool.restore(self.root, manifest, apply=True)
        self.assertEqual((self.registered(), self.files()), before)

    def test_refuses_other_tilesets_and_too_many(self):
        before = (self.config.read_text(), self.files())
        for args, kwargs in (((["datasets-1", "gn"],), {"apply": True}),
                             ((["datasets-1", "whg-2"],), {"apply": True, "max_keys": 1})):
            with self.assertRaises(SystemExit):
                self.run_tool(args, kwargs)
        self.assertEqual((self.config.read_text(), self.files()), before)
