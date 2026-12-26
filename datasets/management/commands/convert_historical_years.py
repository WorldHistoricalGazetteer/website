"""Convert the BCE years stored in contributed records from historical to ISO 8601 (place#369).

Every dataset uploaded before 2026-12-26 is treated as historical (-500 is 500 BCE), so each
negative year in a stored ``when`` gains 1, placeholders excepted. ``Place.minmax`` and
``Place.timespans`` are historical already and are not touched.

Nothing is written without ``--apply``. Each changed row is first saved, original and converted,
in the table ``year_backup_369``; a row already there is never converted again, and
``--restore`` puts the originals back.
"""
import copy
import json

from django.core.management.base import BaseCommand, CommandError
from django.db import connection, transaction

from places.models import (PlaceDepiction, PlaceDescription, PlaceGeom, PlaceLink, PlaceName,
                           PlaceRelated, PlaceType, PlaceWhen)
from utils.tsv_dates import iso_when

# The datasets holding a negative year on production on 2026-12-26.
DATASETS = [12, 17, 20, 39, 677, 693, 705, 749, 750, 779, 838, 899, 917, 1124, 1165, 1166, 1184, 1190,
            1194, 1223, 1245, 1247, 1261, 1282, 1285, 1294, 1319, 1352, 1402, 1408, 1415, 1438, 1446,
            1448, 1460, 1465, 1466, 1488, 1492, 1499, 1605, 1701, 1733, 1734, 1742, 1797, 1800]
MODELS = (PlaceWhen, PlaceGeom, PlaceName, PlaceType, PlaceRelated, PlaceLink, PlaceDescription,
          PlaceDepiction)
TABLE = "year_backup_369"
BATCH = 1000


class Command(BaseCommand):
    help = __doc__.split("\n")[0]

    def add_arguments(self, parser):
        mode = parser.add_mutually_exclusive_group()
        mode.add_argument("--apply", action="store_true", help="write the changes")
        mode.add_argument("--restore", action="store_true", help="put the saved originals back")
        parser.add_argument("--datasets", nargs="+", type=int, default=DATASETS, metavar="ID")
        parser.add_argument("--samples", type=int, default=2, help="changes to show per dataset")

    def handle(self, *args, **options):
        if options["restore"]:
            return self.restore()
        from datasets.models import Dataset
        labels = dict(Dataset.objects.filter(id__in=options["datasets"]).values_list("label", "id"))
        if not labels:
            raise CommandError("No such datasets.")
        apply = options["apply"]
        with transaction.atomic():
            with connection.cursor() as cursor:
                if apply:
                    cursor.execute(
                        f"CREATE TABLE IF NOT EXISTS {TABLE} (table_name text, row_id bigint, "
                        "dataset_id bigint, original jsonb, converted jsonb, "
                        "created timestamptz DEFAULT now(), PRIMARY KEY (table_name, row_id))")
                exists = TABLE in connection.introspection.table_names(cursor)
            totals = {}
            for model in MODELS:
                self.convert(model, labels, apply, exists, options["samples"], totals)
        for dataset_id in sorted(totals):
            counts, samples = totals[dataset_id]
            self.stdout.write(f"dataset {dataset_id}: " + ", ".join(f"{t} {n}" for t, n in counts.items()))
            for table, row_id, before, after in samples:
                self.stdout.write(f"    {table} {row_id}: {before}\n      -> {after}")
        rows = sum(sum(c.values()) for c, _ in totals.values())
        self.stdout.write(f"{rows} rows in {len(totals)} datasets "
                          f"{'converted' if apply else 'would change (nothing written)'}")
        if apply:
            self.clear_downloads(totals)

    def convert(self, model, labels, apply, exists, n_samples, totals):
        table = model._meta.db_table
        done = set()
        if exists:
            with connection.cursor() as cursor:
                cursor.execute(f"SELECT row_id FROM {TABLE} WHERE table_name = %s", [table])
                done = {r[0] for r in cursor.fetchall()}
        rows = model.objects.filter(place__dataset_id__in=list(labels)).only("id", "jsonb") \
            .values_list("id", "jsonb", "place__dataset_id")
        changed = []
        for row_id, original, label in rows.iterator(chunk_size=BATCH):
            if row_id in done or not original:
                continue
            converted = iso_when(copy.deepcopy(original))
            if converted == original:
                continue
            counts, samples = totals.setdefault(labels[label], ({}, []))
            counts[table] = counts.get(table, 0) + 1
            if len(samples) < n_samples:
                samples.append((table, row_id, json.dumps(original, ensure_ascii=False)[:200],
                                json.dumps(converted, ensure_ascii=False)[:200]))
            if apply:
                changed.append((table, row_id, labels[label], original, converted))
        if not changed:
            return
        with connection.cursor() as cursor:
            cursor.executemany(
                f"INSERT INTO {TABLE} (table_name, row_id, dataset_id, original, converted) "
                "VALUES (%s, %s, %s, %s::jsonb, %s::jsonb)",
                [(t, i, d, json.dumps(o), json.dumps(c)) for t, i, d, o, c in changed])
        model.objects.bulk_update([model(id=i, jsonb=c) for _, i, _, _, c in changed], ["jsonb"],
                                  batch_size=BATCH)

    def restore(self):
        """Put originals back where the row still holds what the conversion wrote."""
        restored = 0
        with transaction.atomic(), connection.cursor() as cursor:
            for model in MODELS:
                table = model._meta.db_table
                cursor.execute(
                    f"WITH back AS (UPDATE {table} t SET jsonb = b.original FROM {TABLE} b "
                    "WHERE b.table_name = %s AND b.row_id = t.id AND t.jsonb = b.converted RETURNING t.id) "
                    f"DELETE FROM {TABLE} b USING back WHERE b.table_name = %s AND b.row_id = back.id",
                    [table, table])
                restored += cursor.rowcount
            cursor.execute(f"SELECT count(*) FROM {TABLE}")
            left = cursor.fetchone()[0]
        self.stdout.write(f"{restored} rows restored; {left} changed or deleted since, left in {TABLE}")

    def clear_downloads(self, dataset_ids):
        """Cached LPF/TSV downloads hold the old years."""
        from api.download_file import FileCache
        from collection.models import Collection
        from django.db.models import Q
        collections = set(Collection.objects.filter(
            Q(datasets__id__in=dataset_ids) | Q(places__dataset_id__in=dataset_ids)
        ).values_list("id", flat=True))
        removed = sum(FileCache.delete_cache(kind, pk, filetype)
                      for kind, pks in (("dataset", dataset_ids), ("collection", collections))
                      for pk in pks for filetype in ("lpf", "tsv"))
        self.stdout.write(f"{removed} cached downloads removed")
