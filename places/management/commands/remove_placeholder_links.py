"""place#328: remove ``place_link`` rows whose identifier is a placeholder (``wd:None`` etc.).

A placeholder is what an export or a bug writes where there was no value (``wd:None``,
``gn:null``, ``nan``, ``undefined``, an empty local part, any namespace, case-insensitive).
The definition is the concordance's, ``places.concordance.is_placeholder_identifier``
(place#325); this command does not keep its own copy. The database query below is only a
cheap SUPERSET pre-filter; every row is confirmed by that function before it is listed or
touched, so the two can never disagree about what is deleted.

Dry run is the default and writes nothing: it lists the affected rows per dataset, with the
dataset's total link count as the denominator, and splits them by origin (``task_id`` set =
written by reconciliation review; unset = supplied in the contributor's upload).

``--apply --backup PATH``: inside ONE transaction, locks the rows, re-confirms them, writes
every row to be deleted (pk, place_id, dataset, type, identifier, json, plus src_id, task_id,
reviewer_id, review_note, create_date) to PATH as JSON, deletes exactly those pks, and asserts
the deleted count equals the backed-up count (any mismatch rolls back). PATH must not already
exist. Idempotent: a second run finds nothing and writes nothing.

Note (place#342): reconciliation-written ``wd:None`` rows may be REPAIRABLE into the real
identifier by ``datasets`` ``repair_empty_authority_ids``; run that first, since deleting
a row removes the evidence it classifies. On prod it was run on 2026-10-30 and left 1,208
unrepairable rows, whose disposition is an open decision on place#342.

Not done here: the ES documents (``whg``/``pub``) of affected places are not re-indexed, and
dataset totals (``numlinked``/``total_links``) are not recomputed.
"""
import datetime
import json
import os
from collections import Counter, defaultdict

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from django.db.models import Count, Q
from django.db.models.fields.json import KeyTextTransform

from places.concordance import is_placeholder_identifier

# Superset of every placeholder: identifier missing/blank, or ending in a placeholder word
# or in ':' (empty local part), allowing trailing whitespace. Confirmed in Python.
_PREFILTER_REGEX = r"(none|null|nan|undefined|:)[[:space:]]*$"


def _candidates(datasets=None):
    from places.models import PlaceLink
    qs = PlaceLink.objects.annotate(_ident=KeyTextTransform("identifier", "jsonb")).filter(
        Q(jsonb__isnull=True) | Q(_ident__isnull=True) | Q(_ident__iregex=_PREFILTER_REGEX)
        | Q(_ident__regex=r"^[[:space:]]*$"))
    if datasets:
        qs = qs.filter(place__dataset_id__in=datasets)
    return qs


def _row(link):
    jb = link.jsonb if isinstance(link.jsonb, dict) else {}
    return {
        "pk": link.pk,
        "place_id": link.place_id,
        "dataset": link.place.dataset_id,
        "type": jb.get("type"),
        "identifier": jb.get("identifier"),
        "json": link.jsonb,
        "src_id": link.src_id,
        "task_id": link.task_id,
        "reviewer_id": link.reviewer_id,
        "review_note": link.review_note,
        "create_date": link.create_date.isoformat() if link.create_date else None,
    }


def placeholder_rows(datasets=None, lock=False):
    """Every place_link row whose identifier is a placeholder, as backup dicts, pk order."""
    qs = _candidates(datasets).select_related("place").order_by("pk")
    if lock:
        qs = qs.select_for_update(of=("self",))
    out = []
    links = qs if lock else qs.iterator(chunk_size=2000)
    for link in links:
        ident = link.jsonb.get("identifier") if isinstance(link.jsonb, dict) else None
        if is_placeholder_identifier(ident):
            out.append(_row(link))
    return out


class Command(BaseCommand):
    help = ("List (default) or delete, with --apply --backup PATH, place_link rows whose "
            "identifier is a placeholder such as wd:None (place#328).")

    def add_arguments(self, parser):
        parser.add_argument("--dry-run", action="store_true", default=True,
                            help="List only (the default; --apply overrides).")
        parser.add_argument("--apply", action="store_true",
                            help="Delete the listed rows, after writing --backup.")
        parser.add_argument("--backup", metavar="PATH",
                            help="JSON file for the exact rows deleted (required with --apply; must not exist).")
        parser.add_argument("--dataset", action="append", metavar="LABEL",
                            help="Restrict to this dataset label (repeatable).")
        parser.add_argument("--examples", type=int, default=3,
                            help="Example identifiers shown per dataset (default 3).")

    def handle(self, *args, **opts):
        from places.models import PlaceLink
        self.opts_examples = opts.get("examples") or 3
        apply = opts["apply"]
        backup = opts.get("backup")
        datasets = opts.get("dataset") or None
        if apply:
            if not backup:
                raise CommandError("--apply requires --backup PATH")
            if os.path.exists(backup):
                raise CommandError(f"backup path already exists, refusing to overwrite: {backup}")
            parent = os.path.dirname(os.path.abspath(backup))
            if not os.path.isdir(parent):
                raise CommandError(f"backup directory does not exist: {parent}")

        rows = placeholder_rows(datasets)
        self._report(rows, datasets)

        if not apply:
            self.stdout.write("Dry run: nothing written. Re-run with --apply --backup PATH to delete.")
            return
        if not rows:
            self.stdout.write("Nothing to delete; no backup written.")
            return

        with transaction.atomic():
            locked = placeholder_rows(datasets, lock=True)
            if [r["pk"] for r in locked] != [r["pk"] for r in rows]:
                raise CommandError(
                    f"rows changed between listing ({len(rows)}) and locking ({len(locked)}); "
                    f"nothing deleted, re-run")
            pks = [r["pk"] for r in locked]
            payload = {
                "issue": "place#328",
                "command": "remove_placeholder_links",
                "written_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "datasets_filter": datasets,
                "count": len(locked),
                "rows": locked,
            }
            with open(backup, "x", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, indent=1, default=str)
                fh.flush()
                os.fsync(fh.fileno())
            # Re-read what was written: the backup is the only way back.
            with open(backup, encoding="utf-8") as fh:
                written = json.load(fh)
            if [r["pk"] for r in written["rows"]] != pks:
                raise CommandError(f"backup {backup} does not match the rows to delete; nothing deleted")

            deleted, per_model = PlaceLink.objects.filter(pk__in=pks).delete()
            if deleted != len(pks) or per_model.get(PlaceLink._meta.label, 0) != len(pks):
                raise CommandError(
                    f"deleted {deleted} ({per_model}) but expected exactly {len(pks)} place_link rows; "
                    f"rolled back, nothing deleted (backup {backup} was written and can be discarded)")
            remaining = len(placeholder_rows(datasets))
            if remaining:
                raise CommandError(f"{remaining} placeholder rows remain after delete; rolled back")

        self.stdout.write(self.style.SUCCESS(
            f"Deleted {len(pks)} placeholder place_link rows; backup of exactly those rows: {backup}"))

    def _report(self, rows, datasets):
        from places.models import PlaceLink
        by_ds = defaultdict(list)
        for r in rows:
            by_ds[r["dataset"]].append(r)
        scope = f"datasets {', '.join(datasets)}" if datasets else "all datasets"
        total_q = PlaceLink.objects.all()
        if datasets:
            total_q = total_q.filter(place__dataset_id__in=datasets)
        total = total_q.count()
        self.stdout.write(
            f"Placeholder place_link rows: {len(rows)} of {total} links in {scope}; "
            f"{len(by_ds)} datasets, {len({r['place_id'] for r in rows})} places.")
        if not rows:
            return
        recon = sum(1 for r in rows if r["task_id"])
        self.stdout.write(
            f"  origin: {recon} written by reconciliation review (task_id set), "
            f"{len(rows) - recon} from uploads (no task_id)")
        if recon:
            self.stdout.write(
                "  NOTE: reconciliation rows may be repairable by repair_empty_authority_ids "
                "(place#342); deleting them removes that evidence.")
        denominators = dict(
            PlaceLink.objects.filter(place__dataset_id__in=list(by_ds))
            .values_list("place__dataset_id").annotate(n=Count("id")).values_list("place__dataset_id", "n"))
        self.stdout.write(f"  {'dataset':<40} {'placeholders':>12} {'of links':>9}  examples")
        for label, rs in sorted(by_ds.items(), key=lambda kv: (-len(kv[1]), str(kv[0]))):
            ex = Counter(repr(r["identifier"]) for r in rs).most_common(self.opts_examples)
            ex_s = ", ".join(f"{i} x{n}" for i, n in ex)
            self.stdout.write(f"  {str(label):<40} {len(rs):>12} {denominators.get(label, 0):>9}  {ex_s}")
