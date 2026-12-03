"""Automatic per-dataset ingestion into the v4 gazetteer list.

Off unless ``settings.DATASET_AUTO_INGEST`` is true: with it off nothing here records,
queues or deletes anything.

A contributed dataset belongs in the gateway index when it is public and not ``core``,
or, once on the v4 lifecycle, published and public (``is_ingestable``; the same rule as
indexing ``processing.whg_selection``). ``Dataset.authority`` plays no part: "authority"
means the large reference sources WHG itself selects, never contributed data.

The signals in ``datasets.signals`` act only on a *change* of that answer, from no to
yes: saving a dataset that already qualified does nothing, so existing public datasets
are never swept in. ``manage.py ingest_dataset`` asks for one of those by hand.

Every request leaves a ``DatasetIngestion`` row (listed in the admin), which
``datasets.tasks_ingest`` drives to ``done``, ``partial`` or ``failed``. One dataset at a
time can be asked for by hand with ``manage.py ingest_dataset``.

A v4 (lifecycle) publication is indexed by ``index_dataset_on_publish`` as before and is
not requested here; retraction is requested for either kind of dataset.
"""
import logging

from django.conf import settings
from django.db import transaction
from django.utils import timezone

logger = logging.getLogger(__name__)

RULE_FIELDS = ("public", "core", "lifecycle_state")

INDEX, RETRACT = "index", "retract"

# Licences whose terms let the shapes be put in a public tileset. Anything else, including
# no recorded licence, is reported as unknown and the tiler withholds outlines.
_REDISTRIBUTABLE_PREFIXES = ("CC-", "CC0", "ODbL", "ODC-", "PDDL", "OGL-",
                             "custom-public-domain", "custom-ogl")


def enabled():
    return bool(getattr(settings, "DATASET_AUTO_INGEST", False))


def is_ingestable(row):
    """``row``: a mapping with ``RULE_FIELDS``. A v4 state, once set, outranks the v3 fields."""
    if not row:
        return False
    state = row.get("lifecycle_state")
    if state:
        return state == "published" and bool(row.get("public"))
    return bool(row.get("public") and row.get("core") is not True)


def eligible_q():
    """``is_ingestable`` as a queryset filter. A v4 dataset is listed whatever ``core``
    says, as before."""
    from django.db.models import Q
    legacy = Q(lifecycle_state__isnull=True) | Q(lifecycle_state="")
    return (legacy & Q(public=True) & ~Q(core=True)) | Q(lifecycle_state="published", public=True)


def rule_row(pk):
    """The rule's fields as the database has them now (never an unsaved instance's)."""
    from datasets.models import Dataset
    return Dataset.objects.filter(pk=pk).values(*RULE_FIELDS).first()


def redistributable(spdx_id):
    """True, or None when the recorded terms do not say (never assumed)."""
    if spdx_id and str(spdx_id).startswith(_REDISTRIBUTABLE_PREFIXES):
        return True
    return None


def has_footprint(pk, row=None):
    """Might this dataset be in the index, the tiles or the registry already?"""
    from api.models import GazetteerRegistryEntry
    from datasets.models import DatasetIngestion
    return (is_ingestable(row)
            or GazetteerRegistryEntry.objects.filter(id=f"whg:{pk}").exists()
            or DatasetIngestion.objects.filter(dataset_id=pk).exists())


def request(pk, action):
    """Record that ``pk`` is to be indexed or retracted and queue it after commit."""
    from datasets.models import DatasetIngestion
    DatasetIngestion.objects.update_or_create(dataset_id=pk, defaults={
        "action": action, "status": "pending", "job_id": "", "detail": "", "stages": {},
        "attempts": 0, "requested_at": timezone.now(),
    })

    def queue():
        try:
            from datasets.tasks_ingest import drive_dataset_ingestion
            drive_dataset_ingestion.delay(pk)
        except Exception:  # noqa: BLE001 - never break the save; the sweep picks the row up
            logger.exception("could not queue ingestion of dataset %s", pk)
    transaction.on_commit(queue)


def remove_registry_row(pk):
    """Take ``whg:<pk>`` out of the gazetteer list. An embargoed row stays: it *is* the
    embargo (``api.dataset_access.is_dataset_embargoed``)."""
    from api.models import GazetteerRegistryEntry
    n, _ = (GazetteerRegistryEntry.objects.filter(id=f"whg:{pk}")
            .exclude(status="embargoed").delete())
    return n


def on_saved(pk, before, after):
    """Act on what a save changed. ``before`` is None for a new dataset."""
    was, now = is_ingestable(before), is_ingestable(after)
    went_private = bool(before and before.get("public") and after and not after.get("public"))
    if went_private:
        if has_footprint(pk, before):
            remove_registry_row(pk)
            request(pk, RETRACT)
        return
    if now and not was and not after.get("lifecycle_state"):
        from api.dataset_access import is_dataset_embargoed
        if is_dataset_embargoed(pk):
            logger.info("dataset %s qualifies for ingestion but is embargoed; not requested", pk)
            return
        request(pk, INDEX)


def on_deleted(pk, before):
    if has_footprint(pk, before):
        remove_registry_row(pk)
        request(pk, RETRACT)
