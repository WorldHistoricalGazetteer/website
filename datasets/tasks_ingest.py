"""Drive ``DatasetIngestion`` rows against the gateway's dataset jobs (``datasets.ingest``).

The gateway runs one job at a time and answers ``POST`` with a job id; the job is then
polled. ``indexed`` says whether the search documents are there (or gone); ``stages``
says what happened to embeddings, tiles and the registry row. Anything short of all of
them is recorded as ``partial`` or ``failed``, logged as an error and announced.
"""
import logging

import requests
from celery import shared_task
from django.conf import settings
from django.utils import timezone

from datasets import ingest

logger = logging.getLogger(__name__)

POLL_S = 60
MAX_CHAINED_ATTEMPTS = 60  # after this the 15-minute sweep carries on
GIVE_UP_HOURS = 24
# Job failures that clear themselves.
_RETRYABLE = {"discovery_unreachable", "lock_conflict", "timeout", "runner_died"}
_STAGE_OK = ("ok", "none")


def stage_problems(stages):
    """The later stages that did not happen, as ``name: what was reported``."""
    if not stages:
        return ["the gateway reported search indexing only (no embeddings, tiles or registry)"]
    return [f"{k}: {v}" for k, v in sorted(stages.items()) if not str(v).startswith(_STAGE_OK)]


def _announce(rec):
    logger.error("dataset %s %s: %s: %s", rec.dataset_id, rec.action, rec.status, rec.detail)
    try:
        from whgmail.messaging import zulip_notification
        zulip_notification(f"Dataset {rec.dataset_id} {rec.action}: {rec.status}. {rec.detail}",
                           topic="Dataset ingestion")
    except Exception:  # noqa: BLE001
        logger.exception("could not announce the ingestion result for dataset %s", rec.dataset_id)


def _save(rec, **changes):
    """Write only if the row still describes the request we were working on."""
    from datasets.models import DatasetIngestion
    changes["updated_at"] = timezone.now()
    n = DatasetIngestion.objects.filter(pk=rec.pk, requested_at=rec.requested_at).update(**changes)
    for k, v in changes.items():
        setattr(rec, k, v)
    return bool(n)


def _finish(rec, status, detail="", stages=None):
    if _save(rec, status=status, detail=detail[:2000], stages=stages or {}) and status != "done":
        _announce(rec)
    return {"status": status, "detail": detail}


def _later(rec, detail, **changes):
    _save(rec, detail=detail[:2000], attempts=rec.attempts + 1, **changes)
    if rec.attempts < MAX_CHAINED_ATTEMPTS:
        drive_dataset_ingestion.apply_async(args=[rec.dataset_id], countdown=POLL_S)
    return {"status": "pending", "detail": detail}


@shared_task(name="datasets.drive_dataset_ingestion")
def drive_dataset_ingestion(dataset_id):
    from datasets.location_index import job_predates
    from datasets.models import DatasetIngestion
    from datasets.tasks import _reingest_config

    if not ingest.enabled():
        return {"status": "disabled"}
    rec = DatasetIngestion.objects.filter(dataset_id=dataset_id).first()
    if rec is None or rec.status != "pending":
        return {"status": "nothing to do"}

    # The dataset may have changed since the request: never act against what it says now.
    wanted_in = ingest.is_ingestable(ingest.rule_row(dataset_id))
    if rec.action == ingest.INDEX and not wanted_in:
        return _finish(rec, "failed", "no longer qualifies for ingestion; nothing was sent")
    if rec.action == ingest.RETRACT and wanted_in:
        return _finish(rec, "failed", "qualifies for ingestion again; nothing was retracted")

    cfg = _reingest_config()
    if cfg is None:
        return _finish(rec, "failed", "gateway not configured (CRC_REINGEST_URL / REINGEST_DATASET_TOKEN)")
    base, token = cfg
    headers = {"Authorization": f"Bearer {token}"}
    timeout = getattr(settings, "CRC_GATEWAY_TIMEOUT", 10)
    ns = f"whg:{dataset_id}"

    try:
        if rec.job_id:
            r = requests.get(f"{base}/{rec.job_id}", headers=headers, timeout=timeout)
            if r.status_code == 404:
                return _later(rec, "the gateway no longer knows the job; starting again", job_id="")
            if r.status_code != 200:
                return _later(rec, f"job poll answered {r.status_code}")
            body = r.json()
            state = body.get("status")
            if state == "failed":
                reason = str(body.get("reason") or "unknown")
                message = f"{reason}: {body.get('message') or ''}"
                if reason in _RETRYABLE and rec.attempts < MAX_CHAINED_ATTEMPTS:
                    return _later(rec, message, job_id="")
                return _finish(rec, "failed", message)
            if state != "completed":
                return _later(rec, f"job {state}")
            if body.get("indexed") is not (rec.action == ingest.INDEX):
                return _finish(rec, "failed", f"job completed but indexed={body.get('indexed')!r}")
            stages = body.get("stages") or {}
            if rec.action == ingest.RETRACT:
                # An index job that was already running may have pushed the row back.
                ingest.remove_registry_row(dataset_id)
            problems = stage_problems(stages)
            return _finish(rec, "partial" if problems else "done", "; ".join(problems), stages)

        payload = {"namespace": ns}
        if rec.action == ingest.RETRACT:
            payload["action"] = ingest.RETRACT
        r = requests.post(base, json=payload, headers=headers, timeout=timeout)
        if r.status_code not in (200, 202, 409):
            return _later(rec, f"gateway answered {r.status_code}")
        body = r.json()
        detail = body.get("detail") or {}
        job_id = str(body.get("job_id") or detail.get("job_id") or "")
        if r.status_code == 409 and (detail.get("namespace") not in (None, ns)
                                     or job_predates(job_id, rec.requested_at)):
            # Another dataset's job, or one of ours too old to have seen this change.
            return _later(rec, "waiting for the job already running")
        if not job_id:
            return _later(rec, f"gateway answered {r.status_code} without a job id")
        return _later(rec, "job started", job_id=job_id[:100])
    except (requests.RequestException, ValueError, AttributeError) as exc:
        return _later(rec, f"gateway unreachable or unreadable: {type(exc).__name__}")


@shared_task(name="datasets.sweep_dataset_ingestions")
def sweep_dataset_ingestions():
    """Beat: carry pending rows on; after a day, say so and stop."""
    from datetime import timedelta
    from datasets.models import DatasetIngestion

    if not ingest.enabled():
        return {"status": "disabled"}
    cutoff = timezone.now() - timedelta(hours=GIVE_UP_HOURS)
    checked = given_up = 0
    for rec in DatasetIngestion.objects.filter(status="pending"):
        if rec.requested_at < cutoff:
            given_up += 1
            _finish(rec, "failed", f"not finished after {GIVE_UP_HOURS} hours; last: {rec.detail}")
        else:
            checked += 1
            if rec.attempts >= MAX_CHAINED_ATTEMPTS or rec.updated_at < timezone.now() - timedelta(seconds=5 * POLL_S):
                drive_dataset_ingestion.delay(rec.dataset_id)
    return {"checked": checked, "given_up": given_up}
