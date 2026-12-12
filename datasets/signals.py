# datasets.signals.py
# when created; when public; when indexed
import logging

import requests
from django.conf import settings
from django.core.cache import caches
from django.db import transaction
from django.db.models.signals import pre_delete, pre_save, post_save
from django.dispatch import receiver

from api.models import ContributorAttestation
from persons.contributions import invalidate_citation_cache
from utils.doi import doi
from .models import Dataset, DatasetFile
from .utils import compute_dataset_bbox

logger = logging.getLogger(__name__)


@receiver(pre_save, sender=Dataset)
def send_new_dataset_email(sender, instance, **kwargs):
    if instance.pk:  # if instance exists
        old_instance = Dataset.objects.get(pk=instance.pk)
        # if old_instance.ds_status != instance.ds_status and instance.ds_status == 'uploaded':
        # Check if the old_instance.ds_status is None, indicating a new instance
        owner_name = instance.owner.name if instance.owner.name else instance.owner.username
        if old_instance.ds_status is None and instance.ds_status == 'uploaded' and not instance.owner.groups.filter(
                name='whg_team').exists():
            notification = (
                f"*Subject:* New Dataset Created\n"
                f"*Owner Name:* {owner_name}\n"
                f"*Username:* {instance.owner.username}\n"
                f"*Dataset Title:* {instance.title}\n"
                f"*Dataset Label:* {instance.label}\n"
                f"*Dataset ID:* {instance.id}\n"
                f"----------------------------------------"
            )

            from whgmail.messaging import zulip_notification
            zulip_notification(notification, topic="New Dataset Created")


def format_time(seconds):
    minutes, seconds = divmod(seconds, 60)
    return f"{minutes} minutes {seconds} seconds"


def handle_dataset_bbox(sender, instance, **kwargs):
    bbox = compute_dataset_bbox(instance.label)
    if bbox:
        instance.bbox = bbox


@receiver(pre_save, sender=Dataset)
def check_featured_field_change(sender, instance, **kwargs):
    """
    Signal handler to detect if the 'featured' field has been changed.
    """
    if instance.pk:
        try:
            existing_instance = sender.objects.get(pk=instance.pk)
            # Check if the 'featured' field has changed
            if existing_instance.featured != instance.featured:
                caches['property_cache'].delete(f"dataset:{instance.pk}:carousel_metadata")
                caches['property_cache'].delete(f"dataset:{instance.pk}:citation_csl")
        except sender.DoesNotExist:
            pass


@receiver(pre_save, sender=Dataset)
def handle_public_flag(sender, instance, **kwargs):
    from .tasks import index_to_pub, unindex_from_pub

    if instance.id:  # Check if it's an existing instance, not new
        old_instance = sender.objects.get(pk=instance.pk)
        if old_instance.public != instance.public:  # There's a change in 'public' status
            owner = instance.owner
            from whgmail.messaging import WHGmail
            if instance.public:
                WHGmail(context={
                    'template': 'dataset_published',
                    'to_email': owner.email,
                    'subject': 'Your WHG dataset has been published',
                    'reply_to': settings.DEFAULT_FROM_EDITORIAL,
                    'greeting_name': owner.name,
                    'dataset_title': instance.title if instance else 'N/A',
                    'dataset_label': instance.label if instance else 'N/A',
                    'dataset_id': instance.id if instance else 'N/A',
                })

                # Changed from False to True, index the records. A v4 dataset (lifecycle_state
                # 'published') is indexed by index_dataset_on_publish from datasets.lifecycle;
                # every other dataset keeps this legacy path.
                transaction.on_commit(lambda: index_to_pub.delay(instance.id))
                # Links that went pending because a side was private come back, whichever
                # route made the dataset public: done in post_save (below), once the row says so.
                instance._went_public = True

                # remove from volunteers needed page
                # if instance.volunteers:
                #   instance.volunteers = False
                #   instance.save()
            else:
                # Changed from True to False, remove the records from the index
                transaction.on_commit(lambda: unindex_from_pub.delay(instance.id))
                # No longer waiting to be added to the gateway index.
                sender.objects.filter(pk=instance.pk).update(index_pending_since=None, index_job_id="", index_failure_reason="")
                # Links that name this dataset's records go back to pending and are revoked
                # from the gateway overlay, whichever route made the dataset private (the
                # v3 metadata form and admin do not go through datasets.lifecycle). One save
                # per row, so each revocation is queued (place#334).
                from api.attestations import deactivate_for_dataset
                deactivate_for_dataset(instance.id, reason="dataset made private")
                # notify the owner
                owner = instance.owner
                WHGmail(context={
                    'template': 'dataset_unpublished',
                    'to_email': owner.email,
                    'subject': 'Your WHG dataset has been unpublished',
                    'greeting_name': owner.name,
                    'dataset_title': instance.title if instance else 'N/A',
                    'dataset_label': instance.label if instance else 'N/A',
                    'dataset_id': instance.id if instance else 'N/A',
                })


@receiver(post_save, sender=Dataset)
def restore_links_when_public(sender, instance, **kwargs):
    """Going public (v3 metadata form, admin, lifecycle) restores the Links that went pending
    because a side was private. ``activate_for_dataset`` looks at 'pending' rows only, so
    withdrawn / rejected / superseded ones are untouched, and flips a row only when both its
    sides are now public. Idempotent. The lifecycle's publish sets ``_lifecycle_activates`` and
    makes the same call itself, with the acting user, so it is skipped here. Does not start
    any indexing: legacy datasets keep the ``index_to_pub`` path in ``handle_public_flag``."""
    if not getattr(instance, "_went_public", False):
        return
    instance._went_public = False
    # place#343: an adopted location whose Link no longer stands, or whose source's terms
    # changed while the dataset was private, is taken off before publication can show it
    # (``datasets.location_lifecycle``; both routes to public pass here, lifecycle included).
    from datasets.location_lifecycle import enforce
    enforce(instance)
    if getattr(instance, "_lifecycle_activates", False):
        return
    from api.attestations import activate_for_dataset
    activate_for_dataset(instance.id, by=None)


@receiver(post_save, sender=ContributorAttestation, dispatch_uid="datasets.location_lifecycle")
def link_saved_takes_back_adopted_location(sender, instance, **kwargs):
    """place#343: a Link that stops standing (withdrawn, rejected, superseded, by any route that
    saves it) takes back the location adopted through it (``datasets.location_lifecycle``). The
    same ``post_save`` hook ``api/signals.py`` forwards Links from. No query for a standing Link."""
    from datasets.location_lifecycle import on_link_saved
    on_link_saved(instance)



@receiver(post_save, sender=Dataset)
def handle_dataset_post_save(sender, instance, created, **kwargs):
    # Before the DOI call, which reads the citation for its creators (place#399).
    invalidate_citation_cache(instance)
    handle_dataset_bbox(sender, instance, **kwargs)
    doi(instance._meta.model_name, instance.id)


# notify the owner when status changes to 'wd-complete' or 'indexed'
@receiver(pre_save, sender=Dataset)
def handle_status_change(sender, instance, **kwargs):
    # Check if the handler is already running
    if hasattr(instance, '_updating'):
        return
    setattr(instance, '_updating', True)
    try:
        if instance.pk is not None:  # Check if it's an existing instance, not new
            from whgmail.messaging import WHGmail
            old_instance = sender.objects.get(pk=instance.pk)
            # Check whether 'ds_status' has been changed to 'wd-complete'
            # and notify the owner, bcc to editorial
            if old_instance.ds_status != instance.ds_status and instance.ds_status == 'wd-complete':
                owner = instance.owner
                WHGmail(context={
                    'template': 'wikidata_review_complete',
                    'to_email': owner.email,
                    'bcc': [settings.DEFAULT_FROM_EDITORIAL],
                    'subject': 'WHG reconciliation review complete',
                    'greeting_name': owner.name,
                    'dataset_title': instance.title if instance else 'N/A',
                    'dataset_label': instance.label if instance else 'N/A',
                    'dataset_id': instance.id if instance else 'N/A',
                })
                # print('handle_status_change: wd-complete')
                # remove from volunteers needed page
                instance.volunteers = False
                instance.save(update_fields=['volunteers'])

            # Check whether 'ds_status' has been changed to 'indexed'
            if old_instance.ds_status != instance.ds_status and instance.ds_status == 'indexed':
                # print('handle_status_change: ds_status changed to indexed')
                owner = instance.owner
                WHGmail(context={
                    'template': 'dataset_indexed',
                    'to_email': owner.email,
                    'bcc': [settings.DEFAULT_FROM_EDITORIAL],
                    'subject': 'Your WHG dataset is fully indexed',
                    'greeting_name': owner.name,
                    'dataset_title': instance.title if instance else 'N/A',
                    'dataset_label': instance.label if instance else 'N/A',
                    'dataset_id': instance.id if instance else 'N/A',
                })
                # remove from volunteers needed page
                instance.volunteers = False
                instance.save(update_fields=['volunteers'])

    finally:
        # Remove the flag once done
        delattr(instance, '_updating')
    # except Exception as e:
    #   print('send_dataset_email error:', e)
    #   logger.exception("Error occurred while sending dataset email")


# Automatic ingestion (datasets/ingest.py). Both sides are read from the database, so an
# in-memory change that is not part of this save is never acted on. Registered after the
# handlers above: handle_status_change saves from inside pre_save, and that inner save
# (update_fields=['volunteers']) touches none of the rule's fields.
@receiver(pre_save, sender=Dataset)
def note_ingestion_state(sender, instance, update_fields=None, **kwargs):
    from datasets import ingest
    if not ingest.enabled() or (update_fields and not set(update_fields) & set(ingest.RULE_FIELDS)):
        return
    instance._ingest_before = (ingest.rule_row(instance.pk) if instance.pk else None,)


@receiver(post_save, sender=Dataset)
def request_ingestion(sender, instance, **kwargs):
    noted = instance.__dict__.pop("_ingest_before", None)
    if noted is None:
        return
    from datasets import ingest
    try:
        with transaction.atomic():
            ingest.on_saved(instance.pk, noted[0], ingest.rule_row(instance.pk))
    except Exception:  # noqa: BLE001 - saving a dataset must not depend on this
        logger.exception("ingestion trigger failed for dataset %s", instance.pk)


@receiver(pre_delete, sender=Dataset)
def request_retraction_on_delete(sender, instance, **kwargs):
    from datasets import ingest
    if not ingest.enabled():
        return
    try:
        with transaction.atomic():
            ingest.on_deleted(instance.pk, ingest.rule_row(instance.pk))
    except Exception:  # noqa: BLE001
        logger.exception("retraction trigger failed for deleted dataset %s", instance.pk)


@receiver(pre_delete, sender=Dataset)
def remove_files(**kwargs):
    ds_instance = kwargs.get('instance')
    files = DatasetFile.objects.filter(dataset_id_id=ds_instance.id)
    files.delete()
    doi(ds_instance._meta.model_name, ds_instance.id, 'hide')
