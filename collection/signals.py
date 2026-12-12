# collections.signals.py

from django.contrib.gis.geos import Polygon, MultiPolygon
from django.core.cache import caches
from django.db.models.signals import m2m_changed, post_delete, pre_delete, pre_save, post_save
from django.dispatch import receiver

from persons.contributions import invalidate_citation_cache
from utils.doi import doi
from .models import CollDataset, Collection
from .utils import compute_collection_bbox


def handle_collection_bbox(sender, instance, **kwargs):
    bbox = compute_collection_bbox(instance)
    if bbox:
        instance.bbox = bbox
    else:
        instance.bbox = None


@receiver(pre_save, sender=Collection)
def check_featured_field_change(sender, instance, **kwargs):
    """
    Signal handler to detect if the 'featured' field has been changed.
    """
    if instance.pk:
        try:
            existing_instance = sender.objects.get(pk=instance.pk)
            # Check if the 'featured' field has changed
            if existing_instance.featured != instance.featured:
                caches['property_cache'].delete(f"collection:{instance.pk}:carousel_metadata")
                caches['property_cache'].delete(f"collection:{instance.pk}:citation_csl")
        except sender.DoesNotExist:
            pass


@receiver(post_save, sender=Collection)
def handle_collection_post_save(sender, instance, created, **kwargs):
    # Before the DOI call, which reads the citation for its creators (place#399).
    invalidate_citation_cache(instance)
    handle_collection_bbox(sender, instance, **kwargs)
    doi(instance._meta.model_name, instance.id)


@receiver(pre_delete, sender=Collection)
def handle_collection_delete(sender, instance, **kwargs):
    doi(instance._meta.model_name, instance.id, 'hide')


# A collection's citation lists its datasets' authors, so a change of membership
# is a change of citation (place#399). ``.add()`` sends only m2m_changed; rows
# created or deleted directly send only post_save / post_delete.
@receiver(post_save, sender=CollDataset)
@receiver(post_delete, sender=CollDataset)
def handle_collection_dataset_row(sender, instance, **kwargs):
    invalidate_citation_cache(Collection(pk=instance.collection_id))


@receiver(m2m_changed, sender=CollDataset)
def handle_collection_datasets_changed(sender, instance, action, reverse, pk_set, **kwargs):
    if action not in ('post_add', 'post_remove'):
        return
    for pk in (pk_set if reverse else [instance.pk]):
        invalidate_citation_cache(Collection(pk=pk))
