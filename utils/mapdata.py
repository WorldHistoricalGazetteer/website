from utils.tsv_dates import historical_when
import json
import logging
import time
from collections import defaultdict
from itertools import chain, islice

import networkx as nx
import numpy as np
from celery import shared_task
from django.contrib.gis.db.models.aggregates import Union
from django.contrib.gis.geos import GeometryCollection, Polygon
from django.core.cache import cache
from django.core.cache.backends.filebased import FileBasedCache
from django.core.exceptions import ObjectDoesNotExist
from django.db.models import Q, Prefetch
from django.db.models.signals import post_save, post_delete
from django.http import JsonResponse
from django.shortcuts import get_object_or_404
from django.utils import timezone
from django.utils.html import escape
from django_redis import get_redis_connection
from shapely.geometry.geo import shape, mapping

from collection.models import Collection, CollPlace, CollDataset
from collection.utils import compute_collection_bbox
from collection.views import year_from_string
from datasets.models import Dataset
from datasets.utils import compute_dataset_bbox
from places.models import Place, PlaceGeom, CloseMatch
from traces.models import TraceAnnotation

logger = logging.getLogger('mapdata')
PENDING_REFRESH_KEY = "mapdata:pending_refresh"


def mapdata(request, category, id, refresh=False, carousel=False):
    # Private datasets are private (decision 2026-09-30). This check MUST run before
    # generate_mapdata(): that function serves from a file-based cache shared by every
    # requester, so a gate placed after it (or inside it) would be bypassed on a cache hit.
    # A dataset the requester may not view gets the same 404 as one that does not exist,
    # so ids are not confirmed. Collections stay viewable by link and are not gated here.
    withheld = None
    if category == "datasets":
        ds = Dataset.objects.filter(pk=id).first()
        if ds is None or not ds.user_can_view(request.user):
            return JsonResponse({'error': 'Not found'}, status=404)
    else:
        # place#310: a collection stays viewable by link, but members from datasets
        # outside this requester's circle are withheld. The shared cache holds the
        # unfiltered view, so a requester with anything withheld is served a filtered
        # view generated for them and never cached (rare: most viewers of most
        # collections have nothing withheld, and take the cached path as before).
        coll = Collection.objects.filter(pk=id).first()
        if coll is None:
            return JsonResponse({'error': 'Not found'}, status=404)
        withheld = coll.withheld_dataset_pks(request.user) or None
    try:
        data = generate_mapdata(category, id, refresh, withheld_dataset_pks=withheld)
        if carousel:
            data.pop('table', None)
        return JsonResponse(data, safe=False, json_dumps_params={'ensure_ascii': False})
    except Exception as e:
        logger.exception(f"Error generating mapdata for {category}:{id}")
        return JsonResponse({'error': str(e)}, status=500)


class MapdataFileBasedCache(FileBasedCache):
    def __init__(self, dir, params):
        super().__init__(dir, params)

    def _cull(self):
        """Override to disable Django's culling mechanism entirely."""
        pass


@shared_task
def mark_mapdata_for_refresh(category, id, delay=10):
    redis_client = get_redis_client()
    cache_key = f"{category}_{id}"

    if redis_client.sadd(PENDING_REFRESH_KEY, cache_key):
        logger.info(f"Queued mapdata refresh for {cache_key}")
        refresh_mapdata_cache.apply_async((category, id), countdown=delay * 60)
    else:
        logger.debug(f"Refresh of mapdata already queued for {cache_key}")


@shared_task
def refresh_mapdata_cache(category, id):
    try:
        redis_client = get_redis_client()
        cache_key = f"{category}_{id}"
        refresh_was_scheduled = redis_client.srem(PENDING_REFRESH_KEY, cache_key)
        if refresh_was_scheduled:
            try:
                generate_mapdata(category, id, refresh=True)
                logger.info(f"Regenerated mapdata for {category}:{id}, and removed from queue")

            except ObjectDoesNotExist: # Catches Dataset.DoesNotExist, Collection.DoesNotExist, etc.
                logger.warning(
                    f"Orphaned task detected: {category} ID {id} does not exist in DB. Removed from Redis queue."
                )
                return {"status": "orphaned", "category": category, "id": id}

            # If successful (no exception raised):
            return {"status": "success", "category": category, "id": id}
        else:
            logger.info(f"Mapdata refresh for {category}:{id} was already processed or not scheduled.")
        return {"status": "success", "category": category, "id": id}
    except Exception as e:
        logger.error(f"Error regenerating mapdata for {category}:{id} - {e}")
        return {"status": "error", "category": category, "id": id, "error": str(e)}


@shared_task
def delete_mapdata_cache(category, id, refresh=10):
    """
    Delete mapdata cache for a given category and ID, with optional refresh.

    Args:
        category (str): Either 'datasets' or 'collections'.
        id (int): Identifier of the dataset or collection.
        refresh (bool|int, optional): Whether and when to refresh mapdata:
            - False: Delete only, no regeneration.
            - True: Regenerate immediately.
            - int: Delay regeneration by given number of minutes.
            Defaults to 10 (delayed refresh after 10 minutes).

    Returns:
        dict: Status report including category, id, and any error message.
    """
    try:
        cache_key = f"{category}_{id}"
        had_cache = cache.get(cache_key) is not None
        redis_client = get_redis_client()

        if had_cache:
            cache.delete(cache_key)
            logger.info(f"Mapdata cache deleted for {category}:{id}")
            if isinstance(refresh, int):
                redis_client.sadd(PENDING_REFRESH_KEY, cache_key)
                refresh_mapdata_cache.apply_async((category, id), countdown=refresh * 60)
                logger.info(f"Scheduled mapdata refresh in {refresh} minutes for {category}:{id}")
            elif refresh is True:
                redis_client.sadd(PENDING_REFRESH_KEY, cache_key)
                refresh_mapdata_cache.delay(category, id)
                logger.info(f"Immediate mapdata refresh for {category}:{id}")
            else:
                logger.debug(f"No mapdata refresh requested for {category}:{id}")
        else:
            logger.debug(f"No existing cache to delete for {category}:{id}; no refresh scheduled.")

        return {"status": "success", "category": category, "id": id, "had_cache": had_cache}
    except Exception as e:
        logger.error(f"Error deleting mapdata cache for {category}:{id} - {e}")
        return {"status": "error", "category": category, "id": id, "error": str(e)}


def generate_mapdata(category, id, refresh=False, withheld_dataset_pks=None):
    # TODO: Fix use of <category>/<id>/refresh/full to bypass geometry reduction in PLACE branch

    maxNoCacheTime = 0.3  # Cache if generation time is greater than this (seconds)

    ds_id = f"{category}_{id}"
    logger.debug(f"Mapdata requested for {ds_id} (refresh={refresh}).")

    # place#310: a filtered (per-requester) view neither reads nor writes the
    # shared cache, and does not consume a scheduled refresh of the shared view.
    filtered = bool(withheld_dataset_pks) and category != "datasets"

    if not filtered:
        redis_client = get_redis_client()
        refresh_was_scheduled = redis_client.srem(PENDING_REFRESH_KEY, ds_id)

        # Check if cached data exists and return it if found
        if not refresh and not refresh_was_scheduled:
            cached_data = cache.get(ds_id)
            if cached_data is not None:
                logger.debug("Found cached mapdata.")
                return cached_data

        cache.delete(ds_id)
    start_time = time.time()

    mapdata = (mapdata_dataset(id) if category == "datasets"
               else mapdata_collection(id, withheld_dataset_pks=withheld_dataset_pks if filtered else None))

    # As a concept, `granularity` is a measure of the precision of the geometry. In LPF this is represented as
    # `approximation` with a `type` of either:
    # a) `geo:hasSpatialAccuracy` with a `tolerance` value in kilometres, or
    # b) Qualitative approximation types (geo:sfWithin, crm:P189_approximates) without a `tolerance` value.
    # WHG cannot at present handle different `granularity` values for different geometries in a GeometryCollection:
    # instead, the largest `granularity` value is used for the entire GeometryCollection.
    # If a feature's geometry has `granularity`, or if the geometry is a GeometryCollection with any subgeometry
    # having `granularity`, copy the largest `granularity` value to the feature's properties.
    for feature in mapdata["features"]:
        geom = feature.get("geometry", None)
        if geom is None:
            continue

        granularity = None

        def extract_granularity(g):
            approx = g.get("approximation")
            if not approx or not isinstance(approx, dict):
                return None
            approx_type = approx.get("type")

            # Quantified accuracy with tolerance in km
            if approx_type == "geo:hasSpatialAccuracy":
                return approx.get("tolerance", 0)

            # Qualitative approximation types - all return 0 (meaning "approximate but unquantified")
            # These will be rendered with dashed outlines
            elif approx_type in (
                "geo:sfWithin",                  # Maximum extent (Polygon/MultiPolygon only)
                "crm:P189_approximates",         # CIDOC-CRM approximation
            ):
                # geo:sfWithin only applies to Polygons
                if approx_type == "geo:sfWithin" and g.get("type") not in ("Polygon", "MultiPolygon"):
                    return None
                return 0

            return None

        if geom.get("type") == "GeometryCollection":
            granularities = []
            for subgeom in geom.get("geometries", []):
                g = extract_granularity(subgeom)
                if g is not None:
                    granularities.append(g)
                subgeom.pop("approximation", None)
            if granularities:
                granularity = max(granularities)
        else:
            granularity = extract_granularity(geom)
            geom.pop("approximation", None)

        # Add granularity property for any approximation (including qualitative ones with granularity=0)
        # This allows frontend to style features with dashed borders via the "Granular" layer
        if granularity is not None:
            feature.setdefault("properties", {})["granularity"] = granularity

    grouped = {
        "Table": [],
        "MultiDataset": [],
        "Point": [],
        "Polygon": [],  # Lines and Polygons without granularity
        "Granular": [],  # Lines and Polygons with granularity
    }
    multi_relations = set()
    default_group = grouped["Point"]

    # Global counter for unique feature IDs across all geometry type layers
    global_feature_id = 0

    # Properties to retain for map features
    # table_id: Index in table features array for direct lookup (provides access to all table data including pid)
    required_keys = {"min", "max", "relation", "granularity", "table_id"}

    # Flag to detect if dataset has multitemporal GeometryCollections
    has_multitemporal_geometries = False

    def trim_properties(f, g):
        """Return a copy of feature with minimal properties, rounded and validated geometry (or None if invalid)."""
        nonlocal global_feature_id
        geometry = None
        if g:
            try:
                # Extract only standard GeoJSON properties (type and coordinates)
                # This strips out LPF-specific properties like 'when', 'approximation', etc.
                geom_type = g.get("type")
                coords = g.get("coordinates")

                if not geom_type or coords is None:
                    logger.warning(f"Feature {f.get('id')}: Missing type or coordinates in geometry")
                    geometry = None
                else:
                    clean_geom = {
                        "type": geom_type,
                        "coordinates": coords
                    }

                    # Round coordinates
                    rounded = {
                        "type": clean_geom["type"],
                        "coordinates": round_coords(clean_geom["coordinates"])
                    }

                    # Use Shapely to validate and ensure proper GeoJSON structure
                    try:
                        shapely_geom = shape(rounded)
                        if shapely_geom.is_valid:
                            geometry = mapping(shapely_geom)
                        else:
                            logger.warning(f"Feature {f.get('id')}: Shapely reports invalid {geom_type} geometry")
                            geometry = None
                    except Exception as shapely_error:
                        logger.warning(f"Feature {f.get('id')}: Shapely validation error for {geom_type}: {shapely_error}")
                        geometry = None

            except KeyError as e:
                logger.warning(f"Feature {f.get('id')}: KeyError accessing geometry field: {e}")
                geometry = None
            except Exception as e:
                logger.warning(f"Feature {f.get('id')}: Error processing {g.get('type', 'unknown')} geometry: {e}")
                geometry = None

        feature_id = global_feature_id
        global_feature_id += 1

        return {
            "type": "Feature",
            "geometry": geometry,
            "properties": {k: v for k, v in f.get("properties", {}).items() if k in required_keys},
            "id": feature_id
        }

    for index, feature in enumerate(mapdata["features"]):

        geom = feature.get("geometry")
        props = feature.get("properties", {})

        # Add table_id for linking map features back to table
        props["table_id"] = index

        grouped["Table"].append({
            "type": "Feature",
            "geometry": {"type": geom["type"]} if geom and "type" in geom else None,
            "properties": {**props, "dsid": id, "dslabel": mapdata["label"] if "label" in mapdata else None,
                           "ds_id": ds_id, "id": index},
        })

        relation = str(props.get("relation", ""))
        if "|" in relation:
            multi_relations.add(relation)

        if not geom:
            default_group.append(trim_properties(feature, None))
            continue

        gtype = geom["type"]

        if gtype == "GeometryCollection":
            # Explode GeometryCollection into separate features, each with its own temporal range
            for subgeom in geom.get("geometries", []):
                subtype = subgeom["type"]
                base_type = "Point" if subtype.removeprefix("Multi") == "Point" else "Granular" if "granularity" in feature["properties"] else "Polygon"

                # Extract temporal range from this specific geometry
                geom_min = None
                geom_max = None
                when = historical_when(subgeom.get("when", {}))
                timespans = when.get("timespans", [])

                if timespans:
                    # We have a multitemporal GeometryCollection
                    has_multitemporal_geometries = True
                    all_years = []
                    for ts in timespans:
                        if 'start' in ts:
                            if 'latest' in ts['start']:
                                try:
                                    all_years.append(int(ts['start']['latest']))
                                except (ValueError, TypeError):
                                    pass
                            elif 'earliest' in ts['start']:
                                try:
                                    all_years.append(int(ts['start']['earliest']))
                                except (ValueError, TypeError):
                                    pass
                        if 'end' in ts:
                            if 'earliest' in ts['end']:
                                try:
                                    all_years.append(int(ts['end']['earliest']))
                                except (ValueError, TypeError):
                                    pass
                            elif 'latest' in ts['end']:
                                try:
                                    all_years.append(int(ts['end']['latest']))
                                except (ValueError, TypeError):
                                    pass

                    if all_years:
                        geom_min = min(all_years)
                        geom_max = max(all_years)

                # Create a copy of the feature properties with this geometry's temporal range
                geom_props = props.copy()
                if geom_min is not None and geom_max is not None:
                    geom_props["min"] = geom_min
                    geom_props["max"] = geom_max

                # Create feature with individual geometry (clean - without 'when' or 'approximation')
                clean_geom = {
                    "type": subgeom["type"],
                    "coordinates": subgeom["coordinates"]
                }

                trimmed = trim_properties({"properties": geom_props}, clean_geom)
                grouped[base_type].append(trimmed)

        else:
            base_type = "Point" if gtype.removeprefix("Multi") == "Point" else "Granular" if "granularity" in feature[
                "properties"] else "Polygon"
            trimmed = trim_properties(feature, geom)
            if base_type in grouped:
                grouped[base_type].append(trimmed)

    mapdata_result = {
        key: ({"features": features} if key in ["table"] else {
            "type": "FeatureCollection", "features": features
        })
        for key, features in {
            "table": grouped["Table"],
            "point": grouped["Point"],
            "polygon": grouped["Polygon"],
            "granular": grouped["Granular"],
        }.items()
        if features
    }

    layers = [key for key in mapdata_result.keys() if key != "table"]

    extent = mapdata.get("extent")
    if extent:
        west, south, east, north = extent
        width = (east - west) if (east >= west) else (360 + east - west)
        height = north - south
        globeMode = width <= 180 and height <= 180
    else:
        globeMode = False

    minmax = mapdata.get("minmax") or [None, None]

    mapdata_result["metadata"] = {
        "id": id,
        "ds_type": category,
        "ds_id": ds_id,
        "label": mapdata.get("label", None),
        "title": mapdata.get("title", None),
        "attribution": attribution_from_csl(json.loads(mapdata.get("citation", None))),
        "layers": layers,
        "modified": mapdata.get("modified", None),
        "min": minmax[0],
        "max": minmax[1],
        "seqmin": mapdata.get("seqmin", None),
        "seqmax": mapdata.get("seqmax", None),
        "num_places": len(mapdata["features"]),
        "bounds": (
            json.loads(mapdata["bounds"].geojson)
            if mapdata.get("bounds") is not None
            else None
        ),
        "extent": mapdata.get("extent") or None,  # Buffered bounds, may be None
        "globeMode": globeMode,
        "coordinate_density": mapdata.get("coordinate_density", None),
        "datasets": mapdata.get("datasets", None),
        "relations": mapdata.get("relations", None),
        "multi_relations": list(multi_relations) if multi_relations else [],
        "has_multitemporal_geometries": has_multitemporal_geometries,  # Flag for temporal optimization
        # Default values for visParameters:
        # tabulate: 'initial'|true|false - include sortable table column, 'initial' indicating the initial sort column
        # temporal_control: 'player'|'filter'|null - control to be displayed when sorting on this column
        # trail: true|false - whether to include ant-trail motion indicators on map
        "visParameters": mapdata.get("visParameters",
                                     "{'seq': {'tabulate': false, 'temporal_control': null, 'trail': true}, 'min': {'tabulate': false, 'temporal_control': null, 'trail': true}, 'max': {'tabulate': false, 'temporal_control': null, 'trail': false}}"),
    }

    # logger.debug("Resulting mapdata: %s", mapdata_result)
    # mapdata_result = mapdata

    response_time = time.time() - start_time
    logger.debug(f"Mapdata generation time: {response_time:.2f} seconds")

    if filtered:
        logger.debug("Filtered mapdata (place#310): not cached.")
    elif response_time > maxNoCacheTime:
        logger.debug("Caching mapdata.")
        cache.set(ds_id, mapdata_result)
    else:
        logger.debug("No need to cache mapdata.")

    return mapdata_result


def mapdata_dataset(id, task_id=None, chunk_size=1000):
    ds = get_object_or_404(Dataset, pk=id)

    if task_id:
        redis_client = get_redis_client()
        redis_client.hset(task_id, 'mapdata_start_time', timezone.now().isoformat())
        redis_client.hset(task_id, 'queued_features', ds.numrows)

    features = []
    redis_batch_size = 100
    feature_index = 0  # Global feature index for unique IDs

    bbox = ds.bbox or compute_dataset_bbox(ds.label)

    # Get the extent directly from the dataset's bbox
    buffered_extent = buffered_extent_from_bbox(bbox)

    # Prefetch related geometries using Prefetch object
    places_qs = ds.places.prefetch_related(
        Prefetch(
            'geoms',
            queryset=PlaceGeom.objects.only('place_id', 'jsonb', 'geom'),
            to_attr='prefetched_geoms'
        )
    ).values('id', 'src_id', 'title', 'fclasses', 'review_wd', 'review_tgn', 'review_whg', 'minmax').order_by('id')

    place_iterator = iter(places_qs)

    while True:
        chunk = list(islice(place_iterator, chunk_size))
        if not chunk:
            break

        place_ids = [place['id'] for place in chunk]

        # Fetch full Place instances with prefetched geoms
        full_places = ds.places.filter(id__in=place_ids).prefetch_related(
            Prefetch(
                'geoms',
                queryset=PlaceGeom.objects.only('place_id', 'jsonb', 'geom'),
                to_attr='prefetched_geoms'
            )
        )

        place_map = {p.id: p for p in full_places}

        for place in chunk:
            place_obj = place_map[place['id']]
            geom_list = [g.jsonb for g in getattr(place_obj, 'prefetched_geoms', [])]

            # 1. Check if minmax exists and contains no None values
            mm = place.get('minmax')
            f_min, f_max = mm if (mm and None not in mm) else ("null", "null")

            # 2. Determine Geometry (0 = None, 1 = Single, >1 = Collection)
            geometry = (
                geom_list[0] if len(geom_list) == 1 else
                {"type": "GeometryCollection", "geometries": geom_list} if geom_list else
                None
            )

            feature = {
                "type": "Feature",
                "id": feature_index,
                "properties": {
                    "pid": place['id'],
                    "src_id": place['src_id'],
                    "title": place['title'],
                    "fclasses": place['fclasses'],
                    "review_wd": place['review_wd'],
                    "review_tgn": place['review_tgn'],
                    "review_whg": place['review_whg'],
                    # TODO: UI may throw errors because the minmax range is not representative of temporally-discontinuous geometries
                    "min": f_min,
                    "max": f_max,
                },
                "geometry": geometry
            }
            features.append(feature)
            feature_index += 1

            if task_id and feature_index % redis_batch_size == 0:
                redis_client.hincrby(task_id, 'queued_features', -redis_batch_size)

    if task_id:
        redis_client.hincrby(task_id, 'queued_features', -(feature_index % redis_batch_size))

    return {
        "title": ds.title,
        "label": ds.label,
        "modified": ds.last_modified_text,
        "contributors": ds.contributors,
        "citation": ds.citation_csl,
        "creator": ds.creator,
        "minmax": ds.minmax,
        "bounds": bbox,
        "extent": buffered_extent,
        "coordinate_density": ds.coordinate_density,
        "visParameters": ds.vis_parameters,
        "type": "FeatureCollection",
        "features": features,
    }


def mapdata_collection(id, withheld_dataset_pks=None):
    collection = get_object_or_404(Collection, id=id)
    withheld = frozenset(withheld_dataset_pks or ())

    # place#310: the stored bbox covers every member; a filtered view gets a
    # bbox of the members it shows.
    if withheld:
        bbox = compute_collection_bbox(collection, withheld_dataset_pks=withheld)
    else:
        bbox = collection.bbox or compute_collection_bbox(collection)

    feature_collection = {
        "title": collection.title,
        "creator": collection.creator,
        "type": "FeatureCollection",
        "features": [],
        "bounds": bbox,
        "extent": buffered_extent_from_bbox(bbox),
        "coordinate_density": collection.coordinate_density,
        "visParameters": collection.vis_parameters,
        "citation": collection.citation_csl
    }

    if collection.collection_class == 'place':
        return mapdata_collection_place(collection, feature_collection, withheld)
    else:
        return mapdata_collection_dataset(collection, feature_collection, withheld)


def mapdata_collection_place(collection, feature_collection, withheld=frozenset()):
    traces = collection.traces.filter(archived=False).select_related('place')
    withheld_labels = set()
    if withheld:  # place#310
        traces = traces.exclude(place__dataset__id__in=withheld)
        # ...and a visible place must not borrow its geometry from a close match
        # that sits in a withheld dataset (include_matches below).
        withheld_labels = set(Dataset.objects.filter(id__in=withheld).values_list('label', flat=True))
    reduce_geometry = any(facet.get("trail") for facet in collection.vis_parameters.values())
    feature_collection["relations"] = collection.rel_keywords

    # Prefetch geoms for places to avoid querying them multiple times
    places = {trace.place.id: trace.place for trace in traces.prefetch_related('place__geoms')}

    seq_values = []
    years = []

    for index, trace in enumerate(traces):
        place = places[trace.place.id]
        first_anno_sequence = place.annos.first().sequence if place.annos.exists() else None
        if first_anno_sequence is not None:
            seq_values.append(first_anno_sequence)
        reference_place = place
        if trace.include_matches:
            matches = [m for m in place.matches if m.dataset_id not in withheld_labels]
            if matches:
                reference_place = matches[0]

        geometry_collection = None
        if reference_place.geoms.exists():
            # Perform the union of geometries only once for the place
            unioned_geometry = reference_place.geoms.aggregate(union=Union('geom'))['union']
            if unioned_geometry:
                try:
                    centroid = unioned_geometry.centroid if reduce_geometry else None
                    geometry_collection = json.loads(
                        GeometryCollection(centroid if centroid else unioned_geometry).geojson)
                except (TypeError, ValueError) as e:
                    logger.debug(f"Error with geometry collection for place {place.id}: {e}", unioned_geometry)
                    geometry_collection = json.loads(
                        GeometryCollection(centroid if centroid else list(unioned_geometry)).geojson)

        feature = {
            "type": "Feature",
            "properties": {
                "pid": place.id,
                "cid": collection.id,
                "title": place.title,
                "fclasses": place.fclasses,
                "ccodes": place.ccodes,
                "relation": trace.relation[0] if trace.relation else None,
                "min": year_from_string(trace.start) if trace.start else None,
                "max": year_from_string(trace.end) if trace.end else None,
                "note": trace.note,
                "seq": first_anno_sequence,
            },
            "geometry": geometry_collection
        }

        if trace.include_matches and place != reference_place:
            feature["properties"]["geometry_pid"] = reference_place.id

        feature_collection["features"].append(feature)

        # Collect years for minmax calculation
        if feature["properties"]["min"]:
            years.append(feature["properties"]["min"])
        if feature["properties"]["max"]:
            years.append(feature["properties"]["max"])

    if seq_values:
        feature_collection["seqmin"] = min(seq_values)
        feature_collection["seqmax"] = max(seq_values)

    feature_collection["minmax"] = [min(years), max(years)] if years else [None, None]

    return feature_collection


def mapdata_collection_dataset(collection, feature_collection, withheld=frozenset()):
    '''
    Construct families of matched places within collection
    '''

    # Prefetch geoms for all places in collection
    collection_places_all = collection.places_all
    if withheld:  # place#310
        collection_places_all = collection_places_all.exclude(dataset__id__in=withheld)
    collection_places_all = collection_places_all.prefetch_related('geoms')

    # Get close matches in one query
    close_matches = CloseMatch.objects.filter(
        Q(place_a__in=collection_places_all) & Q(place_b__in=collection_places_all)
    ).values_list('place_a_id', 'place_b_id')

    # Create a graph of close matches (using networkx)
    G = nx.Graph(list(close_matches)) if close_matches else nx.Graph()
    families = list(nx.connected_components(G))

    # Process unmatched places
    unmatched_places = collection_places_all.exclude(id__in=G.nodes).order_by('id')

    logger.debug(
        f"Collection {collection.id}: {collection_places_all.count()} places sorted into {len(families)} families and {len(unmatched_places)} unmatched.")

    # Helper function to aggregate place information
    def aggregate_place_info(place):
        geometries = place.geoms.all() or None
        geometry_collection = None
        if geometries:
            unioned_geometry = geometries.aggregate(union=Union('geom'))['union']
            if unioned_geometry:
                try:
                    geometry_collection = json.loads(GeometryCollection(unioned_geometry).geojson)
                except (TypeError, ValueError) as e:
                    logger.debug(f"Error with geometry collection for place {place.id}: {e}", unioned_geometry)
                    geometry_collection = json.loads(GeometryCollection(list(unioned_geometry)).geojson)

        place_min, place_max = place.minmax or (None, None)
        return {
            "id": str(place.id),
            "src_id": [place.src_id] if isinstance(place.src_id, int) else place.src_id,
            "title": place.title,
            "fclasses": sorted(set(fc for fc in place.fclasses if fc)) if place.fclasses else [],
            "ccodes": place.ccodes,
            "min": "null" if place_min is None else place_min,
            "max": "null" if place_max is None else place_max,
            "seq": None,
            "geometry": geometry_collection
        }

    # Aggregate info for unmatched places
    places_info = [aggregate_place_info(place) for place in unmatched_places]

    # Process families of places
    for family in families:
        family_members = Place.objects.filter(id__in=family)
        family_place_geoms = PlaceGeom.objects.filter(place_id__in=family)

        # Create a pseudo "family" place object for aggregation
        family_place = type('FamilyPlace', (object,), {})()
        family_place.id = "-".join(str(place_id) for place_id in sorted(family))

        # Directly use set and sorted to handle duplicates efficiently
        family_place.src_id = sorted(set(family_members.values_list('src_id', flat=True)))
        family_place.title = "|".join(set(family_members.values_list('title', flat=True)))
        family_place.ccodes = sorted(set(chain.from_iterable(family_members.values_list('ccodes', flat=True))))
        family_place.fclasses = sorted(
            set(chain.from_iterable(filter(None, family_members.values_list('fclasses', flat=True)))))

        family_place.minmax = [
            min(filter(None, family_members.values_list('minmax__0', flat=True)), default=None),
            max(filter(None, family_members.values_list('minmax__1', flat=True)), default=None)
        ]

        family_place.geoms = family_place_geoms
        family_place.seq = None

        family_info = aggregate_place_info(family_place)
        places_info.append(family_info)

    # Sort places and add to feature collection
    places_info.sort(key=lambda x: x['id'])
    places_info = [{'pid': place_info.pop('id'), **place_info} for place_info in places_info]

    dataset_lookup = {
        str(place.id): set(ds.id for ds in collection.datasets.filter(places=place))
        for place in collection_places_all
    }

    for index, place_info in enumerate(places_info):
        pid_values = place_info['pid'].split('-') if isinstance(place_info['pid'], str) else [place_info['pid']]
        unique_ids = {
            dataset_id
            for pid in pid_values
            if pid.isdigit() and pid in dataset_lookup  # Check if pid is a digit and exists in dataset_lookup
            for dataset_id in dataset_lookup[pid]  # Get the datasets corresponding to the place_id (pid)
        }
        place_info["relation"] = "|".join(sorted(str(unique_id) for unique_id in unique_ids))

        # Construct the feature object for the collection
        feature = {
            "type": "Feature",
            "geometry": place_info.pop('geometry'),
            "properties": place_info
        }
        feature_collection["features"].append(feature)

    # Aggregate min-max values for the feature collection
    min_max_values = [(float(place_info["min"]), float(place_info["max"])) for place_info in places_info if
                      place_info["min"] != "null" and place_info["max"] != "null"]
    feature_collection["minmax"] = compute_minmax([
        {"min": str(v[0]), "max": str(v[1])}
        for v in min_max_values
        if v[0] is not None and v[1] is not None
    ])

    feature_collection["datasets"] = list(
        collection.datasets.exclude(id__in=withheld).values("id", "title") if withheld
        else collection.datasets.values("id", "title"))

    return feature_collection


"""
Cache Management Functions
"""

# Signal registration
models_to_watch = [Dataset, Collection, CollDataset, CollPlace, Place, PlaceGeom, TraceAnnotation]


def get_mapdata_targets(instance):
    """
    Given a model instance, return a list of (category, id) tuples representing
    the affected mapdata targets (datasets or collections).

    This includes direct references as well as indirect relationships through
    CollDataset and CollPlace links.
    """
    targets = set()

    if isinstance(instance, Dataset):
        targets.add(("datasets", instance.id))
        coll_ids = CollDataset.objects.filter(dataset=instance).values_list('collection_id', flat=True)
        targets.update([("collections", cid) for cid in coll_ids])

    elif isinstance(instance, Collection):
        targets.add(("collections", instance.id))

    elif isinstance(instance, CollDataset):
        if instance.collection:
            targets.add(("collections", instance.collection.id))

    elif isinstance(instance, CollPlace):
        if instance.collection:
            targets.add(("collections", instance.collection.id))

    elif isinstance(instance, Place):
        # Dataset that the place belongs to
        targets.add(("datasets", instance.dataset.id))
        # Collections that include this place directly
        coll_ids_place = CollPlace.objects.filter(place=instance).values_list('collection_id', flat=True)
        targets.update([("collections", cid) for cid in coll_ids_place])
        # Collections that include the place's dataset (indirect)
        coll_ids_dataset = CollDataset.objects.filter(dataset__label=instance.dataset.label).values_list(
            'collection_id', flat=True)
        targets.update([("collections", cid) for cid in coll_ids_dataset])

    elif isinstance(instance, PlaceGeom):
        if instance.place:
            place = instance.place
            # Add dataset related to the place
            if place.dataset:
                targets.add(("datasets", place.dataset.id))

            # Get collections related to the place
            collections = place.collections.all()  # Use the `collections` property
            for cp in collections:
                if cp.collection:
                    targets.add(("collections", cp.collection.id))

            # Add CollDatasets for the place's dataset
            coll_ids = CollDataset.objects.filter(dataset=place.dataset).values_list('collection_id', flat=True)
            targets.update([("collections", cid) for cid in coll_ids])

    elif isinstance(instance, TraceAnnotation):
        if instance.collection:
            targets.add(("collections", instance.collection.id))

    return list(targets)


def handle_mapdata_change(instance, **kwargs):
    """
    Called on post_save and post_delete to queue cache deletion and refresh.
    """
    targets = get_mapdata_targets(instance)
    redis_client = get_redis_client()

    if kwargs.get('signal') == post_delete and isinstance(instance, (Dataset, Collection)):
        for category, id in targets:
            cache_key = f"{category}_{id}"
            redis_client.srem(PENDING_REFRESH_KEY, cache_key)
            delete_mapdata_cache.delay(category, id, refresh=False)
            logger.info(f"Deleted mapdata cache without refresh for {category}:{id} and removed from refresh queue")
    else:
        for category, id in targets:
            mark_mapdata_for_refresh.delay(category, id, delay=10)


for model in models_to_watch:
    post_save.connect(handle_mapdata_change, sender=model, dispatch_uid=f"{model.__name__}_post_save_mapdata")
    post_delete.connect(handle_mapdata_change, sender=model, dispatch_uid=f"{model.__name__}_post_delete_mapdata")

"""
Helper Functions
"""


def buffered_extent_from_bbox(bbox, buffer_distance=0.1):
    return bbox.buffer(buffer_distance).extent if isinstance(bbox, Polygon) else None


def attribution_from_csl(citation, max_title_length=60):
    """
    Returns a condensed attribution string from a CSL citation dict.
    Format: "Author(s), Year – Title"

    The result is placed verbatim into a MapLibre source ``attribution``, which MapLibre
    renders as HTML (and whose sanitiser is bypassable: GHSA-jrc7-96c5-q579). Every part
    here is user-entered (dataset/collection title, creator names, issued date), so each is
    HTML-escaped HERE, after truncation (so an entity is never cut in half). The result is a
    plain, already-escaped string: the client (whg_maplibre.js newSource, mapdata branch)
    passes ``metadata.attribution`` through unchanged and must NOT escape it again.
    """
    authors = []
    for author in citation.get("author", []):
        if "literal" in author:
            authors.append(author["literal"])
        elif "family" in author:
            initial = author.get("given", "")[:1]
            name = author["family"]
            if initial:
                name += f" {initial}."
            authors.append(name)

    # Format author string
    if not authors:
        author_str = "Unknown"
    elif len(authors) == 1:
        author_str = authors[0]
    elif len(authors) == 2:
        author_str = f"{authors[0]} & {authors[1]}"
    else:
        author_str = f"{authors[0]} et al."

    # Extract year
    try:
        year = citation["issued"]["date-parts"][0][0]
    except (KeyError, IndexError, TypeError):
        year = "n.d."  # no date

    # Handle title
    title = citation.get("title", "")
    if len(title) > max_title_length:
        title = title[: max_title_length - 1] + "…"

    # Escape the user-derived pieces (see docstring). The f-string below builds a plain str
    # from escape()'s SafeString pieces, so the output stays an ordinary string.
    author_str = escape(author_str)
    year = escape(year)
    title = escape(title)

    return f"{author_str}, {year} – {title}" if title else f"{author_str}, {year}"


def get_redis_client():
    return get_redis_connection("property_cache")


def compute_minmax(places_info):
    """
    Computes the global min and max values from a list of place info dicts.
    Expects each dict to have string 'min' and 'max' keys.
    Returns a [min, max] list as strings, or [None, None] if unavailable.
    """
    try:
        arr = np.array([
            (float(p["min"]), float(p["max"]))
            for p in places_info
            if p["min"] != "null" and p["max"] != "null"
        ])
        if arr.size > 0:
            return [str(np.min(arr[:, 0])), str(np.max(arr[:, 1]))]
    except Exception as e:
        logger.warning(f"Failed to compute minmax: {e}")
    return [None, None]


def round_coords(coords, precision=6):
    """Recursively round coordinates to the specified precision."""
    if isinstance(coords, (float, int)):
        return round(coords, precision)
    elif isinstance(coords, list):
        return [round_coords(item, precision) for item in coords]
    else:
        return coords  # Return other data types as is
