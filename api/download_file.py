import json
import logging
import os
import time
import zlib
from urllib.parse import quote as urlquote

import redis
from celery import shared_task
from celery.contrib.abortable import AbortableTask
from django.conf import settings

from api.schemas import TYPE_MAP
from api.serializers_api import PlaceFeatureSerializer

# Redis client for coordination
redis_client = redis.Redis.from_url(settings.CELERY_BROKER_URL)

# File storage paths
CACHE_DIR = os.path.join(settings.MEDIA_ROOT, 'downloads')
os.makedirs(CACHE_DIR, exist_ok=True)

logger = logging.getLogger('reconciliation')

# Constants for TSV geometry handling
MAX_WKT_LENGTH = 10000  # Max characters for WKT field
SIMPLIFY_TOLERANCE = 0.01  # Degrees for geometry simplification


class FileCache:
    """Generic cache manager for LPF or TSV exports"""

    @staticmethod
    def get_cache_path(obj_type, obj_id, filetype='lpf'):
        ext = 'tsv.gz' if filetype == 'tsv' else 'lpf.gz'
        return os.path.join(CACHE_DIR, f"whg_{obj_type}_{obj_id}.{ext}")

    @staticmethod
    def get_build_lock_key(obj_type, obj_id, filetype='lpf'):
        return f"{filetype}_build_lock:{obj_type}:{obj_id}"

    @staticmethod
    def get_build_task_key(obj_type, obj_id, filetype='lpf'):
        return f"{filetype}_build_task:{obj_type}:{obj_id}"

    @staticmethod
    def get_last_rebuild_key(obj_type, obj_id, filetype='lpf'):
        return f"{filetype}_last_rebuild:{obj_type}:{obj_id}"

    @staticmethod
    def is_cached(obj_type, obj_id, filetype='lpf'):
        return os.path.exists(FileCache.get_cache_path(obj_type, obj_id, filetype))

    @staticmethod
    def is_building(obj_type, obj_id, filetype='lpf'):
        lock_key = FileCache.get_build_lock_key(obj_type, obj_id, filetype)
        return redis_client.exists(lock_key)

    @staticmethod
    def acquire_build_lock(obj_type, obj_id, filetype='lpf', timeout=3600):
        lock_key = FileCache.get_build_lock_key(obj_type, obj_id, filetype)
        return redis_client.set(lock_key, "building", ex=timeout, nx=True)

    @staticmethod
    def release_build_lock(obj_type, obj_id, filetype='lpf'):
        lock_key = FileCache.get_build_lock_key(obj_type, obj_id, filetype)
        redis_client.delete(lock_key)

    @staticmethod
    def store_build_task_id(obj_type, obj_id, task_id, filetype='lpf'):
        task_key = FileCache.get_build_task_key(obj_type, obj_id, filetype)
        redis_client.set(task_key, task_id, ex=3600)

    @staticmethod
    def get_build_task_id(obj_type, obj_id, filetype='lpf'):
        task_key = FileCache.get_build_task_key(obj_type, obj_id, filetype)
        task_id = redis_client.get(task_key)
        return task_id.decode() if task_id else None

    @staticmethod
    def clear_build_task_id(obj_type, obj_id, filetype='lpf'):
        task_key = FileCache.get_build_task_key(obj_type, obj_id, filetype)
        redis_client.delete(task_key)

    @staticmethod
    def should_throttle_rebuild(obj_type, obj_id, filetype='lpf', throttle_seconds=300):
        last_key = FileCache.get_last_rebuild_key(obj_type, obj_id, filetype)
        last_rebuild = redis_client.get(last_key)
        if last_rebuild:
            last_time = float(last_rebuild.decode())
            if time.time() - last_time < throttle_seconds:
                return True
        return False

    @staticmethod
    def get_pending_rebuild_key(obj_type, obj_id, filetype='lpf'):
        return f"{filetype}_pending_rebuild:{obj_type}:{obj_id}"

    @staticmethod
    def mark_pending_rebuild(obj_type, obj_id, filetype='lpf'):
        pending_key = FileCache.get_pending_rebuild_key(obj_type, obj_id, filetype)
        redis_client.set(pending_key, str(time.time()), ex=86400)

    @staticmethod
    def has_pending_rebuild(obj_type, obj_id, filetype='lpf'):
        pending_key = FileCache.get_pending_rebuild_key(obj_type, obj_id, filetype)
        return redis_client.exists(pending_key)

    @staticmethod
    def clear_pending_rebuild(obj_type, obj_id, filetype='lpf'):
        pending_key = FileCache.get_pending_rebuild_key(obj_type, obj_id, filetype)
        redis_client.delete(pending_key)

    @staticmethod
    def record_rebuild_time(obj_type, obj_id, filetype='lpf'):
        last_key = FileCache.get_last_rebuild_key(obj_type, obj_id, filetype)
        redis_client.set(last_key, str(time.time()), ex=86400)

    @staticmethod
    def delete_cache(obj_type, obj_id, filetype='lpf'):
        path = FileCache.get_cache_path(obj_type, obj_id, filetype)
        if os.path.exists(path):
            os.remove(path)
            return True
        return False

    @staticmethod
    def cancel_current_build(obj_type, obj_id, filetype='lpf'):
        task_id = FileCache.get_build_task_id(obj_type, obj_id, filetype)
        if task_id:
            try:
                from celery import current_app
                current_app.control.revoke(task_id, terminate=True)
                FileCache.release_build_lock(obj_type, obj_id, filetype)
                FileCache.clear_build_task_id(obj_type, obj_id, filetype)
                return True
            except Exception as e:
                logger.warning(f"Error cancelling {filetype} build task {task_id}: {e}")
        return False


def stream_from_file(filepath):
    """Stream a pre-built gzipped cache file"""
    with open(filepath, 'rb') as f:
        while chunk := f.read(8192):
            yield chunk


def build_streaming_download_response(request, obj_type, obj, filetype='lpf'):
    """Return a configured ``StreamingHttpResponse`` that streams ``obj`` as a
    gzipped LPF or TSV download.

    Extracted from ``api.views_entity.EntityFeatureView`` so the same
    cache-aware streaming path can serve BOTH the legacy dataset/collection UI
    and the Atlas Gazetteers panel's download buttons (place#136) without
    either re-implementing the cache-lock / header logic. Callers are
    responsible for authorisation and for the ``obj.downloadable`` gate — this
    helper only builds the response once an object is cleared for download.

    ``obj`` must be a resolved model instance (a ``Dataset`` or place-class
    ``Collection``); ``obj_type``/``filetype`` follow the same conventions as
    the entity API (``filetype`` ∈ {``lpf``, ``tsv``}).
    """
    from django.http import StreamingHttpResponse

    obj_id = str(obj.pk)
    content_type = ("application/geo+json" if filetype == 'lpf'
                    else "text/tab-separated-values")
    cache_path = FileCache.get_cache_path(obj_type, obj_id, filetype=filetype)
    filename = f"whg_{obj_type}_{obj_id}.{filetype}"

    # place#310: a collection holding places from a dataset outside this
    # requester's circle is streamed live for them with those places withheld,
    # and never from (or into) the shared file cache, which is one file per
    # collection for every requester.
    viewer = None
    if obj_type == 'collection' and hasattr(obj, 'withheld_dataset_pks'):
        if obj.withheld_dataset_pks(getattr(request, 'user', None)):
            viewer = request.user

    if viewer is not None:
        logger.debug(f"Streaming filtered {filetype.upper()} for {obj_type}:{obj_id} (uncached)")
        response = StreamingHttpResponse(
            stream_live(obj_type, obj, request, filetype=filetype, viewer=viewer),
            content_type=content_type)
    # Stream from cache if available.
    elif FileCache.is_cached(obj_type, obj_id, filetype=filetype):
        logger.debug(f"Serving cached {filetype.upper()} for {obj_type}:{obj_id}")
        response = StreamingHttpResponse(
            stream_from_file(cache_path), content_type=content_type)
        response["Content-Length"] = str(os.path.getsize(cache_path))
    else:
        # Cache miss. The first request to win the build lock streams live AND
        # writes the cache (publish-on-complete, so an interrupted stream can't
        # poison the cache — see developer/diagnosis-truncated-lpf-downloads.md).
        if not FileCache.is_building(obj_type, obj_id, filetype=filetype) \
                and FileCache.acquire_build_lock(obj_type, obj_id, filetype=filetype):
            logger.debug(f"Acquired build lock for {filetype.upper()} {obj_type}:{obj_id}")
            response = StreamingHttpResponse(
                stream_live(obj_type, obj, request,
                            cache_filepath=cache_path, filetype=filetype),
                content_type=content_type)
        else:
            # Someone else holds the lock (or is building) — stream live, no cache.
            logger.debug(f"Cache busy for {filetype.upper()} {obj_type}:{obj_id}, streaming live")
            response = StreamingHttpResponse(
                stream_live(obj_type, obj, request, filetype=filetype),
                content_type=content_type)

    response['Content-Disposition'] = f'attachment; filename="{urlquote(filename)}"'
    response['Content-Encoding'] = 'gzip'
    response['X-Format'] = ('Linked Places Format (LPF)' if filetype == 'lpf'
                            else 'Tab-separated values (TSV)')
    response['X-Format-Version'] = 'v1.1' if filetype == 'lpf' else 'v1'
    response['X-Compatible-With'] = 'GeoJSON' if filetype == 'lpf' else 'WHG TSV consumer'
    return response


def stream_live(obj_type, obj, request, filetype='lpf', cache_filepath=None, viewer=None):
    """
    Generic streaming generator for LPF or TSV

    ``viewer``: when set, a place collection's members from datasets outside
    this user's circle are withheld (place#310); the caller must not cache the
    result (``cache_filepath`` is ignored).
    """
    if viewer is not None:
        cache_filepath = None

    def _collection_places():
        return obj.visible_thru_places(viewer) if viewer is not None else obj.places.all()
    cache_file = None
    if cache_filepath:
        # open a .tmp file while streaming so partial outputs never replace the final file
        cache_file = open(cache_filepath + '.tmp', 'wb')
    # Only a fully-written stream may be published to the cache. Set True after
    # the gzip trailer is written; the finally block discards the .tmp otherwise
    # (client disconnect, request timeout, or a serializer error) so a truncated
    # partial can never poison the cache. See diagnosis-truncated-lpf-downloads.md.
    completed = False

    # logging instrumentation
    LOG_EVERY = 100  # how often to emit progress logs
    feature_count = 0
    row_count = 0

    logger.info(f"Starting live stream for {filetype.upper()} {obj_type}:{getattr(obj, 'pk', obj)} (cache={'yes' if cache_filepath else 'no'})")

    # Single continuous gzip stream (wbits=31 = 15 + 16 for gzip encoding)
    compressor = zlib.compressobj(level=6, wbits=31)

    # Helper that compresses a UTF-8 string into the gzip stream and yields/writes it
    def emit_chunk(text: str):
        if not text:
            return
        data_bytes = text.encode('utf-8')
        compressed = compressor.compress(data_bytes)
        compressed += compressor.flush(zlib.Z_SYNC_FLUSH)
        if compressed:
            if cache_file:
                cache_file.write(compressed)
                try:
                    cache_file.flush()
                except Exception:
                    pass
            yield compressed

    def lpf_feature_from_serialized(feature):
        """
        Transform a PlaceFeatureSerializer output into valid LPF feature.
        """
        # imported here: api.views_entity imports this module at load time
        from api.views_entity import contributed_place_iri
        geom = None
        if feature.get('geoms'):
            primary_geom = feature['geoms'][0]
            geom = primary_geom.get('geojson') or primary_geom.get('geom')

        # place#307: the persistent identifier goes in properties.iri. The top-level
        # "id" is left as it was: re-upload reads "@id"/"id" as the record's src_id, so
        # putting a w3id IRI there would change what a downloaded file re-ingests as.
        return {
            "type": "Feature",
            "id": feature.get("id"),
            "geometry": geom,
            "properties": {
                "iri": contributed_place_iri(feature),
                "title": feature.get("title", ""),
                "ccodes": feature.get("ccodes", []),
                "fclasses": feature.get("fclasses", []),
                "types": feature.get("types", []),
                "names": feature.get("names", []),
                "whens": feature.get("whens", []),
                "links": feature.get("links", []),
                "related": feature.get("related", []),
                "descriptions": feature.get("descriptions", []),
                "depictions": feature.get("depictions", []),
                "dataset": feature.get("dataset", ""),
                "dataset_id": feature.get("dataset_id"),
                "src_id": feature.get("src_id"),
                "url": feature.get("url"),
            }
        }

    try:
        if filetype == 'lpf':
            # Start of LPF FeatureCollection (send as its own gzip member)
            header = ('{"@context":"https://raw.githubusercontent.com/LinkedPasts/linked-places/master/linkedplaces-context-v1.1.jsonld","type":"FeatureCollection"')
            yield from emit_chunk(header)

            citation = getattr(obj, "citation_csl", None)
            if citation:
                # citation_csl returns a JSON string; embed it directly
                # to avoid double-encoding
                if isinstance(citation, str):
                    yield from emit_chunk(',"citation":' + citation)
                else:
                    yield from emit_chunk(',"citation":' + json.dumps(citation))

            # This item's OWN terms, not a blanket. The previous text applied
            # WHG's NonCommercial overlay to "contributed datasets and
            # collections", which is a restriction their contributors never
            # granted — and, for anything held under CC BY 4.0, one that licence
            # forbids us from adding (§2(a)(5)(B)). See licensing.statements.
            from licensing.statements import terms_text
            licence_text = terms_text(obj, kind=obj_type)
            yield from emit_chunk(',"license":' + json.dumps(licence_text))
            yield from emit_chunk(',"features":[')

            first = True
            if obj_type == "dataset":
                qs = obj.places.all()
            elif obj_type == "collection" and obj.collection_class == "dataset":
                yield from emit_chunk('],"error":{"message":"Dataset collections may not be downloaded. Please download each constituent dataset individually."}}')
                return
            elif obj_type == "collection" and obj.collection_class == "place":
                qs = _collection_places()
            else:
                yield from emit_chunk('],"error":{"message":"LPF export by streaming is only supported for datasets and place collections."}}')
                return

            for place in qs.iterator():
                if not first:
                    yield from emit_chunk(',')
                else:
                    first = False

                feature = PlaceFeatureSerializer(place, context={"request": request}).data
                feature = lpf_feature_from_serialized(feature)
                yield from emit_chunk(json.dumps(feature))
                feature_count += 1
                if feature_count % LOG_EVERY == 0:
                    logger.info(f"Streaming LPF {obj_type}:{getattr(obj, 'pk', obj)} - emitted {feature_count} features so far")

            yield from emit_chunk(']')
            yield from emit_chunk('}')

        else:  # TSV format
            headers = [
                "id", "title", "title_source", "title_uri", "ccodes", "matches",
                "names", "types", "aat_types", "parent_name", "parent_id",
                "lon", "lat", "geowkt", "geo_source", "geo_id", "start", "end",
            ]

            if obj_type == "collection":
                headers.extend(["dataset_id", "dataset_title", "dataset_label"])

            yield from emit_chunk('\t'.join(headers) + '\n')

            if obj_type == "dataset":
                qs = obj.places.all()
            elif obj_type == "collection" and obj.collection_class == "dataset":
                yield from emit_chunk('Error: Dataset collections may not be downloaded. Please download each constituent dataset individually.\n')
                return
            elif obj_type == "collection" and obj.collection_class == "place":
                qs = _collection_places()
            else:
                yield from emit_chunk('Error: TSV export by streaming is only supported for datasets and place collections.\n')
                return

            for place in qs.iterator():
                feature = PlaceFeatureSerializer(place, context={"request": request}).data

                lon, lat = '', ''
                geowkt = ''
                geo_source = ''
                geo_id = ''

                if feature.get('geoms'):
                    primary_geom = feature['geoms'][0] if feature['geoms'] else None
                    if primary_geom:
                        geom_data = primary_geom.get('geom')
                        if geom_data:
                            geom_type = geom_data.get('type', '')
                            coords = geom_data.get('coordinates', [])

                            if geom_type == 'Point' and coords:
                                lon, lat = str(coords[0]), str(coords[1])
                            elif geom_type in ['LineString', 'MultiPoint'] and coords:
                                lon, lat = str(coords[0][0]), str(coords[0][1])
                            elif geom_type == 'Polygon' and coords:
                                lon, lat = str(coords[0][0][0]), str(coords[0][0][1])
                            elif geom_type == 'MultiPolygon' and coords:
                                lon, lat = str(coords[0][0][0][0]), str(coords[0][0][0][1])

                            try:
                                from django.contrib.gis.geos import GEOSGeometry
                                geos_geom = GEOSGeometry(json.dumps(geom_data))

                                if geom_type in ['Polygon', 'MultiPolygon', 'LineString', 'MultiLineString']:
                                    full_wkt = geos_geom.wkt

                                    if len(full_wkt) > MAX_WKT_LENGTH:
                                        try:
                                            simplified = geos_geom.simplify(
                                                tolerance=SIMPLIFY_TOLERANCE,
                                                preserve_topology=True
                                            )
                                            simplified_wkt = simplified.wkt

                                            if len(simplified_wkt) <= MAX_WKT_LENGTH:
                                                geowkt = simplified_wkt
                                            else:
                                                if hasattr(geos_geom, 'point_on_surface'):
                                                    geowkt = geos_geom.point_on_surface.wkt
                                                else:
                                                    geowkt = geos_geom.centroid.wkt
                                        except:
                                            geowkt = geos_geom.centroid.wkt
                                    else:
                                        geowkt = full_wkt
                                else:
                                    geowkt = geos_geom.wkt

                            except Exception as e:
                                if lon and lat:
                                    geowkt = f"POINT({lon} {lat})"
                                else:
                                    geowkt = ''

                        geo_source = primary_geom.get('src', '')
                        # place#350: a location adopted from a matched place states its source and
                        # terms; one placed on the map by the owner says so.
                        prov = (geom_data or {}).get('provenance') if isinstance(geom_data, dict) else None
                        if isinstance(prov, dict) and prov.get('kind') == 'adopted':
                            geo_source = f"{prov.get('source_label') or prov.get('source')} ({prov.get('terms')}), adopted"
                        elif isinstance(prov, dict) and prov.get('kind') == 'placed':
                            geo_source = 'placed on the map by the dataset owner (approximate)'
                        if primary_geom.get('citation'):
                            citation_data = primary_geom['citation']
                            if isinstance(citation_data, dict):
                                geo_id = citation_data.get('id', '')
                            else:
                                geo_id = str(citation_data)

                start, end = '', ''
                if feature.get('whens'):
                    for when in feature['whens']:
                        timespans = when.get('timespans', [])
                        if timespans:
                            timespan = timespans[0]
                            if timespan.get('start'):
                                start_val = timespan['start'].get('in', '')
                                if start_val and not start:
                                    start = str(start_val)
                            if timespan.get('end'):
                                end_val = timespan['end'].get('in', '')
                                if end_val and not end:
                                    end = str(end_val)
                        if start and end:
                            break

                names_list = []
                if feature.get('names'):
                    for name in feature['names']:
                        name_str = name.get('toponym', '')
                        if name_str:
                            lang = name.get('lang', '')
                            if lang:
                                names_list.append(f"{name_str}@{lang}")
                            else:
                                names_list.append(name_str)
                names = ';'.join(names_list)

                types_list = []
                aat_types_list = []
                if feature.get('types'):
                    for type_obj in feature['types']:
                        type_label = type_obj.get('label', '')
                        if type_label:
                            types_list.append(type_label)
                        if type_obj.get('identifier'):
                            aat_id = type_obj['identifier']
                            if 'getty.edu' in str(aat_id) and '/aat/' in str(aat_id):
                                aat_types_list.append(str(aat_id))
                types = ';'.join(types_list)
                aat_types = ';'.join(aat_types_list)

                matches_list = []
                if feature.get('links'):
                    for link in feature['links']:
                        link_type = link.get('type', '')
                        if link_type in ['closeMatch', 'exactMatch']:
                            identifier = link.get('identifier', '')
                            if identifier:
                                matches_list.append(str(identifier))
                matches = ';'.join(matches_list)

                title_source = ''
                title_uri = ''
                if feature.get('links'):
                    for link in feature['links']:
                        if link.get('type') == 'primaryTopicOf':
                            title_uri = link.get('identifier', '')
                            break

                parent_name = ''
                parent_id = ''
                if feature.get('related'):
                    for rel in feature['related']:
                        rel_type = rel.get('relationType', '')
                        if rel_type in ['gvp:broaderPartitive', 'broader', 'partOf']:
                            parent_name = rel.get('label', '')
                            parent_id = rel.get('relationTo', '')
                            break

                row = [
                    str(feature.get('id', '')),
                    feature.get('title', ''),
                    title_source,
                    title_uri,
                    ';'.join(str(c) for c in feature.get('ccodes', [])),
                    matches,
                    names,
                    types,
                    aat_types,
                    parent_name,
                    parent_id,
                    lon,
                    lat,
                    geowkt,
                    geo_source,
                    geo_id,
                    start,
                    end,
                ]

                if obj_type == "collection":
                    dataset_id = str(feature.get('dataset_id', ''))
                    dataset_title = feature.get('dataset', '')
                    dataset_label = ''
                    if hasattr(place, 'dataset') and place.dataset:
                        dataset_label = getattr(place.dataset, 'label', '')
                    row.extend([dataset_id, dataset_title, dataset_label])

                row = [
                    field.replace('\t', ' ').replace('\n', ' ').replace('\r', '').strip()
                    for field in row
                ]

                yield from emit_chunk('\t'.join(row) + '\n')
                row_count += 1
                if row_count % LOG_EVERY == 0:
                    logger.info(f"Streaming TSV {obj_type}:{getattr(obj, 'pk', obj)} - emitted {row_count} rows so far")

        # Normal completion
        if filetype == 'lpf':
            logger.info(f"Completed streaming LPF {obj_type}:{getattr(obj, 'pk', obj)} - total features: {feature_count}")
        else:
            logger.info(f"Completed streaming TSV {obj_type}:{getattr(obj, 'pk', obj)} - total rows: {row_count}")

        # Finalize the gzip stream (write the gzip trailer)
        final = compressor.flush(zlib.Z_FINISH)
        if final and cache_file:
            cache_file.write(final)
        # The .tmp now holds the complete stream (JSON closed + gzip trailer).
        # Mark complete BEFORE the client yield so a disconnect on the final
        # chunk can't discard an already-complete cache file.
        completed = True
        if final:
            yield final

    finally:
        if cache_file:
            cache_file.close()
            tmp = cache_filepath + '.tmp'
            if completed and os.path.exists(tmp):
                # publish only a fully-written cache file
                os.rename(tmp, cache_filepath)
            elif os.path.exists(tmp):
                # discard the partial output — never poison the cache (line ~153 intent)
                os.remove(tmp)


@shared_task(bind=True, base=AbortableTask)
def build_cache(self, obj_type, obj_id, filetype='lpf'):
    """
    Celery task to build LPF or TSV cache file in background.
    """
    cache_path = FileCache.get_cache_path(obj_type, obj_id, filetype)
    logger.info(f"Starting cache build for {filetype.upper()} {obj_type}:{obj_id}")

    FileCache.store_build_task_id(obj_type, obj_id, self.request.id, filetype)

    try:
        config = TYPE_MAP.get(obj_type)
        if not config:
            return f"Unsupported object type: {obj_type}"

        obj = config["model"].objects.get(pk=obj_id)

        # Build the cache file atomically
        with open(cache_path + '.tmp', 'wb') as cache_file:
            for chunk in stream_live(obj_type, obj, None, filetype=filetype, cache_filepath=None):
                cache_file.write(chunk)

                if self.is_aborted():
                    cache_file.close()
                    if os.path.exists(cache_path + '.tmp'):
                        os.remove(cache_path + '.tmp')
                    return f"Build task for {filetype.upper()} {obj_type}:{obj_id} was cancelled"

        os.rename(cache_path + '.tmp', cache_path)
        logger.info(f"Finished cache build for {filetype.upper()} {obj_type}:{obj_id}")

        return f"Successfully built {filetype.upper()} cache for {obj_type}:{obj_id}"

    except Exception as e:
        if os.path.exists(cache_path + '.tmp'):
            os.remove(cache_path + '.tmp')
        return f"Failed to build {filetype.upper()} cache for {obj_type}:{obj_id}: {str(e)}"

    finally:
        FileCache.release_build_lock(obj_type, obj_id, filetype)
        FileCache.clear_build_task_id(obj_type, obj_id, filetype)


# Signal-triggered cache management
def invalidate_and_rebuild_cache(obj_type, obj_id, filetype='lpf', force=False):
    """
    Signal-triggered function to invalidate and rebuild cache for LPF or TSV.
    """
    result = {
        'cancelled_existing': False,
        'deleted_cache': False,
        'started_rebuild': False,
        'throttled': False,
        'deferred': False,
        'message': ''
    }

    # Throttling unless forced
    if not force and FileCache.should_throttle_rebuild(obj_type, obj_id, filetype=filetype):
        FileCache.mark_pending_rebuild(obj_type, obj_id, filetype=filetype)

        last_time = float(redis_client.get(
            FileCache.get_last_rebuild_key(obj_type, obj_id, filetype=filetype)
        ).decode())
        delay_seconds = max(300 - (time.time() - last_time) + 10, 10)

        deferred_rebuild.apply_async(
            args=(obj_type, obj_id, filetype),
            countdown=int(delay_seconds)
        )

        result.update({'throttled': True, 'deferred': True,
                       'message': f"Rebuild deferred for {obj_type}:{obj_id} ({filetype}) in {int(delay_seconds)}s"})
        return result

    # Cancel current build
    if FileCache.cancel_current_build(obj_type, obj_id, filetype=filetype):
        result['cancelled_existing'] = True

    # Delete existing cache
    if FileCache.delete_cache(obj_type, obj_id, filetype=filetype):
        result['deleted_cache'] = True

    # Clear pending rebuild
    FileCache.clear_pending_rebuild(obj_type, obj_id, filetype=filetype)

    # Record rebuild time
    FileCache.record_rebuild_time(obj_type, obj_id, filetype=filetype)

    # Start new build if we can acquire lock
    if FileCache.acquire_build_lock(obj_type, obj_id, filetype=filetype):
        task = build_cache.delay(obj_type, obj_id, filetype=filetype)
        result.update({'started_rebuild': True,
                       'message': f"Started rebuild for {obj_type}:{obj_id} ({filetype}) (task: {task.id})"})
    else:
        result['message'] = f"Could not acquire lock for {obj_type}:{obj_id} ({filetype})"

    return result


@shared_task
def deferred_rebuild(obj_type, obj_id, filetype='lpf'):
    """
    Celery task for deferred rebuilds of LPF or TSV caches.
    """
    if FileCache.has_pending_rebuild(obj_type, obj_id, filetype=filetype):
        if not FileCache.should_throttle_rebuild(obj_type, obj_id, filetype=filetype):
            result = invalidate_and_rebuild_cache(obj_type, obj_id, filetype=filetype, force=True)
            return f"Deferred rebuild completed for {obj_type}:{obj_id} ({filetype}): {result['message']}"
        else:
            # Still throttled, try again in 1 minute
            deferred_rebuild.apply_async(args=(obj_type, obj_id, filetype), countdown=60)
            return f"Deferred rebuild rescheduled for {obj_type}:{obj_id} ({filetype})"
    else:
        return f"No pending rebuild for {obj_type}:{obj_id} ({filetype}) - skipping"


# Optional: Management command or API endpoint to pre-build caches
def prebuild_cache(obj_type, obj_id, filetype='lpf', force_rebuild=False):
    """
    Helper function to trigger LPF or TSV cache building.
    """
    if force_rebuild:
        return invalidate_and_rebuild_cache(obj_type, obj_id, filetype=filetype, force=True)['started_rebuild']

    if not FileCache.is_cached(obj_type, obj_id, filetype=filetype) and \
            not FileCache.is_building(obj_type, obj_id, filetype=filetype):
        if FileCache.acquire_build_lock(obj_type, obj_id, filetype=filetype):
            build_cache.delay(obj_type, obj_id, filetype=filetype)
            return True
    return False