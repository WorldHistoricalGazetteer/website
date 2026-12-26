# api.views

from django.conf import settings
from django.contrib.auth import get_user_model
from django.contrib.auth.decorators import login_required
from django.core.exceptions import ValidationError, MultipleObjectsReturned
from elasticsearch8 import BadRequestError
from elastic.health import INDEX_DOWN_EXCEPTIONS, index_unavailable_response
from rest_framework.request import Request

User = get_user_model()
from django.contrib.auth.models import AnonymousUser
from django.contrib.gis.geos import Polygon, Point
# from django.contrib.postgres import search
from django.contrib.gis.measure import D
from django.db.models import Case, When, Min, Max, Subquery, OuterRef, Count, \
    IntegerField
from django.http import Http404
from django.shortcuts import get_object_or_404
from django.views.generic import View
from django.utils.decorators import method_decorator

from drf_spectacular.utils import extend_schema

from rest_framework import generics
from rest_framework import permissions
from rest_framework import viewsets
from rest_framework import status
from rest_framework.authentication import SessionAuthentication
from rest_framework.decorators import api_view
from rest_framework.exceptions import APIException
from rest_framework.pagination import PageNumberPagination
from rest_framework.renderers import JSONRenderer
from rest_framework.reverse import reverse
from rest_framework.generics import ListAPIView
from rest_framework.views import APIView
from accounts.permissions import IsOwnerOrReadOnly
from api.attribution import safe_attribution_block
from api.dataset_access import es_apply_visibility, visible_datasets_q, visible_places_q
from api.serializers import (
    UserSerializer, DatasetSerializer, PlaceSerializer,
    PlaceTableSerializer, PlaceGeomSerializer, AreaSerializer,
    FeatureSerializer, LPFSerializer, LPFSummarySerializer, PlaceCompareSerializer, ErrorResponseSerializer,
    GallerySerializer, prefetch_lpf, prefetch_place_detail)
from api import spatial as spatial_api
from api.schemas import spatial_schema
from areas.models import Area
from collection.models import Collection
from datasets.models import Dataset
from datasets.utils import get_viewable_dataset_or_404
from main.choices import FEATURE_CLASSES
from main.models import Log
from datasets.tasks import get_bounds_filter
from places.models import PlaceGeom
import json
import os, requests

import logging

logger = logging.getLogger(__name__)


class BadRequestException(APIException):
    serializer_class = ErrorResponseSerializer
    status_code = status.HTTP_400_BAD_REQUEST
    default_detail = 'Bad request.'

    def __init__(self, detail=None, code=None):
        if detail is None:
            detail = self.default_detail
        self.detail = {"error": detail}


@extend_schema(exclude=True)
class GalleryView(ListAPIView):
    pagination_class = PageNumberPagination
    pagination_class.page_size = 6
    serializer_class = GallerySerializer

    def get_gallery_type(self):
        return self.kwargs.get('type')

    def get_queryset(self):
        self.gallery_type = self.get_gallery_type()
        model = Collection if self.gallery_type == 'collections' else Dataset

        filter = Q(public=True)
        if hasattr(model, 'core'):  # Omit "core" Datasets
            filter &= Q(core=False)

        # ADD COLLECTION CLASS FILTERS
        classes = self.request.query_params.get('classes', '')
        if classes:
            class_list = classes.split(',')
            classfilters = Q(collection_class__in=class_list)
            if 'student' in class_list:
                classfilters |= Q(nominated=True)
            filter &= classfilters
        elif self.gallery_type == 'collections':
            return model.objects.none()

        # ADD TEXT FILTERS
        search_text = self.request.query_params.get('q', '')  # Default to empty string
        if search_text:
            filter &= (
                    Q(title__icontains=search_text) |  # include title field search
                    Q(description__icontains=search_text) |  # include description field search
                    Q(creator__icontains=search_text)  # include creator field search
            )
            if hasattr(model, 'contributors'):  # Check if contributors field exists in the model (Datasets only)
                filter |= Q(contributors__icontains=search_text)  # include contributors field search if it exists
        queryset = model.objects.filter(filter)

        # SPATIAL FILTERS
        country_codes = self.request.query_params.get('countries', '').split(',')
        if country_codes != ['']:
            country_codes = [code.upper() for code in country_codes]
            queryset = queryset.filter(places__ccodes__overlap=country_codes).distinct()

        # SORTING
        sort_by = self.request.query_params.get('sort', 'title')  # Default to `title` alphabetical
        if sort_by.endswith('earliest'):  # Use `endswith` to accommodate reverse sorting
            queryset = queryset.annotate(earliest=Min('places__minmax__0'))
        elif sort_by.endswith('latest'):
            queryset = queryset.annotate(latest=Max('places__minmax__1'))
        elif sort_by.endswith('numrows') and self.gallery_type == 'collections':
            queryset = queryset.annotate(numrows=Count(
                Case(
                    When(
                        places__isnull=False,
                        then=1,
                    ),
                    output_field=IntegerField(),
                ),
                distinct=True,
            ) + Count('datasets__places', distinct=True))
        elif sort_by.endswith('modified'):
            queryset = queryset.annotate(
                modified=Subquery(
                    Log.objects.filter(dataset=OuterRef('pk')).order_by('-timestamp').values('timestamp')[:1])
            )

        return queryset.order_by(sort_by)

    def list(self, request: Request, *args, **kwargs):
        self.gallery_type = self.get_gallery_type()
        queryset = self.get_queryset()

        # Paginate the data (DRF handles pagination)
        page = self.paginate_queryset(queryset)

        if page is not None:
            # Case 1: Pagination IS applied. Serialize the page data.
            serializer = self.get_serializer(page, many=True,
                                             model=Collection if self.gallery_type == 'collections' else Dataset)
            serializer_data = serializer.data

            # Use get_paginated_response to include DRF's built-in links/metadata
            # and wrap it with the custom format.
            # NOTE: This approach is slightly awkward, but it correctly passes the paginated queryset's info.
            return self.get_paginated_response(self.custom_response_format(serializer_data, queryset))

        # Case 2: Pagination IS NOT applied (page is None).
        # Correctly serialize the full queryset.
        serializer = self.get_serializer(queryset, many=True,
                                         model=Collection if self.gallery_type == 'collections' else Dataset)

        # When not paginated, use a simplified custom_response_format
        # (or a separate helper) that doesn't rely on self.paginator.page.
        return Response(self.custom_response_format(serializer.data, queryset))

    def custom_response_format(self, serializer_data, queryset):
        # Check if pagination was applied and the paginator objects exist.
        if hasattr(self, 'paginator') and hasattr(self.paginator, 'page'):
            # Pagination was successful. Access the total count and page info.
            paginator = self.paginator.page.paginator
            total_items = paginator.count
            total_pages = paginator.num_pages
            current_page = int(self.request.query_params.get('page', 1))
        else:
            # Pagination was NOT applied (e.g., page_size=None or page=None).
            # We must call count() here, but since the queryset isn't annotated, it's safe.
            total_items = queryset.count()
            total_pages = 1  # Only one page
            current_page = 1  # Always page 1

        return {
            'items': serializer_data,
            'total_items': total_items,
            'current_page': current_page,
            'total_pages': total_pages,
        }


class StandardResultsSetPagination(PageNumberPagination):
    page_size = 10
    page_size_query_param = 'page_size'
    max_page_size = 20000


@spatial_schema
class SpatialAPIView(generics.ListAPIView):
    """
    This endpoint will return a Feature Collection (in Linked Places Format) containing places either within a given bounding
    box or within a given radial distance from a given point.

    A search `type` of either `bbox` or `nearby` is required. A `bbox` requires south-west (`sw`) and north-east (`ne`) coordinates, while
    a `nearby` search requires `lon` and `lat` of the search centre together with a `km` radius (in kilometres).

    It searches the places held in WHG's own database (contributed and published
    datasets), not the gazetteer index behind the Atlas and the Reconciliation API.

    `geometry` = `point` (default; one representative point per place plus a GeoJSON
    `bbox`), `none`, or `full` (every stored geometry, as before 2026-11; at most 20
    places a page). `match` = `within` (default: the place's geometry lies entirely
    inside the circle or box) or `intersects` (it comes within `km` of the centre /
    touches the box: the behaviour of `type=nearby` before 2026-11).

    DEPRECATED (SG, 2026-11-17): retired when WHG switches to v4. The replacement is
    a spatial-only `POST /reconcile` query (`lat`/`lng`/`radius` or `bounds`, token
    required); `api.spatial_legacy.to_reconcile_query` maps the old parameters and
    lists what has no equivalent. No sunset date is set, so no `Sunset` header.
    Every response carries `Deprecation` (RFC 9745) and `Link` headers and a
    `deprecation` member; each call is logged ("legacy api call"), all added by
    `api.deprecation.deprecated_endpoint` in api/urls.py, shared with the other
    legacy v3 endpoints.
    """
    renderer_classes = [JSONRenderer]
    serializer_class = LPFSerializer

    # TODO: Add text filtering?
    # filter_backends = [filters.SearchFilter]
    # search_fields = ['@title']

    # Compact JSON: indent=2 roughly doubled the bytes of a big polygon.
    JSON_PARAMS = {'ensure_ascii': False}

    def get(self, *args, **kwargs):
        return self._answer(self.request.query_params)

    def _json(self, data, status=status.HTTP_200_OK):
        """Every response of this endpoint is compact JSON. The deprecation notice and
        headers are added by api.deprecation.deprecated_endpoint (api/urls.py)."""
        return JsonResponse(data, status=status, json_dumps_params=self.JSON_PARAMS)

    def _answer(self, params):

        qtype = params.get('type')
        lon, lat, dist = params.get('lon'), params.get('lat'), params.get('km')
        sw, ne = params.get('sw'), params.get('ne')
        fc, ds, coll = params.get('fc'), params.get('dataset'), params.get('collection')
        geometry_mode = params.get('geometry', 'point')
        match = params.get('match', 'within')

        result = {"type": "FeatureCollection", "features": [], "parameters": params, "errors": None}

        try:
            if geometry_mode not in spatial_api.GEOMETRY_MODES:
                raise BadRequestException(
                    f"'geometry' must be one of {', '.join(spatial_api.GEOMETRY_MODES)}.")
            if match not in spatial_api.MATCH_MODES:
                raise BadRequestException(f"'match' must be one of {', '.join(spatial_api.MATCH_MODES)}.")
            pagesize_max = (spatial_api.MAX_PAGESIZE_FULL if geometry_mode == 'full'
                            else spatial_api.MAX_PAGESIZE)
            raw = params.get('pagesize', str(spatial_api.DEFAULT_PAGESIZE))
            pagesize = int(raw) if raw.isdigit() else spatial_api.DEFAULT_PAGESIZE
            pagesize = max(1, min(pagesize, pagesize_max))

            # Handle nearby and bbox query types
            if qtype == 'nearby':
                if not all([lon, lat, dist]):
                    raise BadRequestException("A 'nearby' spatial query requires 'lon', 'lat', and 'km' parameters.")
                lon_f, lat_f, km = float(lon), float(lat), float(dist)
                if not (-180 <= lon_f <= 180 and -90 <= lat_f <= 90):
                    raise BadRequestException("'lon'/'lat' are out of bounds.")
                if not 0 < km <= spatial_api.MAX_KM:
                    raise BadRequestException(f"'km' must be greater than 0 and at most {spatial_api.MAX_KM:g}.")
                if match == 'within':
                    # Contained-in: the whole geometry inside the circle. Index-served
                    # (geom @ circle), and a polygon that merely contains the centre,
                    # such as an empire, no longer matches.
                    geoms = PlaceGeom.objects.filter(geom__within=spatial_api.circle(lon_f, lat_f, km))
                else:
                    # The pre-2026-11 query, unchanged: ST_DistanceSphere <= m, which
                    # no index serves (a sequential scan).
                    pnt = Point(lon_f, lat_f, srid=4326)
                    geoms = PlaceGeom.objects.filter(geom__distance_lte=(pnt, D(km=km)))

            elif qtype == 'bbox':
                if not all([sw, ne]):
                    raise BadRequestException("A 'bbox' spatial query requires both 'sw' and 'ne' parameters.")
                sw_lon, sw_lat = map(float, sw.split(','))
                ne_lon, ne_lat = map(float, ne.split(','))
                if not (
                        -180 <= sw_lon <= 180 and -90 <= sw_lat <= 90 and -180 <= ne_lon <= 180 and -90 <= ne_lat <= 90):
                    raise BadRequestException("Bounding box coordinates are out of bounds.")
                if (abs(ne_lon - sw_lon) > spatial_api.MAX_BBOX_SPAN_DEG
                        or abs(ne_lat - sw_lat) > spatial_api.MAX_BBOX_SPAN_DEG):
                    raise BadRequestException(
                        f"Bounding box too large: at most {spatial_api.MAX_BBOX_SPAN_DEG:g} degrees "
                        f"in each direction.")
                bbox = Polygon.from_bbox([sw_lon, sw_lat, ne_lon, ne_lat])
                geoms = (PlaceGeom.objects.filter(geom__within=bbox) if match == 'within'
                         else PlaceGeom.objects.filter(geom__intersects=bbox))
            else:
                raise BadRequestException("Spatial query requires 'type' parameter to be 'nearby' or 'bbox'.")

            if match == 'within':
                # Contained-in is per PLACE: one of its geometries outside the circle
                # or box excludes it, though another lies inside.
                inside = set(geoms.values_list('place_id', flat=True))
                outside = set(PlaceGeom.objects.filter(place_id__in=inside, geom__isnull=False)
                              .exclude(id__in=geoms.values('id')).values_list('place_id', flat=True))
                placeids = inside - outside
            else:
                placeids = geoms.values_list('place_id', flat=True)

            # Query places and apply additional filters
            # place#310: only places the requester may see, whatever the spatial hit.
            qs = Place.objects.filter(id__in=placeids).filter(visible_places_q(self.request.user))
            if coll:
                try:
                    coll_ids = Collection.objects.get(id=coll).places.values_list('id', flat=True)
                    qs = qs.filter(id__in=coll_ids)
                except Collection.DoesNotExist:
                    raise BadRequestException(f"The requested collection with ID {coll} does not exist.")
            if ds:
                # A dataset the requester may not see answers exactly as one that does
                # not exist, so the id is not confirmed.
                dataset = Dataset.objects.filter(id=ds).filter(visible_datasets_q(self.request.user)).first()
                if dataset is None:
                    raise BadRequestException(f"The requested dataset with ID {ds} does not exist.")
                qs = qs.filter(dataset=dataset)
            if fc:
                fclasses = list(set([x.upper() for x in fc.split(',')]))
                qs = qs.filter(fclasses__overlap=fclasses)

            # Page and count from ONE bounded scan, as /api/db/ (bounded_search, below). The
            # exact qs.count() re-ran the whole spatial match: for match=intersects a second
            # sequential scan of place_geom with ST_DistanceSphere per row (nearby) or a
            # second index scan (bbox); the endpoint has no offset, so nobody pages by it.
            filtered, count, count_capped = bounded_search(qs, pagesize, select_related=('dataset',))
            # One query per child relation for the whole page, not per place (prefetch_lpf).
            prefetch_lpf(filtered, geometries=(geometry_mode == 'full'))
            if geometry_mode == 'full':
                serializer = LPFSerializer(filtered, many=True, context={'request': self.request})
            else:
                summaries = (spatial_api.geometry_summaries([p.id for p in filtered])
                             if geometry_mode == 'point' else {})
                serializer = LPFSummarySerializer(filtered, many=True, context={
                    'request': self.request, 'geometry_mode': geometry_mode,
                    'geometry_summaries': summaries})
            result.update({
                # Exact unless count_capped, when it is LEGACY_DB_COUNT_CAP: "at least this many".
                "count": count,
                "count_capped": count_capped,
                "features": serializer.data,
                "pagesize": len(serializer.data),
                "pagesize_max": pagesize_max,
                "geometry_mode": geometry_mode,
                "match": match,
                # Aggregated source terms at the response root (place#157). Taken
                # from the queryset rather than the serialized output so the
                # dataset FK is read directly.
                "attribution": safe_attribution_block(
                    datasets=set(p.dataset_id for p in filtered)),
            })

        except BadRequestException as e:
            return self._json({"error": str(e.detail["error"])}, status=status.HTTP_400_BAD_REQUEST)
        except spatial_api.SpatialParamError as e:
            return self._json({"error": str(e)}, status=status.HTTP_400_BAD_REQUEST)
        # Handle specific error types without generic fallback
        except (ValueError, TypeError, ValidationError) as e:
            logger.error("Parameter error: %s", e)
            return self._json({"error": str(e)}, status=status.HTTP_400_BAD_REQUEST)
        except Place.DoesNotExist:
            result["errors"] = "No matching places found."
            return self._json(result, status=status.HTTP_404_NOT_FOUND)

        return self._json(result)


def bad_request_trap(request):
    """
    Catches any URL that starts with 'place/' but does not match
    the strict valid patterns (Integer ID or Dash-separated integers).
    """
    return JsonResponse(
        {
            "error": "Malformed URL",
            "message": "The URL pattern provided is not supported.",
            "valid_formats": [
                "/api/place/1234/ (Single Integer ID)",
                "/api/place/1234-5678-9012/ (Dash-separated Integer IDs)"
            ],
            "your_url": request.path
        },
        status=400
    )


"""
  makeGeom(); called by responseItem(), childItem
  format index locations as geojson
"""


def makeGeom(geom):
    # print('geom',geom)
    # TODO: account for non-point
    if len(geom) > 1:
        geomobj = {"type": "GeometryCollection", "geometries": []}
        for g in geom:
            geomobj['geometries'].append(g['location'])
    elif len(geom) == 1:
        geomobj = geom[0]['location']
    else:
        geomobj = None
    return geomobj


def childItem(i):
    _id = i.get('_id', None)
    score = i.get('_score', None)
    i = i.get('_source', None)

    if i is None or _id is None:
        logging.warning(f"Item is missing '_id' or '_source'")
        return None

    item = {
        "type": "Feature",
        "score": score,
        "properties": {
            "title": i.get('title', ''),
            "index_id": _id,
            "index_role": i.get('relation', {}).get('name', ''),
            "place_id": i.get('place_id', ''),
            "source_id": i.get('src_id', ''),
            "dataset": i.get('dataset', ''),
        },
        "fclasses": [fc for fc in (i.get('fclasses') or []) if fc is not None],
        "types": [t.get('sourceLabel', t.get('source_label')) for t in (i.get('types') or []) if t is not None],
        "variants": [n['toponym'] for n in (i.get('names') or []) if n.get('toponym') != i.get('title')],
        'links': i.get('links', []),
        "when": [{"start": {"in": ts.get("gte")}, "end": {"in": ts.get("lte")}} for ts in (i.get('timespans') or []) if
                 ts is not None],
        "minmax": [i['minmax'].get('gte'), i['minmax'].get('lte')] if isinstance(i.get('minmax'), dict) else [],
        "ccodes": i.get('ccodes', []),
        "geometry": makeGeom(i.get('geoms', []))
    }
    return item


"""
  responseItem(); called by collector();
  formats api search parent hits
"""


def responseItem(i):
    # print('i in responseItem',i)
    _id = i['_id']
    score = i.get('score', None)
    # serialize as geojson
    i = i['hit']
    # print("i['names']", i['names'])
    item = {
        "type": "Feature",
        "score": score,
        "properties": {
            "title": i['title'],
            "index_id": _id,
            "index_role": i['relation']['name'],
            "place_id": i['place_id'],
            "child_place_ids": [int(c) for c in i['children']],
            "dataset": i['dataset'],
            "fclasses": [c for c in i['fclasses']],
            "placetypes": [t.get('sourceLabel', t.get('source_label')) for t in i['types']],
            # "variants":[n for n in i['suggest']['input'] if n != i['title']],
            "variants": [n['toponym'] for n in i['names'] if n['toponym'] != i['title']],
            'links': i['links'],
            "timespans": i['timespans'],
            "minmax": i['minmax'] if 'minmax' in i.keys() else [],
            "ccodes": i['ccodes']
        },
        "geometry": makeGeom(i['geoms'])
    }
    return item


"""
  collector(); called by IndexAPIView(), RemoteIndexAPIView()
  execute es.search, return results post-processed by suggestionItem()
"""


def collector(q, idx):
    es = settings.ES_CONN
    items = []

    # TODO: trap errors
    res = es.search(index=idx, body=q)
    # print('res', res)
    hits = res['hits']['hits']
    # print('inner hits in collector()', json.dumps([h['inner_hits'] for h in hits], indent=2))
    # [dict_keys(['_index', '_id', '_score', '_source', 'inner_hits'])]
    count = res['hits']['total']['value']
    if len(hits) > 0:
        for h in hits:
            # print('h in collector()', h)
            items.append(
                {"_id": h['_id'],
                 "linkcount": len(h['_source']['links']),
                 "childcount": len(h['_source']['children']),
                 "score": h['_score'],
                 "hit": h['_source'],
                 "inner_hits": h['inner_hits'] if 'inner_hits' in h.keys() else "no inner hits"
                 }
            )
    # print('items', items) # 1 item
    # print('item keys', items[0].keys())
    # print('item inner_hits', items[0]['inner_hits'])
    result = {"count": count,
              "items": sorted(items, key=lambda x: x['score'], reverse=True)}
    return result


"""
  bundler();  called by IndexAPIView, case api/index?whgid=
  execute es.search, return post-processed results
"""


def bundler(q, whgid, idx):
    # idx is ['whg', 'pub']
    es = settings.ES_CONN
    res = es.search(index=idx, body=q)
    hits = res['hits']['hits']
    bundle = []
    if len(hits) > 0:
        for h in hits:
            bundle.append(
                {"_id": h['_id'],
                 "linkcount": len(h['_source']['links']),
                 "childcount": len(h['_source']['children']),
                 "score": h['_score'],
                 "hit": h['_source'],
                 }
            )
    stuff = [responseItem(i) for i in bundle]
    return stuff


"""
  /api/index?
  search whg & pub indexes
"""


@extend_schema(exclude=True)
class IndexAPIView(View):
    def get(self, request):
        params = request.GET
        # idx = ['whg', 'pub']  # search both indexes
        idx = [settings.ES_WHG, settings.ES_PUB]  # search both indexes

        name = request.GET.get('name')
        whgid = request.GET.get('whgid')  # a parent record
        pid = request.GET.get('pid')  # place.id > place_id
        fc = params.get('fclass', None)  # feature class
        fclasses = [x.upper() for x in fc.split(',')] if fc else None
        dataset = request.GET.get('dataset')  # dataset label
        cc = request.GET.get('ccode')  # country code
        ccodes = [x.upper() for x in cc.split(',')] if cc else None
        year = request.GET.get('year')
        area = request.GET.get('area')
        pagesize = params.get('pagesize', None)

        if all(v is None for v in [name, whgid, pid]):
            return JsonResponse({
                'error': 'Query requires either name, namestartswith, pid, or whgid',
                'instructions': 'API instructions can be found at https://docs.whgazetteer.org/content/technical/apis.html'
            }, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2}, status=400)

        else:
            if whgid and whgid != '':
                q = {
                    "query": {
                        "bool": {
                            "should": [
                                {"parent_id": {"type": "child", "id": whgid}},
                                {"match": {"_id": whgid}}
                            ],
                            # The shoulds ARE the query. Without this, any filter added
                            # below (the visibility clause) drops ES's default from 1 to 0
                            # and the bundle becomes "every visible document".
                            "minimum_should_match": 1
                        }
                    }
                }
                es_apply_visibility(q, request.user)  # place#310
                try:
                    bundle = bundler(q, whgid, idx)
                except INDEX_DOWN_EXCEPTIONS:
                    logger.warning("Indexing server unavailable during /api/index bundler query")
                    return index_unavailable_response()
                result = {"index_id": whgid,
                          "note": str(len(bundle)) + " records in WHGasserted as skos:closeMatch",
                          "type": "FeatureCollection",
                          "features": [b for b in bundle]}
            else:
                q = {
                    "size": 100,
                    "query": {
                        "bool": {
                            "must": [
                                {"exists": {"field": "whg_id"}},
                                {"multi_match": {
                                    "query": name,
                                    "fields": ["title^3", "names.toponym", "searchy"]
                                }}
                            ],
                            "should": [
                                {
                                    "has_child": {
                                        "type": "child",
                                        "query": {
                                            "match_all": {}
                                        },
                                        "inner_hits": {}
                                    }
                                }
                            ]
                        }
                    }
                }
                if fc:
                    q['query']['bool']['must'].append({"terms": {"fclasses": fclasses}})
                if dataset:
                    q['query']['bool']['must'].append({"match": {"dataset": dataset}})
                if ccodes:
                    q['query']['bool']['must'].append({"terms": {"ccodes": ccodes}})
                if year:
                    q['query']['bool']['must'].append({"term": {"timespans.value": year}})
                if area:
                    a = get_object_or_404(Area, pk=area)
                    bounds = {"id": [str(a.id)],
                              "type": [a.type]}  # necessary because some are polygons, some are multipolygons
                    # q['query']['bool']["filter"] = get_bounds_filter(bounds, 'whg')
                    q['query']['bool']["filter"] = get_bounds_filter(bounds, settings.ES_WHG)

                es_apply_visibility(q, request.user)  # place#310
                try:
                    response = collector(q, settings.ES_WHG)
                except INDEX_DOWN_EXCEPTIONS:
                    logger.warning("Indexing server unavailable during /api/index collector query")
                    return index_unavailable_response()
                except BadRequestError as e:
                    return JsonResponse({
                        'error': 'BadRequestError',
                        'message': str(e)
                    }, status=400)

                union_records = []
                for item in response['items']:
                    parent = responseItem(item)
                    # print('formatted parent', parent)
                    union_records.append(parent)  # the parent
                    # all parents have inner_hits, not all have children
                    children = item['inner_hits']['child']['hits']['hits']
                    if len(children) > 0:
                        for child in children:
                            # needs formatting as a Feature
                            # print()
                            # print('child', childItem(child))
                            union_records.append(childItem(child))  # the children
                result = {
                    'note': str(len(union_records)) + " records in WHG asserted as skos:closeMatch",
                    'type': 'FeatureCollection',
                    'pagesize': pagesize,
                    'features': union_records[:int(pagesize)] if pagesize else union_records}

        # Aggregated source terms at the response root (place#157) so a consumer
        # can comply with each contributing source's licence without a second
        # lookup. These records come from the whg/pub indexes, so the sources are
        # contributed datasets — keyed by the `dataset` label each feature carries.
        result['attribution'] = safe_attribution_block(
            datasets={(f.get('properties') or {}).get('dataset')
                      for f in result.get('features') or []})

        # to client
        return JsonResponse(result, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2})


# class IndexAPIView(View):
#   def get(self, request):
#     params = request.GET
#     print('IndexAPIView request.GET', params)
#     idx = ['whg', 'pub']  # search both indexes
#
#     name = request.GET.get('name')
#     whgid = request.GET.get('whgid')  # a parent record
#     pid = request.GET.get('pid')  # place.id > place_id
#     fc = params.get('fclass', None)  # feature class
#     fclasses = [x.upper() for x in fc.split(',')] if fc else None
#     dataset = request.GET.get('dataset')  # dataset label
#     cc = request.GET.get('ccode')  # country code
#     ccodes = [x.upper() for x in cc.split(',')] if cc else None
#     year = request.GET.get('year')
#     area = request.GET.get('area')
#     pagesize = params.get('pagesize', None)
#
#     if all(v is None for v in [name, whgid, pid]):
#       return JsonResponse({
#         'error': 'Query requires either name, namestartswith, pid, or whgid',
#         'instructions': 'API instructions can be found at https://docs.whgazetteer.org/content/technical/apis.html'
#       }, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2}, status=400)
#
#     else:
#       if whgid and whgid != '':
#         print('fetching whg_id', whgid)
#         q = {
#           "query": {
#             "bool": {
#               "should": [
#                 {"parent_id": {"type": "child", "id": whgid}},
#                 {"match": {"_id": whgid}}
#               ]
#             }
#           }
#         }
#         bundle = bundler(q, whgid, idx)
#         print('bundler q', q)
#         result = {"index_id": whgid,
#                   "note": str(len(bundle)) + " records asserted as skos:closeMatch",
#                   "type": "FeatureCollection",
#                   "features": [b for b in bundle]}
#       else:
#         q = {
#           "size": 100,
#           "query": {
#             "bool": {
#               "must": [
#                 {"exists": {"field": "whg_id"}},
#                 {"multi_match": {
#                   "query": name,
#                   "fields": ["title^3", "names.toponym", "searchy"],
#                 }}
#               ]
#             }
#           },
#           "aggs": {
#             "children": {
#               "terms": {"field": "relation.name"},
#               "aggs": {
#                 "child_docs": {
#                   "top_hits": {
#                     "size": 100,
#                     "_source": ["title", "names", "searchy"]
#                   }
#                 }
#               }
#             }
#           }
#         }
#         if fc:
#           q['query']['bool']['must'].append({"terms": {"fclasses": fclasses}})
#         if dataset:
#           q['query']['bool']['must'].append({"match": {"dataset": dataset}})
#         if ccodes:
#           q['query']['bool']['must'].append({"terms": {"ccodes": ccodes}})
#         if year:
#           q['query']['bool']['must'].append({"term": {"timespans.value": year}})
#         if area:
#           a = get_object_or_404(Area, pk=area)
#           bounds = {"id": [str(a.id)], "type": [a.type]}  # nec. b/c some are polygons, some are multipolygons
#           q['query']['bool']["filter"] = get_bounds_filter(bounds, 'whg')
#
#         print('the api query was:', json.dumps(q, indent=2))
#
#         # run query
#         response = collector(q, 'whg')
#         print('response in IndexAPIView()', response)
#
#         union_records = []
#         for parent in response['hits']['hits']:
#           union_record = responseItem(parent)
#           if 'inner_hits' in parent:
#             children = parent['inner_hits']['child']['hits']['hits']
#             for child in children:
#               union_record['features'].append(responseItem(child))
#           union_records.append(union_record)
#
#         # result object
#         result = {'type': 'FeatureCollection',
#                   'count': len(union_records),
#                   'pagesize': pagesize,
#                   'features': union_records[:int(pagesize)] if pagesize else union_records}
#
#     # to client
#     return JsonResponse(result, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2})
#

"""

  /api/db?
  SearchAPIView()
  return lpf results from database search
"""

from django.http import JsonResponse, HttpResponse
from rest_framework.renderers import JSONRenderer
from rest_framework import generics, filters, status
from django.db.models import Q
from places.models import Place
from .serializers import LPFSerializer
import re

# /api/db/ `count` is counted no further than this (SG 2026-11-18). An exact COUNT(*) of a
# name search is a full scan of place_name (UPPER(toponym) LIKE '%X%' has no index): ~1.3 s on
# prod and ~3.9 s on dev for ?name=York, on every request, to report a number nobody pages by
# (the endpoint has no offset).
LEGACY_DB_COUNT_CAP = 1000


def bounded_search(qs, pagesize, cap=None, select_related=()):
    """(page, count, capped) for ``qs`` from ONE bounded scan.

    The matching row ids are read as ``SELECT places.id ... LIMIT cap+1``, which stops as soon
    as ``cap + 1`` have been found; the page is the first ``pagesize`` of them, fetched by
    primary key. ``count`` is exact unless ``capped``, when there were more than ``cap`` and
    ``count`` is ``cap``: a lower bound, never a guess.

    Before, a request ran the page query (LIMIT pagesize) and then an unbounded COUNT(*):
    two full scans of place_name for a name with fewer than ``cap`` matches, and one full
    scan (the count) for a common one. Now: one scan, which still runs to the end of the
    table when fewer than ``cap + 1`` rows match, and stops early only for a common name.
    Rows are join rows, as before: a place with two matching names appears, and is counted,
    twice.

    Also used by /api/spatial/ (SpatialAPIView), whose ``qs`` has no join rows (a place id
    filter), with ``select_related=('dataset',)`` as its page query had.
    """
    # max(): a page larger than the cap must still be filled (pagesize is at most 200 here).
    cap = max(LEGACY_DB_COUNT_CAP if cap is None else cap, pagesize)
    ids = list(qs.order_by().values_list('id', flat=True)[:cap + 1])
    capped = len(ids) > cap
    page_ids = ids[:pagesize]
    page_qs = Place.objects.select_related(*select_related) if select_related else Place.objects
    by_id = page_qs.in_bulk(set(page_ids))
    page = [by_id[i] for i in page_ids if i in by_id]
    return page, (cap if capped else len(ids)), capped


@extend_schema(exclude=True)
class SearchAPIView(generics.ListAPIView):
    renderer_classes = [JSONRenderer]
    filter_backends = [filters.SearchFilter]
    search_fields = ['@title']

    def get(self, request, format=None, *args, **kwargs):
        params = request.query_params

        # Validate and parse parameters
        try:
            id_ = params.get('id', None)
            if id_:
                id_list = [int(x) for x in id_.split(',')] if ',' in id_ else [int(id_)]

            name = params.get('name')
            name_contains = params.get('name_contains')

            ccode_param = params.get('ccode')
            cc = [code.strip().upper() for code in ccode_param.split(',')] if ccode_param else None
            if cc and not all(re.match(r'^[A-Z]{2}$', code) for code in cc):
                raise ValueError("Each 'ccode' must be a 2-letter uppercase ISO code.")

            ds = params.get('dataset')
            fc = params.get('fc')
            fclasses = list(set(x.strip().upper() for x in fc.split(','))) if fc else None

            year = params.get('year')
            if year:
                year = int(year)

            pagesize = int(params.get('pagesize', 20))
            if not (1 <= pagesize <= 200):
                raise ValueError("'pagesize' must be between 1 and 200.")

            context = params.get('context')
        except ValueError as e:
            return JsonResponse(
                {"error": str(e)},
                status=status.HTTP_400_BAD_REQUEST
            )

        # Ensure required parameters are present
        if all(v is None for v in [name, name_contains, id_]):
            return HttpResponse(content=b'<h3>Needs either a "name", a "name_contains", or "id" parameter at \
                minimum <br/>(e.g. ?name=myplacename or ?name_contains=astring or ?id=integer)</h3>')

        # Begin queryset. place#310: the visibility rule, applied to the requester —
        # a contributor sees their own non-public places here; nobody else does.
        qs = Place.objects.filter(visible_places_q(request.user))
        err_note = None

        # Filtering
        if id_:
            qs = qs.filter(id__in=id_list)
            if len(params.keys()) > 1:
                err_note = 'id given, other parameters ignored'
        else:
            if year:
                qs = qs.filter(minmax__0__lte=year, minmax__1__gte=year)
            if fclasses:
                qs = qs.filter(fclasses__overlap=fclasses)
            if name_contains:
                qs = qs.filter(title__icontains=name_contains)
            elif name:
                qs = qs.filter(names__jsonb__toponym__icontains=name)
            if ds:
                qs = qs.filter(dataset=ds)
            if cc:
                qs = qs.filter(ccodes__overlap=cc)

        # One bounded scan for page and count (the attribution below also used to re-run it).
        # select_related: the serializer reads place.dataset (label, title, uri) per place.
        filtered, count, count_capped = bounded_search(qs, pagesize, select_related=('dataset',))
        prefetch_lpf(filtered)

        serializer = LPFSerializer(filtered, many=True, context={'request': self.request})
        result = {
            # Exact unless count_capped, when it is LEGACY_DB_COUNT_CAP: "at least this many".
            "count": count,
            "count_capped": count_capped,
            "pagesize": len(filtered),
            "parameters": params,
            "note": err_note,
            "type": "FeatureCollection",
            "features": serializer.data,
            # Aggregated source terms at the response root (place#157).
            "attribution": safe_attribution_block(
                datasets=set(p.dataset_id for p in filtered)),
        }
        return JsonResponse(result, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2})


@extend_schema(exclude=True)
class SearchAPIView_DEPRECATED(generics.ListAPIView):
    renderer_classes = [JSONRenderer]
    filter_backends = [filters.SearchFilter]
    search_fields = ['@title']

    def get(self, format=None, *args, **kwargs):
        params = self.request.query_params

        id_ = params.get('id', None)
        name = params.get('name', None)
        name_contains = params.get('name_contains', None)
        cc = map(str.upper, params.get('ccode').split(',')) if params.get('ccode') else None
        ds = params.get('dataset', None)
        fc = params.get('fc', None)
        fclasses = list(set([x.upper() for x in ','.join(fc)])) if fc else None
        year = params.get('year', None)
        try:
            pagesize = int(params.get('pagesize', 20))
        except (ValueError, TypeError):
            pagesize = 20
        err_note = None
        context = params.get('context', None)
        # params

        qs = Place.objects.filter(Q(dataset__public=True) | Q(dataset__core=True))

        if all(v is None for v in [name, name_contains, id_]):
            # TODO: return a template with API instructions
            return HttpResponse(content=b'<h3>Needs either a "name", a "name_contains", or "id" parameter at \
          minimum <br/>(e.g. ?name=myplacename or ?name_contains=astring or ?id=integer)</h3>')
        else:
            if id_:
                if ',' in id_:  # Check if id_ contains multiple IDs
                    id_list = id_.split(',')  # Split the comma-separated string into a list
                    qs = qs.filter(id__in=id_list)  # Use __in lookup to filter by multiple IDs
                else:
                    qs = qs.filter(id=id_)  # Single ID filter
                err_note = 'id given, other parameters ignored' if len(params.keys()) > 1 else None
            else:
                qs = qs.filter(minmax__0__lte=year, minmax__1__gte=year) if year else qs
                qs = qs.filter(fclasses__overlap=fclasses) if fc else qs

                if name_contains:
                    qs = qs.filter(title__icontains=name_contains)
                elif name and name != '':
                    # qs = qs.filter(title__istartswith=name)
                    qs = qs.filter(names__jsonb__toponym__icontains=name)

                qs = qs.filter(dataset=ds) if ds else qs
                qs = qs.filter(ccodes__overlap=cc) if cc else qs

            filtered = qs[:pagesize] if pagesize and pagesize < 200 else qs[:20]

            # serial = LPFSerializer if context else SearchDatabaseSerializer
            serial = LPFSerializer
            serializer = serial(filtered, many=True, context={'request': self.request})

            serialized_data = serializer.data
            result = {"count": qs.count(),
                      "pagesize": len(filtered),
                      "parameters": params,
                      "note": err_note,
                      "type": "FeatureCollection",
                      "features": serialized_data
                      }
            # print('place result',result)
            return JsonResponse(result, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2})


""" *** """
""" TODO: the next two attempt the same and are WAY TOO SLOW """
"""
    api/places/<str:dslabel>/[?q={string}]
    Paged list of places in dataset.
"""


@extend_schema(exclude=True)
class PlaceAPIView(generics.ListAPIView):
    serializer_class = PlaceSerializer
    pagination_class = StandardResultsSetPagination

    def get_queryset(self, format=None, *args, **kwargs):
        dslabel = self.kwargs['dslabel']
        qs = Place.objects.all().filter(dataset=dslabel).order_by('title')
        query = self.request.GET.get('q')
        if query is not None:
            qs = qs.filter(title__icontains=query)
        return qs

    permission_classes = [permissions.IsAuthenticatedOrReadOnly, IsOwnerOrReadOnly]


"""
    api/dataset/<str:dslabel>/lpf/
    all places in a dataset, for download
"""


@extend_schema(exclude=True)
class DownloadDatasetAPIView(generics.ListAPIView):
    """  Dataset as LPF FeatureCollection  """

    # serializer_class = PlaceSerializer
    # pagination_class = StandardResultsSetPagination

    def get(self, format=None):
        dslabel = self.request.GET.get('dataset')
        ds = get_object_or_404(Dataset, label=dslabel)
        features = []
        qs = ds.places.all()
        for p in qs:
            rec = {"type": "Feature",
                   "properties": {"id": p.id, "src_id": p.src_id, "title": p.title, "ccodes": p.ccodes},
                   "geometry": {"type": "GeometryCollection",
                                "features": [g.jsonb for g in p.geoms.all()]},
                   "names": [n.jsonb for n in p.names.all()],
                   "types": [t.jsonb for t in p.types.all()],
                   "links": [l.jsonb for l in p.links.all()],
                   "whens": [w.jsonb for w in p.whens.all()],
                   }
            # print('rec',rec)
            features.append(rec)

        result = {"type": "FeatureCollection", "features": features}
        return JsonResponse(result, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2})

    # permission_classes = [permissions.IsAuthenticatedOrReadOnly,IsOwnerOrReadOnly]


"""
  /api/datasets? > query public datasets by id, label, term
"""
# class DatasetAPIView(LoginRequiredMixin, generics.ListAPIView):
#   """    List public datasets    """
#   serializer_class = DatasetSerializer
#   renderer_classes = [JSONRenderer]
#
#   def get_queryset(self, format=None, *args, **kwargs):
#     params=self.request.query_params
#     print('api/datasets params',params)
#     id_ = params.get('id', None)
#     dslabel = params.get('label', None)
#     query = params.get('q', None)
#
#     qs = Dataset.objects.filter(Q(public=True) | Q(core=True)).order_by('label')
#
#     if id_:
#       qs = qs.filter(id = id_)
#     elif dslabel:
#       qs = qs.filter(label = dslabel)
#     elif query:
#       qs = qs.filter(Q(description__icontains=query) | Q(title__icontains=query))
#
#     print('qs',qs)
#     result = {
#               "count":qs.count(),
#               "parameters": params,
#               #"features":serialized_data
#               "features":qs
#               }
#     print('ds result', result,type(result))
#     return qs
from rest_framework.response import Response


@extend_schema(exclude=True)
class DatasetAPIView(generics.ListAPIView):
    """List public datasets"""
    serializer_class = DatasetSerializer
    renderer_classes = [JSONRenderer]

    def list(self, request, *args, **kwargs):
        params = self.request.query_params
        id_ = params.get('id', None)
        dslabel = params.get('label', None)
        query = params.get('q', None)

        # place#310: a non-public dataset is listed only to its circle, core or not.
        qs = Dataset.objects.filter(visible_datasets_q(request.user)).order_by('label')

        if id_:
            qs = qs.filter(id=id_)
        elif dslabel:
            qs = qs.filter(label=dslabel)
        elif query:
            qs = qs.filter(Q(description__icontains=query) | Q(title__icontains=query))

        serializer = self.get_serializer(qs, many=True)
        data = {
            "count": qs.count(),
            "parameters": params,
            "features": serializer.data
        }
        return JsonResponse(data, safe=False, json_dumps_params={'indent': 2})


"""
  /api/area_features
"""


# geojson feature for api
@extend_schema(exclude=True)
class AreaFeaturesView(generics.ListAPIView):
    # @staticmethod

    def get(self, format=None, *args, **kwargs):
        params = self.request.query_params
        user = self.request.user

        id_ = params.get('id', None)
        query = params.get('q', None)
        filter = params.get('filter', None)
        regions = params.get('regions', None)

        areas = []
        qs = Area.objects.all().filter((Q(type='predefined'))).values('id', 'title', 'type', 'description', 'geojson')

        # filter for parameters
        if id_:
            qs = qs.filter(id=id_)
        if query:
            qs = qs.filter(title__icontains=query)
        if filter and filter == 'un':
            qs = qs.filter(description="UN Statistical Division Sub-Region")
        if regions is not None and regions != '':
            qs = qs.filter(id__in=[int(region_id) for region_id in regions.split(',') if region_id.strip()])

        for a in qs:
            feat = {
                "type": "Feature",
                "properties": {"id": a['id'], "title": a['title'], "type": a['type'], "description": a['description']},
                "geometry": a['geojson']
            }
            areas.append(feat)

        # return JsonResponse(result, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2})
        return JsonResponse(areas, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2})


"""
  /api/user_area_features
"""


# geojson feature for api
@method_decorator(login_required, name='dispatch')
@extend_schema(exclude=True)
class UserAreaFeaturesView(APIView):

    def get(self, request, format=None, *args, **kwargs):
        user = self.request.user
        areas = []

        # Filter areas based on the user
        qs = Area.objects.filter(owner=user, type__in=['ccodes', 'copied', 'drawn']).values('id', 'title', 'type',
                                                                                            'description', 'geojson')

        for a in qs:
            feat = {
                "type": "Feature",
                "properties": {"id": a['id'], "title": a['title'], "type": a['type'], "description": a['description']},
                "geometry": a['geojson']
            }
            areas.append(feat)

        return Response(areas, status=status.HTTP_200_OK)


@extend_schema(exclude=True)
class UserList(generics.ListAPIView):
    queryset = User.objects.all()
    serializer_class = UserSerializer
    # name + email of every account: staff only (anonymous could list all users until 2026-11-18)
    permission_classes = [permissions.IsAdminUser]


@extend_schema(exclude=True)
class UserDetail(generics.RetrieveAPIView):
    queryset = User.objects.all()
    serializer_class = UserSerializer
    # name + email of every account: staff only (anonymous could list all users until 2026-11-18)
    permission_classes = [permissions.IsAdminUser]


"""
  API 'home page' (not implemented)
"""


@api_view(['GET'])
def api_root(request, format=None):
    return Response({
        # 'datasets': reverse('dataset-list', request=request, format=format)
        'datasets': reverse('api:ds-list', request=request, format=format)
    })


class PrettyJsonRenderer(JSONRenderer):
    def get_indent(self, accepted_media_type, renderer_context):
        return 2


#

# IN USE May 2020

#
"""
    place/<int:pk>/ **OR** 'place/<str:pk_list>/'
    uses: ds_browse.html; place_collection_browse.html
    "published record by place_id"
"""


## SUPERSEDED BY PlacesDetailAPIView BELOW
# class PlaceDetailAPIView(generics.RetrieveAPIView):
#   """  returns single serialized database place record by id  """
#   queryset = Place.objects.all()
#   serializer_class = PlaceSerializer
#   renderer_classes = [PrettyJsonRenderer]
#
#   permission_classes = [permissions.IsAuthenticatedOrReadOnly,IsOwnerOrReadOnly]
#   authentication_classes = [SessionAuthentication]
#
#   def get_serializer_context(self):
#     # collection id is passed from place collection browse
#     context = super().get_serializer_context()
#     context["query_params"] = self.request.query_params
#     return context

@extend_schema(exclude=True)
class PlacesDetailAPIView(View):
    """  returns serialized multiple database place records by id  """

    def get(self, request, pk_list=None, pk=None):

        cid = request.GET.get('cid')

        # --- TRAP 1: INPUT NORMALIZATION ---
        if pk_list is not None:
            # Trap for trailing dashes or double dashes (e.g. "1-2--")
            # This filters out empty strings before they hit the int() converter
            ids = [x for x in pk_list.split("-") if x]
        elif pk is not None:
            ids = [str(pk)]
        else:
            return JsonResponse({"error": "No place ID(s) provided"}, status=400)

        # --- TRAP 2: VOLUME LIMIT ---
        # This prevents abuse by someone requesting 10,000 IDs.
        if len(ids) > 50:
            return JsonResponse(
                {
                    "error": "Too many IDs requested",
                    "message": "Please request 50 or fewer places at a time."
                },
                status=400
            )

        # Validate IDs - all must be valid integers
        try:
            ids = [int(id_val) for id_val in ids]
        except ValueError as e:
            return JsonResponse(
                {
                    "error": "Invalid place ID format",
                    "invalid_ids": ids,
                    "message": "Place IDs must be integers"
                },
                status=400
            )

        # place#310: places of datasets outside the requester's circle are left out,
        # and a request made only of those is "no places found".
        places = list(Place.objects.filter(id__in=ids).filter(visible_places_q(request.user)))

        # Check if any places were found
        if not places:
            return JsonResponse(
                {
                    "error": "No places found",
                    "requested_ids": ids,
                    "message": f"No places found with ID(s): {', '.join(map(str, ids))}"
                },
                status=404
            )

        def sort_unique(arr, key=None, sort_key=None):
            unique_items = []
            seen_items = set()

            for item in arr:
                item_unique = item.get(key) if key else json.dumps(item)
                if item_unique not in seen_items:
                    unique_items.append(item)
                    seen_items.add(item_unique)

            sort_key = sort_key or key
            if sort_key:
                unique_items.sort(key=lambda x: x.get(sort_key, ''))

            return unique_items

        try:
            with open(os.path.join(settings.STATIC_ROOT, 'aliases.json')) as json_file:
                json_data = json_file.read()
            base_urls = json.loads('{' + json_data + '}')['base_urls']
        except Exception:
            # Fallback if aliases.json is missing/broken so API doesn't 500
            base_urls = {}

        def add_urls(data):
            return [
                {
                    **item,
                    "url": (
                        id_parts[0] + ":" + id_parts[1]
                        if id_parts[0].startswith("http")
                        else base_url + id_parts[1]
                    ),
                }
                if (identifier := item.get("identifier"))
                   and (id_parts := identifier.split(":"))  # safe because identifier is not None
                   and len(id_parts) == 2
                   and (base_url := base_urls.get(id_parts[0])) is not None
                else item
                for item in data
            ]

        # --- TRAP 3: SERIALIZATION SAFETY ---
        serialized_places = []
        attestation_years = set()
        # One query per relation for the whole id list, one for every extent, one for the
        # traces, instead of ~12-13 per place (2026-11-18: 50 ids ran ~600 queries).
        batched = prefetch_place_detail(places, cid)

        for place in places:
            try:
                # Pass the request in the serializer context
                serializer = PlaceSerializer(place, context={'cid': cid, 'request': request, **batched})
                serialized_places.append(serializer.data)
                if place.attestation_year:
                    attestation_years.add(place.attestation_year)
            except MultipleObjectsReturned:
                # This catches the specific error from your traceback
                # if it happens inside the Serializer (e.g. on a RelatedField)
                print(f"Data Integrity Error for Place ID: {place.id}")
                continue
            except Exception as e:
                # Catch generic serialization errors so valid places still return
                print(f"Serialization error for Place ID {place.id}: {e}")
                continue

        if not serialized_places:
            return JsonResponse(
                {"error": "Server Error", "message": "Unable to serialize found places due to data errors."},
                status=500)

        # Calculate the overall extent
        aggregated_extent = None
        for place in serialized_places:
            extent = place["extent"]
            if extent:
                polygon = Polygon.from_bbox(extent)
                aggregated_extent = aggregated_extent.union(polygon) if aggregated_extent else polygon

        # Convert the overall extent to the format expected in the JSON response
        aggregated_extent = aggregated_extent.extent if aggregated_extent else None

        dataset_ids = set([place["dataset_id"] for place in serialized_places])

        # Extract the minmax values and filter out empty lists
        # minmax_values = [(place.get("minmax", [None, None])[0], place.get("minmax", [None, None])[1]) for place in serialized_places]
        minmax_values = [(place.get("minmax", [None, None])[0], place.get("minmax", [None, None])[1]) if place.get(
            "minmax") is not None else (None, None) for place in serialized_places]

        # Filter out None values
        min_values = [value[0] for value in minmax_values if value[0] is not None]
        max_values = [value[1] for value in minmax_values if value[1] is not None]
        # Calculate the min and max values, handling the case of empty sequences
        min_value = min(min_values, default=None)
        max_value = max(max_values, default=None)

        try:
            country_codes_mapping = {country['id']: country['text'] for item in
                                     json.load(open('media/data/regions_countries.json')) if
                                     item.get('text') == 'Countries'
                                     for country in item.get('children', [])}
        except FileNotFoundError:
            country_codes_mapping = {}
        unique_country_codes = {ccode for place in serialized_places for ccode in place.get("ccodes", [])}
        countries_with_labels = [{'ccode': ccode, 'label': country_codes_mapping.get(ccode, '')} for ccode in
                                 unique_country_codes]

        # Aggregate places into a single object
        aggregated_place = {
            "id": "-".join(map(str, ids)),  # Concatenate the IDs as strings
            "traces": [trace for place in serialized_places for trace in place["traces"]],
            "datasets": sort_unique(list(Dataset.objects.filter(id__in=dataset_ids).values("id", "title")), 'title'),
            "title": "|".join(set(place["title"] for place in serialized_places)),
            "names": sort_unique([name for place in serialized_places for name in place["names"]], 'toponym'),
            "types": add_urls(sort_unique([type for place in serialized_places for type in place["types"]], 'label')),
            "fclasses": [
                {"code": fclass,
                 "description": next((description for code, description in FEATURE_CLASSES if code == fclass),
                                     "Unknown")}
                for place in serialized_places
                if place.get("fclasses")  # Ensure fclasses is not None or empty
                for fclass in place["fclasses"]
            ],
            "geoms": [geom for place in serialized_places for geom in place["geoms"]],
            "extent": aggregated_extent,
            "links": add_urls(
                sort_unique([link for place in serialized_places for link in place["links"]], sort_key='identifier')),
            "related": sort_unique([related for place in serialized_places for related in place["related"]], 'label'),
            "descriptions": add_urls(
                sort_unique([description for place in serialized_places for description in place["descriptions"]],
                            'value')),
            "depictions": sort_unique([depiction for place in serialized_places for depiction in place["depictions"]]),
            "minmax": [min_value, max_value],
            "countries": sorted(countries_with_labels, key=lambda x: x['ccode']),
            "attestation_years": sorted(attestation_years),
            # "whens": {
            #     "timespans": sort_unique([timespan for place in serialized_places for when in place.get("whens", []) for timespan in when.get("timespans", [])]),
            #     "periods": sort_unique([period for place in serialized_places for when in place.get("whens", []) for period in when.get("periods", [])]),
            #     "label": "|".join(set(when.get("label", "") for place in serialized_places for when in place.get("whens", []) if when.get("label", ""))),
            #     "duration": "|".join(set(when.get("duration", "") for place in serialized_places for when in place.get("whens", []) if when.get("duration", ""))),
            # },
        }

        return JsonResponse(aggregated_place, safe=False)


"""
    place_compare/<int:pk>/
    uses: ds_update()
    "partial database record by place_id for update comparisons"
"""


@extend_schema(exclude=True)
class PlaceCompareAPIView(generics.RetrieveAPIView):
    """  returns single serialized database place record by id  """
    serializer_class = PlaceCompareSerializer

    def get_queryset(self):
        # place#310: a place outside the requester's circle is "not found".
        return Place.objects.filter(visible_places_q(self.request.user))
    renderer_classes = [PrettyJsonRenderer]

    permission_classes = [permissions.IsAuthenticatedOrReadOnly, IsOwnerOrReadOnly]
    authentication_classes = [SessionAuthentication]


"""
    place/<str:dslabel>/<str:src_id>/
    published record by dataset label and src_id
"""


@extend_schema(exclude=True)
class PlaceDetailSourceAPIView(generics.RetrieveAPIView):
    """A single place, addressed by the contributor's own identifier.

    ``/api/place/<dataset label>/<src_id>/`` — the point of it being that a
    contributor can publish links using the ids they already have, without
    adopting ours.

    Until 2026-09-10 the route was shadowed by the ``place-trap`` sinkhole and
    so was never reachable. Two things had to be true before unshadowing it was
    safe, and neither was:

    * **The dataset was ignored.** With ``queryset = Place.objects.all()`` and
      ``lookup_field = 'src_id'``, the captured ``dslabel`` was never applied.
      A src_id occurring in more than one dataset returned whichever row the
      database offered first — the wrong record, silently.
    * **Reads were open to anyone.** ``IsAuthenticatedOrReadOnly`` and
      ``IsOwnerOrReadOnly`` both permit any GET, so combined with the above,
      guessing a src_id would have served places from private, unpublished
      datasets.

    ``get_queryset`` now scopes to the dataset named in the URL, and to
    datasets the caller is entitled to see: public ones, plus their own.
    """
    serializer_class = PlaceSerializer
    renderer_classes = [PrettyJsonRenderer]

    lookup_field = 'src_id'
    permission_classes = [permissions.IsAuthenticatedOrReadOnly, IsOwnerOrReadOnly]
    authentication_classes = [SessionAuthentication]

    def get_queryset(self):
        # Place.dataset is a FK to Dataset with to_field='label', so the label
        # is matched by traversing the relation rather than on the raw column.
        # place#310: the one rule (owner, co-owner, collaborator, staff; embargo
        # folded in) rather than public-or-owner.
        return (Place.objects.filter(dataset__label=self.kwargs['dslabel'])
                .filter(visible_places_q(self.request.user)))


"""
    /api/geoms?ds={{ ds.label }}}
    /api/geoms?coll={{ coll.id }}}
    in ds_browse and ds_places for all geoms if < 15k
    TODO: this needs refactor (make collection.geometries @property?)
"""


@extend_schema(exclude=True)
class GeomViewSet(viewsets.ModelViewSet):
    queryset = PlaceGeom.objects.all()
    serializer_class = PlaceGeomSerializer
    permission_classes = (permissions.IsAuthenticatedOrReadOnly,)

    def get_queryset(self):
        qs = PlaceGeom.objects.none()  # Initialize with an empty queryset

        if 'ds' in self.request.GET:
            dslabel = self.request.GET.get('ds')
            try:
                # Ensure the dataset exists
                ds = Dataset.objects.get(label=dslabel)
                # Private datasets are private: answer exactly as for a missing dataset.
                if not ds.user_can_view(self.request.user):
                    return qs
                # Directly get the place IDs for the given dataset
                dsPlaceIds = Place.objects.filter(dataset=ds).values_list('id', flat=True)
                if not dsPlaceIds:
                    return qs  # Return an empty queryset if no place IDs are found
                qs = PlaceGeom.objects.filter(place_id__in=dsPlaceIds)
            except Dataset.DoesNotExist:
                return qs  # Return an empty queryset if the dataset does not exist

        elif 'coll' in self.request.GET:
            cid = self.request.GET.get('coll')
            try:
                coll = Collection.objects.get(id=cid)
                # place#310: members from datasets outside the requester's circle are withheld.
                collPlaceIds = list(coll.visible_thru_places(self.request.user).values_list('id', flat=True))
                if not collPlaceIds:
                    return qs  # Return an empty queryset if no place IDs are found
                qs = PlaceGeom.objects.filter(
                    place_id__in=collPlaceIds,
                    jsonb__type__icontains='Point'
                )
            except Collection.DoesNotExist:
                return qs  # Return an empty queryset if the collection does not exist

        return qs


"""
    /api/geojson/{{ ds.id }}
"""


# class GeoJSONViewSet(viewsets.ModelViewSet):
@extend_schema(exclude=True)
class GeoJSONAPIView(generics.ListAPIView):
    # use: api/geojson
    # queryset = PlaceGeom.objects.all()
    # serializer_class = GeoJsonSerializer
    serializer_class = FeatureSerializer
    permission_classes = (permissions.IsAuthenticatedOrReadOnly,)

    def get_queryset(self, format=None, *args, **kwargs):
        if 'id' in self.request.GET:
            dsid = self.request.GET.get('id')
            dslabel = get_viewable_dataset_or_404(self.request.user, pk=dsid).label
            dsPlaceIds = Place.objects.values('id').filter(dataset=dslabel)
            qs = PlaceGeom.objects.filter(place_id__in=dsPlaceIds)
        elif 'coll' in self.request.GET:
            cid = self.request.GET.get('coll')
            coll = get_object_or_404(Collection, id=cid)
            # place#310: members from datasets outside the requester's circle are withheld.
            collPlaceIds = list(coll.visible_thru_places(self.request.user).values_list('id', flat=True))
            qs = PlaceGeom.objects.filter(place_id__in=collPlaceIds, jsonb__type='Point')

        else:
            raise ValidationError({'detail': 'Query is missing a required parameter'})
        # print('qs',qs)
        return qs


"""
    /api/featureCollection/{{ ds.id  or coll.cid}}
"""


@extend_schema(exclude=True)
class featureCollectionAPIView(generics.ListAPIView):
    permission_classes = (permissions.IsAuthenticatedOrReadOnly,)

    @extend_schema(  # Not intended as a public API
        exclude=True,
    )
    def get(self, format=None, *args, **kwargs):

        mode = self.request.GET.get('mode', 'default') or 'default'
        featureCollection = None

        if 'id' in self.request.GET:
            dsid = self.request.GET.get('id')
            datacollection = get_viewable_dataset_or_404(self.request.user, pk=dsid)
            pass
        elif 'coll' in self.request.GET:
            cid = self.request.GET.get('coll')
            datacollection = get_object_or_404(Collection, id=cid)
            pass
        else:
            return Response({"error": "QueryString must include either an id or coll identifier"},
                            status=status.HTTP_400_BAD_REQUEST)

        # place#310: for a collection, the geometry utilities take the requester so
        # members from datasets outside their circle are withheld (a dataset is
        # gated as a whole above).
        from utils.cluster_geometries import clustered_geometries
        from utils.feature_collection import feature_collection
        from utils.heatmap_geometries import heatmapped_geometries
        from utils.hull_geometries import hull_geometries
        viewer = self.request.user if isinstance(datacollection, Collection) else None
        if mode == 'clusterhull':
            featureCollection = clustered_geometries(datacollection, user=viewer)
            pass
        elif mode == 'heatmap':
            featureCollection = heatmapped_geometries(datacollection, user=viewer)
            pass
        elif mode == 'convexhull':
            featureCollection = hull_geometries(datacollection, user=viewer)
            pass
        elif mode == 'default':
            featureCollection = feature_collection(datacollection, user=viewer)
            pass
        else:
            return Response({"error": "Invalid QueryString"}, status=status.HTTP_400_BAD_REQUEST)

        return JsonResponse(featureCollection, content_type="application/json")


"""
    populates drf table in ds_browse.html, ds_places.html
"""


@extend_schema(exclude=True)
class PlaceTableViewSet(viewsets.ModelViewSet):
    # print('hit PlaceTableViewSet()')
    serializer_class = PlaceTableSerializer
    permission_classes = (permissions.IsAuthenticatedOrReadOnly)

    """
      q: query string
      ds: dataset
    """

    def get_queryset(self):
        # Private datasets are private: 404 unless the requester may view it.
        ds = get_viewable_dataset_or_404(self.request.user, label=self.request.GET.get('ds'))
        # qs = ds.places.all().order_by('place_id')
        qs = ds.places.all().order_by('id')
        # qs = ds.places.all()
        query = self.request.GET.get('q')
        if query is not None:
            qs = qs.filter(title__istartswith=query)
        return qs

    def get_permissions(self):
        """
        Instantiates and returns the list of permissions that this view requires.
        """
        if self.action in ['list', 'retrieve']:
            permission_classes = [permissions.AllowAny]
        else:
            permission_classes = [permissions.IsAdminUser]
        return [permission() for permission in permission_classes]


"""
    populates drf table in collection.collection_places.html
"""


@extend_schema(exclude=True)
class PlaceTableCollViewSet(viewsets.ModelViewSet):
    serializer_class = PlaceTableSerializer
    permission_classes = (permissions.IsAuthenticatedOrReadOnly)

    """
      q: query string
      coll: collection
    """

    def get_queryset(self):
        # print('PlaceTableCollViewSet() path', self.request.META['PATH_INFO'])
        # /api/placetable_coll/
        # a q value if it's a search on the table
        query = self.request.GET.get('q')
        id_ = self.request.GET.get('id')
        from django.db.models import Min
        coll = get_object_or_404(Collection, id=id_)
        # place#310: members from datasets outside the requester's circle are withheld.
        if coll.collection_class == 'dataset':
            qs = coll.visible_places(self.request.user)
        else:
            qs = coll.visible_thru_places(self.request.user).annotate(seq=Min('annos__sequence')).order_by('seq')
        # qs = coll.places.annotate(seq=Min('collplace__sequence')).order_by('seq')
        # print('qs from PlaceTableCollViewSet()', qs)
        if query is not None:
            qs = qs.filter(title__istartswith=query)
        return qs

    def get_permissions(self):
        """
        Instantiates and returns the list of permissions that this view requires.
        """
        if self.action in ['list', 'retrieve']:
            permission_classes = [permissions.AllowAny]
        else:
            permission_classes = [permissions.IsAdminUser]
        return [permission() for permission in permission_classes]


"""
  areas/

"""


# simple objects for dropdown
class AreaListView(View):
    @staticmethod
    def get(request):
        # print('area_list() request.user',request.user, type(request.user))
        # print('area_list() request.user',str(request.user))
        userstr = str(request.user)
        if isinstance(request.user, AnonymousUser):
            qs = Area.objects.all().filter(Q(type__in=('predefined', 'country'))).values('id', 'title', 'type')
        else:
            user = request.user
            qs = Area.objects.all().filter(Q(type__in=('predefined', 'country')) | Q(owner=user)).values('id', 'title',
                                                                                                         'type')
        area_list = []
        for a in qs:
            area = {"id": a['id'], "title": a['title'], "type": a['type']}
            area_list.append(area)

        return JsonResponse(area_list, safe=False)


# simple objects for dropdown
class AreaListAllView(View):
    @staticmethod
    def get(request):
        user = request.user
        area_list = []
        # qs = Area.objects.all().filter(Q(type='predefined')| Q(owner=request.user)).values('id','title','type')
        qs = Area.objects.all().filter(Q(type__in=('predefined', 'country')) | Q(owner=request.user)).values('id',
                                                                                                             'title',
                                                                                                             'type')
        for a in qs:
            area = {"id": a['id'], "title": a['title'], "type": a['type']}
            area_list.append(area)

        return JsonResponse(area_list, safe=False)


"""
    area/<int:pk>/
    in dataset.html#addtask
"""


@extend_schema(exclude=True)
class AreaViewSet(viewsets.ModelViewSet):
    queryset = Area.objects.all().order_by('title')
    serializer_class = AreaSerializer


"""
    regions/
    in dataset.html#addtask
"""


class RegionViewSet(View):
    queryset = Area.objects.filter(
        description='UN Statistical Division Sub-Region').order_by('title')
    serializer_class = AreaSerializer

    def get(self, request, *args, **kwargs):
        # place#120: the view previously defined no HTTP handler, so GET /api/regions/
        # returned 405. Return the UN sub-regions as a plain JSON list (mirrors
        # AreaListView; avoids DRF serializer-context coupling in a bare View).
        regions = list(self.queryset.values('id', 'title'))
        return JsonResponse(regions, safe=False)


# Country Geometries from ccode list
@extend_schema(exclude=True)
class CountryFeaturesAPIView(View):
    def get(self, request, *args, **kwargs):
        country_codes_param = self.request.GET.get('country_codes', '')
        country_codes = [code.strip().upper() for code in country_codes_param.split(',') if code.strip()]

        countries = Area.objects.filter(Q(type='country') & Q(ccodes__overlap=country_codes)).values('id', 'ccodes',
                                                                                                     'geojson')

        country_feature_collection = {
            'type': 'FeatureCollection',
            'features': []
        }

        for country in countries:
            feature = {
                'type': 'Feature',
                'properties': {'ccode': country['ccodes'][0]},
                'geometry': country['geojson']
            }
            country_feature_collection['features'].append(feature)

        return JsonResponse(country_feature_collection, safe=False)


# Fetch Watershed GeoJSON from remote URL
@extend_schema(exclude=True)
class WatershedAPIView(APIView):
    def get(self, request, *args, **kwargs):
        lat = request.query_params.get('lat', None)
        lng = request.query_params.get('lng', None)

        if lat is None or lng is None:
            raise Http404("Latitude and longitude parameters are required.")

        # Construct the URL to fetch watershed GeoJSON
        watershed_url = f"https://mghydro.com/app/watershed_api?lat={lat}&lng={lng}&precision=high"

        try:
            response = requests.get(watershed_url)
            response.raise_for_status()  # Raise an exception for non-200 status codes
            watershed_geojson = response.json()

            # Add attribution
            attribution = "Watershed: MERIT Hydro & Matthew Heberger"
            watershed_geojson['attribution'] = attribution

        except requests.RequestException as e:
            # Handle request errors
            raise Http404(f"Error fetching watershed GeoJSON: {str(e)}")

        return Response(watershed_geojson)


class AttributionView(APIView):
    """Resolve gazetteer attribution for the namespaces present in a result set
    (citations design §4.7). Public registry metadata — no token required.

    GET /api/attribution/?namespaces=gn,wd,tgn
    GET /api/attribution/?ids=gn:745044,wd:Q84

    Returns ``{"sources": {ns: {name, citation, record_count}}, "whg": {…overlay…}}``
    plus ``datasets`` (keyed by label) when ``ids`` name contributed places —
    only those the requester may see (place#310), so a session is recognised
    here as on ``/api/sources/``; a withheld id names nothing, as an absent one.
    Consumers of the reconciliation / search / extension APIs can resolve the
    attribution for the namespaces appearing in their results.
    """
    authentication_classes = [SessionAuthentication]
    permission_classes = [permissions.AllowAny]

    def get(self, request):
        from api.attribution import attribution_block, datasets_from_place_ids, namespaces_from_ids
        namespaces, datasets = set(), set()
        ns_param = request.GET.get('namespaces')
        if ns_param:
            namespaces |= {n.strip().lower() for n in ns_param.split(',') if n.strip()}
        ids_param = request.GET.get('ids')
        if ids_param:
            ids = [i.strip() for i in ids_param.split(',') if i.strip()]
            namespaces |= namespaces_from_ids(ids)
            datasets = datasets_from_place_ids(ids, user=request.user)
        return Response(attribution_block(namespaces, datasets=datasets))


class SourceGazetteersView(APIView):
    """List the source gazetteers (authority namespaces) available for
    reconciliation, drawn from the gazetteer registry. Public registry
    metadata — no token required.

    GET /api/sources/

    Returns ``{"sources": [{namespace, name, description, record_count,
    core, gazetteer_type, temporal_extent}, …]}`` ordered core-first, then by
    size. Only ``authority``-class rows are returned (per-dataset ``whg``
    sub-namespaces are not selectable sources). Replaces the hard-coded
    namespace list in the reconciliation UI so the source pickers reflect
    exactly what is indexed (e.g. ``ukhc`` — UK Historic Counties).

    ``authentication_classes`` includes ``SessionAuthentication`` (rather
    than none) so a signed-in staff/BETA session is recognised here too —
    otherwise ``request.user`` would always resolve to ``AnonymousUser`` and
    an embargoed authority (place#162) could never surface for BETA users via
    this endpoint even while they're logged in.
    """
    authentication_classes = [SessionAuthentication]
    permission_classes = [permissions.AllowAny]

    def get(self, request):
        from api.models import GazetteerRegistryEntry
        qs = (GazetteerRegistryEntry.objects
              .filter(entry_class='authority')
              .visible_to(request.user)
              .order_by('-core', '-record_count', 'name'))
        sources = [{
            'namespace': e.namespace,
            'name': e.name,
            'description': e.description or '',
            'record_count': e.record_count,
            'core': e.core,
            'gazetteer_type': e.gazetteer_type,
            'temporal_extent': e.temporal_extent or [],
            # Year the source was compiled, when temporal_extent does not say (place#288).
            'source_year': e.source_year,
            # Per-place "view at source" URL template (place#121); '' when the
            # source has no public per-item page. Powers the Atlas popup link.
            'web_item': e.web_item or '',
            # Download legality + volume (place#136). ``downloadable`` gates
            # any "Download this dataset" affordance; ``redistributable`` is
            # the underlying legal fact; ``download_blocked_reason`` explains a
            # blocked download ("licence-restricted" / "volume-exceeds-cap").
            'downloadable': e.downloadable,
            'redistributable': e.redistributable,
            'download_blocked_reason': e.download_blocked_reason or '',
            # Offered as a boundary Source in the Atlas Regions panel. Read
            # by the indexing tile verifier (place#166) to assert that every
            # region source's tileset actually publishes shapes; the flag
            # itself is admin-curated and already visible in the Atlas page.
            'region_source': e.region_source,
        } for e in qs]
        return Response({'sources': sources})
