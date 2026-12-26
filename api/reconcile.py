# whg/api/reconcile.py

"""
WHG Gazetteer Reconciliation API

Provides endpoints for place reconciliation and property extension according to Reconciliation Service API v0.2.
Supports POST requests to /reconcile/ to retrieve candidate places with canonical names, alternative names,
normalized match scores, exact match flags, and full GeoJSON geometries.
Also includes /reconcile/extend/propose for suggesting additional properties and /reconcile/extend for computing
property values. Authentication is via API token or session/CSRF.
Batch requests are supported.

See documentation: https://docs.whgazetteer.org/content/technical/apis.html#reconciliation-service-api
"""

import json
import logging
import math
import os
import re
import urllib

from django.contrib.postgres.search import TrigramSimilarity
from django.db import models
from django.db.models import Count
from django.http import JsonResponse
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt
from drf_spectacular.utils import extend_schema, extend_schema_view, OpenApiParameter
from geopy.distance import geodesic
from rest_framework.authentication import SessionAuthentication
from rest_framework.permissions import IsAuthenticated
from rest_framework.views import APIView

from periods.models import Period, Chrononym
from datasets.models import Dataset
from places.models import Place
from utils.years import to_astronomical, to_historical
from .authentication import AuthenticatedAPIView, TokenQueryOrBearerAuthentication
from .crc_client import crc_reconcile_search, crc_suggest_search, crc_extend, _truthy_flag, GATEWAY_MAX_SIZE
from concurrent.futures import ThreadPoolExecutor

from django.conf import settings
from django.db import connection as db_connection

from .querysets import place_feature_queryset, period_public_queryset
from .dataset_access import hidden_datasets, visible_datasets_q, parse_contributed_id
from .reconcile_helpers import make_candidate, format_extend_row, es_search, \
    extract_entity_type, is_crc_place_id, create_type_guessing_dummies, parse_schema, \
    parse_namespaces, parse_delimited_param, filter_hits_by_namespace, WHG_NAMESPACE, \
    resolve_legacy_place_pks, whg_identity_keys
from .schemas import reconcile_schema, propose_properties_schema, suggest_entity_schema, suggest_property_schema, \
    authority_datasets_schema
from .serializers_api import PeriodPreviewSerializer

from search.atlas_access import atlas_public, public_slot, public_throttle
from api.throttling import consume_query_budget, throttle_message

logger = logging.getLogger('reconciliation')

LOG_MAX_LEN = 2000  # max characters per logged payload/response


def _log_json(label, data):
    """Log a JSON-serialisable object, truncating if needed."""
    try:
        text = json.dumps(data, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        text = str(data)
    if len(text) > LOG_MAX_LEN:
        text = text[:LOG_MAX_LEN] + f"... ({len(text)} chars total)"
    logger.debug("%s: %s", label, text)


DOMAIN = os.environ.get('URL_FRONT', 'https://whgazetteer.org').rstrip('/')
DOCS_URL = "https://docs.whgazetteer.org/content/technical/apis.html#reconciliation-service-api"
TILESERVER_URL = os.environ.get('TILEBOSS', 'https://tiles.whgazetteer.org').rstrip('/')
MAX_EARTH_RADIUS_KM = math.pi * 6371  # ~20015 km
# A circle with no `query` (a spatial-only query) may be at most this big. The gateway resolves a
# circle as an H3 disc capped at 2000 cells at resolution 4 or finer (indexing repo
# gateway/spatial.py `region_from_circle`), which cannot be built beyond ~540 km — and a nameless
# query has no ranking (every candidate scores 0, in index order), so a bigger circle returns an
# arbitrary sample rather than "the places in it". Refused with a per-query error instead.
# A NAMED circle query is not limited here: the name ranks it, and its behaviour is unchanged.
SPATIAL_ONLY_MAX_RADIUS_KM = 500
# Results per query. The documented maximum; also bounds the legacy-index `size`.
MAX_QUERY_LIMIT = 1000
SCHEMA_FILE = "/static/whg_schema.jsonld"
SCHEMA_SPACE = DOMAIN + SCHEMA_FILE
PROPOSE_PROPERTIES, VALID_FCLASSES = parse_schema(f"validation{SCHEMA_FILE}")

SERVICE_METADATA = {
    "versions": ["0.2"],
    "name": "World Historical Gazetteer Reconciliation Service",
    "identifierSpace": DOMAIN + "/",
    "schemaSpace": SCHEMA_SPACE,
    "defaultTypes": [
        {"id": SCHEMA_SPACE + "#Place", "name": "Place"},
        {"id": SCHEMA_SPACE + "#Period", "name": "Period"},
    ],
    "documentation": DOCS_URL,
    "logo": DOMAIN + "/static/images/whg_logo_80.png",
    "view": {  # human-readable page
        "url": DOMAIN + "/entity/{{id}}/",
    },
    "feature_view": {  # machine-readable place representation
        "url": DOMAIN + "/entity/{{id}}/api",
    },
    "preview": {  # HTML preview snippet
        "url": DOMAIN + "/entity/{{id}}/preview?token={{token}}",
        "width": 400,
        "height": 300,
    },
    "suggest": {
        "entity": {
            "service_url": DOMAIN,
            "service_path": "/suggest/entity?token={{token}}",
        },
        "property": {
            "service_url": DOMAIN,
            "service_path": "/suggest/property?token={{token}}",
        }
    },
    "extend": {
        "propose_properties": {
            "service_url": DOMAIN,
            "service_path": "/reconcile/properties"
        },
        "property_settings": [
            {
                "name": "limit",
                "label": "Limit",
                "type": "number",
                "default": 0,
                "help_text": "Maximum number of values to return per row (0 for no limit)"
            },
            {
                "name": "content",
                "label": "Content",
                "type": "select",
                "default": "literal",
                "help_text": "Content type: ID or literal",
                "choices": [
                    {
                        "value": "id",
                        "name": "ID"
                    },
                    {
                        "value": "literal",
                        "name": "Literal"
                    }
                ]
            }
        ]
    },
    "authority_datasets": {
        "service_url": DOMAIN,
        "service_path": "/reconcile/authority-datasets?token={{token}}"
    },
    "batch_size": 50,
    "authentication": {
        "type": "apiKey",
        "name": "token",
        "in": "query",
    }
}


def json_error(message, status=400):
    return JsonResponse({"error": f"{message} See documentation: {DOCS_URL}"}, status=status)


# ── Embargoed namespaces must not reach the reconciliation API (place#218) ────
# The place#162 embargo hid a gazetteer from every DISCOVERY surface — `/api/sources/`, the Atlas
# offcanvas and layer picker, the coverage endpoint, all four via `visible_to()` — and left it fully
# queryable through `POST /reconcile` and `GET /suggest/entity`, which return candidates carrying its
# name and identifiers. `/api/attribution/` would then resolve that namespace to its licence and
# rights holder.
#
# 🛑 Resolved ONCE per request and applied to BOTH arms. The reconcile path is a hybrid: a gateway
# search plus a legacy ES search, merged. Filtering only one of them still leaks.
#
# ⚠️ Cached per request via the request object where one is available, because the alternative — a
# registry query per candidate — is how a correctness fix becomes a performance incident.
def hidden_namespaces(user, request=None):
    """Namespaces this caller must not see results from. Empty set in the normal case."""
    if request is not None:
        cached = getattr(request, "_whg_hidden_namespaces", None)
        if cached is not None:
            return cached
    try:
        from api.models import GazetteerRegistryEntry
        hidden = GazetteerRegistryEntry.objects.hidden_namespaces_for(user)
    except Exception as exc:  # pragma: no cover — registry unavailable
        # 🛑 FAIL CLOSED is wrong here and fail-open is wrong too, so pick deliberately:
        # returning an empty set (fail OPEN) keeps reconciliation working if the registry query
        # fails, at the cost of the embargo not being enforced during that failure. The embargo is
        # a publication courtesy; reconciliation is the service. Logged so it is not silent.
        logger.warning("reconcile: could not resolve embargoed namespaces, not enforcing: %s", exc)
        hidden = set()
    if request is not None:
        request._whg_hidden_namespaces = hidden
    return hidden


def apply_namespace_embargo(namespaces, hidden):
    """Subtract `hidden` from a caller's requested `namespaces`.

    Returns `(effective_namespaces, was_narrowed)`.

    ⚠️ `None` means "all sources" and must become an explicit exclusion set rather than staying
    `None`, or an embargoed namespace is searched precisely when the caller asked for everything —
    which is the common case.
    """
    if not hidden:
        return namespaces, False
    if namespaces is None:
        # Caller asked for everything. We cannot express "all but these" upstream, so nothing is
        # narrowed here; the hit-level filter below removes them. Reported as narrowed so the
        # `namespaces_searched` suppression still applies.
        return None, True
    effective = {ns for ns in namespaces if ns not in hidden}
    return effective, effective != set(namespaces)


def _interleave_by_rank(candidates):
    """Merge independently-scored candidate lists fairly (place#214 defect 2).

    Draws round-robin by `source_rank` — every source's best, then every source's second — so the
    merged order reflects each source's own judgement of its own results and never compares two
    scores that are on different scales.

    Candidates with no `score_scale` (nothing sets one today, but a future path might) are treated as
    their own source rather than silently grouped with the legacy list, so an unmarked candidate can
    never inherit a scale it was not normalised on.
    """
    from collections import OrderedDict
    buckets = OrderedDict()
    for c in candidates:
        buckets.setdefault(c.get("score_scale", "unmarked"), []).append(c)
    for b in buckets.values():
        b.sort(key=lambda x: (x.get("source_rank", 0), -float(x.get("score", 0) or 0)))
    out, depth = [], 0
    while True:
        drawn = False
        for b in buckets.values():
            if depth < len(b):
                out.append(b[depth]); drawn = True
        if not drawn:
            return out
        depth += 1


@method_decorator(csrf_exempt, name="dispatch")
@reconcile_schema()
class ReconciliationView(APIView):
    # GET (service metadata) is public; POST requires authentication.
    # Authentication classes must be set at class level for DRF to use them.
    # Anonymous requests will still work for GET; POST checks explicitly below.
    authentication_classes = [TokenQueryOrBearerAuthentication, SessionAuthentication]

    def get(self, request, *args, **kwargs):
        logger.info("GET /reconcile from %s (user=%s)", request.META.get('REMOTE_ADDR'), request.user)

        token = request.GET.get("token")

        metadata = json.loads(json.dumps(SERVICE_METADATA))

        if token:
            def inject_token(obj):
                if isinstance(obj, dict):
                    return {k: inject_token(v) for k, v in obj.items()}
                elif isinstance(obj, str):
                    return obj.replace("{{token}}", token)
                else:
                    return obj

            metadata = inject_token(metadata)

        return JsonResponse(metadata)

    def post(self, request, *args, **kwargs):

        if not request.user or not request.user.is_authenticated:
            logger.warning("POST /reconcile unauthenticated from %s", request.META.get('REMOTE_ADDR'))
            return json_error("Authentication required. Provide a valid API token.", status=401)

        logger.info("POST /reconcile from %s (user=%s, content_type=%s)",
                     request.META.get('REMOTE_ADDR'), request.user, request.content_type)

        try:
            payload = parse_request_payload(request)
        except ValueError as e:
            logger.warning("POST /reconcile parse error from %s: %s", request.META.get('REMOTE_ADDR'), e)
            return json_error(str(e))

        _log_json("POST /reconcile payload", payload)

        # Data extension requests
        extend = payload.get("extend", {})
        if extend:
            entity_ids = extend.get("ids", [])
            logger.info("POST /reconcile extend: %d entity IDs, properties=%s",
                        len(entity_ids), [p.get("id") if isinstance(p, dict) else p
                                          for p in extend.get("properties", [])])
            if not entity_ids:
                logger.debug("POST /reconcile extend: no entity IDs, returning empty")
                return JsonResponse({"rows": {}, "meta": []})

            try:
                entity_type, ids = extract_entity_type(entity_ids)
            except ValueError as e:
                return json_error(str(e))

            properties = extend.get("properties", [])

            rows = {}

            if entity_type == "place":
                # Partition into WHG ids (local DB) and CRC ids (gateway)
                whg_ids = [raw_id for raw_id in ids if not is_crc_place_id(raw_id)]
                crc_ids = [raw_id for raw_id in ids if is_crc_place_id(raw_id)]

                # WHG places — fetch from Django ORM. Rows are keyed by the id the
                # CALLER sent (OpenRefine matches the response against its own ids),
                # which may be any form we have emitted: whg:<dataset_id>:<src_id>,
                # whg:<pk>, or a bare numeric pk.
                if whg_ids:
                    pk_by_raw = resolve_legacy_place_pks(whg_ids)
                    qs = place_feature_queryset(request.user).filter(id__in=set(pk_by_raw.values()))
                    obj_by_pk = {obj.id: obj for obj in qs}
                    for raw, pk in pk_by_raw.items():
                        obj = obj_by_pk.get(pk)
                        if obj:
                            rows[f"place:{raw}"] = format_extend_row(obj, properties, request=request)

                # CRC places — forward to CRC gateway /api/extend
                if crc_ids:
                    crc_full_ids = [f"place:{crc_id}" for crc_id in crc_ids]
                    crc_rows = crc_extend(crc_full_ids, properties, user=request.user)
                    rows.update(crc_rows)

                    # Fill in any IDs that the gateway didn't return
                    for crc_id in crc_ids:
                        key = f"place:{crc_id}"
                        if key not in rows:
                            rows[key] = {
                                (p.get("id") if isinstance(p, dict) else p): []
                                for p in properties
                            }

            else:  # period
                qs = period_public_queryset(request.user).filter(id__in=ids)
                for obj in qs:
                    rows[f"period:{obj.id}"] = format_extend_row(obj, properties, request=request)

            # Meta block required by OpenRefine
            meta = [
                {"id": prop.get("id") if isinstance(prop, dict) else prop,
                 "name": prop.get("id") if isinstance(prop, dict) else prop}
                for prop in properties
            ]

            response_data = {"meta": meta, "rows": rows}
            _log_json("POST /reconcile extend response", response_data)
            return JsonResponse(response_data)

        # Reconciliation queries
        queries = payload.get("queries", {})
        if queries:
            logger.info("POST /reconcile queries: %d queries", len(queries))
            try:
                entity_type, _ = extract_entity_type(queries, from_queries=True)
            except ValueError as e:
                logger.warning("POST /reconcile entity_type error: %s", e)
                return json_error(str(e))

            if not entity_type:
                # Check if any query has real query text OR a constraint that can stand on
                # its own (a circle, bbox/bounds, contained_in, dataset) — if so, default
                # to "place" rather than assuming this is an OpenRefine type-guessing
                # probe. Periods have no spatial filters, so "place" is the only reading.
                # Until 2026-11-18 only `query` counted, so a documented circle-only
                # query without `type` got the "Guessing Result" placeholders back.
                has_real_query = any(
                    str(q.get("query") or "").strip() or _has_standalone_constraint(q)
                    for q in queries.values()
                    if isinstance(q, dict)
                )
                if has_real_query:
                    entity_type = "place"
                else:
                    # No type and no query text: OpenRefine type guessing — return dummies
                    all_candidates = create_type_guessing_dummies(SERVICE_METADATA)
                    first_query_id = next(iter(queries))
                    results = {
                        first_query_id: {"result": all_candidates}
                    }
                    _log_json("POST /reconcile type-guessing response", results)
                    return JsonResponse(results)

            # Period reconciliation
            batch_size = SERVICE_METADATA.get("batch_size", 50)

            # place#275 — REJECT an oversized batch; never truncate behind a 200.
            #
            # Until now a client sending 100 queries got a successful-looking
            # response containing 50 results and lost the other half with nothing
            # in the STATUS to say so. The `messages` field was unusable as a
            # contract for three separate reasons: it is omitted entirely when
            # empty (so absence is the normal case and presence cannot be tested
            # for), it sits at the top level alongside the query ids (so a client
            # iterating response keys treats it as a query result), and the period
            # path appended nothing at all.
            #
            # Silently discarding user input behind a 200 is the failure mode
            # hardest to attribute afterwards: the response looks plausible, the
            # rows are simply not there, and nothing records that they were sent.
            #
            # Measured on prod before changing this (reconciliation.log, 12-21 Sep
            # 2026): 325 POSTs, max batch 25, ZERO above 50 and none at exactly 50.
            # So no observed client is relying on truncation.
            if len(queries) > batch_size:
                logger.info("POST /reconcile rejected: %d queries exceeds batch_size %d",
                            len(queries), batch_size)
                return json_error(
                    f"Too many queries: {len(queries)} received, limit is {batch_size} "
                    f"per request. Split the batch and retry — no queries were "
                    f"processed.",
                    status=400,
                )

            # place#268 — charge QUERIES, not requests, against a per-minute budget.
            #
            # Applied here, after the batch-size check and before any work, so the
            # charge is the number of queries actually accepted. A rejected
            # oversized batch is not charged, and nothing is part-charged.
            #
            # Emits 429 with Retry-After. Our published client guidance already
            # tells integrators to retry on 429 and we have never emitted one, so
            # a client that implemented correct backoff had nothing to back off
            # against: an overloaded service was indistinguishable from a slow one.
            allowed, retry_after = consume_query_budget(request.user, len(queries))
            if not allowed:
                response = json_error(throttle_message(retry_after), status=429)
                response["Retry-After"] = str(retry_after)
                return response

            if entity_type == "period":

                results = {}
                for key, params in queries.items():
                    results[key] = self.reconcile_chrononym_to_period(params)

                _log_json("POST /reconcile period response", results)
                return JsonResponse(results)

            # Place reconciliation
            results = process_queries(queries, batch_size=batch_size, user=request.user)
            _log_json("POST /reconcile place response", results)
            return JsonResponse(results)

        return json_error("Missing 'queries' or 'extend' parameter")

    def reconcile_chrononym_to_period(self, params):
        """Reconcile a single chrononym query to periods"""
        query_text = params.get("query", "").strip()
        limit = min(int(params.get("limit", 5)), 20)
        type_filter = params.get("type")

        if not query_text:
            return {"result": []}

        if type_filter and "period" not in type_filter.lower():
            return {"result": []}

        # Step 1: Find matching chrononyms using the same multi-tier strategy
        matching_chrononyms = []

        # 1. Exact matches (highest priority)
        exact_matches = Chrononym.objects.filter(label__iexact=query_text)
        for chrononym in exact_matches:
            matching_chrononyms.append((chrononym, 100, True))

        # 2. Prefix matches
        if len(matching_chrononyms) < limit * 3:  # Get more candidates than final limit
            prefix_matches = Chrononym.objects.filter(
                label__istartswith=query_text
            ).exclude(
                label__iexact=query_text
            )[:limit * 3]

            for chrononym in prefix_matches:
                score = self.calculate_prefix_score(query_text, chrononym.label)
                matching_chrononyms.append((chrononym, score, False))

        # 3. Trigram similarity matches
        if len(matching_chrononyms) < limit * 3:
            existing_ids = [c[0].id for c in matching_chrononyms]

            similarity_matches = Chrononym.objects.annotate(
                similarity=TrigramSimilarity('label', query_text)
            ).filter(
                similarity__gt=0.3
            ).exclude(
                id__in=existing_ids
            ).order_by('-similarity')[:limit * 2]

            for chrononym in similarity_matches:
                similarity_score = getattr(chrononym, 'similarity', 0)
                score = min(int(similarity_score * 85), 85)
                matching_chrononyms.append((chrononym, score, False))

        # Step 2: Get unique periods from matching chrononyms
        period_scores = {}  # period_id -> (period_obj, best_score, is_match, matching_chrononyms)

        # Pre-fetch periods with their chrononyms to avoid N+1 queries
        chrononym_ids = [c[0].id for c in matching_chrononyms]
        periods_with_chrononyms = Period.objects.filter(
            chrononyms__id__in=chrononym_ids
        ).prefetch_related('chrononyms').distinct()

        # Build lookup from chrononym to periods
        chrononym_to_periods = {}
        for period in periods_with_chrononyms:
            for chrononym in period.chrononyms.all():
                if chrononym.id not in chrononym_to_periods:
                    chrononym_to_periods[chrononym.id] = []
                chrononym_to_periods[chrononym.id].append(period)

        # Process matching chrononyms and aggregate by period
        for chrononym, score, is_match in matching_chrononyms:
            periods = chrononym_to_periods.get(chrononym.id, [])

            for period in periods:
                if period.id not in period_scores:
                    period_scores[period.id] = {
                        'period': period,
                        'best_score': score,
                        'is_match': is_match,
                        'matching_chrononyms': []
                    }
                else:
                    # Update with better score if found
                    if score > period_scores[period.id]['best_score']:
                        period_scores[period.id]['best_score'] = score
                        period_scores[period.id]['is_match'] = is_match

                # Add this chrononym to the matching list
                period_scores[period.id]['matching_chrononyms'].append({
                    'label': chrononym.label,
                    'languageTag': chrononym.languageTag,
                    'score': score
                })

        # Step 3: Format results and sort by score
        results = []
        for period_data in period_scores.values():
            period = period_data['period']

            # Filter out the canonical chrononym from aliases
            canonical = period.chrononym or ""
            aliases = []
            for c in period_data['matching_chrononyms']:
                if c['label'] != canonical:
                    lang_suffix = f" ({c['languageTag']})" if c['languageTag'] else ""
                    aliases.append(f"{c['label']}{lang_suffix}")

            # Create description with period ID and aliases
            if aliases:
                description = f"Period {period.id}. Aliases: {', '.join(aliases)}"
            else:
                description = f"Period {period.id}"

            result = {
                "id": f"period:{period.id}",  # Prefix to distinguish from places
                "name": period.chrononym or period_data['matching_chrononyms'][0]['label'],
                "type": [{
                    "id": f"{SCHEMA_SPACE}#Period",
                    "name": "Period"
                }],
                "score": period_data['best_score'],
                "match": period_data['is_match'],
                "description": description,
            }
            results.append(result)

        # Sort by score and return top results
        results = sorted(results, key=lambda x: x['score'], reverse=True)

        return {"result": results[:limit]}

    def calculate_prefix_score(self, query, label):
        """Calculate score for prefix matches"""
        query_len = len(query)
        label_len = len(label)

        if query_len == label_len:
            return 95
        elif query_len > label_len * 0.8:
            return 90
        elif query_len > label_len * 0.5:
            return 80
        else:
            return 70


def _years_from_label(label):
    """Best-effort [start, stop] years parsed from a PeriodO label. Many labels embed
    their span, e.g. "Ming dynasty, 1368-1644", "AD 1099-1750", "Iron Age (800 BC - AD 43)".
    Returns (start, stop) ints in historical numbering (-800 = 800 BC) or (None, None). Display/seeding only —
    the authoritative bounds live in the gateway record; labels are the cheap fallback."""
    if not label:
        return None, None
    # A dash BETWEEN two year numbers is a range separator, not a minus sign
    # ("1368-1644" → "1368 1644"); a genuine leading "-500" is left intact.
    s = re.sub(r'(\d)\s*[-–—]\s*(?=\d)', r'\1 ', label)
    # Grab signed year tokens, each optionally followed by an era marker.
    toks = re.findall(r'(-?\d{1,4})\s*(BCE|BC|CE|AD)?', s, flags=re.IGNORECASE)
    years = []
    for num, era in toks:
        try:
            y = int(num)
        except ValueError:
            continue
        if era and era.upper() in ('BC', 'BCE') and y > 0:
            y = -y
        years.append(y)
    if not years:
        return None, None
    if len(years) == 1:
        return years[0], years[0]
    return min(years), max(years)


def _bounds_from_extend(value):
    """[begin, end] years from a gateway ``whg:temporal_objects`` extend value, e.g.
    ``[{"str": "{\\"begin\\": 1368, \\"end\\": 1644}"}]``. (None, None) if unavailable."""
    if not value:
        return None, None
    for entry in value:
        s = entry.get('str') if isinstance(entry, dict) else None
        if not s:
            continue
        try:
            o = json.loads(s)
        except (ValueError, TypeError):
            continue
        b, e = o.get('begin'), o.get('end')
        if b is not None or e is not None:
            try:
                return (int(b) if b is not None else None, int(e) if e is not None else None)
            except (ValueError, TypeError):
                continue
    return None, None


@extend_schema(
    tags=["Reconciliation API"],
    summary="Suggest PeriodO periods for a dataset's scope",
    description=(
        "Suggest canonical PeriodO periods for a whole dataset's scope, matched against its "
        "geographic (bounding box / country codes) and temporal (year range) extent and/or a name "
        "fragment. Backed by PeriodO indexed as gazetteer namespace `po` in the CRC gateway. Returns "
        "`{id, uri (PeriodO ARK), label, start, stop, ccodes, coverage, has_geom, score}`. Years, both "
        "ways, are signed with no year 0 (-500 = 500 BCE); PeriodO's own astronomical numbering is "
        "converted. A name-less "
        "query requires a spatial constraint (`bounds` or `contained_in`). Powers the Map-your-Data "
        "Scope picker's period hints."
    ),
    parameters=[
        OpenApiParameter("q", str, description="Period name fragment (matched against period labels)."),
        OpenApiParameter("bounds", str, description="GeoJSON Polygon (JSON string) — the dataset's bounding box."),
        OpenApiParameter("contained_in", str, description="Bare place_id of a WHG region to contain results within."),
        OpenApiParameter("ccodes", str, description="Comma/space-separated ISO-2 country codes (ranking signal)."),
        OpenApiParameter("start", int, description="Start year of the temporal scope (-500 = 500 BCE)."),
        OpenApiParameter("end", int, description="End year of the temporal scope (-500 = 500 BCE)."),
        OpenApiParameter("limit", int, description="Max results (default 12, max 50)."),
    ],
)
class PeriodSuggestView(APIView):
    """
    Suggest PeriodO periods for a whole dataset's *scope* — matched against the
    dataset's geographic (bounding box / country codes) and temporal (year-range)
    scope and/or an optional name fragment. Powers the "When → historical period"
    hints in the Map-your-Data Scope picker.

    Queries PeriodO as the ES gazetteer namespace ``po`` via the CRC gateway (the
    same infra place reconciliation uses) — so geographic matching runs natively
    against period geometry, and the canonical PeriodO ARK comes from the record id.
    (Superseded the earlier Django-``periods``-DB implementation once ``po`` was
    indexed in the gateway — see developer notes.)

    GET params:
      q            optional name fragment (period label)
      bounds       optional GeoJSON Polygon (the dataset's bounding box) — JSON string
      contained_in optional bare place_id of a WHG region (the scope region)
      ccodes       comma/space ISO-2 codes (the dataset's country scope)
      start / end  integer years (-500 = 500 BCE) — the dataset's temporal scope
      limit        max results (default 12, max 50)

    A name-less query needs a spatial constraint (bounds or contained_in); with
    neither q nor a region, returns ``[]`` (the client then offers curated seeds).
    """
    authentication_classes = [SessionAuthentication, TokenQueryOrBearerAuthentication]
    permission_classes = []  # public reference data

    def get(self, request, *args, **kwargs):
        # place#371: the Atlas's period picker. With ATLAS_PUBLIC on, a signed-out visitor
        # is answered too, under the Atlas's public rate limit; signed-in callers (Map your
        # Data, API tokens) are unaffected.
        public = atlas_public() and not request.user.is_authenticated
        if public:
            refused = public_throttle(request, "periods")
            if refused is not None:
                return refused
            if 'po' in hidden_namespaces(request.user, request):
                return JsonResponse({'result': []})
            with public_slot() as busy:
                return busy if busy is not None else self._suggest(request, public)
        return self._suggest(request, public)

    def _suggest(self, request, public):

        raw_cc = request.GET.get('ccodes', '') or ''
        ccodes = [c for c in (parse_delimited_param(raw_cc, upper=True) or []) if len(c) == 2]

        def _int(name):
            v = request.GET.get(name)
            if v is None or str(v).strip() == '':
                return None
            try:
                return int(float(v))
            except (TypeError, ValueError):
                return None

        start = _int('start')
        end = _int('end')
        q = (request.GET.get('q') or '').strip()
        contained_in = (request.GET.get('contained_in') or '').strip()
        bounds = None
        raw_bounds = request.GET.get('bounds')
        if raw_bounds:
            try:
                b = json.loads(raw_bounds)
                if isinstance(b, dict) and b.get('type') and b.get('coordinates'):
                    bounds = b
            except (ValueError, TypeError):
                bounds = None
        try:
            limit = max(1, min(int(request.GET.get('limit', 12)), 50))
        except (TypeError, ValueError):
            limit = 12

        # The gateway rejects a name-less query that has no spatial constraint.
        if not q and not bounds and not contained_in:
            return JsonResponse({'result': []})

        # 'default' (best_fields) gives the best name recall — incl. single words like "Ming",
        # which 'fuzzy'/'starts' miss. Mode is irrelevant for a name-less (spatial-only) suggest.
        raw = {'namespaces': ['po'], 'mode': 'default' if q else 'fuzzy'}
        if ccodes:
            raw['countries'] = ccodes
        # `po` is indexed as PeriodO numbers years (astronomical: -499 = 500 BCE); callers do not.
        if start is not None:
            raw['start'] = to_astronomical(start)
        if end is not None:
            raw['end'] = to_astronomical(end)
        if contained_in:
            raw['contained_in'] = [contained_in]
            raw['containment'] = 'fuzzy'
            raw['relation'] = 'intersects'
        nq = {'query_text': q, 'raw': raw, 'size': min(limit * 4, 100)}
        if bounds:
            nq['bounds'] = bounds

        try:
            hits = crc_reconcile_search(nq, user=request.user, allow_anonymous=public)
        except Exception as e:
            logger.warning('PeriodSuggest gateway error: %s', e)
            hits = []

        def temporal_score(pstart, pstop):
            if start is None and end is None:
                return 0.0
            qs_ = start if start is not None else (pstart if pstart is not None else -10**7)
            qe_ = end if end is not None else (pstop if pstop is not None else 10**7)
            if pstart is None or pstop is None or pstop < pstart:
                return 0.0
            overlap = min(qe_, pstop) - max(qs_, pstart)
            if overlap <= 0:
                return 0.0
            return overlap / max(1, max(pstop - pstart, qe_ - qs_))

        results, seen = [], set()
        for h in hits:
            src = h.get('_source', {})
            pid = str(src.get('place_id', ''))          # e.g. "po:p0fp7wv2s8c"
            if not pid or pid in seen:
                continue
            seen.add(pid)
            periodo_id = pid.split(':', 1)[1] if ':' in pid else pid
            label = src.get('title') or ''
            pstart, pstop = _years_from_label(label)
            hit_cc = src.get('ccodes') or []
            results.append({
                'id': f'place:po:{periodo_id}',
                'uri': f'http://n2t.net/ark:/99152/{periodo_id}',
                'label': label,
                'start': pstart,
                'stop': pstop,
                'ccodes': hit_cc,
                'coverage': ', '.join(hit_cc[:6]) if hit_cc else '',
                'has_geom': bool(src.get('has_geom')),
                '_gw': float(h.get('_score') or 0.0),
            })

        def geo_score(r):
            if ccodes and r['ccodes']:
                inter = len(set(r['ccodes']) & set(ccodes))
                if inter:
                    return inter / len(ccodes)
            return 0.0

        # Provisional rank (gateway relevance + geography) → shortlist, so we only fetch temporal
        # bounds for what we'll actually return.
        results.sort(key=lambda r: r['_gw'] + 1.5 * geo_score(r), reverse=True)
        shortlist = results[:limit]

        # Authoritative temporal bounds come from the record (extend: whg:temporal_objects), batched for
        # the whole shortlist. The label parse above is only a FALLBACK: labels omit years (bare "Ming
        # dynasty") and mislead the parser ("ca. 2500 - ca. 800 BC" reads as -800..2500) (place#366).
        # A single batched call is safe now that the gateway resolves each id independently
        # (WorldHistoricalGazetteer/place#114, fixed in indexing@8c74228).
        if shortlist:
            try:
                ext = crc_extend([r['id'] for r in shortlist], [{'id': 'whg:temporal_objects'}],
                                 user=request.user, allow_anonymous=public) or {}
            except Exception as e:
                logger.warning('PeriodSuggest temporal extend error: %s', e)
                ext = {}
            for r in shortlist:
                b, e = _bounds_from_extend((ext.get(r['id']) or {}).get('whg:temporal_objects'))
                # Replace BOTH sides together: mixing a record year with a label year could invert them.
                if b is not None or e is not None:
                    # record years are PeriodO's (astronomical); the answer's are historical
                    r['start'], r['stop'] = to_historical(b), to_historical(e)

        # Final rank now that temporal overlap is known.
        for r in shortlist:
            r['score'] = round(r.pop('_gw') + 3.0 * temporal_score(r['start'], r['stop']) + 1.5 * geo_score(r), 3)
        shortlist.sort(key=lambda r: r['score'], reverse=True)
        return JsonResponse({'result': shortlist})


@method_decorator(csrf_exempt, name="dispatch")
@propose_properties_schema()
class ExtendProposeView(APIView):

    def get(self, request, *args, **kwargs):
        return JsonResponse({
            "properties": PROPOSE_PROPERTIES
        })


@method_decorator(csrf_exempt, name="dispatch")
@suggest_entity_schema()
class SuggestEntityView(AuthenticatedAPIView):

    def get(self, request, *args, **kwargs):
        prefix = request.GET.get("prefix", "").strip()

        logger.info("GET /suggest/entity from %s (user=%s, prefix=%r, params=%s)",
                     request.META.get('REMOTE_ADDR'), request.user, prefix,
                     {k: v for k, v in request.GET.items() if k != 'token'})

        # No prefix is an empty answer, EXCEPT for a circle (`lat`+`lng`+`radius`): the same "places in
        # this circle" question that POST /reconcile answers without a `query` (place#345, #353).
        circle_only = not prefix and all(request.GET.get(k, "").strip() for k in ("lat", "lng", "radius"))
        if not prefix and not circle_only:
            return JsonResponse({"result": []})

        # --- 1. Get Parameters ---
        exact = request.GET.get("exact", "false").lower() == "true"
        mode = request.GET.get("mode", "all").lower()
        type = request.GET.get("type", "all").lower()
        namespaces = parse_namespaces(request.GET.get("namespaces"))
        # place#218 — the suggest endpoint has the same hybrid shape and the same leak, so it gets the
        # same treatment: resolved once, applied to both arms, and never named in the response.
        _suggest_hidden = hidden_namespaces(request.user, request)
        namespaces, _ = apply_namespace_embargo(namespaces, _suggest_hidden)
        _suggest_withheld = hidden_datasets(request.user)  # place#310, once per request
        ccodes = parse_delimited_param(request.GET.get("countries"), upper=True)
        fclasses = parse_delimited_param(request.GET.get("fclasses"), upper=True)
        types = parse_delimited_param(request.GET.get("types"))

        try:
            limit = int(request.GET.get("limit", 10))
            cursor = int(request.GET.get("cursor", 0))
        except (ValueError, TypeError):
            return json_error("Invalid 'limit' or 'cursor' parameter. They must be integers.")

        if circle_only:
            # Spatial-only suggest (place#353). Places only (periods have no location), the gateway
            # only (the legacy index cannot filter on a circle), through the same normaliser and gateway
            # client as /reconcile, so the radius cap (500 km), the `within` default and the embargo
            # rules are shared rather than copied.
            if type not in ("all", "place"):
                return JsonResponse({"result": []})
            try:
                nq = normalise_query_params({
                    "lat": request.GET.get("lat"), "lng": request.GET.get("lng"),
                    "radius": request.GET.get("radius"), "limit": max(1, min(cursor + limit, 500)),
                    **({"countries": ccodes} if ccodes else {}),
                    **({"fclasses": fclasses} if fclasses else {}),
                    **({"types": types} if types else {}),
                })
            except ValueError as e:
                return json_error(str(e))
            circle_hits = []
            if namespaces is None or namespaces:
                circle_hits = _drop_withheld_hits(
                    crc_reconcile_search(nq, user=request.user, namespaces=namespaces), _suggest_withheld)
                if _suggest_hidden:
                    circle_hits = [h for h in circle_hits
                                   if (h.get("_source") or {}).get("namespace") not in _suggest_hidden]
            circle_candidates = [make_candidate(h, "", 1.0, SCHEMA_SPACE) for h in circle_hits]
            for rank, candidate in enumerate(circle_candidates):
                candidate["score_scale"] = "gateway"
                candidate["source_rank"] = rank
            results = {"result": circle_candidates[cursor:cursor + limit]}
            logger.info("GET /suggest/entity (circle only) response: %d candidates", len(results["result"]))
            return JsonResponse(results)

        # --- 2. Search for Places (Elasticsearch) ---
        place_candidates = []
        if type in ("all", "place"):
            # Legacy WHG search — skip when the caller excluded "whg"
            if namespaces is None or WHG_NAMESPACE in namespaces:
                raw_params = {"query": prefix, "size": 50}
                if ccodes:
                    raw_params["countries"] = ccodes
                if fclasses:
                    raw_params["fclasses"] = fclasses
                if types:
                    raw_params["types"] = types
                query = normalise_query_params(raw_params)
                query["mode"] = "starts" if exact else "fuzzy"

                place_hits = _drop_withheld_hits(es_search(query=query, hidden=_suggest_withheld),
                                                 _suggest_withheld)

                # Max score is used for normalizing subsequent scores
                max_score = place_hits[0].get("_score", 1.0) if place_hits else 1.0

                if _suggest_hidden:
                    place_hits = [h for h in place_hits
                                  if (h.get("_source") or {}).get("namespace") not in _suggest_hidden]
                for hit in place_hits:
                    candidate = make_candidate(hit, query["query_text"], max_score, SCHEMA_SPACE)
                    # place#214 defect 2 — which scale this score is on. Normalised against the
                    # LEGACY maximum; the gateway list below is normalised against a different one.
                    candidate["score_scale"] = "legacy"
                    candidate["source_rank"] = len(place_candidates)
                    place_candidates.append(candidate)

            # --- 2b. CRC gateway search (new places/toponyms indexes) ---
            # `whg` goes to the gateway too — it indexes WHG's accessioned datasets
            # under the same identifiers (place#183). Duplicates across the two paths
            # are removed below.
            crc_namespaces = namespaces
            if namespaces is None or namespaces:
                crc_mode = "starts" if exact else "fuzzy"
                crc_hits = _drop_withheld_hits(
                    crc_suggest_search(prefix, mode=crc_mode, limit=50, user=request.user,
                                       namespaces=crc_namespaces, ccodes=ccodes,
                                       fclasses=fclasses, types=types),
                    _suggest_withheld)
                if _suggest_hidden:
                    crc_hits = [h for h in crc_hits
                                if (h.get("_source") or {}).get("namespace") not in _suggest_hidden]
                if crc_hits:
                    crc_max_score = crc_hits[0].get("_score", 1.0)
                    # Deduplicate against existing candidates by name
                    existing_names = {c["name"].lower() for c in place_candidates}
                    crc_rank = 0
                    for hit in crc_hits:
                        candidate = make_candidate(hit, prefix, crc_max_score, SCHEMA_SPACE)
                        if candidate["name"].lower() not in existing_names:
                            candidate["score_scale"] = "gateway"
                            candidate["source_rank"] = crc_rank
                            crc_rank += 1
                            place_candidates.append(candidate)
                            existing_names.add(candidate["name"].lower())

        # --- 3. Search for Periods (Database - Chrononym) ---
        period_candidates = []
        if type in ("all", "period"):
            period_limit = 60  # Limit the database query size

            # Search by prefix or substring using trigram similarity
            similarity_threshold = 0.3  # tweak between 0 (any match) and 1 (exact)
            chrononyms = Chrononym.objects.annotate(
                similarity=TrigramSimilarity('label', prefix)
            ).filter(similarity__gte=similarity_threshold).order_by('-similarity') # Collect all related period IDs

            period_qs = Period.objects.filter(
                chrononyms__in=chrononyms
            ).distinct().prefetch_related( 'chrononyms', 'spatialCoverage', )

            if not mode == "nosort":
                period_qs = period_qs.order_by('chrononym')[:period_limit]

            PERIOD_SCHEMA_ID = SCHEMA_SPACE + "#Period"

            for period in period_qs:
                # Aggregate all chrononyms
                chron_labels = [f"{c.label} (<i>{c.languageTag}</i>)" for c in period.chrononyms.all()]

                # Spatial coverage description
                spatial_desc = period.spatialCoverageDescription or ""

                # Spatial coverage countries
                ccodes = sorted(set(period.ccodes or []))

                # Format start/stop bounds using serializer helpers
                serializer = PeriodPreviewSerializer(period)
                start = serializer.get_start(period) or "Unknown"
                stop = serializer.get_stop(period) or "Unknown"
                bounds_str = f"{start} – {stop}" if start or stop else ""

                # Compose description
                description_parts = []
                if chron_labels:
                    description_parts.append(", ".join(chron_labels))
                if spatial_desc:
                    description_parts.append(spatial_desc)
                if ccodes:
                    description_parts.append("<em>" + "</em>, <em>".join(ccodes) + "</em>")
                if bounds_str:
                    description_parts.append(f'<span class="text-primary">{bounds_str}</span>')
                description = "; ".join(description_parts)

                period_candidates.append({
                    "id": f"period:{period.id}",
                    "name": period.chrononym or period.id,
                    "score": 100,
                    "match": True,
                    "description": description,
                    "type": [{"id": PERIOD_SCHEMA_ID, "name": "Period"}],
                })

        # --- 4. Combine and Sort Results ---
        #
        # place#214 defect 2 — the legacy and gateway lists are normalised against DIFFERENT maxima
        # (`max_score` and `crc_max_score` above), so both their top entries read 100 by construction
        # and a cross-list comparison of `score` is meaningless. Sorting the concatenation by score
        # therefore produced an order decided by list position and float ties, not by quality: a
        # mediocre gateway hit normalised to 100 outranked a good legacy hit at 85.
        #
        # 🛑 There is no comparable quantity to sort by. `confidence` is absolute but the legacy path
        # emits none, so it cannot rank the merged list either. So rather than compute a false
        # ordering, the two lists are INTERLEAVED by their within-source rank: best-of-each first,
        # then second-of-each, and so on. That is fair, deterministic, and claims nothing it cannot
        # support. Periods keep their own tail, as before.
        #
        # ⚠️ This changes the merged order. It is not a regression: the previous order was arbitrary by
        # construction, so there was no meaningful ordering to preserve. Each candidate now carries
        # `score_scale` and `source_rank` so a consumer can see which scale a score is on instead of
        # inferring a comparison that was never valid.
        combined_candidates = _interleave_by_rank(place_candidates) + period_candidates

        # --- 5. Apply Cursor and Limit (Pagination) ---
        start_index = cursor
        end_index = cursor + limit
        final_candidates = combined_candidates[start_index:end_index]

        # --- 6. Handle JSONP (If present) ---
        callback = request.GET.get('callback')
        results = {"result": final_candidates}

        logger.info("GET /suggest/entity response: %d candidates", len(final_candidates))
        _log_json("GET /suggest/entity response", results)

        if callback:
            response_data = f"{callback}({json.dumps(results)})"
            return JsonResponse(response_data, safe=False, content_type='application/javascript')

        return JsonResponse(results)


@method_decorator(csrf_exempt, name="dispatch")
@suggest_property_schema()
class SuggestPropertyView(AuthenticatedAPIView):

    def get(self, request, *args, **kwargs):
        logger.info("GET /suggest/property from %s (user=%s, params=%s)",
                     request.META.get('REMOTE_ADDR'), request.user,
                     {k: v for k, v in request.GET.items() if k != 'token'})
        try:
            query_text = (request.GET.get("prefix") or request.GET.get("query") or "").strip().lower()
            limit = int(request.GET.get("limit", 10))
            # Get cursor value, defaulting to 0 if not provided
            cursor = int(request.GET.get("cursor", 0))
        except (ValueError, TypeError):
            return json_error("Invalid query parameters")

        # Filter the global constant PROPOSE_PROPERTIES
        if query_text:
            matches = [prop for prop in PROPOSE_PROPERTIES if
                       prop['name'].lower().startswith(query_text)
                       # If prop['id'] contains a colon, check the part after the colon
                       or (':' in prop['id'] and prop['id'].split(':', 1)[1].lower().startswith(query_text))
                       # Also check the full id
                       or prop['id'].lower().startswith(query_text)]
        else:
            matches = PROPOSE_PROPERTIES

        # Apply cursor and limit to the list of matches
        start_index = cursor
        end_index = cursor + limit
        paginated_matches = matches[start_index:end_index]

        return JsonResponse({"result": paginated_matches})


@method_decorator(csrf_exempt, name="dispatch")
@authority_datasets_schema()
class AuthorityDatasetsView(AuthenticatedAPIView):
    """Discovery endpoint for the indexing rebuild's ``whg-places.py``.

    (The name is historical; the URL is unchanged.) By default lists the contributed
    datasets that belong in the index (``datasets.ingest.eligible_q``): public and not
    ``core``, or published on the v4 lifecycle. ``Dataset.authority`` selects nothing;
    it is still returned so the response keeps its shape.

    Pass ``?include_pending=true`` to also enumerate datasets that are not eligible but
    may be staged as ``dataset_status='pending'``: ``ds_status not in {'seed',
    'format_error'}`` so half-uploaded / invalid datasets stay out of the index.

    An embargoed dataset is never reported ``published``.
    """

    def get(self, request, *args, **kwargs):
        logger.info("GET /reconcile/authority-datasets from %s (user=%s)",
                    request.META.get('REMOTE_ADDR'), request.user)

        include_pending = request.GET.get(
            "include_pending", ""
        ).lower() in ("1", "true", "yes")

        from api.models import GazetteerRegistryEntry
        from datasets.ingest import eligible_q, is_ingestable, redistributable

        # place#334: a dataset published under the v4 lifecycle is always listed.
        wanted = eligible_q() | models.Q(lifecycle_state="published")
        if include_pending:
            wanted |= ~models.Q(ds_status__in=("seed", "format_error"))
        qs = Dataset.objects.filter(wanted)
        # place#310: a pending (non-public) dataset is listed only to its circle; the
        # indexing rebuild runs as staff and sees everything, as before.
        qs = qs.filter(visible_datasets_q(request.user))
        datasets = list(
            qs.annotate(place_count=Count("places", distinct=True))
              .order_by("id")
              .values(
                  "id", "title", "label", "description",
                  "ds_status", "public", "core", "authority", "lifecycle_state",
                  "owner_id", "place_count",
                  # place#121: per-item "view at source" template — flows on to
                  # the registry (indexing whg-places sidecar → inventory push).
                  "web_item",
                  "license__spdx_id",
              )
        )

        # Add a derived ``dataset_status`` so callers don't have to re-implement the
        # published|pending rule. The ingestion rebuild's whg-places.py reads this.
        embargoed = set(GazetteerRegistryEntry.objects.filter(status="embargoed")
                        .values_list("id", flat=True))
        for d in datasets:
            published = is_ingestable(d) and f"whg:{d['id']}" not in embargoed
            d["dataset_status"] = "published" if published else "pending"
            # The dataset's own licence: carried to its registry row, and the tiler
            # withholds outlines unless redistribution is stated (never assumed).
            # Sent whether or not automatic ingestion is on: a full rebuild reads this too.
            spdx = d.pop("license__spdx_id")
            d["license_spdx"], d["redistributable"] = spdx, redistributable(spdx)

        results = {"result": datasets}
        _log_json("GET /reconcile/authority-datasets response", results)
        return JsonResponse(results)


@method_decorator(csrf_exempt, name="dispatch")
@extend_schema_view(
    get=extend_schema(exclude=True),
    post=extend_schema(exclude=True),
)
class DummyView(APIView):
    def get(self, request, *args, **kwargs):
        return JsonResponse({
            "result": [],
            "message": "OpenRefine legacy search call: no results. Use /suggest/entity endpoint instead. See documentation: " + DOCS_URL
        })

    def post(self, request, *args, **kwargs):
        return self.get(request, *args, **kwargs)


def parse_request_payload(request):
    """
    Parse request body based on Content-Type.
    - Supports form-encoded 'queries' (OpenRefine style) or 'extend' (OpenRefine data extension).
    - Supports raw JSON body.
    Returns: dict payload
    Raises: ValueError with a message if parsing fails.
    """
    content_type = request.content_type or ""

    # Form-encoded (application/x-www-form-urlencoded)
    if content_type.startswith("application/x-www-form-urlencoded"):
        if "queries" in request.POST:
            queries_param = request.POST["queries"]
            try:
                return {"queries": json.loads(queries_param)}
            except json.JSONDecodeError:
                raise ValueError("Invalid JSON in 'queries' parameter")

        elif "extend" in request.POST:
            extend_raw = request.POST["extend"]
            try:
                extend_json = urllib.parse.unquote_plus(extend_raw)
                return {"extend": json.loads(extend_json)}
            except json.JSONDecodeError:
                raise ValueError("Invalid JSON in 'extend' parameter")

        else:
            raise ValueError("Missing 'queries' or 'extend' parameter in form-encoded request")

    # JSON body
    elif content_type.startswith("application/json"):
        try:
            return json.loads(request.body)
        except json.JSONDecodeError:
            raise ValueError("Invalid JSON body")

    else:
        raise ValueError(f"Unsupported Content-Type: {content_type}")


# Concurrent gateway calls per reconcile request. Override with RECON_FANOUT in
# settings if the gateway ever gets more cores to play with.
RECON_FANOUT = max(1, int(getattr(settings, "RECON_FANOUT", 8)))


def _drop_withheld_hits(hits, hidden):
    """place#310: remove hits for places of datasets outside the requester's
    circle. A gateway hit names its dataset in its id (``whg:<dataset>:<id>``);
    a legacy hit names it in ``_source.dataset`` (already excluded in the ES
    query — this is the belt to that brace). A contributed id that names no
    dataset is withheld. Pure Python: ``hidden`` was computed once per request."""
    if not hidden:
        return hits
    kept = []
    for h in hits:
        src = h.get("_source") or {}
        pid = str(src.get("place_id") or "")
        if pid.lower().startswith(WHG_NAMESPACE + ":"):
            if hidden.hides_contributed_id(pid):
                continue
        elif pid.isdigit() and src.get("dataset") in hidden.labels:
            continue
        kept.append(h)
    return kept


def process_queries(queries, batch_size=50, user=None):
    """
    Enforce batch limit, normalise each query, and return a dict of results.
    """
    messages = []
    # place#310: the datasets this requester may not see, once for the whole batch
    # (one query), so each worker filters its hits without touching the DB.
    hidden = hidden_datasets(user)

    if len(queries) > batch_size:
        # Defensive backstop only. The HTTP path REJECTS an oversized batch with
        # 400 before reaching here (place#275), so this is unreachable from
        # /reconcile. It is kept for the in-process caller — workbench/views.py
        # sizes its own batch to NER_RECON_MAX and passes that as batch_size, so
        # truncation there is a bound it has already applied to itself, not
        # silent data loss on a user's request.
        queries = dict(list(queries.items())[:batch_size])
        messages.append(f"Batch size limit exceeded; processing first {batch_size} queries.")
        logger.info("process_queries: batch limit exceeded, truncated to %d", batch_size)

    # Run the queries CONCURRENTLY, one thread each. Each query is its own round trip
    # to the Pitt gateway, so a serial loop spent nearly all of its time waiting: a
    # 25-query batch (the Workbench's size) measured 6.9s under fuzzy containment and
    # 13.4s under exact/within, almost none of it computation. The work is I/O-bound,
    # so threads are the right tool even though this is a sync view.
    #
    # Bounded at RECON_FANOUT. Measured on the live gateway, a cap of 8 is not a
    # compromise but the optimum: a 25-query batch ran fastest at 8 threads under
    # exact/within (5.46s, against 6.36s with a thread per query) and gained nothing
    # past ~16 under fuzzy. Beyond that it is pure contention — two gateway workers
    # already peak at 776% CPU of the 800% that host has, and Elasticsearch shares
    # those same cores, so an unbounded batch also slows the search serving everyone
    # else.
    #
    # Each worker MUST close its DB connection: a query resolves dataset labels and
    # place keys through the ORM, and a thread that opens a connection and exits
    # without closing it leaks that connection until the pool times it out.
    def _run(item):
        key, params = item
        try:
            query = normalise_query_params(params)
            return key, reconcile_place_es(query, user=user, hidden=hidden), None
        except ValueError as e:
            return key, None, e
        finally:
            db_connection.close()

    results = {}
    if queries:
        # Resolve the lazy user once, on this thread, so N workers don't each trigger
        # the same authentication lookup.
        getattr(user, "is_authenticated", False)
        with ThreadPoolExecutor(max_workers=min(len(queries), RECON_FANOUT),
                                thread_name_prefix="recon") as pool:
            done = list(pool.map(_run, list(queries.items())))
        # Reassemble in the caller's original order — a client matches results to
        # queries by key, but a stable order keeps responses diffable and logs sane.
        by_key = {key: (res, err) for key, res, err in done}
        for key in queries:
            res, err = by_key[key]
            if err is not None:
                logger.warning("process_queries: query '%s' failed: %s", key, err)
                results[key] = {"error": str(err), "result": []}
            else:
                results[key] = res

    out = {**results, "messages": messages} if messages else dict(results)
    out["attribution"] = _attribution_for_results(results, user=user)
    return out


def _attribution_for_results(results, user=None):
    """Aggregated source terms for a batch of reconciliation results (place#157).

    Reconciliation is the channel where this matters most: a single response
    blends candidates drawn from many differently-licensed gazetteers, so
    without it a consumer cannot comply with per-source terms even when willing.
    Each candidate carries a ``namespace`` (see ``make_candidate``) that resolves
    against ``sources`` here — or, for legacy ``whg`` candidates, against
    ``datasets``.

    Note the reconciliation response is otherwise a map of query-key → result;
    ``attribution`` is a non-query key alongside the existing ``messages``, and
    clients (OpenRefine included) ignore keys they don't recognise.
    """
    from api.attribution import safe_attribution_block, datasets_from_place_ids

    candidates = [c
                  for r in results.values() if isinstance(r, dict)
                  for c in (r.get("result") or [])]
    namespaces = {c.get("namespace") for c in candidates if c.get("namespace")}
    # Prefer what was SEARCHED over what was returned: a source that matched
    # nothing on this query still has terms the consumer may need, and the
    # gateway reports its scope even on empty result sets (place#157). Union
    # rather than replace, so the legacy-only path — which the gateway never
    # sees — keeps contributing its namespaces.
    for r in results.values():
        if isinstance(r, dict):
            namespaces.update(r.get("namespaces_searched") or ())
    # "place:whg:1234:19799" → "whg:1234:19799"; only WHG places resolve to a
    # contributing dataset, and their identifier now names it directly.
    whg_ids = [str(c.get("id", "")).split(":", 1)[-1]
               for c in candidates if c.get("namespace") == WHG_NAMESPACE]
    return safe_attribution_block(
        namespaces=namespaces,
        datasets=datasets_from_place_ids(whg_ids, user=user),
    )


# OpenRefine-style `properties` a caller may send INSIDE a query to reach a filter that has no slot in
# the Reconciliation Service API's own query object (place#217 item 3).
#
# ⚠️ Deliberately distinct pids from `PROPERTY_FIELD_MAP` in `api/reconcile_helpers.py`, which are
# EXTEND (output) properties. That map already defines `whg:geometry_bbox` meaning "return the matched
# place's bounding box" — the opposite of "restrict to this bounding box". Three pids
# (`whg:countries_codes`, `whg:classes_codes`, `whg:types_objects`) are shared between input and output
# already, and that is tolerable because the field means the same thing in both directions; a bbox does
# not, so it gets its own name rather than a second meaning.
#
# 🛑 Additive only. A conformant Reconciliation Service API v0.2 client that ignores these behaves
# exactly as it does today — no change to `score`, `match` or ordering.
PROPERTY_FILTER_MAP = {
    "whg:namespaces": "namespaces",
    "whg:countries_codes": "countries",
    "whg:classes_codes": "fclasses",
    "whg:types_objects": "types",
    # Spatial and containment (place#217 item 3). Until these existed, an OpenRefine-style caller could
    # not reach `contained_in` or any spatial filter AT ALL — so the one constraint that most reliably
    # disambiguates a place name was unavailable to exactly the audience most likely to need it.
    "whg:contained_in": "contained_in",
    "whg:within_bbox": "bbox",
    # place#323 / place#324 — gateway-side switches. `area_only` keeps only candidates with an areal
    # (polygon) geometry, so a caller looking for a CONTAINER never gets a point or a line back.
    # `lang` (ISO 639-1) language-conditions the gateway's server-side Symphonym embedding. Both are
    # additive: absent, the query is byte-identical to before.
    "whg:area_only": "area_only",
    "whg:lang": "lang",
}

# Handled separately because it sets THREE params from one property value.
PROPERTY_FILTER_RADIUS_PID = "whg:within_radius"


#: Widest piece of a sliced `bbox`.
_BBOX_SLICE_DEG = 90


def bbox_to_polygon(bbox):
    """`[west, south, east, north]` → the GeoJSON Polygon that `bounds` already takes (place#217 item 4).

    A shorthand, because a bounding box is the commonest spatial constraint a caller has and making them
    hand-write a five-point ring for it is a needless source of error. Accepts a list/tuple or a
    comma-separated string, so it works as a query-string parameter as well as in JSON.

    🛑 Antimeridian crossing is REJECTED rather than accommodated. `west > east` is ambiguous: it means
    "across the Pacific" to a human and "an inside-out box" to every geometry library, and a Polygon with
    a ring wound the wrong way is not an error anywhere downstream — it is a valid shape covering almost
    the entire globe, so the query would silently return everything and look like it worked. A caller who
    genuinely wants to straddle 180° can send two boxes as a MultiPolygon through `bounds`, which is
    explicit about what it means. The error says so rather than just refusing.

    ⚠️ Degenerate boxes (zero width or height) are rejected too. They are almost always a transposed or
    duplicated coordinate, and a zero-area polygon matches nothing — an empty result that looks like
    "no such place" rather than "your box has no area", which is the failure class place#262 and
    place#272 were both about.

    A box more than 180° wide comes back as a MultiPolygon of narrower ones (place#385). As one ring it
    is read the short way round, on the other side of the world. `west < east` is already required, so
    there is only one thing the caller can have meant.
    """
    if isinstance(bbox, str):
        bbox = [p for p in (x.strip() for x in bbox.split(",")) if p]
    if not isinstance(bbox, (list, tuple)) or len(bbox) != 4:
        raise ValueError(
            "bbox must be four numbers, [west, south, east, north] — e.g. bbox=[7,44,14,47]."
        )
    try:
        west, south, east, north = (float(v) for v in bbox)
    except (TypeError, ValueError):
        raise ValueError("bbox values must be numeric, in the order [west, south, east, north].")

    if not (-180 <= west <= 180 and -180 <= east <= 180):
        raise ValueError("bbox longitudes (west, east) must be between -180 and 180.")
    if not (-90 <= south <= 90 and -90 <= north <= 90):
        raise ValueError("bbox latitudes (south, north) must be between -90 and 90.")
    if south > north:
        raise ValueError(
            f"bbox south ({south}) is north of north ({north}) — the order is "
            f"[west, south, east, north]."
        )
    if west > east:
        raise ValueError(
            f"bbox west ({west}) is east of east ({east}). If you meant a box crossing the "
            f"antimeridian, send two boxes as a GeoJSON MultiPolygon in `bounds` instead — a "
            f"single bbox cannot express it unambiguously."
        )
    if west == east or south == north:
        raise ValueError(
            "bbox has zero width or height, so it can never match anything. Check for a "
            "transposed or repeated coordinate."
        )

    def ring(w, e):
        return [[w, south], [e, south], [e, north], [w, north], [w, south]]

    if east - west <= 180:
        return {"type": "Polygon", "coordinates": [ring(west, east)]}

    count = math.ceil((east - west) / _BBOX_SLICE_DEG)
    edges = [west + i * (east - west) / count for i in range(count)] + [east]
    return {"type": "MultiPolygon", "coordinates": [[ring(w, e)] for w, e in zip(edges, edges[1:])]}


_STANDALONE_PROPERTY_PIDS = {PROPERTY_FILTER_RADIUS_PID, "whg:within_bbox", "whg:contained_in"}


def _has_standalone_constraint(params):
    """True when a query carries a constraint `normalise_query_params` accepts WITHOUT `query` text:
    a circle (`lat`+`lng`+`radius`, or the `whg:within_radius` property), `bbox`/`bounds` (or
    `whg:within_bbox`), `contained_in` (or `whg:contained_in`), or `dataset`. Used only to tell a
    real spatial-only query from an empty OpenRefine type-guessing probe; validation is left to
    `normalise_query_params`, which reports a malformed constraint per query."""
    if not isinstance(params, dict):
        return False
    if all(params.get(k) not in (None, "") for k in ("lat", "lng", "radius")):
        return True
    if any(params.get(k) not in (None, "", [], {}) for k in ("bbox", "bounds", "contained_in")):
        return True
    if params.get("dataset") not in (None, ""):
        return True
    props = params.get("properties")
    if isinstance(props, list):
        for prop in props:
            if isinstance(prop, dict) and (prop.get("pid") or prop.get("p") or prop.get("id")) \
                    in _STANDALONE_PROPERTY_PIDS:
                return True
    return False


_DATASET_PARAM_HELP = ('`dataset` must name one WHG dataset: its id (42, "42" or "whg:42") or its '
                       'label ("my_dataset").')


def parse_dataset_param(value):
    """The `dataset` query parameter as an int dataset pk, a label string, or None when absent/empty.

    Accepted: an integer id, a string of digits, ``whg:<id>`` (the dataset's registry id; the prefix of
    its places' ``whg:<id>:<src_id>`` ids), or a label. Anything else (a list, a bool, an object) is a
    per-query ValueError. Pure: whether the dataset exists, and whether the requester may see it, is
    decided in ``reconcile_place_es``, where a dataset that fails either answers as an empty result."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise ValueError(_DATASET_PARAM_HELP)
    if isinstance(value, int):
        if value < 1:
            raise ValueError(_DATASET_PARAM_HELP)
        return value
    s = value.strip()
    if not s:
        return None
    if s.lower().startswith(WHG_NAMESPACE + ":"):
        tail = s.split(":", 1)[1]
        if not tail.isdigit() or int(tail) < 1:
            raise ValueError(_DATASET_PARAM_HELP)
        return int(tail)
    if s.isdigit():
        if int(s) < 1:
            raise ValueError(_DATASET_PARAM_HELP)
        return int(s)
    return s


# A dataset that does not exist, or that the requester may not see: every hit is dropped. One value for
# both, so that the response cannot tell them apart (place#310).
_NO_DATASET = (None, None)


def _resolve_dataset_scope(dataset, hidden):
    """``(pk, label)`` of the dataset a query's `dataset` names, or ``_NO_DATASET`` when there is no such
    dataset or it is one of ``hidden`` (the requester's withheld datasets, place#310). One query."""
    from django.db.models import Q
    cond = Q(id=dataset) if isinstance(dataset, int) else Q(label=dataset)
    row = Dataset.objects.filter(cond).values_list("id", "label").first()
    if row is None or (hidden and row[0] in hidden.pks):
        return _NO_DATASET
    return row


def _keep_dataset_hits(hits, pk, label):
    """Only the hits for places of dataset ``pk`` (label ``label``). A gateway hit names its dataset in
    its id (``whg:<pk>:<src_id>``); a legacy hit names it by label in ``_source.dataset`` and carries a
    numeric place key. Anything else — another gazetteer's place, a two-part ``whg:<place pk>`` id that
    names no dataset, or any hit at all when the dataset did not resolve — is dropped."""
    if pk is None:
        return []
    kept = []
    for h in hits:
        src = h.get("_source") or {}
        pid = str(src.get("place_id") or h.get("_id") or "")
        if pid.lower().startswith(WHG_NAMESPACE + ":"):
            parsed = parse_contributed_id(pid)
            if parsed is not None and parsed[0] == pk:
                kept.append(h)
        elif pid.isdigit() and src.get("dataset") == label:
            kept.append(h)
    return kept


def normalise_query_params(params):
    """
    Validate and normalise a single reconcile query dict.
    Ensures geometry filters, nearby circle, and query_text are handled consistently.

    OpenRefine sends additional column mappings as a ``properties`` array
    inside each query, e.g.::

        {"query": "rome", "properties": [{"pid": "whg:countries_codes", "v": "IT"}]}

    This function extracts recognised filter properties and merges them
    into the top-level params before processing.

    Returns a dict with clean values ready for downstream use.
    """
    # --- Extract OpenRefine-style properties into top-level params ---
    or_props = params.get("properties", [])
    if or_props and isinstance(or_props, list):
        for prop in or_props:
            if not isinstance(prop, dict):
                continue
            pid = prop.get("pid") or prop.get("p") or prop.get("id")
            val = prop.get("v") if "v" in prop else prop.get("value")
            if not pid or val is None:
                continue
            if pid in PROPERTY_FILTER_MAP:
                target_key = PROPERTY_FILTER_MAP[pid]
                # Only set if not already explicitly provided at top level
                if target_key not in params:
                    params[target_key] = val
            elif pid == PROPERTY_FILTER_RADIUS_PID:
                # One property carrying three parameters, because OpenRefine's `properties` array has
                # no way to express a grouped value. Set all three or none: a partial circle silently
                # falls through to an unscoped query, which is the failure class place#262 was about.
                if not all(k in params for k in ("lat", "lng", "radius")):
                    try:
                        parts = [x.strip() for x in str(val).split(",")]
                        lat_s, lng_s, rad_s = parts
                    except ValueError:
                        raise ValueError(
                            f"`{PROPERTY_FILTER_RADIUS_PID}` must be \"lat,lng,radius_km\" — "
                            f"three comma-separated numbers, e.g. \"45.44,12.33,200\"."
                        )
                    params["lat"], params["lng"], params["radius"] = lat_s, lng_s, rad_s

    query_text = str(params.get("query") or "").strip() or None
    try:
        size = int(params.get("limit", params.get("size", 100)))
    except (TypeError, ValueError):
        raise ValueError("`limit` must be an integer.")
    # Clamped to the documented range rather than refused: a too-large limit is a request for "as
    # many as you have", and the gateway itself rejects size > 500 or < 1 with a 422 that reached
    # the caller only as an empty result (crc_client clamps its own leg to that).
    size = max(1, min(size, MAX_QUERY_LIMIT))

    # `offset` pages a result list. Only `mode: "familysearch"` is served by one source, so only there
    # does an offset mean something: a hybrid (legacy + gateway) merge cannot be paged coherently.
    # Refused rather than ignored, so a client never mistakes page 1 for page 2. (Not `start`: that is
    # the temporal start year.)
    offset = 0
    if params.get("offset") not in (None, "", 0, "0"):
        if str(params.get("mode") or "").lower() != "familysearch":
            raise ValueError('`offset` is supported only with mode "familysearch".')
        try:
            offset = int(params["offset"])
        except (TypeError, ValueError):
            raise ValueError("`offset` must be a non-negative integer.")
        if offset < 0:
            raise ValueError("`offset` must be a non-negative integer.")

    bounds = None

    # Nearby (circle)
    lat = lng = radius = None
    has_nearby = False
    if all(k in params for k in ("lat", "lng", "radius")):
        try:
            lat = float(params["lat"])
            lng = float(params["lng"])
            radius = float(params["radius"])
            if not (-90 <= lat <= 90):
                raise ValueError("Latitude must be between -90 and 90 degrees.")
            if not (-180 <= lng <= 180):
                raise ValueError("Longitude must be between -180 and 180 degrees.")
            if radius <= 0:
                raise ValueError("Radius must be positive.")
            if radius > MAX_EARTH_RADIUS_KM:
                raise ValueError(f"Radius exceeds maximum allowed distance of {MAX_EARTH_RADIUS_KM:.0f} km.")
            has_nearby = True
        except (ValueError, TypeError):
            raise ValueError("Parameters 'lat', 'lng', 'radius' must be numeric.")

    if has_nearby:
        if not query_text and not params.get("contained_in"):
            # Spatial-only circle ("the places within r km of here"). Checked here, after the
            # numeric validation above, so the message is about size and not about type.
            if radius > SPATIAL_ONLY_MAX_RADIUS_KM:
                raise ValueError(
                    f"A circle with no `query` may have a radius of at most "
                    f"{SPATIAL_ONLY_MAX_RADIUS_KM} km (got {radius:g}). Use a smaller circle, add "
                    f"a `query`, or scope by `contained_in` / `bbox` instead."
                )
            # A nameless circle means "places IN the circle": default the relation to `within`
            # (the candidate's geometry inside the circle), not the gateway's general default
            # `intersects`, under which every country, ocean and empire overlapping the circle
            # would be returned as a place "near" its centre. Same default as the /api/spatial/
            # replacement mapping (api/spatial_legacy.py, match=within). An explicit `relation`
            # wins. Named circle queries are untouched.
            if not params.get("relation"):
                params["relation"] = "within"
        bounds = circle_to_polygon(lat, lng, radius)
    else:
        # `bbox` shorthand (place#217 item 4). Rejected alongside `bounds` rather than silently
        # preferring one: a caller who sent both has a bug, and picking a winner hides it.
        if "bbox" in params and "bounds" in params:
            raise ValueError(
                "Send either `bbox` or `bounds`, not both — `bbox` is a shorthand for the same "
                "constraint and two different boxes cannot both be honoured."
            )
        if "bbox" in params:
            bounds = bbox_to_polygon(params["bbox"])
        # Bounds (GeoJSON geometry)
        elif "bounds" in params:
            try:
                raw_bounds = params["bounds"]
                if isinstance(raw_bounds, str):
                    raw_bounds = json.loads(raw_bounds)
                # Accept plain GeoJSON geometry (Polygon, MultiPolygon, etc.)
                if raw_bounds.get("type") in ("Polygon", "MultiPolygon"):
                    bounds = {"type": raw_bounds["type"], "coordinates": raw_bounds["coordinates"]}
                # Accept GeometryCollection with a geometries array
                elif raw_bounds.get("geometries"):
                    # Every member applies (place#385). Areas only: given a point or a line among
                    # them, the gateway cannot fill the collection and shrinks it to a single cell.
                    members = raw_bounds["geometries"]
                    if any(g["type"] not in ("Polygon", "MultiPolygon") for g in members):
                        raise ValueError(
                            "every member of a GeometryCollection must be a Polygon or MultiPolygon"
                        )
                    members = [{"type": g["type"], "coordinates": g["coordinates"]} for g in members]
                    bounds = members[0] if len(members) == 1 else {
                        "type": "GeometryCollection", "geometries": members}
                else:
                    raise ValueError(
                        "Bounds must be a GeoJSON Polygon/MultiPolygon or a "
                        "GeometryCollection with a 'geometries' array"
                    )
            except (ValueError, KeyError, IndexError, TypeError) as e:
                raise ValueError(f"Invalid bounds: {e}")

    dataset = parse_dataset_param(params.get("dataset"))
    has_dataset = dataset is not None
    has_contained_in = bool(params.get("contained_in"))

    if not query_text and not (bounds or has_nearby or has_dataset or has_contained_in):
        raise ValueError("Empty query requires bounds, nearby circle, a contained_in region, or dataset filter.")

    fclasses = None
    if "fclasses" in params:
        raw_fclasses = params["fclasses"]
        if isinstance(raw_fclasses, str):
            raw_fclasses = [x.strip() for x in raw_fclasses.split(",") if x.strip()]
        fclasses = [x.strip().upper() for x in raw_fclasses if x.strip()]
        invalid = [x for x in fclasses if x not in VALID_FCLASSES]
        if invalid:
            raise ValueError(
                f"Invalid feature class(es): {', '.join(invalid)}. "
                f"Allowed values are: {', '.join(sorted(VALID_FCLASSES))}. "
                f"See https://www.geonames.org/source-code/javadoc/org/geonames/FeatureClass.html"
            )

    namespaces = parse_namespaces(params.get("namespaces"))
    types = parse_delimited_param(params.get("types"))

    return {
        "query_text": query_text,
        "size": size,
        "offset": offset,
        "bounds": bounds,
        "lat": lat,
        "lng": lng,
        "radius": radius,
        "has_nearby": bool(has_nearby),
        "has_dataset": bool(has_dataset),
        "dataset": dataset,  # int pk, a label, or None — resolved per requester in reconcile_place_es
        "fclasses": fclasses,
        "types": types,
        "namespaces": namespaces,
        "raw": params,  # keep original for additional filters
    }


def reconcile_place_es(query, user=None, hidden=None):
    """
    Execute a reconciliation query against Elasticsearch.

    Searches the legacy WHG indexes and, if enabled, the CRC gateway's
    new places/toponyms indexes.  Results are merged, deduplicated, and
    re-ranked by score.

    When ``query["namespaces"]`` is set, only sources whose namespace is
    in the set are searched / returned.  The pseudo-namespace ``"whg"``
    represents legacy WHG places (numeric IDs); any other value (e.g.
    ``"gn"``, ``"tgn"``) is forwarded to the CRC gateway.

    query: dict from normalise_query_params
    user:  Django User instance (used for CRC gateway access check)
    hidden: ``api.dataset_access.HiddenDatasets`` for ``user`` (place#310);
            computed here when the caller did not
    """
    namespaces = query.get("namespaces")  # None ⇒ all
    if hidden is None:
        hidden = hidden_datasets(user)

    # place#218 — an embargoed gazetteer must not be reachable here. Resolved once, applied to BOTH
    # the gateway request and the legacy hits: this is a hybrid path and filtering one arm still leaks.
    _hidden_ns = hidden_namespaces(user)
    namespaces, _embargo_narrowed = apply_namespace_embargo(namespaces, _hidden_ns)

    # `dataset`: only candidates that are places of that one WHG dataset. Until 2026-11-18 the
    # parameter was accepted (it let a name-less query through) and filtered nothing. A WHG dataset's
    # places are `whg` places whichever arm returns them, so the search narrows to `whg` (an explicit
    # `namespaces` without `whg` leaves nothing to search); the legacy arm filters on the dataset label
    # in the ES query, and both arms are filtered on the hit's dataset AFTER the visibility filters
    # below. A dataset that does not exist and one the requester may not see resolve alike to "no
    # dataset", so either answers with an ordinary empty result and neither is confirmed (place#310).
    dataset_scope = None
    if query.get("dataset") is not None:
        dataset_scope = _resolve_dataset_scope(query["dataset"], hidden)
        namespaces = {WHG_NAMESPACE} if namespaces is None else (set(namespaces) & {WHG_NAMESPACE})

    # A `contained_in` region scope is a HARD constraint (issue #143). The legacy WHG index cannot
    # enforce it — containment targets are gateway-resident place ids with no counterpart here, and the
    # legacy `build_es_query` has no containment field to filter on — so unfiltered legacy hits would
    # leak places OUTSIDE the region and get re-ranked into the results (making scope look like mere
    # weighting). When the gateway path is also serving this query (which DOES enforce containment), we
    # therefore drop the unverifiable legacy hits so the scope is respected. This now applies to a
    # `whg`-only query as well: the gateway serves that namespace, so a scoped WHG query is answered
    # from the accessioned corpus with the scope actually enforced, rather than from the whole legacy
    # index with the scope quietly ignored. See the gateway-side handoff (place#144).
    # Any SPATIAL constraint, not just containment: the legacy index can filter on neither, so a
    # drawn area or a per-row `lat`/`lng`/`radius` circle leaked unfiltered legacy hits into an
    # otherwise-scoped result — a 20km circle around Devon returned a Newport in Virginia.
    raw_q = query.get("raw") or {}
    spatially_scoped = bool(raw_q.get("contained_in")
                            or query.get("bounds")
                            or all(k in raw_q for k in ("lat", "lng", "radius")))
    # The gateway indexes WHG's own accessioned datasets too, under the same
    # `whg:<dataset_id>:<src_id>` identifiers this service mints, so `whg` is passed
    # THROUGH to it rather than withheld: withholding made those records unreachable
    # here, and left a source we hold at Pitt searchable everywhere except WHG's own
    # reconciliation. Both paths can now return the same place, so the merge below
    # dedupes across them by place key rather than by raw id. See place#183.
    crc_namespaces = namespaces  # None ⇒ don't filter on the gateway side
    gateway_in_play = namespaces is None or bool(namespaces)
    # `area_only` (place#323) is likewise a filter only the gateway can apply: the legacy index has no
    # per-geometry shape flag, so its hits would arrive unfiltered and re-enter the ranking.
    area_only_requested = _truthy_flag(raw_q.get("area_only"))
    suppress_legacy = (spatially_scoped or area_only_requested) and gateway_in_play
    # `mode: "familysearch"` is a query SYNTAX the gateway parses (quoted hierarchy, wildcards, typeId, ...);
    # the legacy index would search the raw q string as plain text and return noise ranked beside real
    # results. The gateway serves `whg` too (place#183), so nothing is lost. Never run the legacy arm.
    familysearch_mode = str(raw_q.get("mode") or "").lower() == "familysearch"
    if familysearch_mode:
        suppress_legacy = True

    # 1. Legacy ES search — skip when the caller excluded "whg", or when an unenforceable containment
    #    scope is active and the gateway will serve the (properly scoped) results.
    legacy_hits = []
    if (namespaces is None or WHG_NAMESPACE in namespaces) and not suppress_legacy:
        if dataset_scope is None:
            legacy_hits = _drop_withheld_hits(es_search(query=query, hidden=hidden), hidden)
        elif dataset_scope[0] is None:
            legacy_hits = []  # no such dataset, or not one this requester may see: nothing can match
        else:
            # The label filter goes into the ES query, so `size` counts this dataset's places only.
            legacy_hits = _drop_withheld_hits(
                es_search(query={**query, "dataset_label": dataset_scope[1]}, hidden=hidden), hidden)
        # place#218 — the legacy arm. `filter_hits_by_namespace` is the caller-driven safety net; this
        # is the registry-driven one, and it must run even when the caller named no namespaces.
        if _hidden_ns:
            legacy_hits = [h for h in legacy_hits
                           if (h.get("_source") or {}).get("namespace") not in _hidden_ns]
        if dataset_scope is not None:
            legacy_hits = _keep_dataset_hits(legacy_hits, *dataset_scope)
    elif suppress_legacy:
        logger.info("reconcile: suppressing legacy hits — spatial scope is enforced gateway-side only")

    # 2. CRC gateway search (fail-safe: returns [] on error)
    #    Compute the CRC-specific namespace set (everything except "whg").
    crc_hits = []
    crc_meta = {}
    # Only call the gateway when at least one CRC namespace is wanted
    # (or when no namespace filter was given at all).
    if gateway_in_play:
        # The gateway has no dataset filter, so a `dataset` query is filtered here, on the hits it
        # returns; it asks for as many `whg` hits as the gateway will give (GATEWAY_MAX_SIZE), so that
        # the dataset's places are not crowded out of the top `limit` by other datasets' before the
        # filter runs. The merged list is still trimmed to `limit` below.
        gw_query = query if dataset_scope is None else {**query, "size": GATEWAY_MAX_SIZE}
        crc_hits = _drop_withheld_hits(
            crc_reconcile_search(gw_query, user=user, namespaces=crc_namespaces, meta=crc_meta), hidden)
        # place#218 — the gateway arm. When the caller asked for everything we could not express
        # "all but these" in the request, so the exclusion happens here. Belt and braces even when we
        # could: the gateway is a separate service and this must not depend on it honouring the list.
        if _hidden_ns:
            crc_hits = [h for h in crc_hits
                        if (h.get("_source") or {}).get("namespace") not in _hidden_ns]
        if dataset_scope is not None:
            crc_hits = _keep_dataset_hits(crc_hits, *dataset_scope)

    # The gateway fails CLOSED on an explicitly scoped query it cannot constrain: rather than
    # answering with unscoped results it returns none and reports scope.applied = False. Legacy hits
    # can't honour that scope either, so they must not resurrect the leak through the back door —
    # drop them and let the empty result stand as the deliberate answer (place#144).
    scope_info = crc_meta.get("scope")
    # If the gateway never answered but a scope WAS requested, we have already suppressed the legacy
    # hits (they can't honour it), so returning a bare empty list would look like "no matches". Report
    # it as an unapplied scope instead, so the client explains the empty result rather than implying
    # the data is at fault.
    if scope_info is None and crc_meta.get("error") and spatially_scoped:
        scope_info = {
            "requested": True,
            "applied": False,
            "mode": "none",
            "approximate": False,
            "containers_polygon": [], "containers_linked": [],
            "containers_approximated": [], "containers_unresolved": [],
            "message": "The gazetteer service is temporarily unavailable, so the region you chose "
                       "could not be applied. No results were returned, rather than results from "
                       "outside your chosen region. Please try again shortly.",
        }

    if scope_info is not None and scope_info.get("applied") is False and legacy_hits:
        logger.info("reconcile: dropping legacy hits — gateway reports scope.applied=false")
        legacy_hits = []

    # Response-level metadata passed through to the client. Absent entirely on an older gateway, so
    # the client can distinguish "no scope reported" from "scope not applied".
    extra = {}
    if scope_info is not None:
        extra["scope"] = scope_info

    # Did the gateway answer at all? `crc_client` records the reason on every failure path, but
    # until now that reason only reached the client through the `scope` block above — i.e. ONLY for
    # a spatially-scoped query. An UNSCOPED query whose gateway call timed out returned
    # `{"result": [], "geojson": None, "namespaces_searched": [...]}`, which is byte-identical to a
    # genuine "no such place". Callers therefore banked gateway outages as honest misses, and
    # because the failure correlates with load it did so hardest on the largest runs — the ones
    # nobody re-checks by hand. Reported unconditionally now, as a presence-means-failure key:
    # a client that doesn't know it ignores it, and one that does can retry rather than cache a
    # false negative. See place#144 (which established the fail-closed contract for the scoped
    # half) and the 2026-09-08 incident that exposed the unscoped half.
    gw_error = crc_meta.get("error")
    if gw_error:
        extra["gateway"] = {
            "answered": False,
            "error": gw_error,  # timeout | connection | http | unexpected
            "message": "The gazetteer service did not answer this query, so no candidates could be "
                       "retrieved. This is not evidence that the place is absent — please retry "
                       "shortly rather than recording it as unmatched.",
        }
    if crc_meta.get("variants_used") is not None:
        extra["variants_used"] = crc_meta["variants_used"]
    # Forms the gateway derived for itself (de-bracketing a "Broxbourn (St. Augustine)", place#199).
    # Reported separately from `variants_used` so a client can tell what it asked for from what was
    # done on its behalf. See place#206.
    if crc_meta.get("derived_forms") is not None:
        extra["derived_forms"] = crc_meta["derived_forms"]

    # Which sources were actually searched (place#157). Deriving this from the
    # returned ids under-reports: a source can be searched, match nothing, and
    # still be one whose terms the consumer needs — so the root attribution block
    # is built from this, not from the candidates. The gateway echoes its own
    # scope on every return path, including the empty ones; `[]` from the gateway
    # means unrestricted, in which case the honest answer is the full set it
    # holds, and falling back to whatever the hits happen to show is closer to
    # the truth than claiming to know. Absent on an older gateway → the caller
    # falls back to id-derivation.
    #
    # NOTHING may be claimed as searched on the strength of having ASKED for it. When the gateway
    # errored, the fallbacks below would otherwise report the requested namespaces as searched —
    # asserting a search that never ran, and feeding those sources' terms into the root
    # `attribution` block on a response no source contributed to.
    searched = set()
    if (namespaces is None or WHG_NAMESPACE in namespaces) and not (suppress_legacy and gw_error):
        # `whg` is served by the legacy index unless a spatial scope suppressed it, in which case
        # the gateway serves it instead (place#183) — so a gateway failure with legacy suppressed
        # means `whg` was not searched by either path.
        searched.add(WHG_NAMESPACE)
    gw_searched = crc_meta.get("namespaces_searched")
    if gw_searched:
        searched.update(gw_searched)
    elif crc_namespaces and not gw_error:
        # Gateway didn't echo (older build), but we know what we asked it for — and it did answer.
        searched.update(crc_namespaces)
    if crc_meta.get("namespaces"):
        # Present-in-results, a subset of the above but authoritative when the
        # request was unrestricted and the gateway echoed `[]` for `searched`.
        searched.update(crc_meta["namespaces"])
    # place#403 — an unrestricted request is echoed as `[]`, and the ids in the hits then name only
    # the sources that MATCHED. Every gateway-served source was searched, less what it excluded.
    if crc_namespaces is None and gw_searched == [] and not gw_error:
        from api.models import GazetteerRegistryEntry
        searched.update(set(GazetteerRegistryEntry.objects.gateway_namespaces(user))
                        - set(crc_meta.get("namespaces_excluded") or ()))
    # place#218 — never name an embargoed namespace here. Reporting it as searched discloses its
    # existence, which is exactly what the embargo is for: a caller who cannot see the gazetteer in
    # `/api/sources/` must not learn of it from a reconciliation response. This also keeps the root
    # `attribution` block honest, since it is built FROM this set (place#157) and would otherwise
    # resolve the namespace to its name, licence and rights holder.
    if _hidden_ns:
        searched -= _hidden_ns
    if searched:
        extra["namespaces_searched"] = sorted(searched)

    # The negative scope, which `namespaces_searched` cannot carry (place#294): the gateway
    # excludes `gb` by default, on purpose, and until it echoed the exclusion a caller could not tell
    # "searched, matched nothing" from "never consulted". Echoed in a field of its own — additive, so
    # a client that validates the fields it knows is unaffected — and ONLY when the gateway reported
    # it (an older gateway, or a failed call, says nothing and so do we). The place#218 rule applies
    # here as to `namespaces_searched`: naming an embargoed namespace, even as excluded, discloses it.
    gw_excluded = crc_meta.get("namespaces_excluded")
    if gw_excluded is not None:
        extra["namespaces_excluded"] = sorted(set(gw_excluded) - (_hidden_ns or set()))

    # How the gateway interpreted a FamilySearch q string (clauses, ignored parts, phonetic: false).
    # Present only for that mode, and only when the gateway reported it.
    if familysearch_mode and crc_meta.get("familysearch") is not None:
        extra["familysearch"] = crc_meta["familysearch"]

    # 3. Merge: legacy first, then CRC
    all_hits = legacy_hits + crc_hits

    if not all_hits:
        return {"result": [], "geojson": None, **extra}

    # 4. Deduplicate (legacy first, so the local record with its full name apparatus wins).
    #    Keys come from whg_identity_keys, which reduces a WHG place to its place key
    #    whichever path returned it — the two paths name it differently otherwise.
    # The legacy record carries no `confidence`; where the gateway matched the same place, keep its
    # measure rather than discarding it with the duplicate (place#214).
    kept = {}
    deduped = []
    for hit, key in zip(all_hits, whg_identity_keys(all_hits)):
        if key not in kept:
            kept[key] = hit
            deduped.append(hit)
        elif kept[key].get("_confidence") is None and hit.get("_confidence") is not None:
            kept[key]["_confidence"] = hit["_confidence"]

    # 5. Re-sort by score descending
    deduped.sort(key=lambda h: h.get("_score", 0), reverse=True)

    # 6. Trim to requested size
    deduped = deduped[:query.get("size", 100)]

    # 7. Post-filter by namespace (safety net)
    deduped = filter_hits_by_namespace(deduped, namespaces)

    max_score = deduped[0]["_score"] if deduped else 1
    results = []

    for hit in deduped:
        candidate = make_candidate(hit, query["query_text"], max_score, SCHEMA_SPACE)
        results.append(candidate)

    # Break score ties in favour of an EXACT name match. Relevance scoring cannot
    # separate "Sherborne" from "Sherborne railway station" when both contain the
    # query term — they normalise to the same 100 — and which of them landed on top
    # was arbitrary, decided by whatever survived filtering. A user searching
    # "Sherborne" means the place, and a consumer reading result[0] (OpenRefine's
    # auto-match does exactly that) should get it. Only the tie is reordered: a
    # genuinely better-scoring candidate keeps its place. See place#184.
    results.sort(key=lambda c: (-float(c.get("score") or 0), not c.get("match")))

    return {
        "result": results,
        **extra,
    }


def circle_to_polygon(lat, lng, radius_km, n_points=32):
    """
    Generate a GeoJSON-like polygon approximating a circle, with edges tangent.
    """
    # Expand radius so polygon edges are tangent
    adjusted_radius = radius_km / math.cos(math.pi / n_points)
    coords = []

    for i in range(n_points):
        bearing = (360 / n_points) * i
        dest = geodesic(kilometers=adjusted_radius).destination((lat, lng), bearing)
        coords.append([dest.longitude, dest.latitude])

    # Close the polygon
    coords.append(coords[0])

    return {
        "type": "Polygon",
        "coordinates": [coords]
    }
