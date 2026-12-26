# api/schemas.py
from drf_spectacular.types import OpenApiTypes
from drf_spectacular.utils import extend_schema, extend_schema_view, OpenApiParameter, OpenApiResponse, OpenApiExample

from api.querysets import area_owner_queryset, collection_owner_or_public_queryset, dataset_owner_or_public_queryset, \
    place_feature_queryset, place_preview_queryset, period_public_queryset
from api.reconcile_helpers import ReconciliationRequestSerializer
from api.serializers_api import AreaFeatureSerializer, AreaPreviewSerializer, CollectionPreviewSerializer, \
    DatasetPreviewSerializer, PlaceFeatureSerializer, PlacePreviewSerializer, PeriodFeatureSerializer, \
    PeriodPreviewSerializer
from areas.models import Area
from collection.models import Collection
from datasets.models import Dataset
from periods.models import Period
from places.models import Place

OBJECT_TYPES = ["place", "dataset", "collection", "area", "period"]

TYPE_MAP = {
    "area": {
        "model": Area,
        "detail_url": "areas:area-update",
        "detail_queryset": area_owner_queryset,
        "feature_serializer": AreaFeatureSerializer,
        "feature_queryset": area_owner_queryset,
        "preview_serializer": AreaPreviewSerializer,
        "preview_queryset": area_owner_queryset,
    },
    "collection": {
        "model": Collection,
        "detail_url": True,  # special case: choose between "ds-collection-browse" and "place-collection-browse"
        "preview_serializer": CollectionPreviewSerializer,
        "preview_queryset": collection_owner_or_public_queryset,
    },
    "dataset": {
        "model": Dataset,
        "detail_url": "datasets:ds_places",
        # place#310: the LPF/TSV stream of a whole dataset is gated like the rest.
        "feature_queryset": dataset_owner_or_public_queryset,
        "preview_serializer": DatasetPreviewSerializer,
        "preview_queryset": dataset_owner_or_public_queryset,
    },
    "period": {
        "model": Period,
        "detail_url": None,  # Will redirect to PeriodO website
        "feature_serializer": PeriodFeatureSerializer,
        "feature_queryset": period_public_queryset,
        "preview_serializer": PeriodPreviewSerializer,
        "preview_queryset": period_public_queryset,
    },
    "place": {
        "model": Place,
        "detail_url": "places:place-portal-pid",
        "feature_serializer": PlaceFeatureSerializer,
        "feature_queryset": place_feature_queryset,
        "preview_serializer": PlacePreviewSerializer,
        "preview_queryset": place_preview_queryset,
    },
}

# Define view metadata including per-method overrides
VIEW_CLASSES = {
    "detail": {
        "methods": {
            "get": {
                "summary": "Render object detail page",
                "description": (
                    "Returns a human-readable detail page for the requested object type. "
                    "Intended for use in the main web application, not as a machine-readable API. "
                    "For structured object data, use the 'feature' endpoint."
                ),
            },
        },
    },
    "feature": {
        "methods": {
            "get": {
                "summary": "Retrieve object as structured API feature",
                "description": "Returns the object in a structured API format (e.g., GeoJSON or JSON feature) suitable for programmatic access.",
            },
        },
    },
    "preview": {
        "methods": {
            "get": {
                "summary": "Preview object HTML snippet",
                "description": "Returns an HTML snippet for previewing an object record.",
            },
        },
    },
    "create": {
        "methods": {
            "post": {
                "summary": "Create a new object",
                "description": "Creates a new object record with the provided data and returns the created object.",
            },
        },
    },
    "update": {
        "methods": {
            "put": {
                "summary": "Replace an existing object",
                "description": "Replaces an existing object record entirely with new data, updating all fields.",
            },
            "patch": {
                "summary": "Update an existing object",
                "description": "Partially updates fields of an existing object record.",
            },
        },
    },
    "delete": {
        "methods": {
            "delete": {
                "summary": "Delete an existing object",
                "description": "Deletes an existing object record permanently from the system.",
            },
        },
    },
}

QUERY_PARAMETERS = """
### Query Parameters

**`query`** *(string)*  
Free-text search string. Required if no spatial or dataset filters are provided.

**`mode`** *(string)*  
Search mode: `exact`, `fuzzy`* (default), `starts`, or `in`. Fuzzy mode can also be specified as `prefix_length|fuzziness` (e.g., `2|1`). **Coming soon**: `phonetic`, and eventually `ner` for LLM-based entity recognition.

**`fclasses`** *(array | string)*  
Restrict to specific GeoNames feature classes. Valid values: `A` (Administrative), `H` (Hydrographic), `L` (Landscape), `P` (Populated places), `R` (Roads/routes), `S` (Sites), `T` (Topographic), `X` (unknown - always included). Format: `["A","L"]` or `"A,L"`.

**`types`** *(array | string)*  
Restrict to specific AAT (Getty Art & Architecture Thesaurus) place types by identifier. Format: `["aat:300008347"]` or `"aat:300008347,aat:300008389"`. Values are matched against the `types.identifier` field in the index.

### Temporal Filtering

**`start`** *(integer)*  
Start year for temporal filtering. Must be a valid year.

**`end`** *(integer)*  
End year for temporal filtering (default: current year). Must be ≥ `start` year (if provided).

### Spatial Filtering

**`countries`** *(array)*  
Restrict results to ISO 3166-1 alpha-2 country codes. Format: `["US","GB"]`.

**`bounds`** *(object)*
A GeoJSON `Polygon`, `MultiPolygon`, or `GeometryCollection` of these, for spatial restriction. A place in
any member of a collection qualifies; points and lines are rejected. Ignored if circular search parameters
are provided.
Example: `{"type":"Polygon","coordinates":[[[lon,lat],[lon,lat],...]]})`

**`bbox`** *(array | string)*
Shorthand for the commonest case of `bounds`: `[west, south, east, north]`, converted server-side to the
equivalent Polygon. Accepts `[7,44,14,47]` or `"7,44,14,47"`. Send **either** `bbox` or `bounds`, not
both — a request carrying two different boxes is rejected rather than silently preferring one.
A box crossing the antimeridian (`west > east`) is **rejected**: it is ambiguous, and building it anyway
produces an inside-out ring that quietly matches almost the whole globe. Send two boxes as a
`MultiPolygon` in `bounds` instead. Zero-width or zero-height boxes are rejected too — they match nothing,
and an empty result reads as "no such place" rather than "your box has no area". A box more than 180° wide
means what it says, west to east, and is converted to a `MultiPolygon` of narrower ones.

An edge of a `bounds` polygon that spans more than 180° of longitude is read the **short** way round,
across the antimeridian. To go the long way, put a point at least every 180°, or send a `MultiPolygon`.

**`contained_in`** *(array | string)*
Restrict results to places spatially inside the region formed by the union of
one or more existing places' geometries (e.g. a country `un:ita`, or any
administrative polygon such as `osm:r365331`). Pass namespaced place IDs:
`["un:ita"]` or `"un:ita,osm:r365331"`. May be used on its own (a pure-spatial
query, no `query` text) or combined with `query`. Resolved server-side, so only
the IDs are sent — not geometry.

**`containment`** *(string)*
How `contained_in`/`bounds` membership is tested: `fuzzy` (default — fast,
tolerant, uses an H3 cell grid) or `exact` (precise polygon geometry). Use
`exact` when boundary precision matters.

**`relation`** *(string)*
Spatial relation for `contained_in`/`bounds`: `intersects` (default — any
overlap with the region) or `within` (the place's whole geometry must lie
inside the region; border-straddling features are excluded). For point places
the two are equivalent. Fully-reliable `within` requires `containment=exact`.

**`lat`** *(float)*  
Latitude for circular search (-90 to 90). Must be used with `lng` and `radius`.

**`lng`** *(float)*  
Longitude for circular search (-180 to 180). Must be used with `lat` and `radius`.

**`radius`** *(float)*  
Radius in kilometers for circular search. Must be used with `lat` and `lng`.

**`userareas`** *(array)*  
IDs of user-defined stored areas for spatial filtering. Format: `[123,456]`.

### Dataset Filtering

**`dataset`** *(integer or string)*
Only places of this one WHG dataset: its id (`42`, `"42"` or `"whg:42"`) or its label. Implies `namespaces: "whg"` (an explicit `namespaces` without `whg` returns nothing). A dataset that does not exist and one you may not see both return an empty `result`, not an error. May stand alone without `query` (the dataset's places, from WHG's own index).

### Source / Namespace Filtering

**`namespaces`** *(string)*  
Comma-separated list of source namespaces to include. When omitted, results from all available sources are returned. Use `whg` for legacy WHG places. Other values correspond to CRC gateway index prefixes (e.g. `gn` for GeoNames, `tgn` for Getty TGN). Examples: `"whg"`, `"gn,tgn"`, `"whg,gn"`.

### Data Completeness

**`unlocated`** *(boolean)*  
Include results with no spatial metadata (default: true).

**`undated`** *(boolean)*  
Include results with no temporal metadata (default: true).

### Reaching these filters from an OpenRefine-style client

The Reconciliation Service API's query object has no slot for most of the above, so a client that speaks
only the standard protocol can pass them as `properties` inside a query:

```json
{"queries": {"q1": {"query": "Bego", "properties": [
   {"pid": "whg:contained_in", "v": "un:syr"},
   {"pid": "whg:within_bbox",  "v": "7,44,14,47"},
   {"pid": "whg:within_radius","v": "45.44,12.33,200"}
]}}}
```

| `pid` | equivalent top-level parameter |
|---|---|
| `whg:namespaces` | `namespaces` |
| `whg:countries_codes` | `countries` |
| `whg:classes_codes` | `fclasses` |
| `whg:types_objects` | `types` |
| `whg:contained_in` | `contained_in` |
| `whg:within_bbox` | `bbox` |
| `whg:within_radius` | `lat` + `lng` + `radius`, as `"lat,lng,radius_km"` |

A top-level parameter always wins over the equivalent property. An unrecognised `pid` is ignored, so a
client sending properties for another service is unaffected. `whg:within_radius` must supply all three
values — a partial circle is an error rather than a silently unscoped query.

*These `pid`s are deliberately distinct from the **extend** (output) properties used by `/reconcile` data
extension: `whg:geometry_bbox` there means "return the matched place's bounding box", which is the
opposite of a filter.*

### Response Control

**`size`** *(integer)*  
Maximum results per query (default: 100, max: 1000).
"""


# ── The response, and how to read it (place#217 items 1 / §2–§5) ─────────────────────────────────
# Written because the integrator whose run produced place#214–#219 could not discover any of this from
# what we published: 41 of the 61 results he could check came back in the wrong country, and the reason
# was never that the service misbehaved.
#
# 🛑 The v0.2 / WHG-extension split is marked explicitly. A conformant Reconciliation Service API client
# ignores everything in the second group, and everything in the second group is ours to change — a caller
# needs to know which promises are the protocol's and which are ours.
RESPONSE_SHAPE = """
### The Response

Each query id you send comes back as a key carrying `result`, plus per-query metadata **beside** it:

```
{"q1": {"result": [ /* candidates */ ],
        "namespaces_searched": ["gn","osm"],
        "namespaces_excluded": ["gb"],                        // the default exclusion, applied
        "variants_used": [], "derived_forms": [],
        "scope": {"applied": true, "mode": "polygon", ...},   // only when a region was requested
        "gateway": {"answered": false, "error": "timeout"}},  // ONLY on failure — see below
 "attribution": { /* licence terms, keyed by namespace */ }}
```

`attribution` is at the **response root**, not inside a query. Everything else above is per query.
A client iterating response keys as query ids must skip `attribution` (and `messages`, if present).

#### 🛑 `gateway` — presence means failure

If a query's upstream call failed, that query carries `gateway` and an **empty `result`**. An empty
`result` *with* `gateway` is **not** evidence the place is absent — retry it, and do not cache it as
unmatched. Do **not** use the absence of `variants_used`/`derived_forms` as a liveness test; that worked
by accident and is not a defended invariant.

Similarly, an empty `result` beside `scope.applied: false` means *"we could not apply your region"* — the
query **fails closed** rather than answering with unscoped results.

#### 🛑 `error` — that query was rejected and never run

A query we could not accept — an invalid `bbox`, a malformed parameter — comes back with an `error`
string and `result: []`. **The batch still returns HTTP 200**: one bad query does not fail the others, so
a client must check per query rather than trusting the status code.

#### 🛑 An empty `result` has four distinct meanings

Only the accompanying keys separate them:

| `result` is `[]` and… | means |
|---|---|
| nothing else present | genuinely **no match** |
| `error` present | the query was **rejected and never run** — fix the query |
| `gateway` present | we **could not ask** — retry; do not cache as unmatched |
| `scope.applied: false` | your **region could not be applied** |

⚠️ A client that treats all four as "not found" will record rejected input, service outages and unusable
containers as absence of data — which is the failure this whole section exists to prevent.

#### Candidate fields

**Reconciliation Service API v0.2 — contractual:**

| Field | Notes |
|---|---|
| `id` | Carries a `place:` prefix, e.g. `place:gn:1004740`. Can be fed straight back into `contained_in`, with or without the prefix. |
| `name` | |
| `score` | ⚠️ **Normalised per query against the best candidate in that query**, so the top hit reads ~100 whether the match is perfect or the best of a bad lot. Scores are **not comparable across queries** in a batch. Threshold on `confidence`, not this. |
| `match` | `true` when the service considers this an exact name match. |
| `type` | |
| `description` | Typically `"Country: XX"`. |

**WHG extensions — a conformant client ignores these, and we may change them:**

| Field | Notes |
|---|---|
| `confidence` | **Absolute** match quality, 0–100, comparable between queries. ⚠️ **Measures the NAME match only and carries no geographic term** — it cannot tell you this is the right *place*. **Omitted entirely when unmeasured**, so test for presence before thresholding; see below. |
| `namespace` | Source gazetteer (`gn`, `osm`, `whg`, …). Look it up in root `attribution` for its licence. |
| `ccodes` | Country codes as the source recorded them. |
| `repr_point` | ⚠️ **`[lng, lat]`** — longitude first, GeoJSON order. Guaranteed to lie inside the candidate's own geometry, so it is a cheap post-filter when a containment scope is coarser than you want. |
| `has_geom` | `true` iff the place has a full **polygon** and can itself serve as a `contained_in` region. ⚠️ Check this before adopting a candidate as a parent: `gn` and `tgn` records have **no** polygons, and `gn` is often top-ranked. |
| `alt_names` | Variant toponyms, any language. |
| `place_types`, `wikipedia` | Frequently `[]`. |

#### When `confidence` is present

A candidate carries it when **all** of these hold:

* `mode` is `fuzzy` (the default) or `phonetic`;
* the query names a place (a search by area alone measures no name);
* the gateway matched the candidate. A candidate in namespace `whg` that only the older WHG index
  matched has none. That index is not consulted when a query is limited to an area (`contained_in`,
  `bbox`, or `lat`/`lng`/`radius`) or when `namespaces` leaves out `whg`.

So one response can hold candidates with and without it. **Do not discard a candidate because
`confidence` is absent**; judge it by its name, as in step 2 below.

#### Detecting an ambiguous match from fields already above

This is the rule Map your Data uses on its own results; it needs nothing the response does not already
carry. Accept the top candidate only when **all** of these hold:

1. `match` is `true`, **or** `score` clears your own threshold;
2. **absolute quality passes** — if `confidence` is present, require `confidence >= 30`; if it is absent,
   fall back to your own string similarity between what you asked for and `name`/`alt_names`;
3. **no distinct rival ties the top score.** Walk the candidates while `score >= result[0].score`:
   * an **inexact** name is no rival to an **exact** one, however the scores tie — searching *Sherborne*
     turns up *Sherborne railway station* at the same 100 and relevance scoring cannot separate them;
   * otherwise, if a rival's `name` **or** `description` differs, treat the match as **ambiguous**;
   * identical `name` **and** `description` is the same place from two sources — deduplication, not
     ambiguity.

⚠️ Why 30: measured against the live service, `confidence` ~100 is an exact spelling, 87–91 a derived
head-word match, ~32 lexically near, and 22–26 noise or phonetic-only matches. 30 sits in the observed
gap. It is calibrated, not fundamental.

🛑 **A perfect `score` is the trap, not the safe case.** A lake, an airfield and a sewage works are all
named after the settlement they serve, so the string is genuinely identical and a string-identity measure
correctly reports 100. Use a container (`contained_in`) to establish *which place*; `confidence` only
tells you about the name.
"""


def entity_schema(view_class: str):
    """
    Dynamically builds extend_schema_view for a given view class.
    Supports multiple HTTP methods with per-method summary/description.
    """
    view_config = VIEW_CLASSES.get(view_class, {})
    methods_config = view_config.get("methods", {})
    schema_dict = {}

    # Base parameters applied to all methods
    base_parameters = [
        OpenApiParameter(
            name="token",
            required=True,
            type=str,
            location=OpenApiParameter.QUERY,
            description="API token for authentication",
        ),
        OpenApiParameter(
            name="entity_id",
            required=True,
            type=str,
            location=OpenApiParameter.PATH,
            description=f"The unique identifier of the object, formatted as **\<type\>:\<id\>**. Valid types are {', '.join(OBJECT_TYPES)}. ",
        ),
    ]

    if view_class == "create":
        base_parameters = [param for param in base_parameters if param.name != "entity_id"]

    if view_class in ["create", "update"]:
        base_parameters.append(
            OpenApiParameter(
                name="body",
                required=True,
                type=OpenApiTypes.OBJECT,
                description="The object data in JSON format.",
            )
    )

    # Base responses applied to all methods
    base_responses = {
        400: OpenApiResponse(description="Missing or invalid parameters"),
        403: OpenApiResponse(description="Invalid API token"),
        404: OpenApiResponse(description="Object not found"),
    }

    for method, meta in methods_config.items():
        summary = meta.get("summary", "")
        description = meta.get("description", "")

        # Set standard 200/201/204 response depending on method
        if method in ["post", "put", "patch"]:
            responses = {201: OpenApiResponse(description=description), **base_responses}
        elif method == "delete":
            responses = {204: OpenApiResponse(description="Deleted successfully"), **base_responses}
        else:
            responses = {200: OpenApiResponse(description=description), **base_responses}

        schema_dict[method] = extend_schema(
            tags=["Entity API"],
            summary=summary,
            description=description,
            parameters=base_parameters,
            responses=responses,
        )

    return extend_schema_view(**schema_dict)


def build_schema_view(
        *,
        methods: dict,
        tags: list[str],
        summary: str = "",
        description: str = "",
        parameters: list[OpenApiParameter] = None,
        responses: dict = None,
        request=None,
        examples: list[OpenApiExample] = None
):
    """
    DRY wrapper for extend_schema_view.

    `methods` can be:
    - Simple format: {"get": True, "post": True} (uses shared summary/description)
    - Detailed format: {"get": {"summary": "...", "description": "..."}, "post": {...}}
    """
    schema_dict = {}

    for method, config in methods.items():
        # Handle simple boolean format (backward compatibility)
        if isinstance(config, bool) and config:
            method_summary = summary
            method_description = description
            method_parameters = parameters or []
            method_responses = responses or {}
            method_request = request
            method_examples = examples or []

        # Handle detailed configuration format
        elif isinstance(config, dict):
            method_summary = config.get("summary", summary)
            method_description = config.get("description", description)
            method_parameters = config.get("parameters", parameters or [])
            method_responses = config.get("responses", responses or {})
            method_request = config.get("request", request)
            method_examples = config.get("examples", examples or [])

        else:
            continue  # Skip if config is False or invalid

        schema_dict[method] = extend_schema(
            tags=tags,
            summary=method_summary,
            description=method_description,
            parameters=method_parameters,
            responses=method_responses,
            request=method_request,
            examples=method_examples,
        )

    return extend_schema_view(**schema_dict)


def reconcile_schema():
    """Schema for the Reconciliation API root endpoint"""
    return build_schema_view(
        methods={
            "get": {
                "summary": "Get Reconciliation Service metadata",
                "description": (
                    "Retrieve service metadata including URLs, default types, and preview configuration. "
                    "Returns the service manifest as per Reconciliation Service API v0.2."
                ),
                "responses": {
                    200: OpenApiResponse(description="Service metadata including manifest, default types, and preview configuration"),
                },
            },
            "post": {
                "summary": "Submit Reconciliation queries",
                "description": (
                    "Submit reconciliation queries to match place or period names against the WHG+PeriodO database. "
                    "Supports batch queries and implements the Reconciliation Service API v0.2."
                    f"\n\n{QUERY_PARAMETERS}"
                    f"\n\n{RESPONSE_SHAPE}"
                ),
                "parameters": [
                    OpenApiParameter(
                        name="token",
                        required=False,
                        type=OpenApiTypes.STR,
                        location=OpenApiParameter.QUERY,
                        description="API token for authentication",
                    ),
                    OpenApiParameter(
                        name="queries",
                        type=OpenApiTypes.STR,
                        required=False,
                        location=OpenApiParameter.QUERY,
                        description="JSON object with reconciliation queries",
                    ),
                    OpenApiParameter(
                        name="extend",
                        type=OpenApiTypes.STR,
                        required=False,
                        location=OpenApiParameter.QUERY,
                        description="JSON object with extension request (ids + properties)",
                    ),
                ],
                "request": ReconciliationRequestSerializer,
                "examples": [
                    OpenApiExample(
                        name="Basic Reconciliation Request",
                        description="Example of reconciling place names",
                        value={
                          "queries": {
                            "q0": {
                              "query": "Edinburgh",
                              "type": "https://whgazetteer.org/static/whg_schema.jsonld#Place"
                            },
                            "q1": {
                              "query": "Leeds",
                              "type": "https://whgazetteer.org/static/whg_schema.jsonld#Place"
                            }
                          }
                        }
                    ),
                    OpenApiExample(
                        name="Namespace-Filtered Reconciliation Request",
                        description=(
                            "Restrict results to specific source namespaces. "
                            "Use 'whg' for legacy WHG places, or CRC namespace prefixes "
                            "like 'gn' (GeoNames) or 'tgn' (Getty TGN). "
                            "Combine multiple namespaces with commas."
                        ),
                        value={
                            "queries": {
                                "q0": {
                                    "query": "Istanbul",
                                    "type": "https://whgazetteer.org/static/whg_schema.jsonld#Place",
                                    "namespaces": "gn,tgn"
                                },
                                "q1": {
                                    "query": "Edinburgh",
                                    "type": "https://whgazetteer.org/static/whg_schema.jsonld#Place",
                                    "namespaces": "whg"
                                }
                            }
                        }
                    ),
                    OpenApiExample(
                        name="Advanced Reconciliation Request",
                        description="Search with custom fuzziness and with geographic and temporal constraints",
                        value={
                            "queries": {
                                "q0": {
                                    "query": "London",
                                    "type": "https://whgazetteer.org/static/whg_schema.jsonld#Place",
                                    "mode": "3|2",
                                    "countries": ["GB"],
                                    "start": 1800,
                                    "end": 1900,
                                    "lat": 51.5074,
                                    "lng": -0.1278,
                                    "radius": 10,
                                    "fclasses": ["P"],
                                    "size": 10
                                },
                            }
                        }
                    ),
                    OpenApiExample(
                        name="Extend Request",
                        description="Example of extending places with additional properties",
                        value={
                            "extend": {
                                "ids": ["place:6469500", "place:6469512"],
                                "type": "https://whgazetteer.org/static/whg_schema.jsonld#Place",
                                "properties": [
                                    {"id": "whg:ccodes", "name": "Country codes"},
                                    {"id": "whg:geometry", "name": "Geometry (GeoJSON)"}
                                ]
                            }
                        }
                    ),
                ],
                "responses": {
                    200: OpenApiResponse(
                        description="Reconciliation results with candidate matches and scores (each candidate "
                                    "includes a `has_geom` flag — true when the place has a full polygon geometry "
                                    "usable as a `contained_in` region), or extension data with requested properties"),
                    400: OpenApiResponse(description="Invalid query format or missing required parameters"),
                    401: OpenApiResponse(description="Authentication failed"),
                },
            }
        },
        tags=["Reconciliation API"],
    )


def propose_properties_schema():
    """Schema for /reconcile/properties endpoint"""
    return build_schema_view(
        methods={"get": True},
        tags=["Reconciliation API"],
        summary="Discover extensible properties",
        description="Returns a list of properties that can be extended, as required by the Reconciliation Service API.",
        responses={
            200: OpenApiResponse(description="A list of available properties."),
        },
    )


def suggest_entity_schema():
    """Schema for /reconcile/suggest endpoint"""
    return build_schema_view(
        methods={"get": True},
        tags=["Reconciliation API"],
        summary="Suggest entities by prefix",
        description="Returns a list of suggested entities that match a given prefix.",
        parameters=[
            OpenApiParameter(
                name="prefix",
                type=OpenApiTypes.STR,
                description="The string to match against entity names",
                required=True,
            ),
            OpenApiParameter(
                name="limit",
                type=OpenApiTypes.INT,
                description="Maximum number of suggestions to return",
                default=10,
            ),
            OpenApiParameter(
                name="cursor",
                type=OpenApiTypes.INT,
                description="Number of suggestions to skip for pagination",
                default=0,
            ),
            OpenApiParameter(
                name="exact",
                type=OpenApiTypes.BOOL,
                description="Whether to return exact matches only",
                default=False,
            ),
            OpenApiParameter(
                name="namespaces",
                type=OpenApiTypes.STR,
                required=False,
                description=(
                    "Comma-separated list of source namespaces to include. "
                    "Use 'whg' for legacy WHG places, or CRC namespace prefixes "
                    "like 'gn' (GeoNames) or 'tgn' (Getty TGN). "
                    "When omitted, results from all sources are returned. "
                    "Example: 'whg,gn'"
                ),
            ),
            OpenApiParameter(
                name="countries",
                type=OpenApiTypes.STR,
                required=False,
                description=(
                    "Comma-separated ISO 3166-1 alpha-2 country codes to restrict results. "
                    "Example: 'US,GB'"
                ),
            ),
            OpenApiParameter(
                name="fclasses",
                type=OpenApiTypes.STR,
                required=False,
                description=(
                    "Comma-separated GeoNames feature class codes. "
                    "Valid values: A (Administrative), H (Hydrographic), L (Landscape), "
                    "P (Populated places), R (Roads/routes), S (Sites), T (Topographic). "
                    "Example: 'A,P'"
                ),
            ),
            OpenApiParameter(
                name="types",
                type=OpenApiTypes.STR,
                required=False,
                description=(
                    "Comma-separated AAT (Getty Art & Architecture Thesaurus) place type identifiers. "
                    "Values are matched against the types.identifier field. "
                    "Example: 'aat:300008347,aat:300008389'"
                ),
            ),
        ],
        responses={
            200: OpenApiResponse(description="A list of matching entity suggestions."),
            401: OpenApiResponse(description="Authentication failed"),
        },
    )


def suggest_property_schema():
    """Schema for /reconcile/suggest/properties endpoint"""
    return build_schema_view(
        methods={"get": True},
        tags=["Reconciliation API"],
        summary="Suggest properties by prefix",
        description="Returns a list of properties that match a given prefix.",
        parameters=[
            OpenApiParameter(
                name="prefix",
                type=OpenApiTypes.STR,
                description="The string to match against property names",
                required=False,
            ),
            OpenApiParameter(
                name="limit",
                type=OpenApiTypes.INT,
                description="Maximum number of suggestions to return",
                default=10,
            ),
            OpenApiParameter(
                name="cursor",
                type=OpenApiTypes.INT,
                description="Number of suggestions to skip for pagination",
                default=0,
            ),
        ],
        responses={
            200: OpenApiResponse(description="A list of matching property suggestions."),
            401: OpenApiResponse(description="Authentication failed"),
        },
    )


def authority_datasets_schema():
    """Schema for /reconcile/authority-datasets endpoint"""
    return build_schema_view(
        methods={"get": True},
        tags=["Reconciliation API"],
        summary="List contributed datasets for indexing",
        description=(
            "Returns the contributed datasets that belong in the search indexes (public and "
            "not core, or published through review), including dataset id, title, and place "
            "count. The name of the endpoint is historical."
        ),
        parameters=[
            OpenApiParameter(
                name="token",
                required=False,
                type=OpenApiTypes.STR,
                location=OpenApiParameter.QUERY,
                description="API token for authentication",
            ),
        ],
        responses={
            200: OpenApiResponse(description="A list of contributed datasets."),
            401: OpenApiResponse(description="Authentication failed"),
        },
    )



# /api/spatial/ (SpatialAPIView). A legacy v3 endpoint that searches the places in
# WHG's own database only; documented here so its parameters and limits are visible.
_SPATIAL_PARAMS = [
    OpenApiParameter("type", str, OpenApiParameter.QUERY, required=True, enum=["nearby", "bbox"],
                     description="`nearby` (needs `lon`, `lat`, `km`) or `bbox` (needs `sw`, `ne`)."),
    OpenApiParameter("lon", float, OpenApiParameter.QUERY, description="Centre longitude (`nearby`)."),
    OpenApiParameter("lat", float, OpenApiParameter.QUERY, description="Centre latitude (`nearby`)."),
    OpenApiParameter("km", float, OpenApiParameter.QUERY,
                     description="Radius in kilometres (`nearby`), greater than 0 and at most 500. "
                                 "A circle that would contain a pole is refused under `match=within`."),
    OpenApiParameter("sw", str, OpenApiParameter.QUERY,
                     description="South-west corner `lon,lat` (`bbox`). Width and height at most 30 degrees each."),
    OpenApiParameter("ne", str, OpenApiParameter.QUERY, description="North-east corner `lon,lat` (`bbox`)."),
    OpenApiParameter("geometry", str, OpenApiParameter.QUERY, enum=["point", "none", "full"], default="point",
                     description=(
                         "`point` (default): each Feature's `geometry` is ONE Point lying on the place's "
                         "geometry (ST_PointOnSurface, not the centroid), with a GeoJSON `bbox` "
                         "`[west, south, east, north]` covering all its geometries (rounded outward to 6 "
                         "decimals). `none`: `geometry` is null, no `bbox`. `full`: every stored geometry, "
                         "exactly as returned before 2026-11 (which can be tens of MB for one polity); at "
                         "most 20 places a page. Under `point`/`none`, `properties` gain `geometry_mode`, "
                         "`geometry_url` (the full record), `geometry_types`, `geometry_count` and "
                         "`vertex_count`.")),
    OpenApiParameter("match", str, OpenApiParameter.QUERY, enum=["within", "intersects"], default="within",
                     description=(
                         "`within` (default): a place matches only if ALL its geometry lies inside the "
                         "circle or box, so a polygon that contains the centre but extends beyond it is "
                         "excluded. `intersects`: any of its geometry comes within `km` of the centre (the "
                         "`nearby` behaviour before 2026-11; not index-served, slower) or touches the box.")),
    OpenApiParameter("pagesize", int, OpenApiParameter.QUERY, default=20,
                     description="Places per response: at most 200, or 20 with `geometry=full`. Larger values "
                                 "are clamped; `pagesize_max` in the response says to what."),
    OpenApiParameter("fc", str, OpenApiParameter.QUERY, description="Comma-separated feature classes, e.g. `P,A`."),
    OpenApiParameter("dataset", int, OpenApiParameter.QUERY, description="Restrict to one dataset (id)."),
    OpenApiParameter("collection", int, OpenApiParameter.QUERY, description="Restrict to one collection (id)."),
]

spatial_schema = extend_schema(
    tags=["Entity API"],
    deprecated=True,
    summary="DEPRECATED: places near a point or inside a box (legacy, WHG database only)",
    description=(
        "**Deprecated** (2026-11-17): retired when WHG switches to v4; no date set yet. Use a spatial-only "
        "`POST /reconcile` query instead (`lat`/`lng`/`radius` or `bounds`, with `relation` and an API "
        "token); see https://docs.whgazetteer.org/content/technical/apis.html"
        "#mapping-legacy-spatial-queries for the parameter mapping. Responses carry "
        "`Deprecation` and `Link: <...>; rel=\"successor-version\"` headers and a `deprecation` member.\n\n"
        "Searches the places held in WHG's own database (contributed and published datasets), NOT the "
        "gazetteer index behind the Atlas and the Reconciliation API, which also takes spatial-only queries "
        "(`lat`/`lng`/`radius`, `bounds`, `contained_in`). Returns a GeoJSON FeatureCollection of LPF "
        "Features with root keys `count`, `count_capped`, `pagesize`, `pagesize_max`, `geometry_mode`, "
        "`match` and `attribution`. `count` is the number of matching places, counted up to 1,000: when "
        "`count_capped` is true there are more, and `count` is 1000. `features` holds at most `pagesize`."
    ),
    parameters=_SPATIAL_PARAMS,
    responses={
        200: OpenApiResponse(
            response=OpenApiTypes.OBJECT,
            description="FeatureCollection.",
            examples=[OpenApiExample("geometry=point (default)", value={
                "type": "FeatureCollection", "count": 1, "count_capped": False, "pagesize": 1, "pagesize_max": 200,
                "geometry_mode": "point", "match": "within",
                "features": [{
                    "type": "Feature", "uri": "https://whgazetteer.org/api/place/123",
                    "geometry": {"type": "Point", "coordinates": [-1.0803, 53.9599]},
                    "bbox": [-1.0901, 53.955, -1.07, 53.9651],
                    "properties": {"place_id": 123, "title": "York", "geometry_mode": "point",
                                   "geometry_url": "https://whgazetteer.org/api/place/123/",
                                   "geometry_types": ["POLYGON"], "geometry_count": 1, "vertex_count": 412},
                }],
                "attribution": {},
            })],
        ),
        400: OpenApiResponse(description="Missing or invalid parameter, or a limit exceeded (`error` says which)."),
    },
)
