# api/crc_client.py

"""
HTTP client for the CRC Gateway reconciliation endpoint.

Provides a synchronous interface for the WHG Django app to search the CRC
`places` and `toponyms` ES indexes via the FastAPI gateway running on the
Pitt CRC instance.

Results are adapted into the same shape as legacy ES hits so that existing
`make_candidate()` logic works unchanged.

All calls are fail-safe: on timeout, connection error, or HTTP error,
a warning is logged and an empty list is returned.  Legacy results are
always returned regardless of CRC availability.

Access is environment-controlled:
  - ``CRC_GATEWAY_URL`` must be set (e.g. in env vars or local_settings).
  - The requesting user must be authenticated.
  - To test before going live, configure the URL only on the dev server.
"""

import logging
import re

import requests
from django.conf import settings

from utils.years import historical_record, to_astronomical

logger = logging.getLogger("reconciliation")

# The gateway's /api/reconcile accepts `size` in 1..500 (ReconcileRequest.size, le=500).
GATEWAY_MAX_SIZE = 500


def _is_enabled(user=None, allow_anonymous: bool = False) -> bool:
    """
    Check whether CRC gateway integration is active.

    The gateway is enabled when:
    1. ``CRC_GATEWAY_URL`` is configured in settings (env var or local_settings).
    2. The user is authenticated, OR the caller has explicitly opted into
       anonymous access with ``allow_anonymous``.

    This keeps gating purely environment-based: configure the URL on dev
    for testing, leave it unset on production until ready to go live.

    ``allow_anonymous`` exists for TWO callers: persistent-identifier
    resolution (``api.views_entity``), where a w3id.org 303 delivers a
    linked-data client carrying no cookie, no token and no CSRF header; and
    the public Record page's concordance (place#325, ruling SG 2026-10-21),
    which sets it only with ``V4_LANDING_ENABLED`` on and only for openly
    redistributable namespaces (``places.concordance.anonymous_gateway_namespaces``).
    Also the Atlas's data views for a signed-out visitor when ``ATLAS_PUBLIC`` is on
    (place#371, ``search.atlas_access``). It must stay opt-in per call — every other
    gateway path is authenticated by design.
    """
    gateway_url = getattr(settings, "CRC_GATEWAY_URL", "")
    if not gateway_url:
        return False

    if allow_anonymous:
        return True

    if user is None or not user.is_authenticated:
        return False

    return True


def _disabled_reason() -> str:
    """Why ``_is_enabled`` said no: ``"not_configured"`` (no ``CRC_GATEWAY_URL``
    on this server) or ``"anonymous"`` (configured, but this caller is signed out
    and the call did not opt into anonymous access). The page words them
    differently: only the first is "not configured" (place#325 review)."""
    if not getattr(settings, "CRC_GATEWAY_URL", ""):
        return "not_configured"
    return "anonymous"


def _gateway_url() -> str:
    return settings.CRC_GATEWAY_URL.rstrip("/")


def _timeout() -> int:
    return getattr(settings, "CRC_GATEWAY_TIMEOUT", 10)


def _headers() -> dict:
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    api_key = getattr(settings, "CRC_GATEWAY_API_KEY", None)
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    return headers


def crc_health(user=None, allow_anonymous: bool = False) -> bool:
    """Quick reachability probe of the CRC gateway (the Pitt CRC VM).

    Returns ``True`` when the gateway answers at all (any HTTP status — even a
    404 means the VM/service is reachable), ``False`` when it is unconfigured,
    the user isn't eligible, or the host is unreachable (connection refused /
    timeout — i.e. the VM is down). Uses a SHORT fixed timeout so a down VM
    doesn't stall the Atlas page: this is a liveness check, not a query.
    """
    if not _is_enabled(user, allow_anonymous=allow_anonymous):
        return False
    try:
        # A cheap GET to the gateway root; any HTTP response = reachable.
        requests.get(_gateway_url() + "/", headers=_headers(), timeout=3)
        return True
    except (requests.Timeout, requests.ConnectionError):
        return False
    except Exception:  # pragma: no cover — defensive; treat as reachable-unknown
        return False


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def _historical_response(data, key="hits"):
    """A gateway response with the years of its records in the app's numbering (place#369)."""
    if isinstance(data, dict) and isinstance(data.get(key), list):
        data = {**data, key: [historical_record(r) for r in data[key]]}
    return data


def crc_places(ids: list, user=None, meta: dict | None = None,
               allow_anonymous: bool = False) -> dict | None:
    """Call the CRC gateway ``POST /api/places`` and return the full response.

    Fetches complete ``PlaceDetail`` records (names, types, geometries, links,
    descriptions, relations, timespans, …) by namespaced place id — the data
    source for the dynamic Atlas portal. Returns ``None`` when the gateway is
    unconfigured or the call fails.

    ``meta`` (optional) is populated in place so a caller can tell a miss from
    a failure — the same contract as :func:`crc_fetch_places` (place#272):
    ``meta["error"]`` is ``"timeout"`` / ``"connection"`` / ``"http"`` /
    ``"unexpected"`` when the gateway could not be asked, and
    ``meta["disabled"] = True`` when it was never called. A gateway 404/422
    (unknown or malformed id) is an ANSWER, not a failure, and leaves ``meta``
    clean so the caller can still say "not found".
    """
    if not _is_enabled(user, allow_anonymous=allow_anonymous):
        if meta is not None:
            meta["disabled"] = True
        return None
    if isinstance(ids, str):
        ids = [ids]
    ids = [str(i) for i in (ids or []) if i]
    if not ids:
        return None
    try:
        url = f"{_gateway_url()}/api/places"
        resp = requests.post(url, json={"ids": ids}, headers=_headers(), timeout=_timeout())
        if 200 <= resp.status_code < 300:
            return _historical_response(resp.json(), "places")
        logger.warning("CRC gateway POST /api/places %s: %s",
                       resp.status_code, resp.text[:200])
        if meta is not None and resp.status_code not in (404, 422):
            meta["error"] = "http"
        return None
    except requests.Timeout as exc:
        logger.warning("CRC gateway /api/places timed out: %s", exc)
        if meta is not None:
            meta["error"] = "timeout"
    except requests.ConnectionError as exc:
        logger.warning("CRC gateway /api/places network error: %s", exc)
        if meta is not None:
            meta["error"] = "connection"
    except Exception as exc:  # pragma: no cover — defensive
        logger.warning("CRC gateway /api/places unexpected: %s", exc)
        if meta is not None:
            meta["error"] = "unexpected"
    return None


def crc_geometry(place_id: str, user=None, meta: dict | None = None,
                 max_bytes: int | None = None, tolerance: float | None = None,
                 headers: dict | None = None, allow_anonymous: bool = False) -> dict | None:
    """Call the CRC gateway ``GET /api/geometry/<place_id>`` and return its body.

    One place's authoritative geometry from the geom store (indexing plan
    §5.3), for the Atlas area selection — the alternative is unioning tile
    fragments in the browser, which truncates any region larger than the
    viewport. ``headers`` are sent in addition to the usual ones: the
    contributed-data grant (``api.dataset_access.GRANT_HEADER``, place#319)
    travels this way. Returns ``None`` when the gateway is unconfigured,
    refused, or could not be asked; ``meta`` says which:

    * ``meta["status"]`` = 404 with ``meta["body"]`` — the gateway ANSWERED:
      either ``error: "not found"`` (no such place) or ``error: "no geometry"``
      (a point-only place). ``meta`` carries no ``error``.
    * ``meta["status"]`` = 451 with ``meta["body"]`` — the gateway withholds
      the source (its own ``redistributable`` determination).
    * ``meta["status"]`` = 413 with ``meta["body"]`` — the gateway will not
      serve the geometry whole (``error: "geometry too large"`` over its
      vertex cap, or ``"geometry budget exceeded"``): an answer, not a failure.
    * ``meta["error"]`` = ``"timeout"`` / ``"connection"`` / ``"http"`` /
      ``"unexpected"`` — not an answer. ``"http"`` includes the case of a
      gateway that has not yet been restarted with the route: its catch-all
      then proxies the path to Elasticsearch, which answers 400/404 with an
      ES error body rather than the route's JSON ``detail``. Only a JSON
      ``detail`` carrying an ``error`` is read as the route's own answer.
    * ``meta["disabled"]`` = True — never called.
    """
    if not _is_enabled(user, allow_anonymous=allow_anonymous):
        if meta is not None:
            meta["disabled"] = True
        return None
    place_id = (place_id or "").strip()
    if not place_id:
        return None
    params = {}
    if max_bytes:
        params["max_bytes"] = int(max_bytes)
    if tolerance:
        params["tolerance"] = float(tolerance)
    try:
        from urllib.parse import quote
        # The id is ONE path segment: everything but ":" is percent-encoded, so
        # a contributed src_id containing "/" (whg:1760:https://sferaproject.org/
        # toponyms/persia/) travels as %2F. The gateway route is
        # ``/api/geometry/{place_id:path}`` (indexing, place#319): its server
        # decodes the path before routing and the route takes the whole
        # remainder, so the decoded id — the string the grant was signed over —
        # reaches the handler. A gateway without that route lets such a request
        # fall through to its ES catch-all, which is reported as ``"http"``
        # above (503 at the view), never as a miss.
        url = f"{_gateway_url()}/api/geometry/{quote(place_id, safe=':')}"
        resp = requests.get(url, params=params or None, headers={**_headers(), **(headers or {})},
                            timeout=_timeout())
        if 200 <= resp.status_code < 300:
            return resp.json()
        detail = None
        try:
            detail = resp.json().get("detail")
        except Exception:  # noqa: BLE001 — a non-JSON body is not the route's answer
            detail = None
        if resp.status_code in (404, 413, 451) and isinstance(detail, dict) and detail.get("error"):
            if meta is not None:
                meta["status"] = resp.status_code
                meta["body"] = detail
            return None
        logger.warning("CRC gateway GET /api/geometry/%s %s: %s",
                       place_id, resp.status_code, resp.text[:200])
        if meta is not None:
            meta["error"] = "http"
            meta["status"] = resp.status_code
        return None
    except requests.Timeout as exc:
        logger.warning("CRC gateway /api/geometry timed out: %s", exc)
        if meta is not None:
            meta["error"] = "timeout"
    except requests.ConnectionError as exc:
        logger.warning("CRC gateway /api/geometry network error: %s", exc)
        if meta is not None:
            meta["error"] = "connection"
    except Exception as exc:  # pragma: no cover — defensive
        logger.warning("CRC gateway /api/geometry unexpected: %s", exc)
        if meta is not None:
            meta["error"] = "unexpected"
    return None


# The candidate limit a search gets when its caller names none: the Atlas
# Places search sends no ``size``, so this is the Atlas default too (the Record
# page's default-settings locus recipe reads it from here, place#325 Stage 2).
DEFAULT_SEARCH_SIZE = 100


_WILDCARD_CHARS = re.compile(r"\\.|([*?])", re.DOTALL)


def crc_coverage(user=None, mode: str = "evidence") -> tuple[dict | None, str]:
    """``GET /api/coverage``: record counts per dataset, country and period (place#179).

    Returns ``(payload, "ready")``, or ``(None, state)`` with state ``"computing"`` (the gateway
    has not finished its first build), ``"disabled"`` or ``"unavailable"``. Never raises."""
    if not _is_enabled(user):
        return None, "disabled"
    try:
        resp = requests.get(f"{_gateway_url()}/api/coverage", params={"mode": mode},
                            headers=_headers(), timeout=max(_timeout(), 30))
        if resp.status_code == 202:
            return None, "computing"
        resp.raise_for_status()
        data = resp.json()
        if data.get("status") == "ready":
            return data, "ready"
        return None, "computing"
    except (requests.RequestException, ValueError, AttributeError) as e:
        logger.warning("CRC gateway /api/coverage failed: %s", e)
        return None, "unavailable"


def has_wildcard(text: str) -> bool:
    """True when ``text`` contains an unescaped ``*`` or ``?`` (a backslash escapes the next character,
    so ``caf\\?`` is the literal text ``caf?``). The same rule as the gateway's ``wildcard.has_wildcard``."""
    return any(m.group(1) for m in _WILDCARD_CHARS.finditer(text or ""))


def crc_search(options: dict, user=None) -> dict | None:
    """Fail-safe wrapper over :func:`crc_search_status` — the response, or None.

    Keeps the "any failure is None" contract every caller but the Atlas view
    relies on. Use ``crc_search_status`` when the *kind* of failure matters.
    """
    data, _failure = crc_search_status(options, user=user)
    return data


def crc_search_status(options: dict, user=None, meta: dict | None = None,
                      allow_anonymous: bool = False) -> tuple[dict | None, str | None]:
    """Call the CRC gateway ``POST /api/search`` and return the FULL response.

    ``meta``, when given, receives ``meta["request"]``: the exact body sent to
    the gateway (set before the call, so it is there even when the call
    fails). A locus recipe's ``retrieval`` block is built from THIS dict
    (``places.locus_recipe.retrieval_from_search_body``), never from
    ``options``, so a new filter key fails loudly in the recipe adapter instead
    of silently dropping out of the hash (place#325 Stage 2).

    Unlike ``crc_reconcile_search`` (which adapts hits for the reconciliation
    make_candidate() path), this returns the gateway's complete SearchResponse
    dict — ``hits``, ``edges``, ``clustering_params``, ``toponym_stoplist``,
    ``facets`` — so the browser Atlas clusterer
    (``whg/webpack/js/clustering.js``) receives all the fuel.

    ``options`` is the Atlas search payload (atlas.js ``gatherToponymOptions``):
    ``qstr``, ``types`` (AAT ids), ``bounds`` (GeoJSON), ``start`` / ``end`` /
    ``temporal_mode`` / ``undated``, ``exact``, ``countries``, ``namespaces``,
    ``size``.

    Always opts into the clustering fuel (include_hard_links /
    include_clustering_fields / include_embeddings) and full geometry so the
    map can plot results.

    Returns ``(response, failure)``. ``failure`` is None on success and
    otherwise names *why* nothing came back, because the two reasons deserve
    different words to the user:

    ``"unreachable"``
        Connection refused / DNS / the VM is down. Search really is offline.
    ``"timeout"``
        The gateway answered too slowly. It is **up**; this one query was slow.
        Search latency is genuinely variable (median ~1.9 s, occasional
        multi-second spikes against a 10 s ``CRC_GATEWAY_TIMEOUT``), so telling
        the user the service is "offline" is both wrong and sticky — the Atlas
        banner then stays up over a service that is answering fine.
    ``"disabled"``
        Gateway unconfigured, or the user isn't eligible.

    A read timeout is retried **once**: the retry usually returns in about the
    median, so most would-be failures become a merely-slow search. Connection
    errors are not retried — a refused connection will be refused again, and
    retrying only doubles the wait before the user is told.
    """
    if not _is_enabled(user, allow_anonymous=allow_anonymous):
        return None, "disabled"

    # Search mode: an explicit, valid `mode` wins (e.g. the Place List sends
    # "in" for substring/"contains" matching); otherwise fall back to the
    # exact/fuzzy toggle used by the main toponym search.
    _valid_modes = {"exact", "starts", "in", "fuzzy", "phonetic"}
    _mode = options.get("mode")
    if _mode not in _valid_modes:
        _mode = "exact" if options.get("exact") else "fuzzy"

    # Wildcards: an UNESCAPED `*` or `?` anywhere in the text switches the search to wildcard matching
    # whatever the match-type dropdown says (FamilySearch's syntax: `*` any run, `?` one character, `\\`
    # escapes). The gateway refuses patterns that would scan every name (leading wildcard, fewer than three
    # letters first) with a message, which is passed back so the user is told how to write it.
    if has_wildcard(options.get("qstr") or ""):
        _mode = "wildcard"

    body = {
        "query": (options.get("qstr") or "").strip() or None,
        "mode": _mode,
        "size": int(options.get("size") or DEFAULT_SEARCH_SIZE),
        "geom": "full",
        "include_hard_links": True,
        "include_clustering_fields": True,
        "include_embeddings": True,
    }

    # Opt-in (place#325): the gateway's `links` per hit (Wikidata sitelinks, authority
    # links). Only the Locus resolver asks: it is up to ~170 KB more per 100 hits, and the
    # Atlas search does not need it. Not part of any recipe (locus_recipe._BODY_FIXED).
    if options.get("include_links"):
        body["include_links"] = True

    # Browse mode (Atlas Place List): enumerate a whole gazetteer with no query
    # — the gateway returns a namespace-filtered, alphabetically-ordered match-all
    # with a real total and offset pagination. Ignored by the gateway when a query
    # is present.
    if options.get("browse"):
        body["browse"] = True

    # Offset pagination (browse list + any paged consumer).
    offset = options.get("offset")
    if offset:
        try:
            body["offset"] = max(0, int(offset))
        except (TypeError, ValueError):
            pass

    countries = options.get("countries")
    if countries:
        if isinstance(countries, str):
            countries = [c.strip().upper() for c in countries.split(",") if c.strip()]
        if countries:
            body["ccodes"] = countries

    types = options.get("types")
    if types:
        if isinstance(types, str):
            types = [t.strip() for t in types.split(",") if t.strip()]
        if types:
            body["types"] = types

    # AAT type facet filter — hierarchical (concept + descendants), list of ints.
    aat_types = options.get("aat_types")
    if aat_types:
        if isinstance(aat_types, str):
            aat_types = aat_types.split(",")
        ids = []
        for t in aat_types:
            s = str(t).strip()
            if s.isdigit():
                ids.append(int(s))
        if ids:
            body["aat_types"] = ids

    namespaces = options.get("namespaces")
    if namespaces:
        if isinstance(namespaces, str):
            namespaces = [n.strip() for n in namespaces.split(",") if n.strip()]
        if namespaces:
            body["namespaces"] = namespaces

    bounds = options.get("bounds")
    if isinstance(bounds, dict) and bounds.get("type") and (
        bounds.get("coordinates") or bounds.get("geometries")
    ):
        body["bounds"] = bounds
    # Containment by reference to the selected places themselves. When every
    # selected region is a gateway-served exact polygon the Atlas sends the
    # place ids rather than the polygons: the gateway resolves them from the
    # geom store in a worker thread, instead of receiving up to 1 MB of
    # GeoJSON per search and polyfilling it on the event loop. The gateway
    # prefers ``contained_in`` over ``bounds`` when both are present.
    contained_in = options.get("contained_in")
    if contained_in:
        if isinstance(contained_in, str):
            contained_in = contained_in.split(",")
        ids = []
        for pid in contained_in:
            s = str(pid).strip()
            if s.startswith("place:"):
                s = s[len("place:"):]
            if s and ":" in s:
                ids.append(s)
        if ids:
            body["contained_in"] = ids
    if options.get("containment") in ("fuzzy", "exact"):
        body["containment"] = options["containment"]
    if options.get("relation") in ("intersects", "within"):
        body["relation"] = options["relation"]

    if options.get("temporal"):
        start = options.get("start")
        end = options.get("end")
        if start is not None:
            body["start_year"] = int(start)
        if end is not None:
            body["end_year"] = int(end)
        if options.get("undated"):
            body["undated"] = True
        # Which of the four temporal bounds the window is tested against
        # (place#164/#169): "possibly" admits anything the source's bounds do not
        # rule out, "definitely" requires an attested core. The gateway rejects
        # anything else with a 422, so only pass a recognised value on.
        mode = options.get("temporal_mode")
        if mode in ("possibly", "definitely"):
            body["temporal_mode"] = mode

    if meta is not None:
        meta["request"] = dict(body)  # in the app's year numbering: recipes are built from it
    # The gateway compares years as sent, and the index is astronomical (place#369).
    for k in ("start_year", "end_year"):
        if k in body:
            body[k] = to_astronomical(body[k])

    url = f"{_gateway_url()}/api/search"
    # attempt 0, then one retry reserved for a read timeout (see docstring).
    for attempt in (0, 1):
        try:
            logger.info("CRC gateway POST %s  q=%r%s", url, body.get("query"),
                        "  (retry)" if attempt else "")
            resp = requests.post(url, json=body, headers=_headers(), timeout=_timeout())
            if 200 <= resp.status_code < 300:
                return _historical_response(resp.json()), None
            logger.warning("CRC gateway POST /api/search %s: %s",
                           resp.status_code, resp.text[:200])
            if resp.status_code == 422 and body.get("mode") == "wildcard":
                try:
                    detail = resp.json().get("detail")
                except ValueError:
                    detail = None
                if isinstance(detail, str) and meta is not None:
                    meta["message"] = detail
                    return None, "invalid"
            return None, "error"
        except requests.Timeout as exc:
            logger.warning("CRC gateway /api/search timed out (attempt %d): %s",
                           attempt + 1, exc)
            if attempt == 0:
                continue
            return None, "timeout"
        except requests.ConnectionError as exc:
            logger.warning("CRC gateway /api/search unreachable: %s", exc)
            return None, "unreachable"
        except Exception as exc:  # pragma: no cover — defensive
            logger.warning("CRC gateway /api/search unexpected: %s", exc)
            return None, "error"
    return None, "timeout"  # pragma: no cover — loop always returns


# A fixed, cheap probe for the gateway's clustering_params. Measured 2026-10-21
# (prod host -> gateway): the block is identical for different queries (it is the
# offline calibration, not per-result), and a size-1 exact search returns it in
# ~0.3 s. clustering_params is only sent when include_clustering_fields is set.
CLUSTERING_PARAMS_PROBE = {"query": "London", "mode": "exact", "size": 1,
                           "include_clustering_fields": True}


def crc_clustering_params(user=None, timeout: float = 1.5,
                          allow_anonymous: bool = False) -> tuple[dict | None, str | None]:
    """The gateway's current ``clustering_params``: the same block ``POST
    /api/search`` hands the Atlas (``atlas_search``), read with one tiny probe
    search and a SHORT timeout, no retry, so a caller rendering a page is never
    held up for long. Returns ``(params, failure)``; ``failure`` is
    ``"disabled"``, ``"timeout"``, ``"unreachable"``, ``"error"`` or
    ``"no_params"`` (the gateway answered without the block). ``allow_anonymous``: the public
    Record page (place#371); the probe is a fixed query, derived from no record."""
    if not _is_enabled(user, allow_anonymous=allow_anonymous):
        return None, "disabled"
    url = f"{_gateway_url()}/api/search"
    try:
        resp = requests.post(url, json=dict(CLUSTERING_PARAMS_PROBE), headers=_headers(),
                             timeout=(min(1.0, timeout), timeout))
        if not (200 <= resp.status_code < 300):
            logger.warning("CRC gateway clustering_params probe %s", resp.status_code)
            return None, "error"
        params = (resp.json() or {}).get("clustering_params")
    except requests.Timeout:
        logger.warning("CRC gateway clustering_params probe timed out after %ss", timeout)
        return None, "timeout"
    except requests.ConnectionError:
        logger.warning("CRC gateway clustering_params probe unreachable")
        return None, "unreachable"
    except Exception as exc:  # noqa: BLE001 — a page render must never fail on this
        logger.warning("CRC gateway clustering_params probe unexpected: %s", exc)
        return None, "error"
    if not isinstance(params, dict):
        return None, "no_params"
    return params, None


def _truthy_flag(v):
    """True for True, 1, or the strings true/1/yes/on (any case); everything else is False."""
    if isinstance(v, str):
        return v.strip().lower() in ("true", "1", "yes", "on")
    return v is True or (isinstance(v, int) and not isinstance(v, bool) and v == 1)


def crc_reconcile_search(normalised_query: dict, user=None, namespaces: set[str] | None = None,
                         meta: dict | None = None, allow_anonymous: bool = False) -> list[dict]:
    """
    Call the CRC gateway ``/api/reconcile`` endpoint.

    Args:
        normalised_query: The dict returned by ``normalise_query_params()``
            in reconcile.py.  Keys used: ``query_text``, ``raw`` (original
            params dict), ``bounds``, ``size``.
        user: The Django User instance from ``request.user``.
        namespaces: Optional set of CRC namespace codes to restrict
            results to (e.g. ``{"gn", "tgn"}``).  ``None`` means no
            filtering.  The set should *not* contain ``"whg"`` (legacy
            places are handled separately).
        meta: Optional dict, populated in place with the gateway's
            response-level metadata (``scope``, ``variants_used``) so the
            caller can propagate it to the client.  Left untouched when the
            gateway predates those fields or the call failed — callers MUST
            treat a missing ``scope`` as "old gateway, previous behaviour"
            and never infer ``applied: False`` from its absence (place#144).

    Returns:
        List of dicts in the same shape as ES ``hits.hits`` entries, i.e.
        ``{"_id": ..., "_score": ..., "_source": {...}}``, ready for
        ``make_candidate()``.  Returns ``[]`` on any error.
    """
    if not _is_enabled(user, allow_anonymous=allow_anonymous):
        return []

    # Build the gateway request body from the normalised query
    raw = normalised_query.get("raw", {})
    body = {
        "query": normalised_query.get("query_text"),
        "mode": raw.get("mode", "fuzzy"),
        # The gateway's ReconcileRequest takes 1 <= size <= 500 and 422s anything else, which the
        # fail-safe below turns into an empty result: a caller asking for limit=1000 (the documented
        # maximum) got NOTHING from the gateway. Clamp to what it accepts.
        "size": max(1, min(int(normalised_query.get("size") or 50), GATEWAY_MAX_SIZE)),
    }

    # Client-supplied Symphonym query embedding (int8, 128-d, language-conditioned in the browser).
    # Forward it as query_vector and force phonetic mode so the gateway ranks by it directly, skipping
    # its own server-side embed. Harmless on older gateways (they ignore the unknown field).
    embedding = raw.get("embedding")
    _familysearch = str(body["mode"] or "").lower() == "familysearch"
    if _familysearch:
        # A FamilySearch `q` string is parsed by the gateway as lexical syntax. A client embedding
        # must neither turn it into a phonetic search nor be sent: the mode is deliberately non-phonetic.
        embedding = None
        body["mode"] = "familysearch"
        _offset = raw.get("offset")
        if _offset not in (None, "", 0, "0"):
            body["offset"] = max(0, int(_offset))
    if isinstance(embedding, (list, tuple)) and len(embedding) == 128:
        body["query_vector"] = list(embedding)
        body["mode"] = "phonetic"
        # Which Symphonym generation produced these vectors. The gateway honours a client vector
        # ONLY if this names the generation it has loaded; otherwise it discards the vector, logs a
        # warning and embeds server-side — correct results, no offload. That guard exists because a
        # v7 browser encoder against a v8 index produced meaningless cosines with nothing raising
        # anywhere (place#285).
        #
        # It is a property of the shipped assets, not a constant: the browser sends what its own
        # manifest says it holds, so the two can never drift apart in the one direction that
        # matters. Do NOT hardcode it here, and do not "helpfully" default it — an absent field is
        # correctly treated as a mismatch, which is the safe outcome.
        #
        # Check from outside at /api/health -> stores.symphonym: `version` is the server's
        # generation, and client_vectors {accepted, discarded, last_client_model} says whether ours
        # are being used. If `discarded` climbs after a deploy, the offload is off and that counter
        # is the only thing that knows.
        model = raw.get("query_vector_model")
        if isinstance(model, str) and model.strip():
            body["query_vector_model"] = model.strip()

    # Name variants (alt_names, issue #143): alternative spellings for this row, forwarded so the gateway
    # tries them alongside the primary toponym when ranking candidates. Accept a list or ';'-delimited
    # string. Harmless on older gateways that don't yet read the field (they ignore unknown keys).
    variants = raw.get("variants")
    if variants:
        if isinstance(variants, str):
            variants = [v.strip() for v in variants.split(";") if v.strip()]
        variants = [str(v).strip() for v in variants if str(v).strip()]
        if variants:
            body["variants"] = variants
            # Client-computed int8 128-d Symphonym embeddings, one per variant, POSITIONALLY aligned
            # with `variants` — lets the gateway skip the server-side embed. A null entry means "embed
            # this one yourself". Only forwarded when the lengths agree, since a mismatch would
            # silently pair vectors with the wrong spellings.
            vecs = raw.get("variant_vectors")
            if isinstance(vecs, (list, tuple)) and len(vecs) == len(variants):
                body["variant_vectors"] = [
                    list(v) if isinstance(v, (list, tuple)) and len(v) == 128 else None
                    for v in vecs
                ]

    # Country codes – accept list ["US","GB"] or comma-delimited string "US,GB"
    countries = raw.get("countries")
    if countries:
        if isinstance(countries, str):
            countries = [c.strip().upper() for c in countries.split(",") if c.strip()]
        body["ccodes"] = countries

    # Namespace filter (e.g. ["wd", "gn"]). Prefer the caller-computed CRC set: it has the legacy
    # "whg" pseudo-namespace stripped out, which the gateway doesn't know — forwarding it verbatim
    # would narrow the gateway query to an unknown source. Fall back to whatever the client sent.
    ns = namespaces if namespaces else raw.get("namespaces")
    if ns:
        if isinstance(ns, str):
            ns = [n.strip() for n in ns.split(",") if n.strip()]
        elif isinstance(ns, (set, frozenset)):
            ns = sorted(ns)
        body["namespaces"] = list(ns)

    # Feature classes (e.g. ["A", "P"])
    fclasses = normalised_query.get("fclasses") or raw.get("fclasses")
    if fclasses:
        if isinstance(fclasses, str):
            fclasses = [f.strip() for f in fclasses.split(",") if f.strip()]
        body["fclasses"] = fclasses

    # AAT place types (e.g. ["aat:300008347"])
    types = normalised_query.get("types") or raw.get("types")
    if types:
        if isinstance(types, str):
            types = [t.strip() for t in types.split(",") if t.strip()]
        body["types"] = types

    # Spatial: a RADIAL filter goes to the gateway as lat/lng/radius so it can be
    # resolved as an H3 disc — a terms match on the covers already in the index.
    # Converting it to a polygon here (which normalise_query_params does, for the
    # legacy path's benefit) would send it back through Shapely union + polyfill +
    # prepared-geometry for no gain. See place#184.
    lat, lng, radius = (raw.get("lat"), raw.get("lng"), raw.get("radius"))
    if lat is not None and lng is not None and radius:
        body["lat"] = float(lat)
        body["lng"] = float(lng)
        body["radius"] = float(radius)
    else:
        bounds = normalised_query.get("bounds")
        if bounds:
            body["bounds"] = bounds

    # Spatial containment by reference place_ids, with optional mode + relation.
    contained_in = raw.get("contained_in")
    if contained_in:
        if isinstance(contained_in, str):
            contained_in = [c.strip() for c in contained_in.split(",") if c.strip()]
        body["contained_in"] = contained_in
    containment = raw.get("containment")
    if containment in ("fuzzy", "exact"):
        body["containment"] = containment
    relation = raw.get("relation")
    if relation in ("intersects", "within"):
        body["relation"] = relation

    # place#323 — only candidates with an areal geometry. Sent only when true, so the default request
    # body is byte-identical to before. Accepts a bool or true/false-style text (it may arrive via
    # an OpenRefine `whg:area_only` property or a query string).
    if _truthy_flag(raw.get("area_only")):
        body["area_only"] = True

    # place#324 — ISO 639-1 language for the gateway's SERVER-SIDE embedding. Forwarded as given
    # (trimmed): the gateway lowercases, and falls back to "und" for anything malformed, never an
    # error. A client vector, when valid for the gateway's model, still wins there.
    lang = raw.get("lang")
    if isinstance(lang, str) and lang.strip():
        body["lang"] = lang.strip()

    # Temporal range
    start = raw.get("start")
    end = raw.get("end")
    if start is not None:
        body["start_year"] = to_astronomical(int(start))
    if end is not None:
        body["end_year"] = to_astronomical(int(end))
    # With a year window, keep places that carry no dates at all instead of dropping them, and say
    # which bounds the window is tested against — as crc_search does. Until 2026-10-12 neither
    # reached /api/reconcile, so Map your Data's "undated places included" tick only affected the
    # legacy index. Sent only with a window and only when set, so other bodies are unchanged; an
    # older gateway ignores both.
    if start is not None or end is not None:
        if _truthy_flag(raw.get("undated")):
            body["undated"] = True
        mode = raw.get("temporal_mode")
        if mode in ("possibly", "definitely"):
            body["temporal_mode"] = mode

    try:
        url = f"{_gateway_url()}/api/reconcile"
        logger.info("CRC gateway POST %s", url)
        try:
            resp = requests.post(url, json=body, headers=_headers(), timeout=_timeout())
        except requests.ConnectionError as first:
            # Retry ONCE on a dropped connection. A gateway worker that dies mid-flight
            # (2026-08-18: GEOS segfaults under concurrent containment) drops every
            # request it was holding, and the fail-safe below turns that into an empty
            # result — so the row records "no match" and the user is told nothing. The
            # supervisor has already replaced the worker by the time we get here, so a
            # single retry lands on a live one. Safe to repeat: a reconcile search is a
            # read. NOT retried on timeout — that request may still be running, and
            # repeating it would double the load that caused it.
            logger.warning("CRC gateway connection dropped (%s) — retrying once", first)
            resp = requests.post(url, json=body, headers=_headers(), timeout=_timeout())
        logger.info("CRC gateway /api/reconcile response: %s", resp.status_code)
        resp.raise_for_status()
        data = resp.json()
    # On every failure path record the reason in `meta`. The caller needs to tell "the gateway had
    # nothing to say about scope" (older gateway → keep previous behaviour) apart from "the gateway
    # never answered", because with an active scope it suppresses the legacy hits and would otherwise
    # return an unexplained empty result. See place#144.
    except requests.Timeout:
        logger.warning("CRC gateway timeout after %ss", _timeout())
        if meta is not None:
            meta["error"] = "timeout"
        return []
    except requests.ConnectionError as e:
        logger.warning("CRC gateway connection error: %s", e)
        if meta is not None:
            meta["error"] = "connection"
        return []
    except requests.HTTPError as e:
        logger.warning("CRC gateway HTTP error: %s", e)
        if meta is not None:
            meta["error"] = "http"
        return []
    except Exception as e:
        logger.warning("CRC gateway unexpected error: %s", e)
        if meta is not None:
            meta["error"] = "unexpected"
        return []

    # Response-level metadata (place#144). `scope` is present only when the query carried
    # contained_in/bounds; `variants_used` echoes the alt_names actually queried after dedupe and
    # the gateway's 10-form cap. Both are absent on gateways predating the change — we simply leave
    # `meta` unset in that case so the caller keeps the previous behaviour.
    if meta is not None and isinstance(data, dict):
        if data.get("scope") is not None:
            meta["scope"] = data["scope"]
        if data.get("variants_used") is not None:
            meta["variants_used"] = data["variants_used"]
        # Name forms the gateway derived ITSELF (de-bracketing, place#199), as opposed to the ones
        # we asked for in `variants`. Deliberately distinct from `variants_used` so a caller can see
        # what was tried on its behalf without confusing it with what it requested.
        if data.get("derived_forms") is not None:
            meta["derived_forms"] = data["derived_forms"]
        # Source namespaces echoed by the gateway (place#157). `namespaces` is the
        # set actually present in the hits; `namespaces_searched` is the request's
        # positive scope — echoed on EVERY return path including the empty ones,
        # which is precisely the case deriving namespaces from result ids cannot
        # reach (a source searched that contributed nothing still has terms the
        # consumer should see). `[]` for `namespaces_searched` means unrestricted.
        # Both absent on a gateway predating the change; the caller then falls
        # back to id-derivation.
        if data.get("namespaces") is not None:
            meta["namespaces"] = data["namespaces"]
        if data.get("namespaces_searched") is not None:
            meta["namespaces_searched"] = data["namespaces_searched"]
        # The exclusion the gateway actually applied (place#294): `["gb"]` by default, `[]` when
        # an explicit `namespaces` scope overrode it. Nothing else in the response says a source
        # was consulted-and-suppressed rather than searched-and-empty. Absent on an older gateway.
        if data.get("namespaces_excluded") is not None:
            meta["namespaces_excluded"] = data["namespaces_excluded"]
        # How the gateway read a `mode: "familysearch"` q string: the parsed clauses, what was ignored or
        # could not be honoured, and `phonetic: false`. Present only for that mode.
        if data.get("familysearch") is not None:
            meta["familysearch"] = data["familysearch"]

    return _adapt_hits(data)


# Fields of the gateway's /api/genealogy/place request that a caller may set. Anything else is dropped
# rather than forwarded, so this proxy cannot be used to reach gateway parameters it does not document.
GENEALOGY_FIELDS = ("service", "place", "places", "form", "order", "separator", "mode", "size",
                    "country_hint", "start_year", "end_year", "relax", "parse_only", "namespaces")


def crc_genealogy(payload: dict, user=None) -> tuple[int, dict]:
    """POST the allow-listed fields of ``payload`` to the gateway's ``/api/genealogy/place``.

    Returns ``(status, body)``. The gateway's own 422s (bad service, too many places) come back
    unchanged so the caller sees the real reason; a gateway that is down or unreachable is 502/504 with
    a plain message, never an empty 200 that would look like "no match".
    """
    if not _is_enabled(user):
        return 503, {"error": _disabled_reason()}
    body = {k: payload[k] for k in GENEALOGY_FIELDS if k in payload}
    for k in ("start_year", "end_year"):
        if isinstance(body.get(k), int):
            body[k] = to_astronomical(body[k])
    url = f"{_gateway_url()}/api/genealogy/place"
    try:
        resp = requests.post(url, json=body, headers=_headers(), timeout=max(_timeout(), 30))
    except requests.Timeout:
        logger.warning("CRC gateway genealogy timeout")
        return 504, {"error": "The gazetteer service timed out. Retry, or send fewer places."}
    except requests.RequestException as e:
        logger.warning("CRC gateway genealogy error: %s", e)
        return 502, {"error": "The gazetteer service is temporarily unavailable."}
    try:
        data = resp.json()
    except ValueError:
        data = {"error": "unreadable gateway response"}
    if resp.status_code >= 500:
        logger.warning("CRC gateway genealogy HTTP %s", resp.status_code)
        return 502, {"error": "The gazetteer service is temporarily unavailable."}
    return resp.status_code, data


def crc_genealogy_services(user=None) -> tuple[int, dict]:
    """The gateway's genealogy service profiles (documented vs assumed)."""
    if not _is_enabled(user):
        return 503, {"error": _disabled_reason()}
    try:
        resp = requests.get(f"{_gateway_url()}/api/genealogy/services", headers=_headers(), timeout=_timeout())
        resp.raise_for_status()
        return 200, resp.json()
    except requests.RequestException as e:
        logger.warning("CRC gateway genealogy/services error: %s", e)
        return 502, {"error": "The gazetteer service is temporarily unavailable."}


def crc_fetch_places(place_ids: list[str], user=None,
                     allow_anonymous: bool = False,
                     meta: dict | None = None) -> dict[str, dict]:
    """
    Fetch full place data from the CRC gateway by namespaced IDs.

    Calls ``POST /api/places`` with body ``{"ids": [...]}``.

    Args:
        place_ids: List of namespaced CRC place IDs, e.g. ``["gn:745044", "tgn:7010731"]``.
        user: Django User instance.
        allow_anonymous: Serve the request even when ``user`` is anonymous.
            Set ONLY by persistent-identifier resolution — see ``_is_enabled``.
        meta: Optional dict, populated in place. On any gateway failure this
            records ``meta["error"]`` as ``timeout`` / ``connection`` / ``http`` /
            ``unexpected``, and ``meta["disabled"] = True`` when the gateway was
            never called at all, with ``meta["disabled_reason"]`` saying why
            (``_disabled_reason``).

    Returns:
        Dict mapping each place_id to its data dict (with keys like
        ``title``, ``names``, ``ccodes``, ``geometries``, etc.).
        Missing/errored IDs are omitted.  Returns ``{}`` on any error.

    🛑 An empty return is AMBIGUOUS and callers must not read it as "absent".
    It means any of: the id does not exist, the gateway timed out, the gateway
    refused, or the gateway was never asked. Only ``meta`` distinguishes them —
    without it, a transient upstream failure is indistinguishable from a
    definitive "no such record", which is how ``/entity/`` came to answer 404
    under load (place#272). The reconcile path learned this the same way
    (place#262); this is the same contract on the fetch path.
    """
    if not _is_enabled(user, allow_anonymous=allow_anonymous):
        if meta is not None:
            meta["disabled"] = True
            meta["disabled_reason"] = _disabled_reason()
        return {}

    if not place_ids:
        return {}

    try:
        url = f"{_gateway_url()}/api/places"
        logger.info("CRC gateway GET %s  ids=%s", url, place_ids)
        resp = requests.post(
            url,
            json={"ids": place_ids},
            headers=_headers(),
            timeout=_timeout(),
        )
        logger.info("CRC gateway /api/places response: %s", resp.status_code)
        resp.raise_for_status()
        data = resp.json()
    except requests.Timeout:
        logger.warning("CRC gateway /api/places timeout after %ss", _timeout())
        if meta is not None:
            meta["error"] = "timeout"
        return {}
    except requests.ConnectionError as e:
        logger.warning("CRC gateway /api/places connection error: %s", e)
        if meta is not None:
            meta["error"] = "connection"
        return {}
    except requests.HTTPError as e:
        logger.warning("CRC gateway /api/places HTTP error: %s — extend unavailable for CRC entities", e)
        if meta is not None:
            meta["error"] = "http"
        return {}
    except Exception as e:
        logger.warning("CRC gateway /api/places unexpected error: %s", e)
        if meta is not None:
            meta["error"] = "unexpected"
        return {}

    # Expected response: {"places": [{"place_id": "gn:745044", "title": ..., ...}, ...]}
    result = {}
    for place in data.get("places", data.get("hits", [])):
        pid = str(place.get("place_id", ""))
        if pid:
            result[pid] = historical_record(place)

    return result


def crc_extend(entity_ids: list[str], properties: list, user=None, allow_anonymous: bool = False) -> dict:
    """
    Call the CRC gateway ``POST /api/extend`` endpoint for data extension.

    Forwards an OpenRefine-style extend request for CRC-sourced place records
    (namespaced IDs like ``"place:wd:Q16202"``) to the gateway, which looks up
    records and extracts the requested properties.

    Args:
        entity_ids: Full entity IDs including the type prefix,
            e.g. ``["place:wd:Q16202", "place:gn:745044"]``.
        properties: Property list in OpenRefine extend format,
            e.g. ``[{"id": "whg:geometry_geojson"}, {"id": "whg:names_canonical"}]``.
        user: Django User instance (for access check).

    Returns:
        Dict mapping entity_id → property values dict, e.g.::

            {
                "place:wd:Q16202": {
                    "whg:geometry_geojson": [{"str": "..."}],
                    "whg:names_canonical": [{"str": "Istanbul"}]
                }
            }

        Returns ``{}`` on any error.
    """
    if not _is_enabled(user, allow_anonymous=allow_anonymous):
        return {}

    if not entity_ids:
        return {}

    body = {
        "ids": entity_ids,
        "properties": properties,
    }

    try:
        url = f"{_gateway_url()}/api/extend"
        logger.info("CRC gateway POST %s  ids=%s", url, entity_ids)
        resp = requests.post(
            url,
            json=body,
            headers=_headers(),
            timeout=_timeout(),
        )
        logger.info("CRC gateway /api/extend response: %s", resp.status_code)
        resp.raise_for_status()
        data = resp.json()
    except requests.Timeout:
        logger.warning("CRC gateway /api/extend timeout after %ss", _timeout())
        return {}
    except requests.ConnectionError as e:
        logger.warning("CRC gateway /api/extend connection error: %s", e)
        return {}
    except requests.HTTPError as e:
        logger.warning("CRC gateway /api/extend HTTP error: %s", e)
        return {}
    except Exception as e:
        logger.warning("CRC gateway /api/extend unexpected error: %s", e)
        return {}

    return data.get("rows", {})


def crc_suggest_search(prefix: str, mode: str = "starts", limit: int = 10, user=None,
                       namespaces: set[str] | None = None,
                       ccodes: list[str] | None = None,
                       fclasses: list[str] | None = None,
                       types: list[str] | None = None) -> list[dict]:
    """
    Call the CRC gateway for suggest/typeahead results.

    Uses the same ``/api/reconcile`` endpoint with a small size.

    Args:
        prefix: The search prefix text.
        mode: Search mode (``"starts"`` or ``"fuzzy"``).
        limit: Maximum number of results.
        user: Django User instance.
        namespaces: Optional set of CRC namespace codes to filter by.
        ccodes: Optional list of ISO country codes to filter by.
        fclasses: Optional list of GeoNames feature classes to filter by.
        types: Optional list of AAT type identifiers to filter by.

    Returns:
        List of adapted ES-style hit dicts.
    """
    if not _is_enabled(user):
        return []

    body = {
        "query": prefix,
        "mode": mode,
        "size": limit,
    }

    # Namespace filter (e.g. ["gn", "tgn"])
    if namespaces:
        body["namespaces"] = sorted(namespaces)

    # Country codes (e.g. ["US", "GB"])
    if ccodes:
        body["ccodes"] = ccodes

    # Feature classes (e.g. ["A", "P"])
    if fclasses:
        body["fclasses"] = fclasses

    # AAT place types (e.g. ["aat:300008347"])
    if types:
        body["types"] = types

    try:
        url = f"{_gateway_url()}/api/reconcile"
        logger.info("CRC gateway suggest POST %s", url)
        resp = requests.post(
            url,
            json=body,
            headers=_headers(),
            timeout=_timeout(),
        )
        logger.info("CRC gateway suggest response: %s", resp.status_code)
        resp.raise_for_status()
        data = resp.json()
    except Exception as e:
        logger.warning("CRC gateway suggest error: %s", e)
        return []

    return _adapt_hits(data)


# ---------------------------------------------------------------------------
# Adapter: CRC response → legacy ES hit shape
# ---------------------------------------------------------------------------

def _adapt_hits(data: dict) -> list[dict]:
    """
    Convert the CRC gateway response into a list of dicts that look like
    Elasticsearch ``hits.hits[]`` entries, so ``make_candidate()`` can
    process them without changes.

    Legacy hit shape::

        {
            "_id": "...",
            "_score": 87.0,
            "_source": {
                "place_id": 12345,          # int for legacy, str for CRC
                "title": "Istanbul",
                "names": [{"toponym": "Constantinople"}, ...],
                "searchy": ["constantinople", ...],
                "ccodes": ["TR"],
                "whg_id": ...,              # absent for CRC hits
                "geoms": [{"location": {"type": "Point", "coordinates": [...]}}],
            }
        }
    """
    hits = data.get("hits", [])
    adapted = []

    for hit in hits:
        place_id = hit.get("place_id", "")
        title = hit.get("title", "")
        names_raw = hit.get("names", [])
        ccodes = hit.get("ccodes", [])
        score = hit.get("score", 0)
        geometries = hit.get("geometries", [])

        # Build names in legacy format
        names = [{"toponym": n.get("label", "")} for n in names_raw if n.get("label")]

        # Build searchy (lowercased name list for text matching)
        searchy = list({n.get("label", "").lower() for n in names_raw if n.get("label")})
        if title and title.lower() not in searchy:
            searchy.append(title.lower())

        # Build geoms in legacy format — prefer full geometries,
        # fall back to repr_point.  The gateway may return any of:
        #   • {type, coordinates}  — full GeoJSON geometry
        #   • {location: {type, coordinates}}  — ES-style wrapper
        #   • {repr_point: [lon, lat]}  — centroid only
        geoms = []
        for g in geometries:
            if isinstance(g, dict):
                entry = {}
                # Full GeoJSON geometry object
                if g.get("type") and g.get("coordinates"):
                    entry["location"] = {"type": g["type"], "coordinates": g["coordinates"]}
                # ES-style wrapper
                elif isinstance(g.get("location"), dict):
                    loc = g["location"]
                    if loc.get("type") and loc.get("coordinates"):
                        entry["location"] = loc
                # Preserve the indexed representative point ALWAYS (not only when a full geometry is
                # absent) — it's the authoritative point for the place; the polygon isn't a substitute.
                rp = g.get("repr_point")
                if rp and len(rp) == 2:
                    entry["repr_point"] = rp
                    entry.setdefault("location", {"type": "Point", "coordinates": rp})
                if entry:
                    geoms.append(entry)

        # Fall back to top-level repr_point when no full geometries exist
        if not geoms:
            rp = hit.get("repr_point")
            if rp and len(rp) == 2:
                geoms.append({
                    "location": {
                        "type": "Point",
                        "coordinates": rp,
                    }
                })

        adapted.append({
            "_id": f"crc_{place_id}",
            "_score": score,
            # The gateway's ABSOLUTE match quality (0-100), distinct from `_score`, which is
            # relative to the best candidate in this response and so is ~100 whether the match is
            # perfect or garbage. Kept out of `_source` deliberately: it describes this QUERY's fit,
            # not a property of the place. None on gateways predating it, and null outside
            # fuzzy/phonetic modes — never defaulted to 0, which a consumer would read as
            # "measured, and terrible". See place#206.
            "_confidence": hit.get("confidence"),
            "_source": {
                "place_id": place_id,  # Namespaced, e.g. "gn:745044"
                # The source namespace, read off the id. The embargo filters in api/reconcile.py
                # (place#218) test `_source.namespace`; a gateway hit carried none, so for every
                # gateway hit they compared None against the hidden set and kept it. The hit-level
                # filter is the ONLY exclusion for a caller who asked for all sources.
                "namespace": str(place_id).split(":", 1)[0] if ":" in str(place_id) else None,
                "title": title,
                "names": names,
                "searchy": searchy,
                "ccodes": ccodes,
                "geoms": geoms,
                # True iff the place has a full polygon geometry (usable as a contained_in
                # region). The gateway flags this per geometry; surface it for the candidate.
                "has_geom": any(isinstance(g, dict) and g.get("has_geom") for g in geometries),
                # Forward the gateway's authority/Wikipedia links so make_candidate can surface
                # Wikipedia enrichment for Wikidata-backed candidates (previously dropped here).
                "links": hit.get("links", []) or [],
                # The place's own AAT types, so a client can enrich with what the record IS
                # rather than the protocol's entity type ("Place"). Dropped here previously,
                # which left every gateway candidate typeless. See place#184.
                "types": hit.get("types", []) or [],
                "aat_ids": hit.get("aat_ids", []) or [],
                # Mark as CRC-sourced so make_candidate can optionally tag it
                "_crc_source": True,
            },
        })

    return adapted


# ---------------------------------------------------------------------------
# Hard-link forwarding to the gateway (Master Plan §2a)
# ---------------------------------------------------------------------------
#
# When a contributor creates / revokes an attestation in this Django app,
# the row is forwarded to the gateway's /api/links endpoint so the Pitt
# SQLite hard-link overlay stays in sync without waiting for the next
# Batch 12 contributor_replay run. Forwarding is best-effort: a failure
# logs a warning and is reconciled by the next batch run (the SQLite
# is rebuildable from DO PG at any time).


def _link_writes_allowed() -> bool:
    """Only the production context may write to the gateway's hard-link overlay.

    Dev and local share ``CRC_GATEWAY_URL`` with production, so a link made on dev would
    land in the live overlay under a user id that does not exist there (place#334, N3).
    Same context test as ``ES_READ_ONLY`` in settings.py.
    """
    if settings.ENV_CONTEXT == "whgazetteer-org":
        return True
    logger.info("hard-link write to the gateway skipped (context %r is not production)",
                settings.ENV_CONTEXT)
    return False


def crc_post_link(payload: dict) -> bool:
    """POST a single hard-link assertion to the gateway.

    Payload shape (matches ``processing/staging_contract.HARD_LINK_REQUIRED_FIELDS``)::

        {
          "place_a":         "<ns>:<id>",     # canonical-ordered: place_a < place_b
          "place_b":         "<ns>:<id>",
          "relation_type":   "sameAs"|"exactMatch"|"closeMatch"|"distinct",
          "source_category": "contributor",
          "source_id":       "contributor:<user_id>[:legacy_v3_2]",
          "asserted_at":     "<ISO 8601>"|null,
          "justification":   "..."|null
        }

    Returns ``True`` on a 2xx response; ``False`` on any error (logged).
    Always returns ``False`` when no gateway is configured — the next
    Batch 12 run will pick the row up.
    """
    if not getattr(settings, "CRC_GATEWAY_URL", "") or not _link_writes_allowed():
        return False
    try:
        url = f"{_gateway_url()}/api/links"
        resp = requests.post(
            url, json=payload, headers=_headers(), timeout=_timeout(),
        )
        if 200 <= resp.status_code < 300:
            return True
        logger.warning("CRC gateway POST /api/links %s: %s",
                       resp.status_code, resp.text[:200])
        return False
    except (requests.Timeout, requests.ConnectionError) as exc:
        logger.warning("CRC gateway POST /api/links network error: %s", exc)
    except Exception as exc:  # pragma: no cover — defensive
        logger.warning("CRC gateway POST /api/links unexpected: %s", exc)
    return False


def crc_delete_link(payload: dict) -> bool:
    """DELETE a single hard-link assertion on the gateway.

    Payload identifies the assertion by the ``UNIQUE`` overlay key
    ``(place_a, place_b, relation_type, source_id)``::

        {
          "place_a":       "<ns>:<id>",
          "place_b":       "<ns>:<id>",
          "relation_type": "...",
          "source_id":     "contributor:<user_id>[:legacy_v3_2]"
        }

    Returns ``True`` on 2xx; ``False`` otherwise. Reconciled by the next
    Batch 12 run on failure.
    """
    if not getattr(settings, "CRC_GATEWAY_URL", "") or not _link_writes_allowed():
        return False
    try:
        url = f"{_gateway_url()}/api/links"
        # The gateway accepts identification via JSON body on DELETE so we
        # don't have to URL-encode 4 fields.
        resp = requests.request(
            "DELETE", url, json=payload, headers=_headers(),
            timeout=_timeout(),
        )
        if 200 <= resp.status_code < 300:
            return True
        logger.warning("CRC gateway DELETE /api/links %s: %s",
                       resp.status_code, resp.text[:200])
        return False
    except (requests.Timeout, requests.ConnectionError) as exc:
        logger.warning("CRC gateway DELETE /api/links network error: %s", exc)
    except Exception as exc:  # pragma: no cover
        logger.warning("CRC gateway DELETE /api/links unexpected: %s", exc)
    return False
