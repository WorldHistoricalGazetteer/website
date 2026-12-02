"""``/entity/locus:<PID>`` — dereferencing a locus (place#172, place#325 Stage 4).

DIRECTION CHANGED 2026-12-02 (place#365, supersedes place#172): this route and
the registry behind it are proposed for retirement in favour of loci held on
Wikidata (`/wikidata/Q<id>`), and `whg_id` links are short-term only. The
permanence wording in the responses below has NOT yet been revised; do not turn
the release switch on without revisiting it.

Routed in ``api/urls_root.py`` AHEAD of the generic ``entity/<entity_id>/``
patterns, so ``place:`` (and every other object type in ``TYPE_MAP``) is
served exactly as before; this module never sees them.

Unless the v4 release switch is on (``V4_LANDING_ENABLED``),
``locus_entity`` hands the request to
the generic entity views, which answered it before this route existed (anonymous
401, signed-in 404, HEAD as GET): v4 changes nothing public until release. When
it is on, the route is beta-gated like the
locus page: an anonymous browser is sent to sign in and back, an anonymous
machine client gets 401 JSON, a signed-in user without beta access gets 404.
Public (anonymous) dereference is the release's business, with place#271; the
exception is a LEGACY whg_id (frozen locus), open to everyone when the switch is
on because ``/places/<whg_id>/portal/`` redirects there (ruling 2026-10-21).

Content negotiation on ``Accept``:

* ``text/html``: the locus page for the stored recipe, at this URI;
* ``application/ld+json`` / ``application/json`` (and ``*/*`` or nothing):
  the JSON representation below. ``/entity/locus:<PID>/api`` forces it.

What a dereference does with the identifier:

* a recipe PID (``XXXX-XXXX-XXXX``, case-insensitive, hyphens optional, I/L/O
  read as 1/1/0): 400 when the shape or check digit is wrong (a typo is a hard
  error, never a different real locus); 404 when well-formed but never minted.
  A PID is a hash of the recipe, so an unminted PID cannot be minted here:
  minting is the explicit, confirmed act on ``/atlas/locus/?r=<token>``;
* a legacy ``whg_id`` (``1[0-9]{7}``): minted on first dereference from the
  ``LegacyUnionRecord`` snapshot as a FROZEN locus (no recipe; its captured
  membership), per place#172; 404 when the snapshot has no such id. A NEW row
  is charged to the caller (``LegacyLocusRowThrottle``: per IP signed out, per
  user signed in; ``registry.LEGACY_NEW_ROWS_PER_HOUR``); over budget it is 429
  with Retry-After and nothing is written. Existing rows are served freely.

Tombstones (place#308) and take-down (rulings 2026-10-21): a withdrawn locus,
and one redacted by staff (active or withdrawn), still answers 200 at its URI
in every representation, with ``X-WHG-Locus-Status: withdrawn`` (or
``redacted``), and shows ONLY its PID, status, withdrawal reason and dates:
no recipe, no token, no recipe page link, no ``current``, no captured
membership, no minter. It is not re-run. The canonical bytes stay in the
registry (the PID is their hash) and are never displayed. A redaction's
reason is staff-only and is not shown.

The JSON representation is honest about what the server can and cannot say.
The retrieval half of a recipe runs here (the same gateway call the page
makes), so ``current.candidates`` is the recipe's current retrieval and
``current.recipe_members`` says which of the recipe's members survive in it.
The CLUSTERING half runs here too, with ``search.clustering`` (SG ruling
2026-10-21), the Python twin of the browser's ``clustering.js`` +
``locus_resolve.js`` held equal to them by ``search.tests_cluster_parity``, so
``current.cluster_members`` is the selected cluster's membership and
``current.cluster`` says how it was selected (the fixed plurality / nearest-
centroid / first-member contract of place#172). ``current.note`` says so.
"""
from __future__ import annotations

import json
import logging
import time

from django.contrib.auth.views import redirect_to_login
from django.http import Http404, HttpResponse, JsonResponse
from django.utils import timezone
from django.views.decorators.http import require_GET
from rest_framework.throttling import SimpleRateThrottle

from api.views_context import whg_context_url
from places import locus_registry as registry
from search.views_locus import entry_context, render_locus_page

logger = logging.getLogger(__name__)

# Server-side clustering budget (place#325 review #2): the Python clusterer is O(n^2) in
# hits (measured 0.15 s / 100, 2.35 s / 400, 14.9 s / 1000) and a recipe's size may be
# 10000. Above CLUSTER_MAX_HITS it is not run; under it, it is aborted once
# CLUSTER_TIME_BUDGET_S of wall clock have passed. Either way `current.cluster` says
# "skipped" and why (never a 500); the HTML page still clusters in the browser.
CLUSTER_MAX_HITS = 500
CLUSTER_TIME_BUDGET_S = 3.0
# JSON dereference of a live recipe locus (a gateway retrieval + server clustering):
# at most N per WINDOW seconds per signed-in user (or per IP). Generous for a person
# or a polite harvester; the HTML page (no server-side work) is not counted.
JSON_DEREFERENCE_RATE = (30, 60)

HTML = "text/html"
JSONLD = "application/ld+json"
JSON = "application/json"
OFFERED = (JSONLD, JSON, HTML)   # tie order: a wildcard-only client gets JSON-LD

# The @context is WHG's minimal provisional context, served at /ns/whg-context.jsonld
# (api.views_context; ruling 2026-10-21). It replaced a placeholder ``@vocab``
# (https://whgazetteer.org/ns/locus#) that resolved nowhere and mapped ``pid`` to
# ``@id``, which collides with the document's own ``@id`` (invalid JSON-LD).

MEMBERSHIP_STATEMENT = (
    "This identifier names a recipe, not a set of records. The recipe is re-run against the "
    "index on every dereference, so what it returns changes as data is added, corrected, "
    "relicensed or withdrawn; WHG will not adjust a recipe to keep its answer stable (place#172)."
)
FROZEN_STATEMENT = (
    "This is a legacy WHG identifier admitted as a frozen locus: it carries no recipe and "
    "resolves to the membership captured from the retired union index, marked as such. No new "
    "frozen loci are created."
)
CLUSTER_NOTE = (
    "cluster_members is the membership of the cluster the recipe selects in its current retrieval, "
    "computed server-side by search.clustering, the Python twin of the browser's clustering.js + "
    "locus_resolve.js (parity-tested); `cluster` says how it was selected (place#172: the cluster "
    "holding the plurality of surviving recipe members; a tie goes to the nearest centroid, else "
    "the code-point-smallest member). It is null when no recipe member survives in the retrieval, "
    "or when server-side clustering was skipped (`cluster.skipped`: too_many_hits or time_budget)."
)


# ---------------------------------------------------------------- negotiation

def _accept_choice(accept_header: str, force_json: bool = False) -> str:
    """The best of ``OFFERED`` for an Accept header; JSON-LD when nothing is
    preferred (``*/*``, absent, or nothing offered matches). q-values
    honoured; at equal q the more specific range wins, then the client's own
    listing order, then OFFERED order (``text/html, */*`` is HTML;
    ``application/json;q=0.9, text/html;q=0.8`` is JSON; bare ``*/*`` is JSON-LD)."""
    if force_json:
        return JSONLD
    best_key, best = None, JSONLD
    for i, part in enumerate((accept_header or "").split(",")):
        bits = [b.strip() for b in part.split(";") if b.strip()]
        if not bits:
            continue
        mtype, q = bits[0].lower(), 1.0
        for p in bits[1:]:
            if p.startswith("q="):
                try:
                    q = float(p[2:])
                except ValueError:
                    q = 0.0
        if q <= 0:
            continue
        for rank, offered in enumerate(OFFERED):
            if mtype == offered:
                specificity = 2
            elif mtype == offered.split("/")[0] + "/*":
                specificity = 1
            elif mtype == "*/*":
                specificity = 0
            else:
                continue
            key = (q, specificity, -i, -rank)
            if best_key is None or key > best_key:
                best_key, best = key, offered
    return best


def _wants_html(request, force_json: bool) -> bool:
    return _accept_choice(request.META.get("HTTP_ACCEPT", ""), force_json) == HTML


def _json(data, status=200, media=JSONLD):
    body = json.dumps(data, ensure_ascii=False, indent=2, default=str)
    resp = HttpResponse(body, content_type=f"{media}; charset=utf-8", status=status)
    resp["Vary"] = "Accept"
    return resp


# ---------------------------------------------------------------- representations

def _legacy_members(entry, user) -> dict:
    """The frozen membership, filtered by what ``user`` may see today. A member
    whose dataset is withheld, or that no longer exists, is counted, not named
    (place#172: withheld records are a count and a reason)."""
    from api.dataset_access import visible_places_q
    from places.models import Place
    snap = registry.entry_legacy(entry) or {}
    place_ids = [int(p) for p in snap.get("place_ids") or []]
    titles = list(snap.get("titles") or [])
    visible = {}
    if place_ids:
        rows = (Place.objects.filter(pk__in=place_ids).filter(visible_places_q(user))
                .values_list("id", "dataset__id", "src_id", "title"))
        visible = {pk: (ds, src, title) for pk, ds, src, title in rows}
    members, withheld = [], 0
    for i, pk in enumerate(place_ids):
        if pk in visible:
            ds, src, title = visible[pk]
            members.append({
                "place_id": f"whg:{ds}:{src}",
                "places_id": pk,
                "title": title or (titles[i] if i < len(titles) else ""),
                "captured_title": titles[i] if i < len(titles) else "",
                "record": f"/atlas/place/{pk}/",
                "entity": f"/entity/place:whg:{ds}:{src}/",
            })
        else:
            withheld += 1
    return {
        "frozen": True,
        "statement": FROZEN_STATEMENT,
        "captured_count": len(place_ids),
        "members": members,
        "withheld": {"count": withheld,
                     "reason": "not visible to this account, or no longer held"} if withheld else None,
    }


def _current(recipe, user) -> dict:
    """Re-run the recipe's RETRIEVAL now (the same gateway call the page makes)
    and report it honestly; never the cluster (see module docstring)."""
    from search.locus import retrieval_round_trips, search_options_for_retrieval
    from search.views import _gateway_search_response
    resolved_at = timezone.now().isoformat()
    options = search_options_for_retrieval(recipe["retrieval"])
    resp = _gateway_search_response(options, user)
    out = {"frozen": False, "statement": MEMBERSHIP_STATEMENT, "resolved_at": resolved_at,
           "cluster_members": None, "note": CLUSTER_NOTE}
    try:
        data = json.loads(resp.content)
    except ValueError:
        data = {}
    if resp.status_code != 200:
        out["error"] = {"status": resp.status_code, "detail": data.get("error") or data.get("detail") or "gateway"}
        return out
    if data.get("timeout"):
        out["error"] = {"status": 504, "detail": "the gateway took too long for this retrieval"}
        return out
    drift = retrieval_round_trips(recipe, data.get("request") or {})
    if drift is not None:
        logger.error("locus dereference: %s", drift)
        out["error"] = {"status": 500, "detail": "resolver could not reproduce the recipe's retrieval: " + drift}
        return out
    hits = data.get("hits") or []
    ids = []
    for h in hits:
        pid = str((h or {}).get("place_id") or "")
        if pid:
            ns, _, local = pid.partition(":")
            ids.append(ns.lower() + ":" + local if local else pid)
    present = [m for m in recipe["members"] if m in set(ids)]
    out.update({
        "candidates": ids,
        "candidate_total": data.get("total"),
        "recipe_members": {"present": present,
                           "absent": [m for m in recipe["members"] if m not in set(present)]},
        "withheld": data.get("withheld"),
    })
    # The clustering half (search.clustering, parity-tested twin of clustering.js +
    # locus_resolve.js): the recipe's LITERAL parameters, THIS response's stoplist
    # (place#325 ruling 3), over the withheld-filtered hits the page would cluster.
    from search.clustering import ClusterBudgetExceeded, resolve_recipe, selection_summary
    if len(hits) > CLUSTER_MAX_HITS:
        out["cluster"] = {"skipped": "too_many_hits", "hits": len(hits), "cap": CLUSTER_MAX_HITS}
        return out
    try:
        summary = selection_summary(resolve_recipe(recipe, data,
                                                   deadline=time.monotonic() + CLUSTER_TIME_BUDGET_S))
    except ClusterBudgetExceeded:
        logger.warning("locus dereference: server-side clustering over %s s budget (%d hits)",
                       CLUSTER_TIME_BUDGET_S, len(hits))
        out["cluster"] = {"skipped": "time_budget", "budget_s": CLUSTER_TIME_BUDGET_S, "hits": len(hits)}
        return out
    except Exception:  # noqa: BLE001 — a malformed hit must not take the document down
        logger.exception("locus dereference: server-side clustering failed")
        out["cluster"] = {"error": "server-side clustering failed; the HTML representation still computes it"}
        return out
    out["cluster_members"] = summary.pop("cluster_members")
    out["cluster"] = summary
    return out


SUPPRESSED_STATEMENT = (
    "This locus has been withdrawn or redacted. Its identifier stays in the registry and is never "
    "reused, but its recipe is no longer shown or re-run."
)


def suppressed_document(entry, ctx, request) -> dict:
    """A withdrawn or redacted locus: PID, status, reason, dates; nothing else.
    Built from an allow-list, so a field added to the full document later
    cannot leak into a tombstone by default."""
    doc = {
        "@context": whg_context_url(request),
        "@id": ctx["url"],
        "@type": "Locus",
        "pid": entry.pid,
        "status": entry.status,
        "minted": {"at": entry.minted_at.isoformat()},
        "statement": SUPPRESSED_STATEMENT,
    }
    if entry.is_withdrawn:
        doc["withdrawn"] = {"at": entry.withdrawn_at.isoformat() if entry.withdrawn_at else None,
                            "reason": entry.withdrawn_reason}
    if entry.is_redacted:
        doc["redacted"] = {"at": entry.redacted_at.isoformat()}   # the reason is staff-only
    return doc


def status_header(entry) -> str | None:
    """``X-WHG-Locus-Status``: withdrawn wins over redacted; None when neither."""
    return entry.serving_status


def locus_document(request, entry, resolve: bool = True) -> dict:
    """The JSON(-LD) representation of a registry entry."""
    ctx = entry_context(entry, request)
    if entry.is_suppressed:
        return suppressed_document(entry, ctx, request)
    doc = {
        "@context": whg_context_url(request),
        "@id": ctx["url"],
        "@type": "Locus",
        "pid": entry.pid,
        "kind": entry.kind,
        "status": entry.status,
        "minted": {"at": entry.minted_at.isoformat(), "by": ctx["minted_by"] or None, "via": entry.minted_via},
        "promise": {
            "identifier": "never reused for a different recipe and never withdrawn from the registry",
            "membership": "not stable: the recipe is re-run on every visit" if entry.kind == entry.KIND_RECIPE
                          else "frozen: captured from the legacy union index; carries no recipe",
            "recipe": "public, carried in full in this document" if entry.kind == entry.KIND_RECIPE else None,
        },
    }
    if entry.kind == entry.KIND_RECIPE:
        recipe = registry.entry_recipe(entry)
        doc["recipe"] = recipe
        doc["recipe_token"] = entry.token
        doc["recipe_page"] = request.build_absolute_uri(f"/atlas/locus/?r={entry.token}")
        if not resolve:
            doc["current"] = {"frozen": False, "statement": MEMBERSHIP_STATEMENT, "resolved": False,
                              "note": "not resolved"}
        elif recipe is not None:
            doc["current"] = _current(recipe, request.user)
    else:
        snap = registry.entry_legacy(entry) or {}
        doc["legacy"] = {"whg_id": snap.get("whg_id"), "captured_count": len(snap.get("place_ids") or [])}
        doc["current"] = _legacy_members(entry, request.user)
    return doc


# ---------------------------------------------------------------- the view

def _gate(request, html: bool, pid: str = ""):
    if not registry.minting_enabled():
        raise Http404()
    # A LEGACY whg_id (frozen locus) dereferences for everyone once the switch is on:
    # /places/<whg_id>/portal/ redirects there publicly (ruling 2026-10-21), and its
    # members are filtered by the viewer's visibility rule. Recipe loci stay beta.
    from places.locus_recipe import is_legacy_locus_id
    if is_legacy_locus_id(pid or ""):
        return None
    if not request.user.is_authenticated:
        if html:
            return redirect_to_login(request.get_full_path())
        resp = _json({"error": "authentication required",
                      "detail": "locus dereference is beta-only until the v4 release"}, status=401, media=JSON)
        resp["WWW-Authenticate"] = 'Session realm="whg beta"'
        return resp
    if not request.user.can_access_beta:
        raise Http404()
    return None


def locus_entity(request, pid, force_json: bool = False):
    """``/entity/locus:<PID>/``. With the v4 release switch off the request is
    handed to the generic entity view it reached before this route existed
    (``EntityDetailView``, or ``EntityFeatureView`` for ``/api``), so the answer is
    exactly the pre-branch one: anonymous 401 from DRF, signed-in 404, HEAD as GET
    (review #8; search/tests_locus_mint.py pins it against another unsupported type)."""
    if not registry.minting_enabled():
        from api.views_entity import EntityDetailView, EntityFeatureView
        view = EntityFeatureView if force_json else EntityDetailView
        return view.as_view()(request, entity_id=f"locus:{pid}")
    return _locus_entity(request, pid, force_json)


@require_GET
def _locus_entity(request, pid, force_json: bool = False):
    html = _wants_html(request, force_json)
    refused = _gate(request, html, pid)
    if refused is not None:
        return refused
    try:
        entry, created = registry.lookup(pid, charge_new_legacy=lambda: _charge_new_legacy_row(request))
    except registry.LegacyMintThrottled as exc:
        resp = (render_locus_page_error(request, pid, exc) if html else
                _json({"error": "rate limited", "detail": exc.message, "pid": pid}, status=429, media=JSON))
        resp["Retry-After"] = str(exc.retry_after)
        return resp
    except registry.LookupError_ as exc:
        if html:
            return render_locus_page_error(request, pid, exc)
        return _json({"error": "not found" if exc.status == 404 else "bad request",
                      "detail": exc.message, "pid": pid}, status=exc.status, media=JSON)
    except registry.LocusCollision as exc:
        return _json({"error": "collision", "detail": str(exc)}, status=409, media=JSON)
    if created:
        logger.info("locus dereference minted legacy locus %s", entry.pid)

    header = status_header(entry)
    if html:
        resp = _locus_html(request, entry)
        if header:
            resp["X-WHG-Locus-Status"] = header
        return resp

    if entry.kind == entry.KIND_RECIPE and not entry.is_suppressed:
        limited = _json_dereference_throttled(request)
        if limited is not None:
            return limited
    resp = _json(locus_document(request, entry), media=JSONLD if _accept_choice(
        request.META.get("HTTP_ACCEPT", ""), force_json) == JSONLD else JSON)
    if header:
        resp["X-WHG-Locus-Status"] = header
    return resp


class LegacyLocusRowThrottle(SimpleRateThrottle):
    """The budget for NEW legacy registry rows (``registry.LEGACY_NEW_ROWS_PER_HOUR``
    per hour; ruling 2026-10-21): per user when signed in, else per client IP as DRF
    identifies it (``get_ident``, the same as the Record page's anonymous throttles).
    Charged only by ``registry.mint_legacy`` when it is about to write a row, so
    existing rows and ids outside the snapshot cost nothing. The rate is read at use
    from the constant (no settings entry: settings.py is never promoted wholesale)."""
    scope = "locus_legacy_row"

    def get_rate(self):
        return f"{registry.LEGACY_NEW_ROWS_PER_HOUR}/hour"

    def get_cache_key(self, request, view):
        user = getattr(request, "user", None)
        ident = f"u{user.pk}" if user is not None and user.is_authenticated else self.get_ident(request)
        return self.cache_format % {"scope": self.scope, "ident": ident}


def _charge_new_legacy_row(request):
    """``(allowed, retry_after)`` for one new legacy row. A cache that cannot be
    read admits (as the other WHG limiters do): the snapshot bounds the rows."""
    throttle = LegacyLocusRowThrottle()
    try:
        if throttle.allow_request(request, None):
            return True, 0
        return False, int(throttle.wait() or 1)
    except Exception:  # noqa: BLE001
        logger.warning("legacy locus row throttle: cache unavailable, admitting")
        return True, 0


def _json_dereference_throttled(request):
    """A 429 when this caller has used up ``JSON_DEREFERENCE_RATE``; else None (and
    the call is counted). Fixed window in the default cache; a broken cache admits."""
    from django.core.cache import cache
    limit, window = JSON_DEREFERENCE_RATE
    # get_ident (X-Forwarded-For aware), like the other throttles: behind nginx REMOTE_ADDR
    # is the proxy's address, which would make every anonymous caller share one bucket.
    from rest_framework.throttling import BaseThrottle
    who = (f"u{request.user.pk}" if request.user.is_authenticated
           else "ip" + BaseThrottle().get_ident(request))
    key = f"locus-json-deref:{who}:{int(time.time() // window)}"
    try:
        cache.add(key, 0, window)
        count = cache.incr(key)
    except Exception:  # noqa: BLE001
        return None
    if count <= limit:
        return None
    resp = _json({"error": "rate limited",
                  "detail": f"at most {limit} JSON dereferences of a live locus per {window} s"},
                 status=429, media=JSON)
    resp["Retry-After"] = str(window - int(time.time()) % window or window)
    return resp


def _locus_html(request, entry):
    from django.shortcuts import render
    if entry.is_suppressed:
        # The tombstone: rendered without the recipe, its token or any membership,
        # so nothing of the suppressed text reaches the page or its script.
        return render(request, "search/locus.html", {"locus_entry": entry_context(entry, request),
                                                     "tombstone": True, "minting": {"enabled": False}})
    if entry.kind == entry.KIND_RECIPE:
        recipe = registry.entry_recipe(entry)
        if recipe is None:   # cannot happen for bytes the parser produced; say so rather than 500
            return _json({"error": "unreadable", "detail": "stored recipe does not parse"}, status=500, media=JSON)
        return render_locus_page(request, recipe, entry.token, entry=entry)
    ctx = {"locus_entry": entry_context(entry, request), "legacy": _legacy_members(entry, request.user),
           "minting": {"enabled": False}}
    return render(request, "search/locus.html", ctx)


def locus_entity_api(request, pid):
    """``/entity/locus:<PID>/api``: the JSON representation whatever Accept says."""
    return locus_entity(request, pid, force_json=True)


def render_locus_page_error(request, pid, exc):
    from django.shortcuts import render
    return render(request, "search/locus.html", {
        "error": {"path": f"locus:{pid}", "message": exc.message},
        "error_status": exc.status,
        "token": "",
    }, status=exc.status)
