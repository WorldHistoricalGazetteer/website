"""Who may use the Atlas's data endpoints, and what a public caller is held to (place#371).

``ATLAS_PUBLIC`` (default off) opens the Atlas and Gazetteers pages to everyone, signed in or
not. It is deliberately NOT ``can_access_beta``: that flag also reveals embargoed gazetteers
and opens the Workbench and collection writes.

A *public caller* is anyone without beta access. They get the same results as a beta tester,
less what only beta testers may see:

* embargoed gazetteers (``hidden_namespaces_for``);
* contributed datasets outside the caller's own circle (as for everyone: ``hidden_datasets``);
* full outlines of sources whose terms do not allow redistribution;
* the Link sheet and the "Link your records" feed (``places.v4_landing.linking_open_to``,
  which this switch does not touch).

The Record page (``/atlas/place/<pk>/``) and the Locus page (``/atlas/locus/``), with what they
load, are public with this switch too (ruled 3 December 2026). The rest of the v4 release switch
(``V4_LANDING_ENABLED``: portal redirects, ``/entity/`` behaviour) is NOT turned on by it.

Public callers are rate limited: per address (per account when signed in), and in total, because the
gateway is one machine shared with reconciliation (place#347). With the switch off nothing here
applies to anyone: non-beta callers are refused before they reach it.
"""
from __future__ import annotations

import functools
import threading
import time
from contextlib import contextmanager

from django.conf import settings
from django.http import HttpResponse, JsonResponse

from api.throttling import consume_budget

# Requests per minute, (per caller, all public callers together). Search was measured on
# 2026-12-03: the gateway answered about 400 uncached searches a minute, 8 at a time, with 95%
# inside 1.6 s, and it is shared with reconciliation. The other kinds are lighter and were not
# measured. A classroom behind one address is why the per-caller numbers are not lower. Override with settings.ATLAS_PUBLIC_RATES = {kind: (caller, total)}.
DEFAULT_PUBLIC_RATES = {
    "search": (90, 240),
    "place": (240, 900),
    "boundaries": (60, 120),
    "geometry": (240, 600),
    "periods": (60, 120),
    # The Record and Locus pages (not measured). "record" / "locus" are the pages themselves,
    # the rest what they load; "resolve" is not here because it is charged as a "search".
    "record": (60, 300),
    "locus": (60, 300),
    "concordance": (60, 150),
    "gloss": (60, 150),
    # EDOPS (computingplace.org, a service WHG does not run): "environment" counts page
    # requests, "edops" counts the requests actually sent there (a Locus can need up to 8).
    "environment": (20, 60),
    "edops": (30, 120),
    # Wikidata and Wikipedia.
    "wikidata": (30, 90),
}

# How many public requests may be waiting on the gateway at once, in EACH web process.
# Production serves the whole site from 4 processes of 4 threads: if the gateway slowed to
# its timeout, public searches inside the rate limits could otherwise hold every thread.
PUBLIC_MAX_IN_FLIGHT = 2
_slots = threading.BoundedSemaphore(PUBLIC_MAX_IN_FLIGHT)
# The same for calls to services outside WHG (EDOPS, Wikidata, Wikipedia), which can take far
# longer than the gateway: their own, smaller allowance, so they cannot starve search.
PUBLIC_MAX_OUTSIDE = 1
_outside_slots = threading.BoundedSemaphore(PUBLIC_MAX_OUTSIDE)
BUSY_RETRY_AFTER = 5

# The most one public request may ask the gateway for (its own page-size cap and result window).
PUBLIC_MAX_SIZE = 500
PUBLIC_MAX_OFFSET = 10000


def is_beta(user) -> bool:
    return bool(getattr(user, "is_authenticated", False) and getattr(user, "can_access_beta", False))


def atlas_public() -> bool:
    return bool(getattr(settings, "ATLAS_PUBLIC", False))


def atlas_open_to(user) -> bool:
    return atlas_public() or is_beta(user)


def is_public_caller(user) -> bool:
    """Someone served only because the switch is on: the public rules and limits apply."""
    return atlas_public() and not is_beta(user)


def hidden_namespaces(user) -> set:
    """Embargoed namespaces ``user`` may not see. Empty for a beta user. A registry error is
    NOT swallowed: a public request that cannot be checked is not served."""
    from api.models import GazetteerRegistryEntry
    return GazetteerRegistryEntry.objects.hidden_namespaces_for(user)


def _client_address(request) -> str:
    # nginx sets X-Real-IP from the connection; X-Forwarded-For can be padded by the caller.
    return (request.META.get("HTTP_X_REAL_IP") or request.META.get("REMOTE_ADDR") or "unknown").strip()


def _too_many(retry_after: int) -> JsonResponse:
    resp = JsonResponse({"error": "too many requests", "retry_after": retry_after,
                         "message": f"The Atlas is busy. Please try again in {retry_after} seconds."},
                        status=429)
    resp["Retry-After"] = str(retry_after)
    return resp


def public_throttle(request, kind: str, n: int = 1):
    """Charge a public request (``n`` units) to its caller's budget and to the total.
    Returns the 429 to send, or None to go on."""
    if n < 1:
        return None
    rates = {**DEFAULT_PUBLIC_RATES, **getattr(settings, "ATLAS_PUBLIC_RATES", {})}
    per_caller, total = rates[kind]
    user = request.user
    ident = f"u{user.pk}" if user.is_authenticated else _client_address(request)
    allowed, retry_after = consume_budget(f"atlas:{kind}:{ident}", per_caller, n)
    if allowed:
        # Charged only for requests the caller's own limit let through, so one address
        # hammering cannot use up everyone's total.
        allowed, retry_after = consume_budget(f"atlas:{kind}:all", total, n)
    return None if allowed else _too_many(retry_after)


@contextmanager
def public_slot(outside: bool = False):
    """Hold one of this process's public gateway (or, ``outside``, outside-service) slots.
    Yields None, or the 429 to send when they are all taken (without waiting: a waiting
    request holds a thread too)."""
    slots = _outside_slots if outside else _slots
    if not slots.acquire(blocking=False):
        yield _too_many(BUSY_RETRY_AFTER)
        return
    try:
        yield None
    finally:
        slots.release()


def public_limits(kind: str, *, slot: str | None = None, page: bool = False):
    """Throttle a view for public callers only; it gates NOBODY (the view's own rule does),
    so with the switch off, and for beta users, the view is called untouched. ``slot``:
    "gateway" or "outside" holds one of the in-flight slots too. ``page``: answer a refusal
    as plain text, for a person rather than a script."""
    def decorate(view):
        @functools.wraps(view)
        def wrapped(request, *args, **kwargs):
            if not is_public_caller(request.user):
                return view(request, *args, **kwargs)
            refused = public_throttle(request, kind)
            if refused is None:
                if slot is None:
                    return view(request, *args, **kwargs)
                with public_slot(outside=slot == "outside") as busy:
                    if busy is None:
                        return view(request, *args, **kwargs)
                    refused = busy
            if not page:
                return refused
            wait = refused["Retry-After"]
            resp = HttpResponse(f"The Atlas is busy. Please try again in {wait} seconds.",
                                status=429, content_type="text/plain; charset=utf-8")
            resp["Retry-After"] = wait
            return resp
        return wrapped
    return decorate


_health = {"at": 0.0, "up": False}


def cached_health(probe, ttl: float = 30.0) -> bool:
    """The gateway's liveness for public page loads, asked at most once per ``ttl`` per
    process: each probe can hold a thread for its whole timeout."""
    now = time.monotonic()
    if now - _health["at"] >= ttl:
        _health.update(at=now, up=bool(probe()))
    return _health["up"]


def atlas_endpoint(kind: str):
    """Gate and throttle one Atlas data view. Beta callers pass untouched."""
    def decorate(view):
        @functools.wraps(view)
        def wrapped(request, *args, **kwargs):
            user = request.user
            if is_beta(user):
                return view(request, *args, **kwargs)
            if not atlas_public():
                return JsonResponse({"error": "beta access required"}, status=403)
            refused = public_throttle(request, kind)
            if refused is not None:
                return refused
            with public_slot() as busy:
                return busy if busy is not None else view(request, *args, **kwargs)
        return wrapped
    return decorate
