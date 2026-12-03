"""Who may use the Atlas's data endpoints, and what a public caller is held to (place#371).

``ATLAS_PUBLIC`` (default off) opens the Atlas and Gazetteers pages to everyone, signed in or
not. It is deliberately NOT ``can_access_beta``: that flag also reveals embargoed gazetteers
and opens the Workbench and collection writes.

A *public caller* is anyone without beta access. They get the same results as a beta tester,
less what only beta testers may see:

* embargoed gazetteers (``hidden_namespaces_for``);
* contributed datasets outside the caller's own circle (as for everyone: ``hidden_datasets``);
* full outlines of sources whose terms do not allow redistribution;
* links to the beta Record page.

and they are rate limited: per address (per account when signed in), and in total, because the
gateway is one machine shared with reconciliation (place#347). With the switch off nothing here
applies to anyone: non-beta callers are refused before they reach it.
"""
from __future__ import annotations

import functools
import threading
import time
from contextlib import contextmanager

from django.conf import settings
from django.http import JsonResponse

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
}

# How many public requests may be waiting on the gateway at once, in EACH web process.
# Production serves the whole site from 4 processes of 4 threads: if the gateway slowed to
# its timeout, public searches inside the rate limits could otherwise hold every thread.
PUBLIC_MAX_IN_FLIGHT = 2
_slots = threading.BoundedSemaphore(PUBLIC_MAX_IN_FLIGHT)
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


def public_throttle(request, kind: str):
    """Charge a public request to its caller's budget and to the total. Returns the 429 to
    send, or None to go on."""
    per_caller, total = getattr(settings, "ATLAS_PUBLIC_RATES", DEFAULT_PUBLIC_RATES)[kind]
    user = request.user
    ident = f"u{user.pk}" if user.is_authenticated else _client_address(request)
    allowed, retry_after = consume_budget(f"atlas:{kind}:{ident}", per_caller)
    if allowed:
        # Charged only for requests the caller's own limit let through, so one address
        # hammering cannot use up everyone's total.
        allowed, retry_after = consume_budget(f"atlas:{kind}:all", total)
    return None if allowed else _too_many(retry_after)


@contextmanager
def public_slot():
    """Hold one of this process's public gateway slots. Yields None, or the 429 to send when
    they are all taken (without waiting: a waiting request holds a thread too)."""
    if not _slots.acquire(blocking=False):
        yield _too_many(BUSY_RETRY_AFTER)
        return
    try:
        yield None
    finally:
        _slots.release()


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
