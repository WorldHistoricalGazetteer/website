"""The locus page's identity block: what a registry row shows, and suppression
(place#172, place#325 Stage 4).

The locus page's minting controls and the mint and name-hiding routes were
removed on 2026-12-03 (place#365: minting into the WHG registry is not the
planned direction). The registry itself and ``/entity/locus:<PID>`` remain
until place#365's open decisions are made.
"""
from __future__ import annotations

from django.http import JsonResponse
from django.shortcuts import render

from places import locus_registry as registry
from places.locus_recipe import RecipeError
from search.locus import describe_recipe

RESOLVE_URL = "/atlas/locus/resolve/"


ANONYMOUS_MINTER = "a WHG contributor"


def minted_by_name(entry) -> str:
    """The minter's real display name. For staff and the minter's own view
    only: what the public sees is :func:`public_minter_name`."""
    u = entry.minted_by
    if u is None:
        return ""
    return (getattr(u, "name", "") or getattr(u, "username", "") or "").strip()


def public_minter_name(entry) -> str:
    """The minter as the page and the JSON show them (rulings 2026-10-21): their
    name only if they opted in at mint time (``minter_public``), otherwise
    "a WHG contributor". "" when no account is attached (a legacy row minted on
    dereference, or a deleted account) and for a suppressed (withdrawn or
    redacted) row, which shows no minter at all."""
    if entry.minted_by_id is None or entry.is_suppressed:
        return ""
    if entry.minter_public:
        return minted_by_name(entry) or ANONYMOUS_MINTER
    return ANONYMOUS_MINTER


def entry_context(entry, request=None) -> dict:
    """The registry row as the page and the JSON representation show it.
    Nothing here reveals the recipe; a suppressed row's context carries no
    minter either."""
    path = entry.entity_path
    return {
        "pid": entry.pid,
        "kind": entry.kind,
        "status": entry.status,
        "withdrawn": entry.is_withdrawn,
        "redacted": entry.is_redacted,
        "redacted_at": entry.redacted_at,
        "suppressed": entry.is_suppressed,
        "minted_at": entry.minted_at,
        "minted_by": public_minter_name(entry),
        "minter_public": entry.minter_public,
        "minted_via": entry.minted_via,
        "withdrawn_at": entry.withdrawn_at,
        "withdrawn_reason": entry.withdrawn_reason,
        "path": path,
        "url": request.build_absolute_uri(path) if request is not None else path,
    }


SUPPRESSED_RECIPE_STATEMENT = (
    "This recipe belongs to a locus that has been withdrawn or redacted. It is no longer "
    "shown or re-run here."
)


def suppressed_entry(recipe):
    """The registry row minted for exactly this recipe, if it is withdrawn or
    redacted; else None (unminted, active, or a collision: a colliding PID names
    DIFFERENT bytes, so it says nothing about this recipe). A take-down covers
    every route that takes the recipe TOKEN, not only /entity/locus: (review of
    02e133ddb..staging #1): the share link and the resolver."""
    try:
        entry, _binding = registry.existing_for_recipe(recipe)
    except (registry.LocusCollision, RecipeError):
        return None
    return entry if entry is not None and entry.is_suppressed else None


def suppressed_json(entry):
    """The token routes' answer for a suppressed recipe: the tombstone convention
    (200 + ``X-WHG-Locus-Status``), carrying no recipe text, token or PID."""
    resp = JsonResponse({"suppressed": True, "status": entry.serving_status,
                         "statement": SUPPRESSED_RECIPE_STATEMENT})
    resp["X-WHG-Locus-Status"] = entry.serving_status
    return resp


def render_suppressed_recipe(request, entry):
    """``/atlas/locus/?r=<token>`` for a suppressed recipe: a plain page, no recipe,
    no token, no PID, nothing for the page script to re-run."""
    resp = render(request, "search/locus.html", {"recipe_suppressed": True, "token": "",
                                                 "suppressed_statement": SUPPRESSED_RECIPE_STATEMENT})
    resp["X-WHG-Locus-Status"] = entry.serving_status
    return resp


def existing_locus(recipe):
    """The registry row already holding exactly this recipe, as page context, so
    an unminted share link says so; else None (also with the release switch off)."""
    if not registry.minting_enabled():
        return None
    try:
        entry, _binding = registry.existing_for_recipe(recipe)
    except registry.LocusCollision:
        return None
    return entry_context(entry) if entry is not None else None


def render_locus_page(request, recipe, token, entry=None, status=200):
    """Render ``search/locus.html`` for a recipe: unminted (no ``entry``) or the
    minted page at its ``/entity/locus:<PID>/`` URI. Both re-run the recipe
    through the same resolver; only the identity block differs."""
    ctx = {
        "recipe": recipe,
        "token": token,
        "summary": describe_recipe(recipe),
        "resolve_url": RESOLVE_URL,
    }
    if entry is None:
        ctx["existing_locus"] = existing_locus(recipe)
    else:
        ctx["locus_entry"] = entry_context(entry, request)
        # How to cite it: the identifier, when it was minted, where, and when it was
        # read (its membership is re-computed on every visit). No author is named.
        from licensing.credit import locus_citation
        ctx["locus_citation"] = locus_citation(entry.pid, entry.minted_at, ctx["locus_entry"]["url"])
    return render(request, "search/locus.html", ctx, status=status)
