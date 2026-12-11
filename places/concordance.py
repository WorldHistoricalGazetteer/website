"""The concordance of a gazetteer record (place#325, Stage 1).

A concordance is a VIEW of identity attestations about one record, one step
from it. It is not an entity and mints no identifier. Three tiers:

1. **outbound**: this record's own links (``place_link``), plus record-to-record
   pairs (``close_matches``) that this record's dataset attested;
2. **inbound**: other records' attestations that they are the same as this one:
   their ``place_link`` rows naming one of this record's own identifiers, and
   ``close_matches`` pairs attested from the partner's side or of unknown
   direction. Each is attributed to the attesting record and dataset;
3. **cocited**: records that cite one of the same identifiers this record
   cites. Co-citation, NOT identity: nobody asserted A = B. Listed, never
   aggregated (``aggregates`` is always False on tier 3).

Rules, from the rulings of 2026-10-10:

* **Self-links are not attestations.** A link whose identifier names the record
  itself (its local part equals the record's own ``src_id``, the whole
  identifier equals ``src_id``, or it is ``whg:<own pk>``) is excluded from
  every tier. Self-links still identify the record as a link TARGET: they are
  how an authority record held in WHG (TGN, by ``src_id``) is found.
* **Link types.** ``exactMatch`` and ``closeMatch`` aggregate; ``sameAs`` is an
  alias for ``exactMatch``. Anything else (``related``, ``seeAlso``, untyped,
  ...) is listed with ``aggregates: False``.
* **Provenance.** Every entry carries ``provenance.basis``. For
  ``close_matches``: ``reviewed`` (owner-reviewed), ``imported`` (2024
  migration, provenance unknown), ``authid``, or ``unknown`` when null. For
  ``place_link``: ``reviewed`` when the row came from a reviewed reconciliation
  task, otherwise ``contributed`` (in the data as uploaded).
* **One step, no closure.** Nothing here follows a link from a linked record.
* **Private datasets never render.** Every record that appears (as target,
  attester or co-citer) passes the ANONYMOUS visibility rule
  (``api.dataset_access.visible_places_q(None)``: public and not embargoed),
  whoever is asking. A non-public record has no concordance (``None``).

Resolution of an outbound target:

* ``whg:<pk>`` and authority ids WHG holds in Postgres (a record whose self-link
  is that identifier, e.g. TGN by ``src_id``) resolve in Postgres;
* other ids in a namespace the CRC gateway holds (the visible
  ``GazetteerRegistryEntry`` namespaces: ``gn``, ``wd``, ``pl`` ...) resolve via
  ``api.crc_client.crc_fetch_places``;
* a ``whg:`` target that does not resolve (a private record, or one that does
  not exist) is listed with ``status: "unavailable"``: ONE status for both, so
  the page cannot be used to probe whether a private record exists; and not
  ``not_held``, which says WHG holds nothing from that source;
* anything else (``viaf:``, ``loc:``, unrecognised URLs) is listed with
  ``status: "not_held"``;
* a PLACEHOLDER (``wd:None``, ``gn:null``, ``nan``, ``undefined``, an empty local part,
  any namespace, case-insensitive; ``is_placeholder_identifier``) is not an identifier
  at all. Ruling SG 2026-10-21: show it flagged, never aggregate. It is listed in tier 1
  with ``status: "placeholder"``, ``aggregates: False`` and ``placeholder: True``, and is
  never looked up, never used to find inbound or co-citing records, never a self-link,
  and so never reaches the aggregate, the map, the gloss or EDOPS. (On dev 6,235 links
  were the literal ``wd:None``, written by an upload: one false co-citation hub.)

Cost: tiers 2 and 3 are one ``place_link`` query each, by identifier, on the
expression index ``place_link_identifier_idx`` (migration 0026; without it,
0.3-3.0 s per record on prod, 2026-10-21). Each tier is capped
(``INBOUND_LIMIT``, ``COCITED_LIMIT``) and ordered by place id, so a capped list
is the same list every time, and ``truncated`` says when a cap was reached; the
record group carries the inbound flag on, so the gloss and the EDOPS section say
they describe a partial group.

The transitive groupings in ``utils/mapdata.py`` and
``collection/views.update_collection_components`` are a different thing (a
collection's families) and deliberately do NOT use this module (ruling D2).
"""
from __future__ import annotations

import ast
import json
import logging
import re
from typing import Iterable, Optional

from django.db.models import F, Func, Q, TextField

logger = logging.getLogger(__name__)

AGGREGATING_TYPES = ("exactMatch", "closeMatch")
_TYPE_ALIASES = {
    "exactmatch": "exactMatch",
    "exact": "exactMatch",
    "sameas": "exactMatch",
    "closematch": "closeMatch",
    "close": "closeMatch",
}
WHG_NS = "whg"


class _LinkIdentifier(Func):
    """``place_link.jsonb ->> 'identifier'`` as plain text. Not
    ``KeyTextTransform``: in Django 4.1 its ``__in`` lookup JSON-encodes the
    right-hand values (``'"gn:100"'``), so nothing matches; and not
    ``jsonb__identifier__in``, a jsonb comparison ~10x slower on prod."""
    template = "(%(expressions)s ->> 'identifier')"
    output_field = TextField()
GATEWAY_BATCH = 50
# A widely cited id (wd:Q90) may be co-cited by hundreds of records; tier 3 is
# a list for people to read, so it is capped and says when it was.
COCITED_LIMIT = 200
INBOUND_LIMIT = 500

PROVENANCE_LABELS = {
    "reviewed": "reviewed by the dataset owner",
    "imported": "2024 migration; provenance unknown",
    "authid": "matched on a shared authority id",
    "unknown": "provenance unknown",
    "contributed": "in the contributed data",
    "attested": "linked by a WHG user",
}

# URL forms of the identifiers the resolver can do something with. Others are
# kept verbatim and listed as not held.
_URL_PATTERNS = (
    (re.compile(r"^https?://(?:www\.|m\.)?wikidata\.org/(?:wiki|entity)/(Q\d+)", re.I), "wd"),
    (re.compile(r"^https?://(?:www\.|sws\.)?geonames\.org/(\d+)", re.I), "gn"),
    (re.compile(r"^https?://(?:vocab\.getty\.edu/(?:page/)?|data\.getty\.edu/vocab/|(?:www\.)?getty\.edu/research/vocabularies/)tgn/(\d+)", re.I), "tgn"),
    (re.compile(r"^https?://pleiades\.stoa\.org/places/(\d+)", re.I), "pl"),
    (re.compile(r"^https?://(?:www\.|dev\.)?whgazetteer\.org/places/(\d+)", re.I), WHG_NS),
)
_NS_ALIASES = {"wikidata": "wd", "geonames": "gn", "pleiades": "pl", "getty": "tgn", "whgazetteer": WHG_NS}
_CURIE = re.compile(r"^([A-Za-z][A-Za-z0-9_.-]*):(?!//)(.+)$")
_CURIE_ANY_LOCAL = re.compile(r"^([A-Za-z][A-Za-z0-9_.-]*):(?!//)(.*)$")
# Values an export writes where it had none (Python, JS, pandas). Compared after
# trimming and lower-casing; "" is an empty local part (``wd:``).
PLACEHOLDER_VALUES = frozenset({"none", "null", "nan", "undefined", ""})
PLACEHOLDER_LABEL = "placeholder, not a real identifier: the contributor's data has no value here"


# ---------------------------------------------------------------------------
# Identifiers and link types
# ---------------------------------------------------------------------------

def normalise_identifier(raw) -> tuple[str, Optional[str], Optional[str]]:
    """``(identifier, namespace, local)`` for a link identifier. Known URL
    forms become CURIEs (``https://www.wikidata.org/wiki/Q90`` -> ``wd:Q90``);
    an unrecognised URL or bare string comes back verbatim with no namespace."""
    s = str(raw or "").strip()
    if not s:
        return "", None, None
    for pat, ns in _URL_PATTERNS:
        m = pat.match(s)
        if m:
            local = m.group(1)
            return f"{ns}:{local}", ns, local
    m = _CURIE.match(s)
    if m:
        ns = m.group(1).lower()
        ns = _NS_ALIASES.get(ns, ns)
        local = m.group(2).strip()
        if ns == "wd" and re.fullmatch(r"q\d+", local, re.I):
            local = local.upper()
        return f"{ns}:{local}", ns, local
    return s, None, None


def is_placeholder_identifier(raw) -> bool:
    """True for a link identifier that is a placeholder for "no value", not an
    identifier: missing, empty, a bare ``None``/``null``/``nan``/``undefined``, or a
    CURIE of any namespace whose local part is one of those or empty (``wd:None``,
    ``WD: none``, ``gn:``). Case-insensitive, whitespace-trimmed. A URL is never a
    placeholder here (``https://example.org/None`` names something)."""
    if raw is None:
        return True
    s = str(raw).strip()
    if s.lower() in PLACEHOLDER_VALUES:
        return True
    m = _CURIE_ANY_LOCAL.match(s)
    return bool(m) and m.group(2).strip().lower() in PLACEHOLDER_VALUES


def _placeholder_namespace(raw) -> Optional[str]:
    m = _CURIE_ANY_LOCAL.match(str(raw or "").strip())
    if not m:
        return None
    ns = m.group(1).lower()
    return _NS_ALIASES.get(ns, ns)


def identifier_variants(curie: str) -> list[str]:
    """Spellings under which ``curie`` may be stored in ``place_link`` (the
    stored strings are not normalised), for exact-match SQL lookups."""
    ident, ns, local = normalise_identifier(curie)
    out = {ident}
    if ns == "wd":
        out |= {f"https://www.wikidata.org/wiki/{local}", f"http://www.wikidata.org/entity/{local}",
                f"http://www.wikidata.org/wiki/{local}", f"https://www.wikidata.org/entity/{local}"}
    elif ns == "gn":
        out |= {f"https://www.geonames.org/{local}", f"http://www.geonames.org/{local}",
                f"http://sws.geonames.org/{local}", f"https://sws.geonames.org/{local}/",
                f"http://sws.geonames.org/{local}/"}
    elif ns == "tgn":
        out |= {f"http://vocab.getty.edu/tgn/{local}", f"http://vocab.getty.edu/page/tgn/{local}",
                f"https://vocab.getty.edu/tgn/{local}", f"https://vocab.getty.edu/page/tgn/{local}",
                f"https://data.getty.edu/vocab/tgn/{local}", f"https://www.getty.edu/research/vocabularies/tgn/{local}"}
    elif ns == "pl":
        out |= {f"https://pleiades.stoa.org/places/{local}", f"http://pleiades.stoa.org/places/{local}"}
    return sorted(out)


def normalise_link_type(raw) -> tuple[Optional[str], bool]:
    """``(type, aggregates)``. ``sameAs`` is an alias of ``exactMatch``; a
    prefix (``skos:``, ``owl:``) is ignored. Only exact/closeMatch aggregate;
    every other type is returned as given (or None) and does not."""
    s = str(raw or "").strip()
    if not s:
        return None, False
    bare = s.rsplit(":", 1)[-1].rsplit("#", 1)[-1]
    t = _TYPE_ALIASES.get(bare.lower())
    if t:
        return t, True
    return bare, False


def is_self_link(identifier_raw, place_id: int, src_id) -> bool:
    """True when a link names the record that carries it (see module doc).

    Same test as the place#325 measurement (1,805,748 self-links on prod):
    the identifier's local part equals the record's own ``src_id``. A numeric
    ``src_id`` that coincides with an unrelated authority id would also match;
    that is accepted as the price of not needing a per-dataset authority map.

    A placeholder (``is_placeholder_identifier``) is never a self-link, whatever the
    ``src_id``: a record whose ``src_id`` is the literal ``None`` would otherwise make
    ``wd:None`` its own identifier, and every carrier of ``wd:None`` its attester."""
    if is_placeholder_identifier(identifier_raw):
        return False
    raw = str(identifier_raw or "").strip()
    src = str(src_id or "").strip()
    ident, ns, local = normalise_identifier(raw)
    if ns == WHG_NS and local == str(place_id):
        return True
    if not src:
        return False
    if raw == src:
        return True
    if local is not None and local == src:
        return True
    # A raw CURIE whose local part was not normalised (case etc.)
    if ":" in raw and raw.split(":", 1)[1] == src:
        return True
    return False


# ---------------------------------------------------------------------------
# Shared with Place.matches
# ---------------------------------------------------------------------------

def close_match_rows(place_id: int):
    """The ``close_matches`` rows touching one record: one step, no closure.
    ``Place.matches`` and the concordance both read this."""
    from places.models import CloseMatch
    return CloseMatch.objects.filter(Q(place_a_id=place_id) | Q(place_b_id=place_id))


# ---------------------------------------------------------------------------
# Visibility (anonymous, always)
# ---------------------------------------------------------------------------

def _visible_places_q(prefix: str = ""):
    from api.dataset_access import visible_datasets_q
    return visible_datasets_q(None, prefix=f"{prefix}dataset__")


def _record_summary(p) -> dict:
    return {
        "place_id": p.id,
        "title": p.title,
        "src_id": p.src_id,
        "dataset": p.dataset_id,  # the FK is the label
        "dataset_id": getattr(p.dataset, "id", None),
        "dataset_title": getattr(p.dataset, "title", None),
    }


def _repr_points(place_ids: Iterable[int], user=None) -> dict[int, list]:
    """Representative point ([lon, lat]) per place that has any geometry, as
    ``Place.repr_point`` computes it, in one query. A location adopted from a source hidden
    from ``user`` (none: an anonymous caller) is left out (place#371)."""
    from datasets.location_adoption import from_hidden_source, hidden_sources
    from django.contrib.gis.geos import GeometryCollection
    from places.models import PlaceGeom
    ids = list({int(i) for i in place_ids})
    if not ids:
        return {}
    by_place: dict[int, list] = {}
    hidden = hidden_sources(user)
    for pid, g, j in (PlaceGeom.objects.filter(place_id__in=ids, geom__isnull=False)
                      .values_list("place_id", "geom", "jsonb")):
        if not from_hidden_source(j, hidden):
            by_place.setdefault(pid, []).append(g)
    out = {}
    for pid, geoms in by_place.items():
        try:
            out[pid] = list(GeometryCollection(geoms).centroid.coords)
        except Exception:  # noqa: BLE001 — a bad geometry is "no point", not a crash
            continue
    return out


# ---------------------------------------------------------------------------
# Target resolution
# ---------------------------------------------------------------------------

def gateway_namespaces(user=None) -> set[str]:
    """Namespaces the CRC gateway holds that ``user`` may see (embargoed rows
    drop out via ``visible_to``). ``whg`` is excluded: contributed records
    resolve in Postgres."""
    from api.models import GazetteerRegistryEntry
    return set(
        GazetteerRegistryEntry.objects.visible_to(user)
        .exclude(namespace__in=["", WHG_NS])
        .values_list("namespace", flat=True)
    )


def anonymous_gateway_namespaces() -> set[str]:
    """Namespaces the CRC gateway may be asked about on behalf of a SIGNED-OUT visitor
    of the public Record page (ruling SG 2026-10-21: "only for public-licence
    namespaces"; openly redistributable registry rows, never embargoed ones).

    The rule is the one the anonymous ``/entity/place:<ns>:<id>/api`` path already
    enforces (``api.views_entity``: answered anonymously, but 451 when the registry
    row says ``redistributable`` is False), made fail-closed for this caller:

    * an ``authority`` row visible to an anonymous caller (``visible_to(None)``:
      published, or an embargo whose release date has passed; never ``embargoed``,
      ``draft``, ``pending`` ...);
    * ``redistributable`` is True;
    * a licence is recorded (``license`` not NULL): unknown terms are not open terms;
    * and no other authority row for the namespace fails any of these.

    ``license.permits_commercial`` is deliberately NOT required (it is NULLABLE, and
    a non-commercial licence is still redistributable by WHG, which is
    non-commercial); ``redistributable`` is the registry's legal determination."""
    from api.models import GazetteerRegistryEntry
    rows = GazetteerRegistryEntry.objects.filter(entry_class="authority").exclude(namespace__in=["", WHG_NS])
    ok = set(rows.visible_to(None).filter(redistributable=True, license__isnull=False)
             .values_list("namespace", flat=True))
    if not ok:
        return set()
    visible_ids = set(rows.visible_to(None).filter(namespace__in=ok).values_list("id", flat=True))
    bad = set(rows.filter(namespace__in=ok).filter(Q(redistributable=False) | Q(license__isnull=True))
              .values_list("namespace", flat=True))
    bad |= set(rows.filter(namespace__in=ok).exclude(id__in=visible_ids).values_list("namespace", flat=True))
    return ok - bad


def _anonymous_open(user) -> bool:
    """True when ``user`` is signed out AND the public Record page is on (the v4 release
    switch, or ATLAS_PUBLIC), i.e. when ``anonymous_gateway_namespaces`` may be asked for.
    Both off: unchanged (no anonymous gateway call at all)."""
    if getattr(user, "is_authenticated", False):
        return False
    from places.v4_landing import v4_landing_enabled
    from search.atlas_access import atlas_public
    return v4_landing_enabled() or atlas_public()


def restrict_for_public(records: dict, user) -> dict:
    """place#371: gateway records read for a public Atlas caller lose what ``/atlas/place/``
    would not show them (geometry lent by an embargoed source, links into one, outlines of a
    source that may not be redistributed). Anyone else: untouched."""
    from search.atlas_access import is_public_caller
    if records and is_public_caller(user):
        from search.views import restrict_public_places
        restrict_public_places(records.values(), user)
    return records


def withhold_hidden_entries(conc: dict, user) -> None:
    """place#371: drop from a concordance what names something this PUBLIC caller may not see:
    the entries of every list, the record's own identifiers, and the aggregated records, which
    must be exactly those the remaining entries reach. Mutates ``conc``'s top-level keys only
    (the lists are replaced, so a cached copy is not changed)."""
    from search.views import _PublicRefs
    refs = _PublicRefs(user)
    lists = ("outbound", "inbound", "cocited", "distinct")
    fields = ("identifier", "identifier_raw", "cocited_identifier")
    agg = conc.get("aggregate") or []
    refs.prime([e.get(f) for key in lists for e in conc.get(key) or [] for f in fields]
               + list(conc.get("self_identifiers") or [])
               + [f"whg:{m.get('place_id')}" for m in agg if m.get("via") == "postgres"])

    def named(m):
        pid = m.get("place_id")
        return f"whg:{pid}" if m.get("via") == "postgres" else str(pid)

    def reached(e):
        if not e.get("aggregates"):
            return []
        if e.get("direction") == "inbound" or "target" not in e:
            if e.get("source") != "attestation" and e.get("record"):
                return [("postgres", e["record"].get("place_id"))]
        t = e.get("target") or {}
        if t.get("status") != "resolved":
            return []
        return [(t.get("via"), r.get("place_id")) for r in t.get("records") or []]

    before = set()
    for key in lists:
        for e in conc.get(key) or []:
            before.update(reached(e))
        conc[key] = [e for e in conc.get(key) or [] if not any(refs.hides(e.get(f)) for f in fields)]
    kept = {pair for key in ("outbound", "inbound") for e in conc[key] for pair in reached(e)}
    conc["aggregate"] = [m for m in agg if not refs.hides(named(m))
                         and ((m.get("via"), m.get("place_id")) in kept
                              or (m.get("via"), m.get("place_id")) not in before)]
    conc["self_identifiers"] = [i for i in conc.get("self_identifiers") or [] if not refs.hides(i)]


def _gateway_has_geometry(rec: dict) -> bool:
    if rec.get("repr_point"):
        return True
    for g in rec.get("geometries") or []:
        if isinstance(g, dict) and (g.get("repr_point") or g.get("geometry") or g.get("coordinates")):
            return True
    return False


def _gateway_point(rec: dict):
    rp = rec.get("repr_point")
    if rp:
        return rp
    for g in rec.get("geometries") or []:
        if isinstance(g, dict) and g.get("repr_point"):
            return g["repr_point"]
    return None


def resolve_targets(curies: Iterable[str], user=None, use_gateway: bool = True,
                    exclude_place_id: Optional[int] = None) -> dict[str, dict]:
    """Resolve normalised identifiers to records WHG holds.

    Returns ``{curie: resolution}``; every input appears. ``resolution`` is::

        {"status": "resolved" | "not_found" | "not_held" | "unavailable"
                   | "gateway_unavailable" | "gateway_disabled",
         "via": "postgres" | "gateway" | None,
         "records": [ {place_id|place_id(gateway), title, has_geometry, repr_point, ...} ],
         "has_geometry": bool}

    ``placeholder``: not an identifier (``is_placeholder_identifier``); never asked.
    ``not_found``: asked and definitively absent. ``not_held``: no store WHG
    has could hold it (``viaf:``, an unknown URL, or a namespace not in the
    gateway). ``unavailable``: a ``whg:`` identifier that names no record the
    ANONYMOUS visibility rule lets us show. A private record and a record that
    does not exist get the identical resolution (same status, ``via``, empty
    records), so the answer reveals nothing about private data.
    ``gateway_unavailable`` / ``gateway_disabled`` are NOT absence (place#272):
    the gateway could not be, or was not, asked. ``gateway_disabled`` carries
    ``reason``: ``"not_configured"`` or ``"anonymous"`` (a signed-out caller, for a
    namespace ``anonymous_gateway_namespaces`` does not admit, or with the public
    Record page off).
    """
    from places.models import Place, PlaceLink

    curies = [c for c in dict.fromkeys(curies) if c]
    out: dict[str, dict] = {}

    def blank(status, via=None):
        return {"status": status, "via": via, "records": [], "has_geometry": False}

    # A placeholder is answered without looking anything up (module doc).
    for c in curies:
        if is_placeholder_identifier(c):
            out[c] = blank("placeholder")
    curies = [c for c in curies if c not in out]
    parsed = {c: normalise_identifier(c) for c in curies}

    # 1. whg:<pk>
    whg_pks = {}
    for c, (_i, ns, local) in parsed.items():
        if ns == WHG_NS and local and local.isdigit():
            whg_pks[c] = int(local)
    pg_hits: dict[str, list] = {}
    if whg_pks:
        qs = (Place.objects.filter(id__in=set(whg_pks.values())).filter(_visible_places_q())
              .select_related("dataset"))
        by_pk = {p.id: p for p in qs}
        for c, pk in whg_pks.items():
            if pk in by_pk and pk != exclude_place_id:
                pg_hits.setdefault(c, []).append(by_pk[pk])

    # 2. authority ids held in Postgres: a visible record whose src_id is the
    #    local part AND which carries the identifier as its own self-link.
    auth = {c: (ns, local) for c, (_i, ns, local) in parsed.items()
            if ns and ns != WHG_NS and local}
    if auth:
        locals_ = {local for _ns, local in auth.values()}
        cands = list(Place.objects.filter(src_id__in=locals_).filter(_visible_places_q())
                     .select_related("dataset"))
        if cands:
            cand_by_id = {p.id: p for p in cands}
            self_ids: dict[int, set] = {}
            for pid, j in PlaceLink.objects.filter(place_id__in=cand_by_id).values_list("place_id", "jsonb"):
                ident = normalise_identifier((j or {}).get("identifier"))[0]
                p = cand_by_id[pid]
                if is_self_link((j or {}).get("identifier"), p.id, p.src_id):
                    self_ids.setdefault(pid, set()).add(ident)
            for c in auth:
                for pid, idents in self_ids.items():
                    if c in idents and pid != exclude_place_id:
                        pg_hits.setdefault(c, []).append(cand_by_id[pid])

    if pg_hits:
        points = _repr_points((p.id for ps in pg_hits.values() for p in ps), user)
        for c, ps in pg_hits.items():
            recs = []
            for p in sorted(ps, key=lambda x: x.id):
                r = _record_summary(p)
                r["repr_point"] = points.get(p.id)
                r["has_geometry"] = p.id in points
                recs.append(r)
            out[c] = {"status": "resolved", "via": "postgres", "records": recs,
                      "has_geometry": any(r["has_geometry"] for r in recs)}

    # 3. the gateway, for the rest in a namespace it holds
    rest = [c for c in curies if c not in out]
    ns_held = gateway_namespaces(user) if (use_gateway and rest) else set()
    to_ask = [c for c in rest if parsed[c][1] in ns_held]
    # A signed-out visitor of the public Record page: the gateway is asked, with the
    # anonymous opt-in, about openly redistributable namespaces only; the rest stay
    # "gateway_disabled / anonymous" exactly as before (ruling SG 2026-10-21).
    open_ns = anonymous_gateway_namespaces() if (to_ask and _anonymous_open(user)) else set()
    for c in rest:
        if parsed[c][1] == WHG_NS:
            # Private or non-existent: one answer for both (never which).
            out[c] = blank("unavailable")
        elif c not in to_ask:
            out[c] = blank("not_held")
    if to_ask:
        from api.crc_client import crc_fetch_places
        groups = [([c for c in to_ask if parsed[c][1] in open_ns], True),
                  ([c for c in to_ask if parsed[c][1] not in open_ns], False)]
        batches = [(grp[i:i + GATEWAY_BATCH], anon) for grp, anon in groups
                   for i in range(0, len(grp), GATEWAY_BATCH)]
        for batch, anon in batches:
            meta: dict = {}
            got = restrict_for_public(
                crc_fetch_places(batch, user=user, allow_anonymous=anon, meta=meta), user)
            if meta.get("disabled"):
                # Two causes, worded differently on the page: the server has no
                # gateway ("not_configured"), or the caller is signed out
                # ("anonymous": a namespace not openly redistributable, or the flag off).
                for c in batch:
                    r = blank("gateway_disabled", "gateway")
                    r["reason"] = meta.get("disabled_reason") or "unknown"
                    out[c] = r
                continue
            if meta.get("error"):
                for c in batch:
                    r = blank("gateway_unavailable", "gateway")
                    r["error"] = meta["error"]
                    out[c] = r
                continue
            for c in batch:
                rec = got.get(c)
                if rec is None:
                    out[c] = blank("not_found", "gateway")
                    continue
                hg = _gateway_has_geometry(rec)
                out[c] = {"status": "resolved", "via": "gateway", "has_geometry": hg, "records": [{
                    "place_id": rec.get("place_id", c),
                    "title": rec.get("title"),
                    "namespace": rec.get("namespace"),
                    "repr_point": _gateway_point(rec),
                    "has_geometry": hg,
                }]}
    return out


# ---------------------------------------------------------------------------
# The shared cache (concordance endpoint + record group)
# ---------------------------------------------------------------------------

# The Record page's concordance endpoint and both enrichment endpoints read the same
# concordance; built once per (record, viewer class) and kept this long. Short, because
# a link edit or a dataset going private is then visible within two minutes; and the
# record's own visibility is re-checked on every hit, so a record that stops being
# public stops rendering at once.
CONCORDANCE_CACHE_TTL = 120
CONCORDANCE_CACHE_VERSION = 2


def viewer_class(user) -> str:
    """What a concordance can depend on about its viewer, and nothing finer:

    * ``beta``: ``can_access_beta``; embargoed gateway namespaces are visible
      (``GazetteerRegistryEntry.visible_to``);
    * ``signed_in``: any other signed-in user; the gateway is asked about every
      namespace an anonymous caller may see;
    * ``anonymous_open`` / ``anonymous``: signed out, with the public Record page on
      (``anonymous_gateway_namespaces`` only) or off (no gateway at all).

    The concordance never depends on WHO the user is beyond this (WHG records always
    pass the anonymous visibility rule), so users of one class share one entry, and a
    privileged class's entry is never read for a lesser one."""
    if getattr(user, "is_authenticated", False):
        return "beta" if getattr(user, "can_access_beta", False) else "signed_in"
    return "anonymous_open" if _anonymous_open(user) else "anonymous"


def concordance_cache_key(place_pk: int, user) -> str:
    return f"concordance:v{CONCORDANCE_CACHE_VERSION}:{int(place_pk)}:{viewer_class(user)}"


def _cacheable(conc: dict) -> bool:
    """Not when an index outage thinned it: a gateway that could not be reached must
    not pin a smaller concordance for the TTL."""
    return not any((e.get("target") or {}).get("status") == "gateway_unavailable"
                   for e in conc.get("outbound") or [])


def cached_concordance(place, user=None) -> Optional[dict]:
    """``build_concordance(place, user)``, shared by the concordance endpoint and the
    record group (``places.record_group``) for ``CONCORDANCE_CACHE_TTL`` seconds per
    (record, ``viewer_class``). Returns a fresh copy the caller may change."""
    import copy
    from django.core.cache import cache
    from places.models import Place
    key = concordance_cache_key(place.pk, user)
    try:
        hit = cache.get(key)
    except Exception:  # noqa: BLE001 — a broken cache must not break the page
        hit = None
    if isinstance(hit, dict):
        if not Place.objects.filter(id=place.id).filter(_visible_places_q()).exists():
            return None
        return decorate_for_user(copy.deepcopy(hit), place, user)
    conc = build_concordance(place, user=user)
    if conc is not None and _cacheable(conc):
        try:
            cache.set(key, conc, CONCORDANCE_CACHE_TTL)
        except Exception:  # noqa: BLE001
            pass
    return decorate_for_user(copy.deepcopy(conc), place, user)


# ---------------------------------------------------------------------------
# The concordance
# ---------------------------------------------------------------------------

def _task_dataset_id(task) -> Optional[int]:
    """The dataset a reconciliation task ran for (``task_kwargs['ds']``), or
    None. ``task_kwargs`` is stored as a Python repr, sometimes JSON-quoted."""
    if task is None:
        return None
    raw = getattr(task, "task_kwargs", None)
    val = raw
    for _ in range(2):
        if isinstance(val, dict):
            break
        if not isinstance(val, str):
            return None
        try:
            val = json.loads(val)
        except (ValueError, TypeError):
            try:
                val = ast.literal_eval(val)
            except (ValueError, SyntaxError):
                return None
    if not isinstance(val, dict):
        return None
    try:
        return int(val.get("ds"))
    except (TypeError, ValueError):
        return None


def _link_provenance(row) -> dict:
    basis = "reviewed" if (row.task_id and row.reviewer_id) else "contributed"
    return {"basis": basis, "label": PROVENANCE_LABELS[basis]}


def add_attestation_entries(out, place, rows, user, use_gateway=True, viewer=None):
    """Add attestation ``rows`` about ``place`` to ``out``: an attester inside the record's
    dataset circle speaks outbound (tier 1), anyone else inbound (tier 2), and a ``distinct``
    goes to ``out["distinct"]`` and never aggregates. Each entry carries ``target``, the
    resolution of the OTHER side, like an outbound place_link. ``attestation._uid`` is the
    attester's user id for ``decorate_for_user`` to turn into ``mine`` and then remove."""
    from api.attestations import AGGREGATING, record_ids, row_dict
    rows = list(rows)
    if not rows:
        return
    mine_ids = record_ids(place)
    dataset = place.dataset  # Place.dataset_id is the label (FK to_field), not the pk
    circle = {}

    def in_circle(u):
        if u.id not in circle:
            circle[u.id] = bool(dataset and dataset.user_has_private_access(u))
        return circle[u.id]

    # The other side is resolved by its stored Django pk when it is a WHG record (a
    # ``whg:<dataset>:<src>`` id is not something ``resolve_targets`` can look up in
    # Postgres), else by its id.
    others, lookup = {}, {}
    for r in rows:
        a_is_me = r.place_a in mine_ids
        other = r.place_b if a_is_me else r.place_a
        if other in mine_ids:
            continue
        others[r.id] = other
        pk = r.place_b_pk if a_is_me else r.place_a_pk
        lookup[other] = f"{WHG_NS}:{pk}" if pk else other
    resolved = resolve_targets(sorted(set(lookup.values())), user=user,
                               use_gateway=use_gateway, exclude_place_id=place.id)
    resolutions = {other: resolved.get(key) for other, key in lookup.items()}
    for r in rows:
        other = others.get(r.id)
        if other is None:
            continue
        # The maker is named by the REQUEST user's class (beta or not), never per person:
        # active rows land in a cache entry shared by everyone of that class (place#343).
        d = row_dict(r, viewer, name_viewer=user, per_user=False)
        d["_uid"] = r.user_id
        distinct = r.relation_type == "distinct"
        tier = 1 if (not distinct and in_circle(r.user)) else 2
        entry = {
            "tier": tier, "source": "attestation", "identifier": other, "identifier_raw": None,
            "namespace": other.split(":", 1)[0], "link_type": r.relation_type, "link_type_raw": None,
            "aggregates": r.relation_type in AGGREGATING,
            "provenance": {"basis": "attested", "label": PROVENANCE_LABELS["attested"]},
            "attested_by": out["record"], "attestation": d,
            "target": resolutions.get(other),
        }
        if distinct:
            out["distinct"].append(entry)
        elif tier == 1:
            out["outbound"].append(entry)
        else:
            out["inbound"].append(entry)


def decorate_for_user(conc, place, user):
    """The per-user part of a cached concordance: ``mine`` on attestation entries, and the
    viewer's own pending attestations (visible to them and their dataset circle only, never
    cached). Mutates and returns ``conc``."""
    from api.attestations import pending_rows_visible_to, record_ids
    if conc is None:
        return None
    pending = pending_rows_visible_to(record_ids(place), user)
    if pending:
        add_attestation_entries(conc, place, pending, user, viewer=user)
    uid = getattr(user, "id", None) if getattr(user, "is_authenticated", False) else None
    atts = [e["attestation"] for key in ("outbound", "inbound", "distinct")
            for e in conc.get(key) or [] if e.get("attestation") is not None]
    # The makers' opt-in to be named (User.show_name_on_links, place#343) is read HERE, after
    # the cache, never stored in it: a maker who withdraws it is anonymous on the next
    # request, with no cache entry to invalidate. One query, only when there are Links.
    named = _opted_in_makers({a.get("_uid") for a in atts if a.get("_uid") is not None})
    for a in atts:
        a["mine"] = a.get("mine") or (uid is not None and a.get("_uid") == uid)
        maker = named.get(a.get("_uid"))
        if maker is not None and not (a.get("attested_by") or {}).get("name"):
            from api.attestations import attester
            a["attested_by"] = attester(maker)
        a.pop("_uid", None)
    return conc


def _opted_in_makers(uids) -> dict:
    """``{user id: User}`` for those of ``uids`` who chose to be named on their Links."""
    if not uids:
        return {}
    from django.contrib.auth import get_user_model
    return {u.id: u for u in get_user_model().objects
            .filter(id__in=uids, show_name_on_links=True)
            .only("id", "name", "username", "orcid", "show_name_on_links")}


def build_concordance(place, user=None, use_gateway: bool = True) -> Optional[dict]:
    """The concordance of ``place`` as a plain dict, or None when the record
    is not public (private and embargoed datasets never render).

    ``user`` is used ONLY to call the CRC gateway (which refuses anonymous
    callers unless the public Record page is on, and then only for openly
    redistributable namespaces: ``anonymous_gateway_namespaces``) and to apply
    namespace embargoes there; it never widens which WHG records appear. Shape::

        {"record": {...}, "self_identifiers": [...], "excluded_self_links": int,
         "outbound": [entry], "inbound": [entry], "cocited": [entry],
         "aggregate": [member], "truncated": {"inbound": bool, "cocited": bool}}

    entry: ``tier, source ("place_link"|"close_matches"|"attestation"), identifier,
    identifier_raw, namespace, link_type, link_type_raw, aggregates,
    provenance {basis, label}, attested_by {record...}`` plus, for tier 1,
    ``target`` (a ``resolve_targets`` resolution) and, for tiers 2-3,
    ``record`` (the attesting / co-citing record).

    ``aggregate``: the distinct resolved records of tiers 1-2 whose entries
    aggregate (exact/closeMatch), with ``has_geometry`` - the subset a map,
    gloss or EDOP signature may use. Tier 3 never contributes.
    """
    from places.models import Place, PlaceLink

    if not Place.objects.filter(id=place.id).filter(_visible_places_q()).exists():
        return None

    record = _record_summary(place)
    out = {"record": record, "self_identifiers": [], "excluded_self_links": 0,
           "outbound": [], "inbound": [], "cocited": [], "distinct": [], "aggregate": [],
           "truncated": {"inbound": False, "cocited": False}}

    # ---- tier 1: outbound place_link ------------------------------------
    self_idents = {f"{WHG_NS}:{place.id}"}
    outbound_links = []
    tier1 = []   # every tier-1 place_link entry, placeholders included, in row order
    for row in PlaceLink.objects.filter(place_id=place.id).order_by("id"):
        j = row.jsonb or {}
        raw_ident = j.get("identifier")
        if is_placeholder_identifier(raw_ident):
            # Listed, flagged, never aggregated or looked up; NOT in outbound_links, so
            # it never seeds tiers 2-3 (ruling SG 2026-10-21).
            ltype, _agg = normalise_link_type(j.get("type"))
            ident = normalise_identifier(raw_ident)[0] if str(raw_ident or "").strip() else ""
            tier1.append({
                "tier": 1, "source": "place_link", "identifier": ident, "identifier_raw": raw_ident,
                "namespace": _placeholder_namespace(raw_ident), "link_type": ltype,
                "link_type_raw": j.get("type"), "aggregates": False, "placeholder": True,
                "placeholder_label": PLACEHOLDER_LABEL,
                "provenance": _link_provenance(row), "attested_by": record,
                "target": {"status": "placeholder", "via": None, "records": [], "has_geometry": False},
            })
            continue
        ident, ns, _local = normalise_identifier(raw_ident)
        if not ident:
            continue
        if is_self_link(raw_ident, place.id, place.src_id):
            out["excluded_self_links"] += 1
            self_idents.add(ident)
            continue
        ltype, agg = normalise_link_type(j.get("type"))
        entry = {
            "tier": 1, "source": "place_link", "identifier": ident, "identifier_raw": raw_ident,
            "namespace": ns, "link_type": ltype, "link_type_raw": j.get("type"), "aggregates": agg,
            "provenance": _link_provenance(row), "attested_by": record,
        }
        outbound_links.append(entry)
        tier1.append(entry)
    out["self_identifiers"] = sorted(self_idents)

    resolutions = resolve_targets([e["identifier"] for e in outbound_links], user=user,
                                  use_gateway=use_gateway, exclude_place_id=place.id)
    for e in outbound_links:
        e["target"] = resolutions.get(e["identifier"])
    out["outbound"].extend(tier1)

    # ---- close_matches: tier 1 or 2 by who attested ---------------------
    cm_rows = list(close_match_rows(place.id).select_related("task"))
    partner_ids = {(r.place_b_id if r.place_a_id == place.id else r.place_a_id) for r in cm_rows}
    partner_ids.discard(place.id)
    partners = {p.id: p for p in Place.objects.filter(id__in=partner_ids)
                .filter(_visible_places_q()).select_related("dataset")}
    points = _repr_points(partners, user)
    own_ds = record["dataset_id"]
    for r in cm_rows:
        pid = r.place_b_id if r.place_a_id == place.id else r.place_a_id
        p = partners.get(pid)
        if p is None:  # private / embargoed partner, or a degenerate self-pair
            continue
        basis = r.basis or "unknown"
        prov = {"basis": basis, "label": PROVENANCE_LABELS.get(basis, PROVENANCE_LABELS["unknown"])}
        partner = _record_summary(p)
        partner["repr_point"] = points.get(p.id)
        partner["has_geometry"] = p.id in points
        task_ds = _task_dataset_id(r.task)
        if task_ds is not None and task_ds == own_ds:
            direction, tier = "outbound", 1
        elif task_ds is not None and task_ds == partner["dataset_id"]:
            direction, tier = "inbound", 2
        else:
            direction, tier = "unknown", 2
        entry = {
            "tier": tier, "source": "close_matches", "identifier": f"{WHG_NS}:{p.id}",
            "identifier_raw": None, "namespace": WHG_NS, "link_type": "closeMatch",
            "link_type_raw": None, "aggregates": True, "provenance": prov, "direction": direction,
            "attested_by": record if tier == 1 else partner,
        }
        if tier == 1:
            entry["target"] = {"status": "resolved", "via": "postgres", "records": [partner],
                               "has_geometry": partner["has_geometry"]}
            out["outbound"].append(entry)
        else:
            entry["record"] = partner
            out["inbound"].append(entry)

    # ---- tiers 2 and 3: two queries on the place_link identifier index ----
    # Separately, each with its own cap and a deterministic order (review of
    # place#325, 2026-10-21): one shared LIMIT with no ORDER BY kept arbitrary
    # survivors, and a widely co-cited identifier could crowd every inbound
    # attestation out. The order is place id, then link id, written ``place_id + 0``
    # so the planner cannot walk the place_id (or pk) index across the whole table
    # to satisfy ORDER BY + LIMIT (1.7 s vs 0.4 s on prod before the identifier
    # index); it must find the rows by identifier (place_link_identifier_idx,
    # migration 0026) and sort that small set. places/tests_place_link_index.py
    # EXPLAINs both queries as sent.
    inbound_strings = set()
    for s_ in self_idents:
        inbound_strings.update(identifier_variants(s_))
    cocite_map: dict[str, str] = {}
    for e in outbound_links:
        for v in identifier_variants(e["identifier"]):
            cocite_map[v] = e["identifier"]
    cocite_map = {k: v for k, v in cocite_map.items() if k not in inbound_strings}

    def link_rows(idents, limit, exclude_ids=()):
        if not idents:
            return []
        from django.db.models import ExpressionWrapper, IntegerField
        by_place = ExpressionWrapper(F("place_id") + 0, output_field=IntegerField())
        by_link = ExpressionWrapper(F("id") + 0, output_field=IntegerField())
        return list(
            PlaceLink.objects.annotate(_ident=_LinkIdentifier(F("jsonb")))
            .filter(_ident__in=sorted(idents))
            .exclude(place_id__in={place.id, *exclude_ids})
            .filter(_visible_places_q(prefix="place__"))
            .select_related("place__dataset")
            .order_by(by_place.asc(), by_link.asc())[: limit + 1]
        )

    def entry_base(row, points):
        j = row.jsonb or {}
        raw_ident = j.get("identifier")
        p = row.place
        ident, ns, _l = normalise_identifier(raw_ident)
        ltype, agg = normalise_link_type(j.get("type"))
        rec = _record_summary(p)
        rec["repr_point"] = points.get(p.id)
        rec["has_geometry"] = p.id in points
        return agg, {"source": "place_link", "identifier": ident, "identifier_raw": raw_ident,
                     "namespace": ns, "link_type": ltype, "link_type_raw": j.get("type"),
                     "provenance": _link_provenance(row), "attested_by": rec, "record": rec}

    def not_self(row):
        # The other record naming ITSELF: that is how it is a target (tier 1,
        # resolved above), not an attestation about this record.
        return not is_self_link((row.jsonb or {}).get("identifier"), row.place.id, row.place.src_id)

    seen_inbound = {e["record"]["place_id"] for e in out["inbound"] if e.get("record")}
    tier1_ids = {rec["place_id"] for e in out["outbound"] for rec in (e.get("target") or {}).get("records", [])
                 if isinstance(rec.get("place_id"), int)}

    # ``truncated`` is read from the rows fetched, before self-links are dropped: it may
    # then say "more exist" when the last were self-links; it can never miss a cap.
    raw = link_rows(inbound_strings, INBOUND_LIMIT)
    out["truncated"]["inbound"] = len(raw) > INBOUND_LIMIT
    in_rows = [r for r in raw[:INBOUND_LIMIT] if not_self(r)]
    points = _repr_points({r.place_id for r in in_rows}, user)
    inbound_rows = []
    for row in in_rows:
        agg, base = entry_base(row, points)
        inbound_rows.append({"tier": 2, "aggregates": agg, "direction": "inbound", **base})

    # A record that is already an identity attester, or a tier-1 target, is not ALSO
    # "co-cited": excluded in SQL, so they cannot use up tier 3's cap either.
    inbound_ids = seen_inbound | {e["record"]["place_id"] for e in inbound_rows}
    raw = link_rows(set(cocite_map), COCITED_LIMIT, exclude_ids=inbound_ids | tier1_ids)
    out["truncated"]["cocited"] = len(raw) > COCITED_LIMIT
    co_rows = [r for r in raw[:COCITED_LIMIT] if not_self(r)]
    points = _repr_points({r.place_id for r in co_rows}, user)
    cocited_rows = []
    for row in co_rows:
        _agg, base = entry_base(row, points)
        cocited_rows.append({"tier": 3, "aggregates": False,
                             "cocited_identifier": cocite_map[base["identifier_raw"]], **base})
    out["inbound"].extend(inbound_rows)
    out["cocited"].extend(cocited_rows)

    # ---- attestations (place#334): active ones only here, which are viewer-independent;
    # the viewer's own pending rows and "mine" are added by ``decorate_for_user``, after
    # the cache, so a per-user fact never lands in a shared cache entry.
    from api.attestations import public_rows_about, record_ids
    add_attestation_entries(out, place, public_rows_about(record_ids(place)), user, use_gateway)

    # ---- the aggregated subset: tiers 1-2, exact/closeMatch, resolved ----
    agg: dict = {}
    for e in out["outbound"]:
        if not e["aggregates"]:
            continue
        t = e.get("target") or {}
        if t.get("status") != "resolved":
            continue
        for rec in t["records"]:
            agg.setdefault((t["via"], rec["place_id"]), {**rec, "via": t["via"], "tiers": set()})["tiers"].add(1)
    for e in out["inbound"]:
        if not e["aggregates"]:
            continue
        if e["source"] == "attestation":
            # A user's statement, not another record's: it aggregates what it points AT.
            t = e.get("target") or {}
            if t.get("status") == "resolved":
                for rec in t["records"]:
                    agg.setdefault((t["via"], rec["place_id"]),
                                   {**rec, "via": t["via"], "tiers": set()})["tiers"].add(2)
            continue
        rec = e["record"]
        agg.setdefault(("postgres", rec["place_id"]), {**rec, "via": "postgres", "tiers": set()})["tiers"].add(2)
    out["aggregate"] = [{**m, "tiers": sorted(m["tiers"])} for m in agg.values()]
    return out
