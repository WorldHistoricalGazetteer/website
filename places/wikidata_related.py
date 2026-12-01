"""People, archaeology and events related to a place, read from Wikidata (beta Record and
Locus pages).

The Record page's group and the Locus page's current cluster each hold zero or more
Wikidata records (``wd:Q...``). Those QIDs are the only thing this module sends to Wikidata:
no name, coordinate, dataset, user or page of WHG's goes with them. They are public
identifiers, and the caller has already restricted them to members an anonymous visitor
could see (``places.record_group.offsite_members``), as for EDOPS.

Three FIXED query templates (``people``, ``archaeology``, ``events``): the QIDs are validated
(``^Q[1-9][0-9]{0,11}$``) before they are written into a ``VALUES`` clause, and nothing else
from a client reaches the query text. Results are cached 12 hours per (kind, QIDs); an error,
a timeout or a busy answer is never cached.

* people: ``P31 Q5`` born (P19) or died (P20) at the place;
* archaeology: instances of archaeological site (Q839954) or any of its subclasses whose
  "located in the administrative territorial entity" chain (P131+) reaches the place;
* events: items whose location (P276) is the place or a place directly inside it (P131) and
  that carry a point in time (P585) or a start time (P580). (Wikidata's "event" class has
  ~60,000 subclasses, which no query can walk in time; a dated location is the practical test.)

Each kind is TWO queries, because Wikidata Query Service times out when ranking, labelling and
dating are asked in one: stage 1 ranks (items, sitelinks, role), stage 2 labels and dates only
the top ``MAX_ITEMS``. (Measured 2026-12-01: one-shot queries timed out for Coventry-sized places;
the staged ones take 1-7 s for London, Athens and Edinburgh.)

Each is ranked by the number of Wikimedia sitelinks (a rough measure of how widely
documented the item is, NOT of importance) and capped; the response says when the cap cut
the list. Wikidata is CC0.
"""
from __future__ import annotations

import hashlib
import logging
import re
import sys
from urllib.parse import quote

logger = logging.getLogger(__name__)

WDQS_URL = "https://query.wikidata.org/sparql"
WDQS_UI = "https://query.wikidata.org/#"
USER_AGENT = "WHG/World-Historical-Gazetteer (+https://whgazetteer.org)"
CACHE_SECONDS = 12 * 3600
CACHE_VERSION = 1
CONNECT_TIMEOUT = 5
READ_TIMEOUT = 45        # per query; Wikidata's own limit is 60 s
TOTAL_BUDGET = 55        # per request, across both stages and the class lookup (nginx gives up at 60)
MAX_QIDS = 8
ROW_LIMIT = 250          # SPARQL rows; one item can take several (two birth dates, two roles)
MAX_ITEMS = 60           # distinct items returned

KINDS = ("people", "archaeology", "events")
QID_RE = re.compile(r"^Q[1-9][0-9]{0,11}$")
_WD_KEY = re.compile(r"^wd:(Q[1-9][0-9]{0,11})$", re.IGNORECASE)
_DATE = re.compile(r"^(-?)0*(\d{1,6})-")

STATUS_OK = "ok"
STATUS_NO_WIKIDATA = "no_wikidata"
STATUS_TIMEOUT = "timeout"
STATUS_BUSY = "busy"
STATUS_UNAVAILABLE = "unavailable"

_LABELS = 'SERVICE wikibase:label { bd:serviceParam wikibase:language "en,mul,fr,de,es,pt,it". }'

# Stage 1: rank. Nothing optional, no label service: those are what made the one-shot form time out.
_RANK = {
    "people": """
  { ?item wdt:P19 ?place } UNION { ?item wdt:P20 ?place }
  ?item wdt:P31 wd:Q5 ; wikibase:sitelinks ?sl .""",
    "archaeology": """
  VALUES ?cls { %(classes)s }
  ?item wdt:P31 ?cls ; wdt:P131+ ?place ; wikibase:sitelinks ?sl .""",
    "events": """
  ?loc wdt:P131? ?place .
  ?item wdt:P276 ?loc ; (wdt:P585|wdt:P580) ?when ; wikibase:sitelinks ?sl .""",
}
_RANK_SELECT = {"people": "?item ?sl", "archaeology": "?item ?sl", "events": "?item ?sl"}

# Stage 2: decorate the top items only. A person's role here (born / died) is asked here, not in
# stage 1: a BIND inside the stage-1 UNION made London's query time out.
_DETAIL_OPTIONAL = {
    "people": "OPTIONAL { ?item wdt:P569 ?start } OPTIONAL { ?item wdt:P570 ?end }\n"
              "  OPTIONAL { VALUES ?bp { %(places)s } ?item wdt:P19 ?bp . BIND(\"born\" AS ?bornhere) }\n"
              "  OPTIONAL { VALUES ?dp { %(places)s } ?item wdt:P20 ?dp . BIND(\"died\" AS ?diedhere) }",
    "archaeology": "",
    "events": "OPTIONAL { ?item wdt:P580 ?start } OPTIONAL { ?item wdt:P582 ?end } OPTIONAL { ?item wdt:P585 ?pit }",
}
_DETAIL_SELECT = {"people": "?start ?end ?bornhere ?diedhere", "archaeology": "", "events": "?start ?end ?pit"}

# The subclasses of "archaeological site" (about 600 on 2026-12-01), asked for once a week.
ARCH_ROOT = "Q839954"
CLASS_CACHE_SECONDS = 7 * 24 * 3600


def qids_from_members(members: list) -> list:
    """Distinct Wikidata QIDs held by ``members`` (``key``/``place_id`` ``wd:Q...``), in
    member order, at most ``MAX_QIDS``. Only members that are ``wd:`` records count: a
    non-wd member's own links are not read (as ``places.wikipedia_links``)."""
    out = []
    for m in members or []:
        if not isinstance(m, dict):
            continue
        hit = _WD_KEY.match(str(m.get("key") or m.get("place_id") or ""))
        if hit:
            q = hit.group(1).upper()
            if q not in out:
                out.append(q)
    return out[:MAX_QIDS]


def _clean_qids(qids: list) -> list:
    clean = [q for q in qids if isinstance(q, str) and QID_RE.match(q)]
    if not clean or len(clean) != len(qids):
        raise ValueError("every QID must match Q<digits>")
    return clean


def build_query(kind: str, qids: list, classes: list | None = None) -> str:
    """Stage 1 (ranking) for ``kind`` over the places ``qids``. ``classes`` is the archaeology
    class set (QIDs; ``archaeology_classes()``), ignored by the other kinds."""
    if kind not in KINDS:
        raise ValueError(f"unknown kind {kind!r}")
    values = " ".join(f"wd:{q}" for q in _clean_qids(qids))
    cls = " ".join(f"wd:{c}" for c in _clean_qids(classes or [ARCH_ROOT])) if kind == "archaeology" else ""
    body = _RANK[kind] % {"classes": cls} if kind == "archaeology" else _RANK[kind]
    return (f"SELECT {_RANK_SELECT[kind]} WHERE {{\n  VALUES ?place {{ {values} }}{body}\n}}\n"
            f"ORDER BY DESC(?sl)\nLIMIT {ROW_LIMIT}")


def build_detail_query(kind: str, item_qids: list, place_qids: list | None = None) -> str:
    """Stage 2: label, description, English Wikipedia article and dates for the ranked items
    (and, for people, whether each was born / died at ``place_qids``)."""
    if kind not in KINDS:
        raise ValueError(f"unknown kind {kind!r}")
    values = " ".join(f"wd:{q}" for q in _clean_qids(item_qids))
    places = " ".join(f"wd:{q}" for q in _clean_qids(place_qids)) if place_qids else ""
    optional = _DETAIL_OPTIONAL[kind] % {"places": places} if kind == "people" else _DETAIL_OPTIONAL[kind]
    return (f"SELECT ?item ?itemLabel ?itemDescription ?wp {_DETAIL_SELECT[kind]} WHERE {{\n  VALUES ?item {{ {values} }}\n"
            f"  OPTIONAL {{ ?wp schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/> . }}\n"
            f"  {optional}\n  {_LABELS}\n}}")


def _running_tests() -> bool:
    return "test" in sys.argv


class _Failure(Exception):
    def __init__(self, status: str, detail: str = ""):
        super().__init__(detail or status)
        self.status = status
        self.detail = detail


def _requests_transport(query: str, timeout: float = READ_TIMEOUT) -> tuple:
    """``(http_status, text)``. Automated tests never call the live service: tests that
    need it replace this function with a fake."""
    if _running_tests():
        raise RuntimeError("Wikidata is not called from automated tests")
    import requests
    resp = requests.post(WDQS_URL, data={"query": query, "format": "json"},
                         timeout=(CONNECT_TIMEOUT, timeout),
                         headers={"Accept": "application/sparql-results+json", "User-Agent": USER_AGENT})
    return resp.status_code, resp.text


def _run(query: str, deadline: float | None = None) -> list:
    """Bindings for ``query``. ``deadline`` (a ``time.monotonic()`` value) caps the wait so a
    request that needs two queries stays inside ``TOTAL_BUDGET``."""
    import json
    import time
    wait = READ_TIMEOUT if deadline is None else min(READ_TIMEOUT, deadline - time.monotonic())
    if wait < 3:
        raise _Failure(STATUS_TIMEOUT, "out of time before Wikidata answered")
    try:
        code, text = _requests_transport(query, wait)
    except Exception as e:  # noqa: BLE001 — a timeout, a refused connection, a test guard
        name = type(e).__name__
        if "Timeout" in name:
            raise _Failure(STATUS_TIMEOUT, "no answer within %ds" % wait)
        raise _Failure(STATUS_UNAVAILABLE, name)
    if code == 429:
        raise _Failure(STATUS_BUSY, "Wikidata Query Service asked us to slow down")
    if code != 200:
        # WDQS reports its own 60 s query timeout as a 500 whose body names TimeoutException.
        if "TimeoutException" in (text or "") or "timeout" in (text or "").lower():
            raise _Failure(STATUS_TIMEOUT, "the query ran past Wikidata's own time limit")
        raise _Failure(STATUS_UNAVAILABLE, f"HTTP {code}")
    try:
        return json.loads(text)["results"]["bindings"]
    except (ValueError, KeyError, TypeError):
        raise _Failure(STATUS_UNAVAILABLE, "unreadable answer")


def _val(row: dict, key: str):
    v = row.get(key)
    return v.get("value") if isinstance(v, dict) else None


def _year(iso):
    """Signed year from a Wikidata xsd:dateTime ('-0490-09-12T00:00:00Z' is 490 BCE)."""
    m = _DATE.match(iso or "")
    if not m:
        return None
    y = int(m.group(2))
    return -y if m.group(1) else y


def _qid_of(uri):
    q = (uri or "").rsplit("/", 1)[-1]
    return q if QID_RE.match(q) else None


def _wikipedia_url(u):
    if isinstance(u, str) and re.match(r"^https://en\.wikipedia\.org/wiki/[^\s]+$", u):
        return u
    return None


def rank(kind: str, rows: list) -> tuple:
    """``(ordered, row_cap_hit, item_cap_hit)`` from stage 1: ``ordered`` is
    ``[{"qid", "sitelinks"}]`` best first (the query's order), cut to ``MAX_ITEMS``."""
    seen, order = {}, []
    for r in rows:
        qid = _qid_of(_val(r, "item"))
        if not qid:
            continue
        it = seen.get(qid)
        if it is None:
            try:
                sl = int(_val(r, "sl") or 0)
            except ValueError:
                sl = 0
            it = seen[qid] = {"qid": qid, "sitelinks": sl}
            order.append(qid)
    ordered = [seen[q] for q in order]
    return ordered[:MAX_ITEMS], len(rows) >= ROW_LIMIT, len(ordered) > MAX_ITEMS


def decorate(ranked: list, rows: list) -> tuple:
    """``(items, unlabelled)``: the ranked items joined to stage 2's rows. An item whose
    label is only its own QID (no label in any asked language) is counted, not shown. A
    ranked item stage 2 did not return is kept with its QID as label: it is still a real hit."""
    by = {}
    for r in rows:
        qid = _qid_of(_val(r, "item"))
        if not qid:
            continue
        d = by.setdefault(qid, {"label": "", "description": "", "wp": None, "start": None, "end": None, "roles": []})
        for flag in ("bornhere", "diedhere"):
            role = _val(r, flag)
            if role and role not in d["roles"]:
                d["roles"].append(role)
        d["label"] = d["label"] or (_val(r, "itemLabel") or "")
        d["description"] = d["description"] or (_val(r, "itemDescription") or "")
        d["wp"] = d["wp"] or _wikipedia_url(_val(r, "wp"))
        if d["start"] is None:
            d["start"] = _year(_val(r, "start")) if _val(r, "start") else _year(_val(r, "pit"))
        if d["end"] is None:
            d["end"] = _year(_val(r, "end"))
    items, unlabelled = [], 0
    for it in ranked:
        d = by.get(it["qid"], {})
        label = d.get("label") or ""
        if not label or label == it["qid"]:
            unlabelled += 1
            continue
        items.append({"qid": it["qid"], "label": label[:200], "description": (d.get("description") or "")[:300],
                      "wikidata_url": f"https://www.wikidata.org/wiki/{it['qid']}", "wikipedia_url": d.get("wp"),
                      "sitelinks": it["sitelinks"], "roles": sorted(d.get("roles") or []), "start": d.get("start"), "end": d.get("end")})
    return items, unlabelled


def archaeology_classes(deadline: float | None = None) -> list:
    """QIDs of ``archaeological site`` and its subclasses, cached a week. If Wikidata cannot
    be asked, just the root class (the narrower, still correct, answer) and NOT cached."""
    from django.core.cache import cache
    key = f"wdrel:archclasses:v{CACHE_VERSION}"
    try:
        hit = cache.get(key)
    except Exception:  # noqa: BLE001
        hit = None
    if hit:
        return hit
    try:
        rows = _run(f"SELECT ?item WHERE {{ ?item wdt:P279* wd:{ARCH_ROOT} }}", deadline)
    except _Failure:
        return [ARCH_ROOT]
    found = [q for q in (_qid_of(_val(r, "item")) for r in rows) if q]
    classes = sorted(set(found) | {ARCH_ROOT}, key=lambda q: int(q[1:]))[:1500]
    try:
        cache.set(key, classes, CLASS_CACHE_SECONDS)
    except Exception:  # noqa: BLE001
        pass
    return classes


def cache_key(kind: str, qids: list) -> str:
    canon = f"v{CACHE_VERSION}|{kind}|{','.join(sorted(qids))}"
    return "wdrel:" + hashlib.sha256(canon.encode("utf-8")).hexdigest()


def fetch_related(kind: str, qids: list) -> dict:
    """The endpoint payload for one kind over ``qids``. Never raises: every failure is a
    ``status`` the page words as what it is ("could not be reached" is not "none found")."""
    from django.core.cache import cache
    base = {"kind": kind, "qids": list(qids), "source": "Wikidata (CC0)"}
    if kind not in KINDS:
        return {**base, "status": STATUS_UNAVAILABLE, "items": [], "detail": "unknown kind"}
    if not qids:
        return {**base, "status": STATUS_NO_WIKIDATA, "items": []}
    key = cache_key(kind, qids)
    try:
        hit = cache.get(key)
    except Exception:  # noqa: BLE001 — an unreadable cache means "ask Wikidata"
        hit = None
    if hit is not None:
        return {**base, **hit, "cached": True}
    try:
        import time
        deadline = time.monotonic() + TOTAL_BUDGET
        classes = archaeology_classes(deadline) if kind == "archaeology" else None
        query = build_query(kind, qids, classes)
        base["query_url"] = WDQS_UI + quote(query, safe="")
        ranked, row_cap, item_cap = rank(kind, _run(query, deadline))
        if ranked:
            items, unlabelled = decorate(ranked, _run(build_detail_query(kind, [r["qid"] for r in ranked], qids), deadline))
        else:
            items, unlabelled = [], 0
    except _Failure as f:
        logger.warning("wikidata related %s %s: %s %s", kind, qids, f.status, f.detail)
        return {**base, "status": f.status, "items": [], "detail": f.detail}
    body = {"status": STATUS_OK, "items": items, "unlabelled_omitted": unlabelled,
            "truncated": bool(row_cap or item_cap), "shown_cap": MAX_ITEMS}
    try:
        cache.set(key, body, CACHE_SECONDS)
    except Exception:  # noqa: BLE001
        pass
    return {**base, **body, "cached": False}
