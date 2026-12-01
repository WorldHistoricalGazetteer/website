"""People, archaeology and events near a place, read from Wikidata (beta Record and Locus pages).

A group (Record page) or cluster (Locus page) is searched as a CIRCLE: the centre of its
members' points, a radius reaching the farthest member, plus a buffer (``circle_for``). Wikidata
is asked what lies inside it. Radius, not the "located in" chain, because the chain misses most
sites (they hang off small parishes, or have none) and a place's own Wikidata item rarely has the
people, sites or events beneath it. Measured 2026-12-01: for Salisbury, Edinburgh and Giza the
containment form found nothing; the radius form found 243 items at Stonehenge, 48 in London,
250+ at Athens.

What is sent to Wikidata: one coordinate (rounded to 3 decimal places, ~100 m) and a radius in
km, from members an anonymous visitor could already see (the caller passes only
``places.record_group.offsite_members``), as for EDOPS. No name, id, dataset or user.

Three FIXED query templates, values only from ``Circle`` (floats):

* people: ``P31 Q5`` whose birthplace (P19) or deathplace (P20) has coordinates in the circle;
* archaeology: instances of archaeological site (Q839954, subclasses by ``P31/P279*``), OR any
  item with an archaeological culture (P2596), inside the circle. The class-only form missed
  castles, hillforts and the like, which Wikidata types differently;
* events: items whose location (P276) is in the circle and that carry a point in time (P585)
  or start time (P580). ("event" has ~60,000 subclasses: not walkable in time.)

Each kind is TWO queries (rank, then label the top ``MAX_ITEMS``); one-shot forms timed out.
Ranked by Wikimedia sitelinks, a measure of how widely documented an item is, NOT importance.
Cached 12 h per (kind, circle); failures are distinct statuses and never cached. Wikidata is CC0.
"""
from __future__ import annotations

import hashlib
import logging
import math
import re
import sys
from dataclasses import dataclass
from urllib.parse import quote

logger = logging.getLogger(__name__)

WDQS_URL = "https://query.wikidata.org/sparql"
WDQS_UI = "https://query.wikidata.org/#"
USER_AGENT = "WHG/World-Historical-Gazetteer (+https://whgazetteer.org)"
CACHE_SECONDS = 12 * 3600
CACHE_VERSION = 2
CONNECT_TIMEOUT = 5
READ_TIMEOUT = 45        # per query; Wikidata's own limit is 60 s
TOTAL_BUDGET = 55        # per request, across both stages (nginx gives up at 60)
ROW_LIMIT = 250          # stage-1 rows
MAX_ITEMS = 60           # distinct items returned

MIN_RADIUS_KM = 3.0
MAX_RADIUS_KM = 25.0     # beyond this the query service times out in dense places
MIN_BUFFER_KM = 2.0
BUFFER_FRACTION = 0.25

KINDS = ("people", "archaeology", "events")
QID_RE = re.compile(r"^Q[1-9][0-9]{0,11}$")
_DATE = re.compile(r"^(-?)0*(\d{1,6})-")

STATUS_OK = "ok"
STATUS_NO_LOCATION = "no_location"
STATUS_TIMEOUT = "timeout"
STATUS_BUSY = "busy"
STATUS_UNAVAILABLE = "unavailable"

_LABELS = 'SERVICE wikibase:label { bd:serviceParam wikibase:language "en,mul,fr,de,es,pt,it". }'


@dataclass(frozen=True)
class Circle:
    lon: float
    lat: float
    radius_km: float
    capped: bool = False
    points: int = 0

    def as_dict(self) -> dict:
        return {"lon": self.lon, "lat": self.lat, "radius_km": self.radius_km,
                "capped": self.capped, "points": self.points}


def _haversine_km(lon1, lat1, lon2, lat2) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (math.sin((p2 - p1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2)
    return 2 * 6371.0088 * math.asin(min(1.0, math.sqrt(a)))


def points_from_members(members: list) -> list:
    """``[(lon, lat)]`` of the members' representative points (valid ones only)."""
    from api.edop_client import valid_point
    out = []
    for m in members or []:
        rp = m.get("repr_point") if isinstance(m, dict) else None
        if valid_point(rp):
            out.append((float(rp[0]), float(rp[1])))
    return out


def circle_for(points: list) -> "Circle | None":
    """The search circle: centre of the points' bounding box; radius = the farthest point
    plus a buffer (``BUFFER_FRACTION`` of it, at least ``MIN_BUFFER_KM``), within
    ``[MIN_RADIUS_KM, MAX_RADIUS_KM]``. ``capped`` says the cap cut it short. Coordinates
    are rounded to 3 dp (about 100 m), radius to 0.1 km, so near-identical clusters share a cache."""
    pts = [(lon, lat) for lon, lat in points
           if isinstance(lon, (int, float)) and isinstance(lat, (int, float))
           and -180 <= lon <= 180 and -90 <= lat <= 90]
    if not pts:
        return None
    lon = round((min(p[0] for p in pts) + max(p[0] for p in pts)) / 2, 3)
    lat = round((min(p[1] for p in pts) + max(p[1] for p in pts)) / 2, 3)
    far = max(_haversine_km(lon, lat, p[0], p[1]) for p in pts)
    want = far + max(MIN_BUFFER_KM, far * BUFFER_FRACTION)
    radius = round(min(MAX_RADIUS_KM, max(MIN_RADIUS_KM, want)), 1)
    return Circle(lon, lat, radius, capped=want > MAX_RADIUS_KM, points=len(pts))


def circle_for_members(members: list) -> "Circle | None":
    return circle_for(points_from_members(members))


def _around(c: Circle, var: str) -> str:
    return (f'SERVICE wikibase:around {{ ?{var} wdt:P625 ?loc . '
            f'bd:serviceParam wikibase:center "Point({c.lon:.3f} {c.lat:.3f})"^^geo:wktLiteral ; '
            f'wikibase:radius "{c.radius_km:.1f}" }}')


def build_query(kind: str, c: Circle) -> str:
    """Stage 1 (ranking) for ``kind`` over circle ``c``. Nothing optional, no label service."""
    if kind not in KINDS:
        raise ValueError(f"unknown kind {kind!r}")
    if kind == "people":
        body = (f"{_around(c, 'place')}\n  {{ ?item wdt:P19 ?place }} UNION {{ ?item wdt:P20 ?place }}\n"
                "  ?item wdt:P31 wd:Q5 ; wikibase:sitelinks ?sl .")
    elif kind == "archaeology":
        body = (f"{_around(c, 'item')}\n  {{ ?item wdt:P31/wdt:P279* wd:Q839954 }} UNION {{ ?item wdt:P2596 ?culture }}\n"
                "  ?item wikibase:sitelinks ?sl .")
    else:
        body = (f"{_around(c, 'place')}\n  ?item wdt:P276 ?place ; (wdt:P585|wdt:P580) ?when ; wikibase:sitelinks ?sl .")
    return f"SELECT DISTINCT ?item ?sl WHERE {{\n  {body}\n}}\nORDER BY DESC(?sl)\nLIMIT {ROW_LIMIT}"


_DETAIL_OPTIONAL = {
    "people": "OPTIONAL { ?item wdt:P569 ?start } OPTIONAL { ?item wdt:P570 ?end }\n"
              "  OPTIONAL { ?item wdt:P19 ?bp } OPTIONAL { ?item wdt:P20 ?dp }",
    "archaeology": "",
    "events": "OPTIONAL { ?item wdt:P580 ?start } OPTIONAL { ?item wdt:P582 ?end } OPTIONAL { ?item wdt:P585 ?pit }",
}
_DETAIL_SELECT = {"people": "?start ?end ?bpLabel ?dpLabel", "archaeology": "", "events": "?start ?end ?pit"}


def build_detail_query(kind: str, item_qids: list) -> str:
    """Stage 2: label, description, English Wikipedia article, dates (and for people, the
    birth and death places) for the ranked items."""
    if kind not in KINDS:
        raise ValueError(f"unknown kind {kind!r}")
    clean = [q for q in item_qids if isinstance(q, str) and QID_RE.match(q)]
    if not clean or len(clean) != len(item_qids):
        raise ValueError("every QID must match Q<digits>")
    values = " ".join(f"wd:{q}" for q in clean)
    return (f"SELECT ?item ?itemLabel ?itemDescription ?wp {_DETAIL_SELECT[kind]} WHERE {{\n  VALUES ?item {{ {values} }}\n"
            f"  OPTIONAL {{ ?wp schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/> . }}\n"
            f"  {_DETAIL_OPTIONAL[kind]}\n  {_LABELS}\n}}")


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


def _run(query: str, deadline: "float | None" = None) -> list:
    """Bindings for ``query``. ``deadline`` (a ``time.monotonic()`` value) caps the wait so a
    request that needs two queries stays inside ``TOTAL_BUDGET``."""
    import json
    import time
    for attempt in (1, 2):
        wait = READ_TIMEOUT if deadline is None else min(READ_TIMEOUT, deadline - time.monotonic())
        if wait < 3:
            raise _Failure(STATUS_TIMEOUT, "out of time before Wikidata answered")
        try:
            code, text = _requests_transport(query, wait)
        except Exception as e:  # noqa: BLE001 — a timeout, a refused connection, a test guard
            if "Timeout" in type(e).__name__:
                raise _Failure(STATUS_TIMEOUT, "no answer within %ds" % wait)
            raise _Failure(STATUS_UNAVAILABLE, type(e).__name__)
        # Wikidata's gateway sometimes answers 502/503/504 for a query that then works: once more.
        if code in (502, 503, 504) and attempt == 1:
            time.sleep(1.5)
            continue
        break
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
    """``(ordered, row_cap_hit, item_cap_hit)`` from stage 1: ``[{"qid", "sitelinks"}]`` best
    first (the query's order), cut to ``MAX_ITEMS``."""
    seen, order = {}, []
    for r in rows:
        qid = _qid_of(_val(r, "item"))
        if not qid or qid in seen:
            continue
        try:
            sl = int(_val(r, "sl") or 0)
        except ValueError:
            sl = 0
        seen[qid] = {"qid": qid, "sitelinks": sl}
        order.append(qid)
    ordered = [seen[q] for q in order]
    return ordered[:MAX_ITEMS], len(rows) >= ROW_LIMIT, len(ordered) > MAX_ITEMS


def decorate(ranked: list, rows: list) -> tuple:
    """``(items, unlabelled)``: the ranked items joined to stage 2's rows. An item whose
    label is only its own QID (no label in any asked language), or that stage 2 did not
    return, is counted, not shown. ``roles`` (people) reads ``born in X`` / ``died in Y``."""
    by = {}
    for r in rows:
        qid = _qid_of(_val(r, "item"))
        if not qid:
            continue
        d = by.setdefault(qid, {"label": "", "description": "", "wp": None, "start": None, "end": None, "roles": []})
        d["label"] = d["label"] or (_val(r, "itemLabel") or "")
        d["description"] = d["description"] or (_val(r, "itemDescription") or "")
        d["wp"] = d["wp"] or _wikipedia_url(_val(r, "wp"))
        for key, word in (("bpLabel", "born in"), ("dpLabel", "died in")):
            place = _val(r, key)
            if place and not QID_RE.match(place):
                role = f"{word} {place[:80]}"
                if role not in d["roles"]:
                    d["roles"].append(role)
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
                      "sitelinks": it["sitelinks"], "roles": sorted(d.get("roles") or [])[:4],
                      "start": d.get("start"), "end": d.get("end")})
    return items, unlabelled


def cache_key(kind: str, c: Circle) -> str:
    canon = f"v{CACHE_VERSION}|{kind}|{c.lon:.3f}|{c.lat:.3f}|{c.radius_km:.1f}"
    return "wdrel:" + hashlib.sha256(canon.encode("utf-8")).hexdigest()


def fetch_related(kind: str, c: "Circle | None") -> dict:
    """The endpoint payload for one kind over circle ``c``. Never raises: every failure is a
    ``status`` the page words as what it is ("could not be reached" is not "none found")."""
    from django.core.cache import cache
    base = {"kind": kind, "source": "Wikidata (CC0)", "circle": c.as_dict() if c else None}
    if kind not in KINDS:
        return {**base, "status": STATUS_UNAVAILABLE, "items": [], "detail": "unknown kind"}
    if c is None:
        return {**base, "status": STATUS_NO_LOCATION, "items": []}
    base["query_url"] = WDQS_UI + quote(build_query(kind, c), safe="")
    key = cache_key(kind, c)
    try:
        hit = cache.get(key)
    except Exception:  # noqa: BLE001 — an unreadable cache means "ask Wikidata"
        hit = None
    if hit is not None:
        return {**base, **hit, "cached": True}
    try:
        import time
        deadline = time.monotonic() + TOTAL_BUDGET
        ranked, row_cap, item_cap = rank(kind, _run(build_query(kind, c), deadline))
        if ranked:
            items, unlabelled = decorate(ranked, _run(build_detail_query(kind, [r["qid"] for r in ranked]), deadline))
        else:
            items, unlabelled = [], 0
    except _Failure as f:
        logger.warning("wikidata related %s %s: %s %s", kind, c.as_dict(), f.status, f.detail)
        return {**base, "status": f.status, "items": [], "detail": f.detail}
    body = {"status": STATUS_OK, "items": items, "unlabelled_omitted": unlabelled,
            "truncated": bool(row_cap or item_cap), "shown_cap": MAX_ITEMS}
    try:
        cache.set(key, body, CACHE_SECONDS)
    except Exception:  # noqa: BLE001
        pass
    return {**base, **body, "cached": False}
