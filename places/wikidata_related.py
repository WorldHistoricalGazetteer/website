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

Language: the page sends an ordered list (``parse_langs``): the user's preferred language
(profile, ``?lang=``), then the browser's languages, then English. Labels, each item's Wikipedia
article and its one-paragraph extract (MediaWiki API, CC BY-SA 4.0, attributed in the modal)
are taken in the first language of the list that has them. Items with no article in any listed
language keep their Wikidata link only. Stage 1 (the ranking) does not depend on language, so it
is cached on its own and a change of language costs only stage 2.
**Date window** (place#325; Locus pages only, from the recipe's ``retrieval.temporal``). The
Record page has no recipe and sends none, so its queries, cache keys and answers are as without
this. With a window, stage 1 filters BEFORE ranking and cutting, on the item's own dates:

* people: birth P569 / death P570. ``possibly`` = the life could overlap the window, a missing
  end of it being assumed within ``LIFESPAN_YEARS`` of the other; ``definitely`` = the dated
  span (or the single date) overlaps it;
* events: P585 or P580, to P582. Both modes are the same test; ``undated`` cannot apply,
  because an event is only found here if it carries a date;
* archaeology: P571 / P580 (from) and P576 / P582 (until). ``possibly`` = nothing in those dates
  rules the window out (a missing end is open); ``definitely`` = the dated span overlaps it.
  An end with no start counts as undated (place#370); the same holds for nearby articles that
  are not about people.
  Most sites carry none of these, so ``undated`` decides most of the answer. Period (P2348) and
  culture (P2596) labels are NOT read as dates.

Items with none of the dates are kept only when the recipe says ``undated``. Wikidata's query
service numbers years astronomically (0 is 1 BCE, so 399 BCE reads -398) and recipes do not
(-399): the window is converted on the way in, and the years of EVERY answer, windowed or not,
on the way out (``utils.years``, place#369). Nearby Wikipedia articles are found by coordinates;
with a window they are then filtered by their Wikidata items' dates (place#370, ``fetch_nearby``).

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

from utils.years import to_astronomical, to_historical, year_label

logger = logging.getLogger(__name__)

WDQS_URL = "https://query.wikidata.org/sparql"
WDQS_UI = "https://query.wikidata.org/#"
USER_AGENT = "WHG/World-Historical-Gazetteer (+https://whgazetteer.org)"
CACHE_SECONDS = 12 * 3600
CACHE_VERSION = 3
CONNECT_TIMEOUT = 5
READ_TIMEOUT = 45        # per query; Wikidata's own limit is 60 s
TOTAL_BUDGET = 55        # per request, across both stages (nginx gives up at 60)
ROW_LIMIT = 250          # stage-1 rows
MAX_ITEMS = 60           # distinct items returned

MIN_RADIUS_KM = 3.0
MAX_RADIUS_KM = 25.0     # beyond this the query service times out in dense places
MIN_BUFFER_KM = 2.0
BUFFER_FRACTION = 0.25

MAX_LANGS = 5
EXTRACT_CHARS = 240
EXTRACT_BATCH = 20       # MediaWiki's limit for intro extracts per request
EXTRACT_TIMEOUT = 6
EXTRACT_MIN_BUDGET = 8   # seconds left below which extracts are skipped (they are optional)
_LANG_RE = re.compile(r"^[a-z]{2,3}$")

KINDS = ("people", "archaeology", "events")
QID_RE = re.compile(r"^Q[1-9][0-9]{0,11}$")
_DATE = re.compile(r"^(-?)0*(\d{1,11})-")

LIFESPAN_YEARS = 120     # "possibly": how far a missing birth or death may lie from the other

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


@dataclass(frozen=True)
class Window:
    """A recipe's ``retrieval.temporal``: years as WHG writes them (-399 is 399 BCE)."""
    start: "int | None" = None
    end: "int | None" = None
    mode: str = "possibly"
    undated: bool = False

    def as_dict(self) -> dict:
        return {"start": self.start, "end": self.end, "mode": self.mode, "undated": self.undated}


def parse_window(raw) -> "Window | None":
    """``None`` (no window) or a validated ``Window``, by the recipe's own rules; raises
    ``ValueError`` (``RecipeError``). Years are integers, so nothing else reaches a query."""
    if raw is None:
        return None
    from places.locus_recipe import _parse_temporal
    t = _parse_temporal(raw, "temporal")
    return Window(t.get("start"), t.get("end"), t["mode"], bool(t.get("undated")))


def window_label(w: Window) -> str:
    if w.start is None:
        return f"up to {year_label(w.end)}"
    if w.end is None:
        return f"{year_label(w.start)} onwards"
    if w.start == w.end:
        return year_label(w.start)
    return f"{year_label(w.start)}–{year_label(w.end)}"


def date_filter_note(kind: str, w: Window) -> str:
    """What the answer was filtered on, in words, for the modal."""
    possibly = w.mode == "possibly"
    head = f"Filtered by the recipe's date window: {window_label(w)}, “{w.mode}”. "
    tail = " Years are used as Wikidata stores them, however approximate."
    if kind == "events":
        return (head + "Events whose date (point in time, or start to end) falls in or overlaps it; "
                "“possibly” and “definitely” make no difference here. Only dated events "
                "are searched, so none without a date is listed, whatever the recipe says about "
                "undated records." + tail)
    if kind == "people":
        rule = (f"People whose lives could overlap it, going by their birth and death years; where only "
                f"one of the two is recorded, the other is assumed to be within {LIFESPAN_YEARS} years of it."
                if possibly else
                "People whose recorded birth-to-death years overlap it or, where only one is recorded, "
                "whose recorded year falls in it.")
        none = "a birth or death year"
    else:
        rule = ("Sites with an inception or start year whose recorded years do not rule it out (a missing "
                "end counts as open)." if possibly else
                "Sites whose recorded years (inception or start, to end or demolition) overlap it or, "
                "where only the start is recorded, whose start falls in it.")
        rule += " A site with an end but no start counts as undated."
        rule += " Period and archaeological-culture labels are not read as dates."
        none = "an inception or start year"
    kept = (f" Items without {none} are included, because the recipe includes undated records; "
            "nothing shows that they belong to this period." if w.undated
            else f" Items without {none} are left out.")
    return head + rule + kept + tail


def _date_filter(kind: str, w: Window) -> str:
    """The SPARQL lines that restrict stage 1 to ``w``. Only integers are interpolated."""
    start = None if w.start is None else to_astronomical(int(w.start))
    end = None if w.end is None else to_astronomical(int(w.end))

    def overlap(lo: str, hi: str) -> str:
        parts = ([f"{lo} <= {end}"] if end is not None else []) + ([f"{hi} >= {start}"] if start is not None else [])
        return " && ".join(parts)

    # isLiteral: Wikidata's "unknown value" is a blank node, which is no date at all.
    if kind == "events":
        cond = overlap("YEAR(?when)", "COALESCE(YEAR(?until), YEAR(?when))")
        return ("\n  OPTIONAL { ?item wdt:P582 ?until . FILTER(isLiteral(?until)) }\n"
                f"  FILTER(isLiteral(?when) && {cond})")
    first, last = (("wdt:P569", "wdt:P570") if kind == "people"
                   else ("wdt:P571|wdt:P580", "wdt:P576|wdt:P582"))
    lines = (f"\n  OPTIONAL {{ ?item {first} ?from . FILTER(isLiteral(?from)) }}\n"
             f"  OPTIONAL {{ ?item {last} ?until . FILTER(isLiteral(?until)) }}\n")
    if w.mode == "definitely":
        cond = overlap("COALESCE(YEAR(?from), YEAR(?until))", "COALESCE(YEAR(?until), YEAR(?from))")
    elif kind == "people":
        cond = overlap(f"COALESCE(YEAR(?from), YEAR(?until) - {LIFESPAN_YEARS})",
                       f"COALESCE(YEAR(?until), YEAR(?from) + {LIFESPAN_YEARS})")
    else:                                   # archaeology, possibly: a missing end is open
        cond = " && ".join(([f"YEAR(?from) <= {end}"] if end is not None else [])
                           + ([f"(!BOUND(?until) || YEAR(?until) >= {start})"] if start is not None else []))
    if kind != "people":                    # an end with no start counts as undated (place#370)
        if w.undated:
            return lines + f"  FILTER(!BOUND(?from) || ({cond or 'true'}))"
        return lines + f"  FILTER(BOUND(?from){' && ' + cond if cond else ''})"
    if w.undated:
        return lines + f"  FILTER((!BOUND(?from) && !BOUND(?until)) || ({cond}))"
    return lines + f"  FILTER((BOUND(?from) || BOUND(?until)) && {cond})"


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


def parse_langs(raw) -> list:
    """An ordered, validated language list from a ``fr,de-CH,en`` string or a list: primary
    subtags only, lower case, letters only (a Wikipedia host is ``<code>.wikipedia.org``, so
    nothing else may through), no duplicates, at most ``MAX_LANGS``, ``en`` always present
    (last if the caller did not list it). The pseudo-code ``local`` is ignored."""
    items = raw.split(",") if isinstance(raw, str) else (raw if isinstance(raw, (list, tuple)) else [])
    out = []
    for x in items:
        code = str(x).strip().lower().split("-")[0].split("_")[0]
        if _LANG_RE.match(code) and code not in out:
            out.append(code)
    if "en" in out[:MAX_LANGS]:
        return out[:MAX_LANGS]
    return out[:MAX_LANGS - 1] + ["en"]


def _around(c: Circle, var: str) -> str:
    return (f'SERVICE wikibase:around {{ ?{var} wdt:P625 ?loc . '
            f'bd:serviceParam wikibase:center "Point({c.lon:.3f} {c.lat:.3f})"^^geo:wktLiteral ; '
            f'wikibase:radius "{c.radius_km:.1f}" }}')


def build_query(kind: str, c: Circle, window: "Window | None" = None) -> str:
    """Stage 1 (ranking) for ``kind`` over circle ``c``, no label service. Without ``window``
    nothing is optional; with one, the item's dates are read and filtered here, so that the
    ranking and the cut are over matching items only."""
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
    select, order = "?item ?sl", "DESC(?sl)"
    if window is not None:
        body += _date_filter(kind, window)
        if window.undated and kind != "events":     # dated matches are never cut to make room for undated ones
            dated = "(BOUND(?from) || BOUND(?until))" if kind == "people" else "BOUND(?from)"
            select += f" ({dated} AS ?dated)"
            order = "DESC(?dated) DESC(?sl)"
    return f"SELECT DISTINCT {select} WHERE {{\n  {body}\n}}\nORDER BY {order}\nLIMIT {ROW_LIMIT}"


_DETAIL_OPTIONAL = {
    "people": "OPTIONAL { ?item wdt:P569 ?start } OPTIONAL { ?item wdt:P570 ?end }\n"
              "  OPTIONAL { ?item wdt:P19 ?bp } OPTIONAL { ?item wdt:P20 ?dp }",
    "archaeology": "",
    "events": "OPTIONAL { ?item wdt:P580 ?start } OPTIONAL { ?item wdt:P582 ?end } OPTIONAL { ?item wdt:P585 ?pit }",
}
_DETAIL_SELECT = {"people": "?start ?end ?bpLabel ?dpLabel", "archaeology": "", "events": "?start ?end ?pit"}


def build_detail_query(kind: str, item_qids: list, langs: "list | None" = None,
                       window: "Window | None" = None) -> str:
    """Stage 2: label (in ``langs`` order), description, Wikipedia article in any of ``langs``,
    dates (and for people, the birth and death places) for the ranked items."""
    if kind not in KINDS:
        raise ValueError(f"unknown kind {kind!r}")
    clean = [q for q in item_qids if isinstance(q, str) and QID_RE.match(q)]
    if not clean or len(clean) != len(item_qids):
        raise ValueError("every QID must match Q<digits>")
    langs = parse_langs(langs or ["en"])
    values = " ".join(f"wd:{q}" for q in clean)
    # One constant pattern per language, UNIONed: `VALUES ?site` inside the OPTIONAL made the
    # query service time out on 60 items (measured 2026-12-01); this form takes ~4 s.
    articles = " UNION ".join(f"{{ ?wp schema:about ?item ; schema:isPartOf <https://{lg}.wikipedia.org/> }}" for lg in langs)
    label_langs = ",".join(langs + ["mul"])
    select, optional = _DETAIL_SELECT[kind], _DETAIL_OPTIONAL[kind]
    if kind == "archaeology" and window is not None:      # show the years the filter read
        select = "?start ?end"
        optional = "OPTIONAL { ?item wdt:P571|wdt:P580 ?start } OPTIONAL { ?item wdt:P576|wdt:P582 ?end }"
    return (f"SELECT ?item ?itemLabel ?itemDescription ?wp {select} WHERE {{\n  VALUES ?item {{ {values} }}\n"
            f"  OPTIONAL {{ {articles} }}\n"
            f"  {optional}\n"
            f'  SERVICE wikibase:label {{ bd:serviceParam wikibase:language "{label_langs}". }}\n}}')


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
    """Signed year from a query-service xsd:dateTime, as written: astronomical, so
    '-0489-09-12T00:00:00Z' is 490 BCE."""
    m = _DATE.match(iso or "")
    if not m:
        return None
    y = int(m.group(2))
    return -y if m.group(1) else y


def _qid_of(uri):
    q = (uri or "").rsplit("/", 1)[-1]
    return q if QID_RE.match(q) else None


_WP_URL = re.compile(r"^https://([a-z]{2,3})\.wikipedia\.org/wiki/[^\s]+$")


def _wikipedia_url(u, langs=None):
    """The URL if it is a desktop Wikipedia article in one of ``langs`` (default: any), else None."""
    m = _WP_URL.match(u) if isinstance(u, str) else None
    return u if m and (langs is None or m.group(1) in langs) else None


def _wp_lang(u):
    m = _WP_URL.match(u or "")
    return m.group(1) if m else None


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


def decorate(ranked: list, rows: list, langs: "list | None" = None, widest: bool = False) -> tuple:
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
        wp = _wikipedia_url(_val(r, "wp"), langs)
        # the article in the earliest-listed language wins (the query returns one row per language)
        if wp and (d["wp"] is None or langs.index(_wp_lang(wp)) < langs.index(_wp_lang(d["wp"]))):
            d["wp"] = wp
        for key, word in (("bpLabel", "born in"), ("dpLabel", "died in")):
            place = _val(r, key)
            if place and not QID_RE.match(place):
                role = f"{word} {place[:80]}"
                if role not in d["roles"]:
                    d["roles"].append(role)
        start = _year(_val(r, "start")) if _val(r, "start") else _year(_val(r, "pit"))
        end = _year(_val(r, "end"))
        if widest:          # a windowed answer: the widest of the recorded years, not whichever row came first
            d["start"] = min((y for y in (d["start"], start) if y is not None), default=None)
            d["end"] = max((y for y in (d["end"], end) if y is not None), default=None)
        else:
            d["start"] = start if d["start"] is None else d["start"]
            d["end"] = end if d["end"] is None else d["end"]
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
                      "start": to_historical(d.get("start")), "end": to_historical(d.get("end"))})
    return items, unlabelled


def _title_of(url: str) -> str:
    from urllib.parse import unquote
    return " ".join(unquote(url.rsplit("/wiki/", 1)[-1]).replace("_", " ").split())


def _wp_transport(lang: str, params: dict, timeout: float) -> tuple:
    if _running_tests():
        raise RuntimeError("Wikipedia is not called from automated tests")
    import requests
    resp = requests.get(f"https://{lang}.wikipedia.org/w/api.php", params=params, timeout=(CONNECT_TIMEOUT, timeout),
                        headers={"Accept": "application/json", "User-Agent": USER_AGENT})
    return resp.status_code, resp.text


def add_extracts(items: list, deadline: "float | None" = None) -> bool:
    """Set ``extract`` (a short plain-text introduction, ``EXTRACT_CHARS`` at most) and
    ``extract_lang`` on items that have a Wikipedia article, in place. Optional: returns False
    if any batch failed or time ran out (the caller then does not cache the answer, so the next
    ask tries again); items simply lack an extract."""
    import json
    import time
    by_lang = {}
    for it in items:
        lg = _wp_lang(it.get("wikipedia_url"))
        if lg:
            by_lang.setdefault(lg, []).append(it)
    ok = True
    for lg, group in by_lang.items():
        for i in range(0, len(group), EXTRACT_BATCH):
            batch = group[i:i + EXTRACT_BATCH]
            left = EXTRACT_TIMEOUT if deadline is None else min(EXTRACT_TIMEOUT, deadline - time.monotonic())
            if left < 2 or (deadline is not None and deadline - time.monotonic() < EXTRACT_MIN_BUDGET - EXTRACT_TIMEOUT):
                return False
            params = {"action": "query", "prop": "extracts", "exintro": 1, "explaintext": 1, "exchars": EXTRACT_CHARS,
                      "exlimit": EXTRACT_BATCH, "redirects": 1, "format": "json", "formatversion": 2,
                      "titles": "|".join(_title_of(it["wikipedia_url"]) for it in batch)}
            try:
                code, text = _wp_transport(lg, params, left)
                q = json.loads(text)["query"] if code == 200 else None
            except Exception:  # noqa: BLE001 — optional: a failure is a missing extract
                q = None
            if not isinstance(q, dict):
                ok = False
                continue
            alias = {}
            for m in (q.get("normalized") or []) + (q.get("redirects") or []):
                if isinstance(m, dict) and m.get("from") and m.get("to"):
                    alias[m["from"]] = m["to"]
            got = {p.get("title"): (p.get("extract") or "").strip() for p in q.get("pages") or [] if isinstance(p, dict)}
            for it in batch:
                t = _title_of(it["wikipedia_url"])
                for _ in range(3):
                    t = alias.get(t, t)
                ex = got.get(t)
                if ex:
                    it["extract"] = ex[:EXTRACT_CHARS + 40]
                    it["extract_lang"] = lg
    return ok


def cache_key(kind: str, c: Circle, langs: "list | None" = None, window: "Window | None" = None) -> str:
    canon = f"v{CACHE_VERSION}|{kind}|{c.lon:.3f}|{c.lat:.3f}|{c.radius_km:.1f}"
    if langs is not None:
        canon += "|" + ",".join(langs)
    if window is not None:
        canon += f"|w:{window.start}:{window.end}:{window.mode}:{int(window.undated)}"
    return "wdrel:" + hashlib.sha256(canon.encode("utf-8")).hexdigest()


def _cache_get(key):
    from django.core.cache import cache
    try:
        return cache.get(key)
    except Exception:  # noqa: BLE001 — an unreadable cache means "ask again"
        return None


def _cache_set(key, value):
    from django.core.cache import cache
    try:
        cache.set(key, value, CACHE_SECONDS)
    except Exception:  # noqa: BLE001
        pass


def fetch_related(kind: str, c: "Circle | None", langs=None, window: "Window | None" = None) -> dict:
    """The endpoint payload for one kind over circle ``c``. Never raises: every failure is a
    ``status`` the page words as what it is ("could not be reached" is not "none found")."""
    langs = parse_langs(langs)
    base = {"kind": kind, "source": "Wikidata (CC0)", "circle": c.as_dict() if c else None, "langs": langs}
    if kind not in KINDS:
        return {**base, "status": STATUS_UNAVAILABLE, "items": [], "detail": "unknown kind"}
    if window is not None:
        base["window"] = window.as_dict()
        base["date_filter"] = date_filter_note(kind, window)
    if c is None:
        return {**base, "status": STATUS_NO_LOCATION, "items": []}
    base["query_url"] = WDQS_UI + quote(build_query(kind, c, window), safe="")
    hit = _cache_get(cache_key(kind, c, langs, window))
    if hit is not None:
        return {**base, **hit, "cached": True}
    try:
        import time
        deadline = time.monotonic() + TOTAL_BUDGET
        ranked_key = cache_key(kind, c, window=window)
        stage1 = _cache_get(ranked_key)                         # language-free: shared by every language
        if stage1 is None:
            ranked, row_cap, item_cap = rank(kind, _run(build_query(kind, c, window), deadline))
            stage1 = {"ranked": ranked, "row_cap": row_cap, "item_cap": item_cap}
            _cache_set(ranked_key, stage1)
        ranked = stage1["ranked"]
        if ranked:
            rows = _run(build_detail_query(kind, [r["qid"] for r in ranked], langs, window), deadline)
            items, unlabelled = decorate(ranked, rows, langs, widest=window is not None)
            extracts_ok = add_extracts(items, deadline)
        else:
            items, unlabelled, extracts_ok = [], 0, True
    except _Failure as f:
        logger.warning("wikidata related %s %s: %s %s", kind, c.as_dict(), f.status, f.detail)
        return {**base, "status": f.status, "items": [], "detail": f.detail}
    body = {"status": STATUS_OK, "items": items, "unlabelled_omitted": unlabelled,
            "truncated": bool(stage1["row_cap"] or stage1["item_cap"]), "shown_cap": MAX_ITEMS}
    if extracts_ok:
        _cache_set(cache_key(kind, c, langs, window), body)     # a degraded answer is shown, not kept
    return {**base, **body, "cached": False}


# ── Nearby Wikipedia articles (the Elsewhere panel) ──────────────────────────────────────
# Wikipedia's own coordinate search (MediaWiki GeoData) around the same circle: articles
# about things that are not people, sites or events, or that Wikidata does not type that way.
# One request: ``generator=geosearch`` with intro extracts, so it costs one call. GeoData
# allows at most 10 km and, with extracts, 20 articles. The first listed language is asked;
# if it yields fewer than ``NEARBY_ENOUGH`` and is not English, English is asked as well.
# With a date window: ``NEARBY_POOL`` articles, one Wikidata query for their dates (serial),
# the window applied here, then summaries for the nearest ``NEARBY_LIMIT`` that pass.
NEARBY = "nearby"
NEARBY_MAX_RADIUS_KM = 10.0
NEARBY_LIMIT = 20
NEARBY_POOL = 100       # articles dated and filtered when there is a date window, per language
NEARBY_ENOUGH = 8


def nearby_params(c: Circle, window: "Window | None" = None) -> dict:
    params = {"action": "query", "generator": "geosearch", "ggscoord": f"{c.lat:.3f}|{c.lon:.3f}",
              "ggsradius": int(min(c.radius_km, NEARBY_MAX_RADIUS_KM) * 1000), "format": "json", "formatversion": 2}
    if window is None:
        return {**params, "ggslimit": NEARBY_LIMIT, "prop": "extracts|coordinates", "exintro": 1, "explaintext": 1,
                "exchars": EXTRACT_CHARS, "exlimit": NEARBY_LIMIT, "colimit": NEARBY_LIMIT}
    # a bigger pool to filter, with each article's Wikidata item; summaries only for those kept
    return {**params, "ggslimit": NEARBY_POOL, "prop": "coordinates|pageprops", "ppprop": "wikibase_item",
            "colimit": NEARBY_POOL}


def _nearby_items(lang: str, pages: list, c: Circle) -> list:
    out = []
    for p in pages:
        if not isinstance(p, dict) or not p.get("title"):
            continue
        co = (p.get("coordinates") or [{}])[0]
        dist = None
        if isinstance(co.get("lat"), (int, float)) and isinstance(co.get("lon"), (int, float)):
            dist = round(_haversine_km(c.lon, c.lat, co["lon"], co["lat"]), 1)
        title = str(p["title"])[:200]
        item = {"title": title, "lang": lang, "dist_km": dist,
                "url": f"https://{lang}.wikipedia.org/wiki/" + quote(title.replace(" ", "_"), safe="_(),:'"),
                "extract": (p.get("extract") or "").strip()[:EXTRACT_CHARS + 40]}
        qid = (p.get("pageprops") or {}).get("wikibase_item")
        if isinstance(qid, str) and QID_RE.match(qid):
            item["qid"] = qid
        out.append(item)
    out.sort(key=_by_distance)
    return out


def _by_distance(item: dict) -> tuple:
    return (item["dist_km"] is None, item["dist_km"] or 0)


# ── dating the nearby articles (place#370) ───────────────────────────────────────────────
_NEARBY_FROM = ("P571", "P580")     # inception, start time
_NEARBY_UNTIL = ("P576", "P582")    # dissolved or demolished, end time
_NEARBY_PROPS = ("P31", "P569", "P570") + _NEARBY_FROM + _NEARBY_UNTIL + ("P585",)


def build_nearby_dates_query(item_qids: list) -> str:
    """One row per (item, property, value) for the dates of ``item_qids``, plus a row saying
    which are humans. No filtering here: ``window_test`` does it, so the window is not sent."""
    if not item_qids or not all(isinstance(q, str) and QID_RE.match(q) for q in item_qids):
        raise ValueError("every QID must match Q<digits>")
    values = " ".join(f"wd:{q}" for q in item_qids)
    props = " ".join(f"wdt:{p}" for p in _NEARBY_PROPS)
    return (f"SELECT ?item ?p ?v WHERE {{\n  VALUES ?item {{ {values} }}\n  VALUES ?p {{ {props} }}\n  ?item ?p ?v .\n"
            "  FILTER((?p = wdt:P31 && ?v = wd:Q5) || (?p != wdt:P31 && isLiteral(?v)))\n}")


def nearby_dates(rows: list) -> dict:
    """``{qid: {"human": bool, "P569": [years], …}}``; years astronomical, as the service gives them."""
    out = {}
    for r in rows:
        qid = _qid_of(_val(r, "item"))
        prop = (_val(r, "p") or "").rsplit("/", 1)[-1]
        if not qid or prop not in _NEARBY_PROPS:
            continue
        facts = out.setdefault(qid, {"human": False})
        if prop == "P31":
            facts["human"] = True
            continue
        y = _year(_val(r, "v"))
        if y is not None:
            facts.setdefault(prop, []).append(y)
    return out


def window_test(facts: "dict | None", w: Window) -> tuple:
    """``(passes, from_year, until_year)`` for one item against ``w``, by the rules of the
    People and Archaeology filters. ``passes`` is None when the item has none of the years
    read (undated: the caller keeps it only if the recipe says so). Years are astronomical."""
    facts = facts or {}
    human = bool(facts.get("human"))
    firsts = [y for p in (("P569",) if human else _NEARBY_FROM) for y in facts.get(p, [])]
    lasts = [y for p in (("P570",) if human else _NEARBY_UNTIL) for y in facts.get(p, [])]
    first = min(firsts) if firsts else None
    last = max(lasts) if lasts else None
    possibly = w.mode == "possibly"
    if first is None and (last is None or not human):
        # a place with an end but no start says nothing about when it began: undated (place#370)
        points = facts.get("P585", [])
        if not points:
            return None, None, last
        first, last = min(points), max(points)
        lo, hi = first, last
    elif not possibly:
        lo, hi = (first if first is not None else last), (last if last is not None else first)
    elif human:
        lo = first if first is not None else last - LIFESPAN_YEARS
        hi = last if last is not None else first + LIFESPAN_YEARS
    else:                           # a missing end is open
        lo, hi = first, last
    start = None if w.start is None else to_astronomical(w.start)
    end = None if w.end is None else to_astronomical(w.end)
    passes = (end is None or lo is None or lo <= end) and (start is None or hi is None or hi >= start)
    return passes, first, last


def nearby_filter_note(w: Window) -> str:
    possibly = w.mode == "possibly"
    rule = (f"A person is kept if their life could overlap it (a missing birth or death is assumed to be within "
            f"{LIFESPAN_YEARS} years of the other); anything else needs an inception or start year, and "
            "is kept unless its dissolution or end rules it out (with an end alone it counts as undated)." if possibly else
            "An article is kept if the years recorded for its subject (birth to death, or inception or start to "
            "dissolution or end, or the single year recorded) overlap it. An end with no start counts as undated.")
    kept = (" Undated articles are included, because the recipe includes undated records; "
            "nothing shows that they belong to this period." if w.undated
            else " Undated articles are left out.")
    return (f"Filtered by the recipe's date window: {window_label(w)}, “{w.mode}”, using the dates Wikidata "
            f"records for each article's subject. {rule}{kept}")


def fetch_nearby(c: "Circle | None", langs=None, window: "Window | None" = None) -> dict:
    """Payload for the Elsewhere panel's nearby-articles block. Never raises.

    With ``window`` (place#370) a larger pool is found, its items' dates are looked up in one
    query per language asked, and only articles passing the window are returned. A failure
    that leaves nothing to show is reported as that failure, never as an empty list."""
    import json
    import time
    langs = parse_langs(langs)
    base = {"kind": NEARBY, "source": "Wikipedia (CC BY-SA 4.0)", "circle": c.as_dict() if c else None, "langs": langs}
    if window is not None:
        base["window"] = window.as_dict()
        base["date_filter"] = nearby_filter_note(window)
    if c is None:
        return {**base, "status": STATUS_NO_LOCATION, "items": []}
    base["radius_km"] = min(c.radius_km, NEARBY_MAX_RADIUS_KM)
    base["radius_cut"] = c.radius_km > NEARBY_MAX_RADIUS_KM
    key = cache_key(NEARBY, c, langs, window)
    hit = _cache_get(key)
    if hit is not None:
        return {**base, **hit, "cached": True}
    deadline = time.monotonic() + (20 if window is None else TOTAL_BUDGET)
    items, asked, failed, seen = [], [], None, set()
    counts = {"checked": 0, "outside": 0, "undated": 0, "pool_cut": False}
    for lg in ([langs[0]] + (["en"] if langs[0] != "en" else [])):
        if lg != langs[0] and len(items) >= NEARBY_ENOUGH:
            break
        left = min(EXTRACT_TIMEOUT + 4, deadline - time.monotonic())
        if left < 2:
            failed = failed or (STATUS_TIMEOUT, "out of time", "search")
            break
        try:
            code, text = _wp_transport(lg, nearby_params(c, window), left)
            if code == 429:
                failed = (STATUS_BUSY, "Wikipedia asked us to slow down", "search")
                continue
            if code != 200:
                failed = (STATUS_UNAVAILABLE, f"HTTP {code}", "search")
                continue
            pages = (json.loads(text).get("query") or {}).get("pages") or []
        except Exception as e:  # noqa: BLE001
            failed = ((STATUS_TIMEOUT, "no answer", "search") if "Timeout" in type(e).__name__
                      else (STATUS_UNAVAILABLE, type(e).__name__, "search"))
            continue
        found = []
        for it in _nearby_items(lg, pages, c):
            ids = {it["title"].lower(), it.get("qid") or it["title"].lower()}
            if not ids & seen:
                seen |= ids
                found.append(it)
        if window is not None:
            qids = [i["qid"] for i in found if i.get("qid")]
            try:
                dates = nearby_dates(_run(build_nearby_dates_query(qids), deadline)) if qids else {}
            except _Failure as f:
                failed = (f.status, f.detail, "dates")       # unchecked articles are not shown as filtered
                break
            counts["checked"] += len(found)
            counts["pool_cut"] = counts["pool_cut"] or len(pages) >= NEARBY_POOL
            for it in found:
                passes, first, last = window_test(dates.get(it.get("qid")), window)
                if passes:
                    it.update(dated=True, start=to_historical(first), end=to_historical(last))
                    items.append(it)
                elif passes is None:
                    counts["undated"] += 1
                    if window.undated:
                        it["dated"] = False
                        if last is not None:            # an end alone: shown, but not filtered on
                            it["end_only"] = to_historical(last)
                        items.append(it)
                else:
                    counts["outside"] += 1
        else:
            items += found
        asked.append(lg)
    if failed is not None and (not asked or not items):     # say why; do not call it "none found"
        st, detail, step = failed
        logger.warning("wikipedia nearby %s (%s): %s %s", c.as_dict(), step, st, detail)
        return {**base, "status": st, "items": [], "detail": detail, "failed_step": step}
    # dated matches are never cut to make room for undated ones
    items.sort(key=lambda i: (i.get("dated") is False,) + _by_distance(i))
    passed = len(items)
    items = items[:NEARBY_LIMIT]
    extracts_ok = True
    if window is not None and items:
        for it in items:
            it["wikipedia_url"] = it["url"]
        extracts_ok = add_extracts(items, deadline)
        for it in items:
            del it["wikipedia_url"]
            it.pop("extract_lang", None)
    body = {"status": STATUS_OK, "items": items, "asked": asked}
    if window is not None:
        body["filter"] = {**counts, "passed": passed}
    if failed is None and extracts_ok:
        _cache_set(key, body)            # a partly failed answer is shown, not kept
    return {**base, **body, "partial": failed is not None, "cached": False}
