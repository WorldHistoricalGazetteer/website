"""Web addresses for the identifiers a record's links carry (``wd:Q5684``, ``gn:98228``,
or a full URL), so they can be shown as links that work (place#371 walkthrough)."""
import re

_HTTP = re.compile(r"^https?://[^\s<>\"']+$", re.I)

# Namespace -> address template, each with the shape its local identifier must have.
_TEMPLATES = {
    "wd": (r"Q\d+", "https://www.wikidata.org/wiki/{}"),
    "gn": (r"\d+", "https://www.geonames.org/{}"),
    "tgn": (r"\d+", "https://www.getty.edu/research/vocabularies/tgn/{}"),
    "pl": (r"\d+", "https://pleiades.stoa.org/places/{}"),
    "viaf": (r"\d+", "https://viaf.org/viaf/{}"),
    "gnd": (r"[\dX-]+", "https://d-nb.info/gnd/{}"),
    "tm": (r"\d+", "https://www.trismegistos.org/place/{}"),
}


def link_address(identifier) -> str:
    """The address for ``identifier``, or "" where none can be given safely."""
    s = str(identifier or "").strip()
    if _HTTP.match(s):
        return s
    ns, _, local = s.partition(":")
    ns = ns.lower()
    if ns == "loc" and re.fullmatch(r"(sh|n|no|nb|nr)\d+", local):
        kind = "subjects" if local.startswith("sh") else "names"
        return f"https://id.loc.gov/authorities/{kind}/{local}"
    pattern, template = _TEMPLATES.get(ns, (None, None))
    if pattern and re.fullmatch(pattern, local):
        return template.format(local)
    return ""


def addressed_links(links) -> list:
    """``links`` with an ``href`` on each (possibly ""), dropping those that name nothing
    (an empty identifier, or one like ``wd:None``)."""
    out = []
    for link in links or []:
        if not isinstance(link, dict):
            continue
        ident = str(link.get("identifier") or link.get("uri") or "").strip()
        if not ident or ident.rpartition(":")[2].lower() in ("", "none", "null"):
            continue
        out.append({**link, "href": link_address(ident)})
    return out
