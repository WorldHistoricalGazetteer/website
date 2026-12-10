"""Attribution, licence and citation for what the public Atlas pages show.

ONE builder for a contributed Dataset's credit (``dataset_credits``) and one for
the list of sources behind a set of records (``source_terms``), so the
Gazetteers panel, the place details panel, the Record page, the Locus page and
the public dataset page cannot disagree about whose data it is, on what terms,
or how to cite it.

* Licence: ``licensing.statements.terms_for`` (nothing is asserted where no
  licence is recorded), with WHG's overlay alongside, never instead.
* Citation: the contributor's own ``Dataset.citation``, verbatim, else one built
  from the dataset's CSL (``utils.csl_citation_formatter.csl_citation``, the
  same CSL the dataset page formats).
* Credit: the dataset's CRediT ``Contribution`` rows, else its free-text
  ``creator``. The free-text field names the dataset's creator(s), NOT a rights
  holder, and is labelled so.
* Reference sources (gn, tgn, ...) keep the registry's ``citation_text``
  verbatim (place#139: the structured-citation decisions are deferred).

Visibility (place#310, place#371): ``dataset_credits`` and ``source_terms`` take
the viewer and drop every dataset and namespace that viewer may not see, so a
caller cannot leak a private or embargoed dataset through them by forgetting
to filter first.
"""
from __future__ import annotations

import json
from collections import OrderedDict

from django.conf import settings
from django.urls import reverse

from licensing.statements import terms_for

PUBLISHER = "World Historical Gazetteer"
_SITE_FALLBACK = "https://whgazetteer.org/"


def site_url(path: str, request=None) -> str:
    """An absolute URL for ``path`` on this site."""
    if request is not None:
        return request.build_absolute_uri(path)
    base = (getattr(settings, "URL_FRONT", None) or _SITE_FALLBACK).rstrip("/")
    return base + path


def dataset_page_path(pk) -> str:
    return reverse("datasets:ds_places", kwargs={"id": pk})


def overlay() -> dict:
    return getattr(settings, "WHG_OVERLAY_LICENSE", None) or {}


# ── plain-text citation (APA-like) ──────────────────────────────────────────

def _initials(given: str) -> str:
    parts = []
    for word in (given or "").replace(".", " ").split():
        for piece in word.split("-"):
            if piece:
                parts.append(piece[0].upper() + ".")
    return " ".join(parts)


def _csl_name(n: dict) -> str:
    if n.get("literal"):
        return n["literal"]
    family = (n.get("family") or "").strip()
    ini = _initials(n.get("given") or "")
    return f"{family}, {ini}" if family and ini else (family or ini)


def _join_names(names: list[str]) -> str:
    if not names:
        return ""
    if len(names) == 1:
        return names[0]
    return ", ".join(names[:-1]) + ", & " + names[-1]


def csl_year(csl: dict):
    try:
        return csl["issued"]["date-parts"][0][0] or None
    except (KeyError, IndexError, TypeError):
        return None


def format_citation(csl: dict) -> str:
    """A plain-text, APA-like citation of a dataset from its CSL: the same fields
    the client-side formatter (citationFormatter.js) is handed, so the two agree
    in substance (authors, year, title, publisher, DOI or URL)."""
    title = (csl.get("title") or "").strip() or "Untitled"
    year = csl_year(csl) or "n.d."
    authors = _join_names([_csl_name(a) for a in csl.get("author") or [] if isinstance(a, dict)])
    link = f"https://doi.org/{csl['DOI']}" if csl.get("DOI") else (csl.get("URL") or "")
    publisher = csl.get("publisher") or PUBLISHER
    if authors:
        head = f"{authors} ({year}). {title} [Data set]."
    else:
        head = f"{title} ({year}) [Data set]."
    return " ".join(x for x in (head, f"{publisher}.", link) if x)


def access_date(today=None) -> str:
    import datetime
    from django.utils import timezone
    d = today or (timezone.localdate() if settings.USE_TZ else datetime.date.today())
    return f"{d.day} {d.strftime('%B %Y')}"


def record_citation(title: str, record_id: str, dataset_citation: str, url: str, today=None) -> str:
    """How to cite one record: the record, the dataset it belongs to (cited as the
    dataset's own citation says), where it was read and when."""
    ds = (dataset_citation or "").strip().rstrip(".")
    title = (title or "").strip() or record_id
    return (f"“{title}” (record {record_id}). In {ds}. {url}. "
            f"Accessed {access_date(today)}.")


def locus_citation(pid: str, minted_at, url: str, today=None) -> str:
    """How to cite a minted locus. Its membership is re-computed on every visit,
    so the access date is part of the citation."""
    year = getattr(minted_at, "year", None) or "n.d."
    return f"Locus {pid} ({year}). {PUBLISHER}. {url}. Accessed {access_date(today)}."


# ── contributed datasets ───────────────────────────────────────────────────

def _visible_pks(user, pks) -> set[int]:
    from api.dataset_access import visible_dataset_pks
    return visible_dataset_pks(user, pks)


def _contributions_by_pk(pks) -> dict:
    """``{pk: [Contribution, ...]}`` for many datasets, in one query."""
    from django.contrib.contenttypes.models import ContentType
    from datasets.models import Dataset
    from persons.models import Contribution
    out: dict = {pk: [] for pk in pks}
    if not pks:
        return out
    ct = ContentType.objects.get_for_model(Dataset)
    rows = (Contribution.objects
            .filter(content_type=ct, object_id__in=[str(p) for p in pks])
            .select_related("person").order_by("order", "id"))
    for c in rows:
        try:
            out.setdefault(int(c.object_id), []).append(c)
        except (TypeError, ValueError):
            continue
    return out


def _people(contribs) -> list[dict]:
    """One entry per person, in contribution order, with all their CRediT roles."""
    people: "OrderedDict[int, dict]" = OrderedDict()
    for c in contribs:
        p = c.person
        entry = people.get(p.pk)
        if entry is None:
            entry = people[p.pk] = {
                "name": p.literal or str(p) or "Unnamed",
                "orcid": f"https://orcid.org/{p.orcid}" if p.orcid else "",
                "roles": [],
            }
        label = str(c.get_role_display())
        if label not in entry["roles"]:
            entry["roles"].append(label)
    return list(people.values())


def _free_text_people(text: str) -> list[dict]:
    """The free-text ``creator`` as display entries (ORCiDs separated out)."""
    from utils.csl_citation_formatter import parse_names
    out = []
    for n in parse_names(text or ""):
        if n.get("literal"):
            name = n["literal"]
        else:
            name = " ".join(x for x in (n.get("given"), n.get("family")) if x and x != "Unknown")
        if name:
            out.append({"name": name, "orcid": n.get("ORCID", ""), "roles": []})
    return out


#: What every surface says where a public dataset has no licence recorded: the
#: substance of ``licensing.statements.terms_text`` for that case, shortened.
NO_LICENCE_TEXT = ("No licence is recorded in WHG for this dataset. WHG asserts no terms on "
                   "the contributor's behalf, and their absence is not a grant of permission.")


def _licence_view(terms: dict) -> dict | None:
    src = terms.get("source")
    if not src:
        return None
    return {"spdx_id": src["spdx_id"], "label": src["label"], "url": src["url"],
            "permits_commercial": src.get("permits_commercial"),
            "attribution_required": src.get("attribution_required"),
            "no_derivatives": src.get("no_derivatives"),
            "custom": src.get("custom")}


def build_dataset_credit(ds, contribs, request=None) -> dict:
    """The credit for one Dataset ALREADY KNOWN to be visible to the viewer.
    Prefer ``dataset_credits``, which checks that and batches the queries."""
    from utils.csl_citation_formatter import _person_to_csl, csl_citation

    structured = [_person_to_csl(c.person) for c in contribs]
    try:
        csl = json.loads(csl_citation(ds, structured=structured))
    except (TypeError, ValueError):
        csl = {}
    if "error" in csl:
        csl = {"type": "dataset", "title": ds.title or ""}
    page = site_url(dataset_page_path(ds.pk), request)
    # Cited as published in WHG: the dataset's page here. Its own homepage is kept
    # separately (``webpage``); a DOI, where there is one, is preferred by both
    # the formatter here and citation-js.
    csl["URL"] = page
    for k in ("description", "record_count", "source", "source_citation"):
        csl.pop(k, None)

    own = (ds.citation or "").strip()
    terms = terms_for(ds)
    people = _people(contribs)
    credit_source = "credit" if people else ("free_text" if (ds.creator or "").strip() else None)
    if not people:
        people = _free_text_people(ds.creator)
    doi = csl.get("DOI") or ""
    return {
        "id": ds.pk,
        "label": ds.label,
        "title": ds.title,
        "page_url": page,
        "page_path": dataset_page_path(ds.pk),
        "webpage": ds.webpage or "",
        "doi": doi,
        "doi_url": f"https://doi.org/{doi}" if doi else "",
        "creators": people,
        "creators_source": credit_source,
        "citation": own or format_citation(csl),
        "citation_source": "contributor" if own else "generated",
        "csl": csl,
        "csl_json": json.dumps(csl),
        "licence": _licence_view(terms),
        "licence_recorded": terms["recorded"],
        "licence_note": "" if terms["recorded"] else NO_LICENCE_TEXT,
        "rights_statement": terms["rights_statement"],
        "license_source": terms["license_source"],
        "overlay": terms["overlay"],
    }


def dataset_credits(datasets_or_pks, user, request=None) -> dict:
    """``{dataset_pk: credit}`` for the datasets ``user`` may see; the rest are
    silently absent. A fixed number of queries however many datasets."""
    from datasets.models import Dataset
    pks = set()
    for d in datasets_or_pks or ():
        pk = getattr(d, "pk", d)
        try:
            pks.add(int(pk))
        except (TypeError, ValueError):
            continue
    visible = _visible_pks(user, pks)
    if not visible:
        return {}
    rows = list(Dataset.objects.filter(pk__in=visible).select_related("license"))
    contribs = _contributions_by_pk([d.pk for d in rows])
    return {d.pk: build_dataset_credit(d, contribs.get(d.pk, []), request) for d in rows}


def dataset_credit(dataset, user, request=None) -> dict | None:
    """``dataset_credits`` for one dataset; None when ``user`` may not see it."""
    return dataset_credits([dataset], user, request).get(getattr(dataset, "pk", dataset))


def public_credit(credit: dict | None) -> dict | None:
    """The JSON-safe subset of a credit for an API response or a page script."""
    if not credit:
        return None
    keys = ("id", "title", "page_url", "doi", "doi_url", "creators", "creators_source",
            "citation", "citation_source", "licence", "licence_recorded",
            "licence_note", "rights_statement", "overlay")
    return {k: credit[k] for k in keys}


# ── the sources behind a set of records ────────────────────────────────────

def _reference_terms(namespaces, user) -> list[dict]:
    from api.models import GazetteerRegistryEntry
    codes = sorted({str(n).strip().lower() for n in namespaces if n and str(n).strip()} - {"whg"})
    if not codes:
        return []
    rows = (GazetteerRegistryEntry.objects.visible_to(user)
            .filter(namespace__in=codes, entry_class="authority")
            .values("namespace", "name", "citation_text", "description", "rights_holder",
                    "source_url", "license_url", "license__spdx_id", "license__label",
                    "license__url"))
    out = []
    for r in rows:
        lic = None
        if r["license__spdx_id"]:
            lic = {"spdx_id": r["license__spdx_id"], "label": r["license__label"] or "",
                   "url": r["license_url"] or r["license__url"] or ""}
        out.append({
            "kind": "reference",
            "key": r["namespace"],
            "name": r["name"] or r["namespace"],
            "licence": lic,
            "licence_recorded": lic is not None,
            "rights_holder": r["rights_holder"] or "",
            "citation": r["citation_text"] or "",
            "source_url": r["source_url"] or "",
        })
    out.sort(key=lambda s: s["name"].lower())
    return out


def source_terms(namespaces=(), dataset_pks=(), user=None, request=None) -> dict:
    """The sources of the records a page shows, and their terms:
    ``{"sources": [...], "whg": overlay}``. Reference sources come from the
    registry rows ``user`` may see (an embargoed namespace is absent);
    contributed datasets through ``dataset_credits`` (a hidden dataset is
    absent). Three to five queries in all."""
    sources = _reference_terms(namespaces, user)
    credits = dataset_credits(dataset_pks, user, request)
    contributed = []
    for c in sorted(credits.values(), key=lambda c: (c["title"] or "").lower()):
        contributed.append({
            "kind": "contributed",
            "key": c["label"],
            "id": c["id"],
            "name": c["title"],
            "licence": c["licence"],
            "licence_recorded": c["licence_recorded"],
            "licence_note": c["licence_note"],
            "creators": [p["name"] for p in c["creators"]],
            "citation": c["citation"],
            "page_url": c["page_path"],
        })
    return {"sources": contributed + sources, "whg": overlay()}


def ids_in(obj, namespaces: set, dataset_pks: set) -> None:
    """Collect, from a nested JSON-like structure, the namespaces of gateway place
    ids (``gn:123``) and the dataset ids of contributed records (a ``dataset_id``
    beside a ``place_id``, or a ``whg:<dataset>:<src>`` id)."""
    from api.dataset_access import parse_contributed_id
    if isinstance(obj, dict):
        pid = obj.get("place_id")
        if isinstance(obj.get("dataset_id"), int) and pid is not None:
            dataset_pks.add(obj["dataset_id"])
        elif isinstance(pid, str) and ":" in pid:
            ns = pid.split(":", 1)[0].lower()
            if ns == "whg":
                parsed = parse_contributed_id(pid)
                if parsed:
                    dataset_pks.add(parsed[0])
            else:
                namespaces.add(ns)
        for v in obj.values():
            if isinstance(v, (dict, list)):
                ids_in(v, namespaces, dataset_pks)
    elif isinstance(obj, list):
        for v in obj:
            ids_in(v, namespaces, dataset_pks)


# ── citing WHG itself (/license/) ──────────────────────────────────────────

#: The platform citation: the documentation FAQ's form ("How do I cite WHG?"),
#: with the access date in place of a fixed year, since the site changes.
WHG_PLATFORM_CITATION = ("World Historical Gazetteer. Pittsburgh: University of Pittsburgh. "
                         "https://whgazetteer.org")


def whg_software_citation() -> str:
    """The software citation, read from the repository's ``CITATION.cff`` (its
    authors, date, title, version and repository; nothing is added), or "" when
    the file cannot be read."""
    from pathlib import Path
    try:
        import yaml
        cff = yaml.safe_load((Path(settings.BASE_DIR) / "CITATION.cff").read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001 — a missing or bad file just omits the line
        return ""
    if not isinstance(cff, dict) or not cff.get("title"):
        return ""
    names = []
    for a in cff.get("authors") or []:
        if not isinstance(a, dict):
            continue
        if a.get("name"):
            names.append(a["name"])
        elif a.get("family-names"):
            ini = _initials(a.get("given-names") or "")
            names.append(f"{a['family-names']}, {ini}" if ini else a["family-names"])
    year = str(cff.get("date-released") or "")[:4] or "n.d."
    version = f" (Version {cff['version']})" if cff.get("version") else ""
    link = (f"https://doi.org/{cff['doi']}" if cff.get("doi")
            else cff.get("repository-code") or cff.get("url") or "")
    head = f"{_join_names(names)} ({year}). " if names else ""
    return f"{head}{cff['title']}{version} [Computer software]. {link}".strip()
