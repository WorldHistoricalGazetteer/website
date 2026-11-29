"""Placeholder link identifiers in uploads (place#328).

A placeholder is the value an export writes where it had none: ``wd:None``, ``gn:null``,
``nan``, ``undefined``, an empty local part. It is not an identifier, so it is never
stored as a ``place_link``. The definition is the concordance's
(``places.concordance.is_placeholder_identifier``, place#325), not a copy of it; this
module only applies it to an uploaded feature's ``links`` in the form the ingest stores
them (trailing ``/`` removed, known URL forms aliased: ``https://www.wikidata.org/wiki/None``
is stored as ``wd:None``).

Validation reports each placeholder to the contributor (``placeholder_link_reports``,
pushed to the task's fix list with ``report_only`` so nothing is rewritten in the file);
the insert step drops them (``is_placeholder_link``), so the report and the database
agree.
"""
from django.utils.html import escape

from places.concordance import is_placeholder_identifier


def stored_link_identifier(raw):
    """The identifier as the LPF insert stores it (``validation.create_dataset``)."""
    from datasets.utils import aliasIt
    s = str(raw if raw is not None else "").strip().rstrip("/")
    try:
        return aliasIt(s)
    except Exception:
        return s


def is_placeholder_link(raw) -> bool:
    """True if ``raw`` is a placeholder as supplied OR once stored."""
    return is_placeholder_identifier(raw) or is_placeholder_identifier(stored_link_identifier(raw))


def placeholder_link_reports(feature):
    """One report dict per placeholder in ``feature['links']`` (empty list if none).

    Shaped like a validation fix (``feature_id``, ``path``, ``description``) so the upload
    page lists it with the fixes; ``report_only`` tells the insert step not to apply it as
    a rewrite. The contributor's value is HTML-escaped: the page renders ``description``
    as HTML."""
    links = feature.get("links") if isinstance(feature, dict) else None
    if not isinstance(links, list):
        return []
    feature_id = feature.get("@id", feature.get("id", "-- no @id --"))
    out = []
    for i, link in enumerate(links):
        ident = link.get("identifier") if isinstance(link, dict) else link
        if not is_placeholder_link(ident):
            continue
        shown = "(empty)" if ident is None or str(ident).strip() == "" else str(ident)
        out.append({
            "feature_id": feature_id,
            "path": f"features.0.links.{i}.identifier",
            "report_only": True,
            "placeholder": True,
            "description": (
                f"Link identifier '{escape(shown)}' is a placeholder, not a real identifier "
                f"(the record has no value here). This link will not be stored; "
                f"remove it from your file, or supply the real identifier."
            ),
        })
    return out
