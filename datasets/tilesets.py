"""Which dataset and collection tilesets the public tileserver must not serve.

tiles.whgazetteer.org has no per-user access control: whatever its ``config.json``
registers is readable by anyone. This website generates no tilesets (that code went in
April 2025, and no dataset or collection page loads one: they draw ``/mapdata/``, which is
permission-checked), but tilesets built earlier, or by the indexing pipeline
(``whg-<id>``), stay registered when their dataset is made private or deleted. So the rule
is enforced by reconciliation rather than by hooking each route that can unpublish:
``manage.py audit_tilesets`` lists the offenders and
``server-admin/enforce_tileset_privacy.sh`` (on the tile host) takes them out of service.
"""
import re

from api.dataset_access import visible_dataset_pks
from collection.models import Collection

# The only keys this module ever judges. Basemaps and authority tilesets never match.
_KEY_RE = re.compile(r"^(datasets|collections|whg)-(\d+)$")
# tileserver-gl's data.json may give a bare number as ``id``; the tile URL carries the key.
_TILE_URL_RE = re.compile(r"/data/([^/]+)/\{z\}/")


def served_keys(data_json):
    """The config keys of every tileset in a tileserver ``data.json``.

    Raises ``ValueError`` on anything unexpected: an audit that cannot read the list must
    fail, not report that nothing is wrong."""
    if not isinstance(data_json, list) or not data_json:
        raise ValueError("data.json is not a non-empty list")
    keys = []
    for item in data_json:
        tiles = item.get("tiles") if isinstance(item, dict) else None
        match = _TILE_URL_RE.search(str(tiles[0])) if tiles else None
        if not match:
            raise ValueError(f"data.json entry without a recognisable tile URL: {str(item)[:120]}")
        keys.append(match.group(1))
    return keys


def forbidden_tilesets(keys):
    """``{key: reason}`` for the keys an anonymous visitor must not be able to read.

    Dataset tilesets follow the site's own anonymous rule (public and not embargoed).
    A collection tileset is forbidden if the collection is not public (nothing loads
    collection tilesets, so none is worth keeping for a link-only collection) or if it
    holds members of a dataset that anonymous visitors may not see (place#310)."""
    parsed = {}
    for key in keys:
        match = _KEY_RE.match(key)
        if match:
            parsed[key] = ("collection" if match.group(1) == "collections" else "dataset", int(match.group(2)))

    visible = visible_dataset_pks(None, [pk for kind, pk in parsed.values() if kind == "dataset"])
    collections = Collection.objects.in_bulk([pk for kind, pk in parsed.values() if kind == "collection"])

    forbidden = {}
    for key, (kind, pk) in parsed.items():
        if kind == "dataset":
            if pk not in visible:
                forbidden[key] = "dataset missing, not public or embargoed"
            continue
        coll = collections.get(pk)
        if coll is None:
            forbidden[key] = "collection does not exist"
        elif not coll.public:
            forbidden[key] = "collection is not public"
        elif coll.withheld_dataset_pks(None):
            forbidden[key] = "collection includes members of a non-public dataset"
    return forbidden
