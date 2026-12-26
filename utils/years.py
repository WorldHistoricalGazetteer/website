"""Year numbering: the one place that converts and labels signed years (place#369).

Two numberings are in use and a value read in the wrong one is a year out:

* **astronomical** (ISO 8601, XSD 1.1): year 0 is 1 BCE, so ``-499`` is 500 BCE;
* **historical**: there is no year 0, and ``-500`` is 500 BCE.

Astronomical is the intended internal numbering. Not everything uses it yet, because most of
the stored data being searched does not, so convert where a value crosses from one to the other:

* astronomical: the index for ``ASTRONOMICAL_NAMESPACES`` (since the 2026-12-25 rebuild),
  PeriodO, the Wikidata query service, LPF / ISO 8601 date strings, Map your Data's parser;
* historical: LP-TSV, and the years the app itself takes and shows (search ``start``/``end``,
  the Atlas slider, locus recipes, dataset scopes).

``api.crc_client`` converts between the two: years are sent to the gateway astronomical, and
records from those namespaces come back historical.

``whg/webpack/js/years.js`` is the browser's twin of this module.
"""

# From this many digits on, years are grouped ("201,300,000 BCE"); "12000" reads worse than "12,000"
GROUP_FROM = 10_000


# From this far back a single year is meaningless and the figure is a round one ("575 million
# years ago"), so it is never shifted: -575000000 stays "575,000,000 BCE".
DEEP_TIME = -100_000
# "Unknown" written as a year by contributed data: not shifted there. In authority data the same
# figures are real years and are (the 2026-12-25 rebuild shifted them), so use ``contributed_*``
# for contributed records only.
PLACEHOLDERS = frozenset({-9999, -10000, -99999})


def to_historical(y):
    """An astronomical year in historical numbering (0 -> -1, -499 -> -500)."""
    return y if y is None or y > 0 or y <= DEEP_TIME else y - 1


def to_astronomical(y):
    """A historical year in astronomical numbering (-500 -> -499). Historical numbering has
    no year 0; a 0 is returned unchanged."""
    return y + 1 if y is not None and DEEP_TIME < y < 0 else y


def contributed_to_historical(y):
    return y if y in PLACEHOLDERS else to_historical(y)


def contributed_to_astronomical(y):
    return y if y in PLACEHOLDERS else to_astronomical(y)


def digits(y: int) -> str:
    """The magnitude of ``y`` as text, grouped from ``GROUP_FROM`` up."""
    n = abs(int(y))
    return f"{n:,}" if n >= GROUP_FROM else str(n)


def year_label(y: int) -> str:
    """A **historical** signed year for display: ``-500`` is "500 BCE". Pass an astronomical
    year through ``to_historical`` first."""
    y = int(y)
    return f"{digits(y)} BCE" if y < 0 else digits(y)


# Index namespaces whose stored years are astronomical (place#369); ``whg`` is contributed data.
# The rest (osm) are not established and are read as they are.
ASTRONOMICAL_NAMESPACES = frozenset({"wd", "pl", "tgn", "tm", "po", "ohm", "chgis", "clio", "whg"})

# Gateway keys whose values are years.
_YEAR_KEYS = ("timespans", "temporal_range", "temporal_core")


def _shift_years(value, convert):
    """``value`` with every integer year in it converted: ``[a, b]``, ``[{"start": a}]``,
    ``[{"start": {"in": a}}]``, ``[[a, b]]``."""
    if isinstance(value, int) and not isinstance(value, bool):
        return convert(value)
    if isinstance(value, list):
        return [_shift_years(v, convert) for v in value]
    if isinstance(value, dict):
        return {k: _shift_years(v, convert) for k, v in value.items()}
    return value


def historical_record(record):
    """A gateway place record or search hit with its years in the app's historical numbering,
    where its namespace holds astronomical ones. Returns a new object; anything else is
    returned as it is."""
    if not isinstance(record, dict):
        return record
    namespace = str(record.get("place_id", "")).split(":", 1)[0]
    if namespace not in ASTRONOMICAL_NAMESPACES:
        return record
    convert = contributed_to_historical if namespace == "whg" else to_historical

    def walk(node):
        if isinstance(node, dict):
            return {k: _shift_years(v, convert) if k in _YEAR_KEYS else walk(v)
                    for k, v in node.items()}
        if isinstance(node, list):
            return [walk(v) for v in node]
        return node

    return walk(record)
