"""Year numbering: the one place that converts and labels signed years (place#369).

Two numberings are in use and a value read in the wrong one is a year out:

* **astronomical** (ISO 8601, XSD 1.1): year 0 is 1 BCE, so ``-499`` is 500 BCE;
* **historical**: there is no year 0, and ``-500`` is 500 BCE.

Astronomical is the intended internal numbering. Not everything uses it yet, because most of
the stored data being searched does not, so convert where a value crosses from one to the other:

* astronomical: PeriodO (``periods`` app, index ``po``), OpenHistoricalMap, the Wikidata
  query service, LPF / ISO 8601 date strings, Map your Data's parser;
* historical: Wikidata's JSON dump (index ``wd``), Pleiades, TGN, Trismegistos, LP-TSV, and
  the years the app itself takes and sends (search ``start``/``end``, the Atlas slider, locus
  recipes, dataset scopes).

``whg/webpack/js/years.js`` is the browser's twin of this module.
"""

# From this many digits on, years are grouped ("201,300,000 BCE"); "12000" reads worse than "12,000"
GROUP_FROM = 10_000


# From this far back a single year is meaningless and the figure is a round one ("575 million
# years ago"), so it is never shifted: -575000000 stays "575,000,000 BCE".
DEEP_TIME = -100_000


def to_historical(y):
    """An astronomical year in historical numbering (0 -> -1, -499 -> -500)."""
    return y if y is None or y > 0 or y <= DEEP_TIME else y - 1


def to_astronomical(y):
    """A historical year in astronomical numbering (-500 -> -499). Historical numbering has
    no year 0; a 0 is returned unchanged."""
    return y + 1 if y is not None and DEEP_TIME < y < 0 else y


def digits(y: int) -> str:
    """The magnitude of ``y`` as text, grouped from ``GROUP_FROM`` up."""
    n = abs(int(y))
    return f"{n:,}" if n >= GROUP_FROM else str(n)


def year_label(y: int) -> str:
    """A **historical** signed year for display: ``-500`` is "500 BCE". Pass an astronomical
    year through ``to_historical`` first."""
    y = int(y)
    return f"{digits(y)} BCE" if y < 0 else digits(y)
