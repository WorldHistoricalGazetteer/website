"""The date columns of LP-TSV: ``start``, ``start_bound``, ``end``, ``end_bound`` (place#411).

A date in LPF is exact (``in``) or a bound (``earliest`` / ``latest``). ``start`` and ``end``
hold one year each, so the ``*_bound`` column says which bound it is, and is blank for an
exact date. The download writes the pair and the upload reads it back.

LP-TSV years are historical (-500 is 500 BCE); LPF's are ISO 8601, where the same year is
"-0499" (place#369). ``years_to_iso`` converts on upload and ``tsv_dates`` converts back.
"""
import copy
import re

from utils.years import contributed_to_astronomical, contributed_to_historical

BOUNDS = ('earliest', 'latest')


# A year, then optionally "-MM[-DD]". Excel hands a whole year over as "-500.0".
_DATE = re.compile(r'^\s*(-?\d+)(?:\.0)?(-\d\d(?:-\d\d)?)?\s*$')


def iso_date(value):
    """A historical LP-TSV date as ISO 8601. Only BCE years change; anything else,
    unreadable values included, is returned as it is for the schema to judge."""
    match = _DATE.match(str(value))
    if not match or int(match.group(1)) >= 0:
        return value
    year = contributed_to_astronomical(int(match.group(1)))
    if year == int(match.group(1)):  # a placeholder or deep time
        return value
    return f"{'-' if year < 0 else ''}{abs(year):04d}{match.group(2) or ''}"


def historical_date(value):
    """The inverse of ``iso_date``, for a stored ISO 8601 date written to LP-TSV."""
    match = _DATE.match(str(value))
    if not match:
        return value
    year = int(match.group(1))
    converted = contributed_to_historical(year)
    return value if converted == year else f"{converted}{match.group(2) or ''}"


def years_to_iso(feature):
    """Put every year an LP-TSV row gave into ISO 8601, in place."""
    for timespan in (feature.get('when') or {}).get('timespans') or []:
        for side in ('start', 'end'):
            date = (timespan or {}).get(side)
            if isinstance(date, dict):
                for key in ('in',) + BOUNDS:
                    if date.get(key) not in (None, ''):
                        date[key] = iso_date(date[key])
    for name in feature.get('names') or []:
        for citation in name.get('citations') or []:
            if citation.get('year') not in (None, ''):
                citation['year'] = iso_date(citation['year'])


def _convert_when(node, convert):
    """``convert`` every ``timespans`` date found anywhere in ``node``, in place."""
    if isinstance(node, list):
        for item in node:
            _convert_when(item, convert)
    elif isinstance(node, dict):
        for key, value in node.items():
            if key != 'timespans' or not isinstance(value, list):
                _convert_when(value, convert)
                continue
            for timespan in value:
                for side in ('start', 'end'):
                    date = timespan.get(side) if isinstance(timespan, dict) else None
                    if isinstance(date, dict):
                        for bound in ('in',) + BOUNDS:
                            if date.get(bound) not in (None, ''):
                                date[bound] = _keeping_type(date[bound], convert)
    return node


def _keeping_type(value, convert):
    out = convert(value)
    return int(out) if isinstance(value, int) and isinstance(out, str) else out


def iso_when(node):
    """Stored historical dates as ISO 8601, in place (any jsonb holding a ``when``)."""
    return _convert_when(node, iso_date)


def historical_when(node):
    """A copy of stored jsonb with its dates in historical numbering, for display and for
    code that counts years as the app does."""
    return _convert_when(copy.deepcopy(node), historical_date)


def _order(value):
    """Sort key for a stored date: BCE years are negative; unreadable values give None."""
    match = re.match(r'^\s*(-?\d+)(.*)$', str(value))
    return (int(match.group(1)), match.group(2)) if match else None


def _candidates(whens, side, keys):
    for when in whens or []:
        for timespan in (when or {}).get('timespans') or []:
            date = (timespan or {}).get(side)
            if not isinstance(date, dict):
                continue
            for key in keys:
                if date.get(key) not in (None, ''):
                    yield str(date[key]), '' if key == 'in' else key
                    break


def _pick(candidates, choose):
    candidates = list(candidates)
    readable = [c for c in candidates if _order(c[0]) is not None]
    if readable:
        return choose(readable, key=lambda c: _order(c[0]))
    return candidates[0] if candidates else ('', '')


def tsv_dates(whens):
    """``(start, start_bound, end, end_bound)`` over every timespan of every ``when``:
    the earliest start and the latest end."""
    start, start_bound = _pick(_candidates(whens, 'start', ('in', 'earliest', 'latest')), min)
    end, end_bound = _pick(_candidates(whens, 'end', ('in', 'latest', 'earliest')), max)
    return historical_date(start), start_bound, historical_date(end), end_bound


def apply_date_bounds(feature, record):
    """Move an uploaded row's ``start`` / ``end`` from ``in`` to the bound its column names.

    Returns a message for each bound column that could not be understood; that date is then
    left out, rather than loaded as exact.
    """
    problems = []
    for side in ('start', 'end'):
        bound = str(record.get(f'{side}_bound') or '').strip().lower()
        if not bound:
            continue
        timespans = (feature.get('when') or {}).get('timespans') or []
        date = timespans[0].get(side) if timespans else None
        if not date or date.get('in') in (None, ''):
            continue
        value = date.pop('in')
        if bound in BOUNDS:
            date[bound] = value
        else:
            date['in'] = bound  # not a date, so the schema rejects the row
            problems.append(f"{side}_bound must be 'earliest', 'latest' or blank, not '{bound}'")
    return problems
