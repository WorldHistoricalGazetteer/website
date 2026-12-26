from utils.tsv_dates import historical_when
import re
#
# abbreviated place attribute lists from queryset
# for portal display
# 
def attribListFromSet(attr, qs, exclude_title=None):
  # Contributed JSON: a missing or mistyped part is left out, never an error (place#371).
  attrib_list=[]
  for item in qs:
    j = item.jsonb if isinstance(item.jsonb, dict) else {}
    label = j.get('toponym') if attr == 'names' \
      else j.get('sourceLabel', j.get('source_label'))
    if attr == 'names' and not label:
      continue

    # Exclude the title from the list of variants
    if exclude_title and label == exclude_title:
      continue

    obj = {"label": label}
    if 'when' in j:
      when = historical_when(j['when']) if isinstance(j['when'], dict) else {}
      spans = when.get('timespans') if isinstance(when.get('timespans'), list) else []
      years = []
      for t in spans:
        if not isinstance(t, dict):
          continue
        start = _bound_year(t.get('start'))
        end = _bound_year(t.get('end')) if 'end' in t else start
        if start is not None and end is not None:
          years.append([start, end])
      obj["timespans"] = years

    attrib_list.append(obj)
  return attrib_list


def _bound_year(bound):
  """The year of an LPF bound ({"in": "1050"}, a string or a number), or None."""
  if isinstance(bound, dict):
    bound = next(iter(bound.values()), None)
  if isinstance(bound, bool):
    return None
  if isinstance(bound, int):
    return bound
  m = re.match(r"\s*([-+]?[0-9]{1,9})", str(bound or ""))
  return int(m.group(1)) if m else None


def span_pairs(value):
  """``Place.timespans`` as ``[[start, end]]``: only the entries that are such pairs."""
  return [t for t in value if isinstance(t, (list, tuple)) and len(t) == 2] if isinstance(value, list) else []
