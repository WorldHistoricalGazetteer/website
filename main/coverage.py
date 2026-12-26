"""Geographic and temporal coverage of the index, for the staff Analytics page (place#179).

The figures come from the gateway's ``GET /api/coverage``, which counts the search index; this
module only arranges them. A record counts once in every country and every period it touches, so
neither sums to a total.
"""

# Countries at least this large enter the "sparsest" list: ranking on raw counts would just list
# micro-territories.
LARGE_KM2 = 100_000


def _year(y):
    return f'{-y} BCE' if y < 0 else str(y)


def period_label(period):
    start, end = period.get('from'), period.get('to')
    if start is None and end is None:
        return str(period.get('key'))
    if start is None:
        return f'to {_year(end)}'
    if end is None:
        return f'from {_year(start)}'
    return f'{_year(start)}–{_year(end)}'


def _green(t):  # 0→pale, 1→deep, over #dcfce7 … #14532d
    t = max(0.0, min(1.0, t))
    r, g, b = (round(a + (z - a) * t) for a, z in ((220, 20), (252, 83), (231, 45)))
    return f'#{r:02x}{g:02x}{b:02x}'


def _pct(n, total):
    return round(100 * n / total, 1) if total else 0


def summarise(payload, public_datasets, areas, names, country_region, region_members):
    """Arrange a ready coverage payload for the template.

    ``public_datasets`` is ``{"whg:<id>": title}`` for the public, non-core WHG datasets: the
    contributed panel is exactly those, and any of them absent from the payload is reported as not
    indexed rather than as empty.
    """
    import math

    rows = payload.get('datasets') or []
    periods = payload.get('periods') or []
    keys = [p['key'] for p in periods]
    mine = [d for d in rows if d.get('dataset_id') in public_datasets]

    recs, dsets, by_period, region_period = {}, {}, {}, {}
    total = undated = uncoded = 0
    for d in mine:
        total += d.get('total', 0)
        undated += d.get('undated', 0)
        uncoded += (d.get('uncoded') or {}).get('total', 0)
        for key, n in (d.get('periods') or {}).items():
            by_period[key] = by_period.get(key, 0) + n
        for code, c in (d.get('countries') or {}).items():
            recs[code] = recs.get(code, 0) + c.get('total', 0)
            dsets.setdefault(code, set()).add(d['dataset_id'])
            cells = region_period.setdefault(country_region.get(code), {})
            cells['undated'] = cells.get('undated', 0) + c.get('undated', 0)
            for key, n in (c.get('periods') or {}).items():
                cells[key] = cells.get(key, 0) + n

    by_country = [{'code': c, 'name': names.get(c) or c, 'records': n,
                   'datasets': len(dsets[c]), 'region': country_region.get(c, '—')}
                  for c, n in recs.items() if n]
    by_country.sort(key=lambda r: (-r['records'], r['name']))
    logs = {c: math.log10(n + 1) for c, n in recs.items() if n}
    maxlog = max(logs.values()) if logs else 1

    regions = []
    for label, codes in region_members:
        members = [c for c in codes if recs.get(c)]
        regions.append({
            'label': label,
            'records': sum(recs.get(c, 0) for c in codes),
            'datasets': len({d for c in members for d in dsets[c]}),
            'countries': len(members),
            'countries_total': len(codes),
            'empty': sorted((names.get(c) or c) for c in codes if not recs.get(c)),
            'cells': [region_period.get(label, {}).get(k, 0) for k in keys],
            'undated': region_period.get(label, {}).get('undated', 0),
        })
    regions.sort(key=lambda r: (r['records'], r['label']))
    max_region = max([r['records'] for r in regions] or [0]) or 1
    for r in regions:
        r['pct'] = round(100 * r['records'] / max_region, 1)

    sparse = []
    for code, km2 in areas.items():
        if km2 < LARGE_KM2 or code not in country_region:
            continue
        n = recs.get(code, 0)
        sparse.append({'code': code, 'name': names.get(code) or code, 'records': n,
                       'region': country_region[code], 'density': round(100_000 * n / km2, 1)})
    sparse.sort(key=lambda r: (r['density'], r['name']))

    max_period = max(list(by_period.values()) + [undated, 1])
    histogram = [{'label': period_label(p), 'records': by_period.get(p['key'], 0),
                  'pct': round(100 * by_period.get(p['key'], 0) / max_period, 1)} for p in periods]
    histogram.append({'label': 'Undated', 'records': undated,
                      'pct': round(100 * undated / max_period, 1)})

    def row(d, name):
        return {'name': name, 'records': d.get('total', 0),
                'undated_pct': _pct(d.get('undated', 0), d.get('total', 0)),
                'uncoded_pct': _pct((d.get('uncoded') or {}).get('total', 0), d.get('total', 0)),
                'countries': len(d.get('countries') or {})}

    baseline = [row(d, d.get('dataset_id')) for d in rows
                if not str(d.get('dataset_id', '')).startswith('whg')]
    baseline.sort(key=lambda r: -r['records'])
    contributed = [row(d, public_datasets[d['dataset_id']]) for d in mine]
    contributed.sort(key=lambda r: (-r['records'], r['name']))

    indexed = {d['dataset_id'] for d in mine}
    covered = {c for c, n in recs.items() if n}
    no_data = sorted((names.get(c) or c) for c in country_region if c not in covered)
    return {
        'generated_at': payload.get('generated_at'),
        'stale': payload.get('stale'),
        'mode_definition': payload.get('mode_definition') or payload.get('mode'),
        'datasets': len(public_datasets),
        'datasets_indexed': len(indexed),
        'not_indexed': sorted(t for k, t in public_datasets.items() if k not in indexed),
        'records': total,
        'no_country': uncoded,
        'no_country_pct': _pct(uncoded, total),
        'undated': undated,
        'undated_pct': _pct(undated, total),
        'countries': len(covered),
        'countries_total': len(country_region) or len(covered),
        'country_records': recs,
        'country_colors': {c: _green(lv / maxlog) for c, lv in logs.items()},
        'scale_max': max(recs.values()) if recs else 0,
        'regions': regions,
        'period_labels': [period_label(p) for p in periods],
        'histogram': histogram,
        'top_countries': by_country[:12],
        'sparse_countries': sparse[:15],
        'no_data_countries': no_data,
        'no_data_count': len(no_data),
        'baseline': baseline,
        'by_dataset': contributed,
    }
