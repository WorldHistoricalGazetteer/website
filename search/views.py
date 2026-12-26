# various search.views

import logging
import re
from urllib.parse import unquote
from datetime import datetime

import simplejson as json
import sys
from django.conf import settings
from django.http import JsonResponse
from django.views.generic import View
from django.views.generic.base import TemplateView

from api.reconcile import DOCS_URL
from api.dataset_access import es_apply_visibility, hidden_datasets, visible_dataset_pks, visible_places_q
from search.atlas_access import (PUBLIC_MAX_OFFSET, PUBLIC_MAX_SIZE, atlas_endpoint, atlas_open_to,
                                 atlas_public, cached_health, hidden_namespaces, is_beta,
                                 is_public_caller, public_limits)
from elastic.health import index_available
from areas.models import Area
from collection.models import Collection
from datasets.models import Dataset
from datasets.tasks import get_bounds_filter
from places.models import Place, PlaceGeom
from sitemap.models import Toponym
from utils.regions_countries import get_regions_countries
from utils.years import ASTRONOMICAL_NAMESPACES, contributed_to_historical, to_historical
from whg.settings import STANDARD_FIELDS

logger = logging.getLogger(__name__)


def index_health(request):
    """Lightweight liveness check of the Elasticsearch indexing server.

    Consumed by the client-side sniffer on the search page, which disables the
    UI when the index is unreachable (without it, search is non-functional).
    Unauthenticated and deliberately cheap: a short-timeout request to the
    cluster health endpoint. Always returns HTTP 200 so the client only needs
    to read the JSON `status` field.
    """
    return JsonResponse({'status': 'up' if index_available() else 'down'})


# new
class SearchPageView(TemplateView):
    template_name = 'search/search.html'

    def get(self, request, *args, **kwargs):
        if request.GET.get('filter'):
            return JsonResponse({
                "result": [],
                "message": "OpenRefine legacy search call: no results. Use /suggest/entity endpoint instead. See documentation: " + DOCS_URL
            })

        return super().get(request, *args, **kwargs)

    def get_context_data(self, *args, **kwargs):
        # return list of datasets
        dslist = Dataset.objects.filter(public=True)

        context = super(SearchPageView, self).get_context_data(*args, **kwargs)

        context['toponym'] = kwargs.get('toponym', None)

        if context['toponym']:
            toponym_qs = Toponym.objects.filter(name=context['toponym'])

            if toponym_qs.exists():
                toponym = toponym_qs.first()

                yearspans = toponym.yearspans
                if yearspans:
                    earliest_date = min(span[0] for span in yearspans)
                    latest_date = max(span[1] for span in yearspans)
                else:
                    earliest_date, latest_date = None, None  # Handle case with no dates

                context['unique_countries'] = toponym.ccodes
                context['yearspans'] = yearspans
                context['earliest_date'] = earliest_date
                context['latest_date'] = latest_date
            else:
                # Handle the case where the toponym does not exist in the database table
                context['toponym'] = None

        # Ensure the temporal/spatial context vars always exist so the template's
        # {% if earliest_date %} / {% if unique_countries %} guards don't emit a
        # noisy VariableDoesNotExist on every search render (place#120).
        context.setdefault('earliest_date', None)
        context.setdefault('latest_date', None)
        context.setdefault('unique_countries', None)
        context.setdefault('yearspans', None)

        context['media_url'] = settings.MEDIA_URL
        context['dslist'] = dslist
        context['search_params'] = self.request.session.get('search_params')
        context['es_whg'] = settings.ES_WHG
        # context['bboxes'] = bboxes
        context['dropdown_data'] = get_regions_countries()  # Used for spatial filter

        context['adv_filters'] = [
            ["A", "Administrative entities"],
            ["P", "Cities, towns, hamlets"],
            ["S", "Sites, buildings, complexes"],
            ["R", "Roads, routes, rail..."],
            ["L", "Regions, landscape areas"],
            ["T", "Terrestrial landforms"],
            ["H", "Water bodies"],
        ]

        user_areas = []
        if self.request.user.is_authenticated:
            qs = Area.objects.filter(owner=self.request.user, type__in=['ccodes', 'copied', 'drawn']).values('id',
                                                                                                             'title',
                                                                                                             'type',
                                                                                                             'description',
                                                                                                             'geojson')
            for a in qs:
                feature = {
                    "type": "Feature",
                    "properties": {"id": a['id'], "title": a['title'], "type": a['type'],
                                   "description": a['description']},
                    "geometry": a['geojson']
                }
                user_areas.append(feature)

        context['has_areas'] = len(user_areas) > 0
        context['user_areas'] = user_areas

        return context


# ── Gazetteers-panel row enrichment (place#136) ─────────────────────────────
# The Atlas Gazetteers offcanvas surfaces, per gazetteer: a colour-coded licence
# badge, a citation tool, an expandable metadata section, and a download button.
# These helpers derive the display data from the registry ``.values()`` dicts.

def _licence_pill(row):
    """Server-side twin of ``gazetteerInteraction.js::licenceClass`` +
    ``renderAttribution`` for the offcanvas rows. Returns a small dict
    (``cls``/``code``/``deed``/``tip``) or ``None`` when there's nothing to show.
    Kept in sync with the JS: any change to the colour buckets there should be
    mirrored here (and vice versa)."""
    spdx = row.get('license__spdx_id') or ''
    label = row.get('license__label') or ''
    deed = row.get('license__url') or row.get('license_url') or ''
    rights = row.get('rights_holder') or ''
    if not spdx and not label and not rights:
        return None
    up = spdx.upper()
    pc = row.get('license__permits_commercial')
    ar = row.get('license__attribution_required')
    custom = row.get('license__custom')
    if not spdx and not label:
        cls = 'lic-unknown'
    elif ('CC0' in up or 'PDDL' in up or up.startswith('PUBLIC')
          or (pc is True and ar is False)):
        cls = 'lic-open'
    # `permits_commercial` is tri-state: None means the source grants nothing
    # either way. Tested BEFORE the open/restrictive buckets so it can never be
    # read as a permission, and kept distinct from them so it doesn't read as a
    # prohibition either (place#157).
    elif pc is None:
        cls = 'lic-unknown'
    elif pc is False or '-NC' in up or 'ARR' in up or custom is True:
        cls = 'lic-restrictive'
    else:
        cls = 'lic-attribution'
    tip = [label or spdx or 'Licence not specified']
    if rights:
        tip.append('© ' + rights)
    if deed:
        tip.append('Click for licence terms')
    return {'cls': cls, 'code': spdx or '©', 'deed': deed, 'tip': ' · '.join(tip)}


def _csl_json(row):
    """A minimal CSL-JSON object for the citation tool (citationFormatter.js
    reads it off ``data-csl-json`` and adds the accessed date + URL client-side).
    Built from the registry attribution fields; ``type: dataset``."""
    csl = {'type': 'dataset', 'title': row.get('name') or ''}
    if row.get('rights_holder'):
        csl['publisher'] = row['rights_holder']
    if row.get('source_url'):
        csl['URL'] = row['source_url']
    authors = [{'literal': c['name']} for c in (row.get('contributors_csl') or [])
               if isinstance(c, dict) and c.get('name')]
    if authors:
        csl['author'] = authors
    elif row.get('rights_holder'):
        csl['author'] = [{'literal': row['rights_holder']}]
    return json.dumps(csl)


def _credit_pill(credit):
    """The licence pill for a CONTRIBUTED gazetteer row, from the dataset's own
    licence (licensing.credit): its registry row carries none. A dataset with no
    licence recorded says so, rather than showing nothing or borrowing a licence."""
    from licensing.credit import NO_LICENCE_TEXT
    lic = (credit or {}).get('licence')
    if not lic:
        return {'cls': 'lic-unknown', 'code': '©?', 'deed': '', 'tip': NO_LICENCE_TEXT}
    return _licence_pill({
        'license__spdx_id': lic['spdx_id'], 'license__label': lic['label'],
        'license__url': lic['url'],
        'license__permits_commercial': lic.get('permits_commercial'),
        'license__attribution_required': lic.get('attribution_required'),
        'license__custom': lic.get('custom'),
    })


def _apply_dataset_credit(row, credit):
    """Point a contributed (``whg:<pk>``) Gazetteers-panel row at its dataset's
    credit (licensing.credit), the same as the Record page and the details panel
    show. Without a credit (a dataset this viewer may not see) the row is left
    without attribution; such rows are dropped before this is called."""
    from licensing.credit import NO_LICENCE_TEXT
    if not credit:
        return
    row['licence_pill'] = _credit_pill(credit)
    # The contributor's own citation is shown verbatim; otherwise the citation
    # tool formats the dataset's CSL (authors, year, DOI, its WHG page).
    row['citation_text'] = credit['citation'] if credit['citation_source'] == 'contributor' else ''
    row['csl_json'] = credit['csl_json']
    # The free-text creator is the dataset's author, not a rights holder.
    row['rights_holder'] = None
    row['creators'] = [p['name'] for p in credit['creators']]
    row['dataset_page'] = credit['page_path']
    row['licence_note'] = '' if credit['licence_recorded'] else NO_LICENCE_TEXT


def _dom_slug(prefix, s):
    """A DOM-id / selector-safe slug for a gazetteer row (e.g. ``ref-gn`` or
    ``con-whg-657``); registry ids like ``whg:657`` contain a colon."""
    return f"{prefix}-{re.sub(r'[^a-z0-9]+', '-', str(s).lower()).strip('-')}"


def _authority_download(row):
    """Download affordance for an *authority* gazetteer row. Authorities live in
    the CRC gateway (no local queryset to stream), so the button is always shown
    but disabled — the tooltip explains why, driven by the place#136 flags.
    ``downloadable`` datasets (Specialist Gazetteers) get a real, enabled button
    via ``_specialist_download`` instead."""
    reason = row.get('download_blocked_reason') or ''
    if row.get('downloadable') is False:
        if reason == 'licence-restricted':
            tip = ('Not available for download — licence-restricted. '
                   'Available for search & reconciliation.')
        elif reason == 'volume-exceeds-cap':
            tip = ('Not available for download — dataset too large to re-host. '
                   'Available for search & reconciliation.')
        else:
            tip = ('Not available for download. '
                   'Available for search & reconciliation.')
    else:
        # Its licence would allow a download, but no authority export exists yet:
        # deferred to place#312 (a PLATO conversion per authority would become the download).
        tip = ('Bulk download of this authority isn’t offered here yet. Its records '
               'are available for search & reconciliation, and the data itself can be '
               'obtained from the source under its own licence (see Source).')
    return {'enabled': False, 'entity': '', 'filetypes': [], 'tip': tip}


def _specialist_download(row, dataset_downloadable, user_authenticated):
    """Download affordance for a Specialist Gazetteer (a WHG-namespaced local
    ``Dataset``, registry id ``whg:<pk>``). Real, enabled download via the shared
    ``/entity/dataset:<pk>/api`` streaming endpoint when the dataset is
    downloadable and the user is signed in."""
    reg_id = str(row.get('id') or '')
    pk = reg_id.split(':', 1)[1] if ':' in reg_id else ''
    if not pk or dataset_downloadable is None:
        return {'enabled': False, 'entity': '', 'filetypes': [],
                'tip': 'Download unavailable.'}
    if dataset_downloadable is False:
        return {'enabled': False, 'entity': '', 'filetypes': [],
                'tip': ('Not available for download — obtain it from its '
                        'original source.')}
    if not user_authenticated:
        return {'enabled': False, 'entity': f'dataset:{pk}', 'filetypes': [],
                'tip': 'Sign in to download this gazetteer.'}
    return {
        'enabled': True,
        'entity': f'dataset:{pk}',
        'filetypes': ['lpf', 'tsv'],
        'tip': 'Download this gazetteer as Linked Places Format (LPF) or TSV.',
    }


class AtlasPageView(TemplateView):
    """
    The Atlas (Explorer) page — a hero-map spatio-temporal explorer
    served at /atlas/, parallel to the existing /search/ page.
    """
    template_name = 'search/atlas.html'

    def get_context_data(self, *args, **kwargs):
        context = super().get_context_data(*args, **kwargs)
        context['toponym'] = kwargs.get('toponym', None)
        context['atlas_access'] = atlas_open_to(self.request.user)
        context['public_test_note'] = is_public_caller(self.request.user)
        context['media_url'] = settings.MEDIA_URL
        context['es_whg'] = settings.ES_WHG
        context['dropdown_data'] = get_regions_countries()
        context['index_places'] = getattr(settings, 'INDEX_PLACES_LABEL', 'millions of')
        context['index_toponyms'] = getattr(settings, 'INDEX_TOPONYMS_LABEL', 'millions of')

        # Available spatial data sources for the Layer Sources palette,
        # driven by ``GazetteerRegistryEntry.region_source``. Staff toggle
        # entries on/off via the Django admin (api/admin.py); previously
        # this list was hardcoded inline. See migration 0005 for seeds.
        from api.models import GazetteerRegistryEntry
        # Region Source list is driven solely by the ``region_source`` flag.
        # ``no_explore`` is independent — it gates the Gazetteers offcanvas
        # Explore mode (see atlas.js::applyTilesetGating), not this panel.
        # Display order matches the panel's existing order so admin toggles
        # don't visually reshuffle. Unknown ids fall to the end alphabetically.
        REGION_SOURCE_ORDER = ['osm', 'ohm', 'osm_misc', 'po', 'clio', 'nl']
        region_source_rows = (
            GazetteerRegistryEntry.objects
            .filter(region_source=True)
            .visible_to(self.request.user)
            .values('id', 'name', 'description')
        )
        ordered = sorted(
            region_source_rows,
            key=lambda r: (
                REGION_SOURCE_ORDER.index(r['id']) if r['id'] in REGION_SOURCE_ORDER else len(REGION_SOURCE_ORDER),
                r['id'],
            ),
        )
        context['available_sources'] = json.dumps([
            {
                'id': row['id'],
                'label': row['name'],
                'description': row['description'] or '',
                'enabled': True,
            }
            for row in ordered
        ])

        user_areas = []
        if self.request.user.is_authenticated:
            qs = Area.objects.filter(
                owner=self.request.user,
                type__in=['ccodes', 'copied', 'drawn'],
            ).values('id', 'title', 'type', 'description', 'geojson')
            for a in qs:
                feature = {
                    "type": "Feature",
                    "properties": {
                        "id": a['id'], "title": a['title'],
                        "type": a['type'], "description": a['description'],
                    },
                    "geometry": a['geojson'],
                }
                user_areas.append(feature)

        context['has_areas'] = len(user_areas) > 0
        context['user_areas'] = json.dumps(user_areas)

        # Gazetteer registry — the standard offcanvas list (authorities) and
        # the Specialist Gazetteers expansion (WHG-namespaced datasets).
        # Falls back to an empty queryset before the inventory push has run;
        # the data migration in api/migrations/0003 seeds the ten current
        # authorities so the page renders even on a fresh DB.
        # Attribution / licence / download fields feed the per-row licence
        # badge, citation tool, metadata section and download button (place#136).
        _reg_fields = (
            'citation_text', 'rights_holder', 'source_url', 'contributors_csl',
            'license__spdx_id', 'license__label', 'license__url', 'license_url',
            'license__permits_commercial', 'license__attribution_required',
            'license__custom',
            # Download-legality + volume flags (place#136).
            'downloadable', 'redistributable', 'download_blocked_reason',
            # temporal_extent is tiny ([min, max]) so it's inlined for the
            # metadata section; h3_coverage_coarse stays out (served/cached
            # separately via atlas_registry_coverage()).
            'temporal_extent',
        )
        gazetteer_inventory = list(
            GazetteerRegistryEntry.objects
            .filter(entry_class='authority')
            .visible_to(self.request.user)
            .order_by('name')
            .values(
                'id', 'name', 'description', 'namespace', 'core',
                'no_explore', 'gazetteer_type', 'record_count', *_reg_fields,
            )
        )
        for row in gazetteer_inventory:
            row['temporal_extent'] = _app_years(row['namespace'], row['temporal_extent'])
            row['licence_pill'] = _licence_pill(row)
            row['csl_json'] = _csl_json(row)
            row['download'] = _authority_download(row)
            row['gaz_group'] = 'reference'
            row['dom_id'] = _dom_slug('ref', row.get('id'))

        specialist_gazetteers = list(
            GazetteerRegistryEntry.objects
            .filter(entry_class='dataset', namespace='whg')
            .order_by('name')
            .values(
                'id', 'name', 'description', 'namespace', 'gazetteer_type',
                'record_count', *_reg_fields,
            )
        )
        # Resolve local Dataset.downloadable for the specialist rows (registry id
        # ``whg:<pk>``) so their download buttons reflect the real dataset state.
        _spec_pks = []
        for row in specialist_gazetteers:
            rid = str(row.get('id') or '')
            if ':' in rid and rid.split(':', 1)[1].isdigit():
                _spec_pks.append(int(rid.split(':', 1)[1]))
        # place#310: a registry row (name, description, record count) for a dataset
        # outside this viewer's circle is withheld, as is any row that names no
        # dataset. One query for all rows.
        _visible_pks = visible_dataset_pks(self.request.user, _spec_pks)

        def _spec_pk(row):
            rid = str(row.get('id') or '')
            tail = rid.split(':', 1)[1] if ':' in rid else ''
            return int(tail) if tail.isdigit() else None

        specialist_gazetteers = [row for row in specialist_gazetteers if _spec_pk(row) in _visible_pks]
        _ds_downloadable = dict(
            Dataset.objects.filter(pk__in=_visible_pks)
            .values_list('pk', 'downloadable')
        )
        _authed = self.request.user.is_authenticated
        # The contributed rows' licence, credit and citation come from the
        # DATASET (licensing.credit), as on the Record page and in the details
        # panel: the registry rows the indexing push writes carry none.
        from licensing.credit import dataset_credits
        _credits = dataset_credits(_visible_pks, self.request.user, self.request)
        for row in specialist_gazetteers:
            rid = str(row.get('id') or '')
            pk = int(rid.split(':', 1)[1]) if (
                ':' in rid and rid.split(':', 1)[1].isdigit()) else None
            row['licence_pill'] = _licence_pill(row)
            row['csl_json'] = _csl_json(row)
            _apply_dataset_credit(row, _credits.get(pk))
            row['download'] = _specialist_download(
                row, _ds_downloadable.get(pk), _authed)
            row['gaz_group'] = 'contributed'
            row['dom_id'] = _dom_slug('con', row.get('id'))
            # contributors_csl is a JSON list; the json_script payload keeps it,
            # but the licence FK spanned fields are only needed for the pill and
            # can be dropped to keep the payload lean.
            for k in ('license__permits_commercial',
                      'license__attribution_required', 'license__custom'):
                row.pop(k, None)

        context['gazetteer_inventory'] = gazetteer_inventory
        context['specialist_gazetteers'] = specialist_gazetteers

        # My Gazetteers (place#136): the signed-in user's OWN registry entries,
        # enriched like the others and grouped by status into Published /
        # Private / Pending sections (empty sections show a placeholder in the
        # template). Shown under the "Mine" group pill.
        my_gazetteers = {'published': [], 'private': [], 'pending': []}
        if _authed:
            mine = list(
                GazetteerRegistryEntry.objects
                .filter(owner=self.request.user)
                .order_by('name')
                .values('id', 'name', 'description', 'namespace',
                        'gazetteer_type', 'record_count', 'status', *_reg_fields)
            )
            _mine_pks = [int(str(r['id']).split(':', 1)[1]) for r in mine
                         if ':' in str(r.get('id', ''))
                         and str(r['id']).split(':', 1)[1].isdigit()]
            _mine_ds = dict(
                Dataset.objects.filter(pk__in=_mine_pks)
                .values_list('pk', 'public')
            )
            _mine_dl = dict(
                Dataset.objects.filter(pk__in=_mine_pks)
                .values_list('pk', 'downloadable')
            )
            _PENDING = {'draft', 'submitted', 'pending', 'rejected'}
            _mine_credits = dataset_credits(_mine_pks, self.request.user, self.request)
            for row in mine:
                rid = str(row.get('id') or '')
                pk = int(rid.split(':', 1)[1]) if (
                    ':' in rid and rid.split(':', 1)[1].isdigit()) else None
                row['licence_pill'] = _licence_pill(row)
                row['csl_json'] = _csl_json(row)
                _apply_dataset_credit(row, _mine_credits.get(pk))
                row['download'] = _specialist_download(row, _mine_dl.get(pk), True)
                row['gaz_group'] = 'mine'
                row['dom_id'] = _dom_slug('mine', rid)
                status = row.get('status') or 'published'
                if status in _PENDING:
                    section = 'pending'
                    row['status_badge'] = {
                        'cls': _STATUS_BADGE_CLS.get(status, 'bg-secondary'),
                        'label': status,
                    }
                elif _mine_ds.get(pk) is False:
                    section = 'private'
                    row['status_badge'] = {'cls': 'bg-secondary', 'label': 'private'}
                else:
                    section = 'published'
                    row['status_badge'] = {'cls': 'bg-success', 'label': 'published'}
                my_gazetteers[section].append(row)
        context['my_gazetteers'] = my_gazetteers

        # Version stamp for the client's IndexedDB coverage cache — the browser
        # only re-fetches atlas_registry_coverage() when this changes.
        context['registry_version'] = _registry_version()
        return context


# Bootstrap badge classes per registry status, for the My-Gazetteers section
# badges (place#136).
_STATUS_BADGE_CLS = {
    'published': 'bg-success',
    'submitted': 'bg-info text-dark',
    'pending':   'bg-info text-dark',
    'draft':     'bg-warning text-dark',
    'rejected':  'bg-danger',
}


def _registry_version() -> str:
    """A cheap change-stamp for the authority registry: the latest updated_at
    plus the row count. `updated_at` is auto_now, so any inventory push bumps it,
    invalidating the client's cached coverage maps."""
    from django.db.models import Max, Count
    from api.models import GazetteerRegistryEntry
    agg = (GazetteerRegistryEntry.objects
           .filter(entry_class='authority')
           .aggregate(m=Max('updated_at'), n=Count('id')))
    return f"{agg['m'].isoformat() if agg['m'] else '0'}|{agg['n']}"


def _app_years(namespace, extent):
    """A registry ``temporal_extent`` in the app's year numbering (place#369)."""
    base = str(namespace).split(':', 1)[0]
    if base in ASTRONOMICAL_NAMESPACES:
        convert = contributed_to_historical if base == 'whg' else to_historical
        return [convert(y) for y in extent or []]
    return extent or []


def atlas_registry_coverage(request):
    """Coverage maps for the Atlas Gazetteers filters, cached client-side in
    IndexedDB keyed by ``version``:
      { version, temporal: {ns: [earliest, latest]}, h3: {ns: "global"|[cells]} }
    Moved out of the inline page context so the ~200 KB coarse-H3 payload is
    fetched once per registry version rather than on every Atlas page load."""
    from api.models import GazetteerRegistryEntry
    rows = (GazetteerRegistryEntry.objects
            .filter(entry_class='authority')
            .visible_to(request.user)
            .values('namespace', 'temporal_extent', 'h3_coverage_coarse'))
    temporal = {}
    h3 = {}
    for g in rows:
        ns = g['namespace']
        temporal[ns] = _app_years(ns, g['temporal_extent'])
        h3[ns] = g['h3_coverage_coarse'] if g['h3_coverage_coarse'] else []
    return JsonResponse({
        'version': _registry_version(),
        'temporal': temporal,
        'h3': h3,
    })


def atlas_status(request):
    """Lightweight CRC-gateway liveness for the Atlas UI, so it can warn about
    limited functionality when the gateway (Pitt CRC VM) is unreachable.

    ``{"gateway": true|false}`` — ``false`` when the VM is down/unconfigured or
    the user can't use the gateway. Deliberately cheap (short-timeout probe) so
    it can be polled on page load without blocking. Not beta-gated beyond
    requiring auth: a signed-in user gets an honest status either way."""
    if not (request.user.is_authenticated or atlas_public()):
        return JsonResponse({"gateway": False})
    from api.crc_client import crc_health
    if not is_beta(request.user) and atlas_public():
        return JsonResponse({"gateway": cached_health(
            lambda: crc_health(user=request.user, allow_anonymous=True))})
    return JsonResponse({"gateway": bool(crc_health(user=request.user, allow_anonymous=atlas_public()))})


def _gateway_failure_response(failure: str, **extra) -> JsonResponse:
    """503/504 for a request the gateway could not ANSWER (place#272 pattern).

    The Atlas endpoints used to report a gateway that timed out or refused the
    connection as a 404 / an empty result — "there is no such place" when the
    truth was "we could not ask". A timeout is 504 (the service is up, this call
    was slow); anything else is 503. Both carry ``Retry-After`` because both are
    recoverable by waiting. ``gateway: false`` keeps the existing client
    contract; ``failure`` names the kind so the client can choose its words.
    """
    timed_out = failure == "timeout"
    body = {
        "error": "gateway timeout" if timed_out else "gateway unavailable",
        "gateway": False,
        "failure": failure,
        "timeout": timed_out,
    }
    body.update(extra)
    resp = JsonResponse(body, status=504 if timed_out else 503)
    resp["Retry-After"] = "30"
    return resp


@atlas_endpoint("search")
def atlas_search(request):
    """Atlas search — proxy to the CRC gateway ``POST /api/search`` with the
    clustering fuel, returning the full response for the browser clusterer
    (whg/webpack/js/clustering.js).

    Routes Atlas through the gateway (via Django, since the Pitt firewall only
    admits the DO app server) instead of the legacy Django ``/search/index/``
    ES path. BETA-gated while the client-side clustering UI is built.
    """
    if request.method != "POST":
        return JsonResponse({"error": "POST required"}, status=405)
    try:
        options = json.loads(request.body or b"{}")
    except (ValueError, TypeError):
        options = {}
    if not isinstance(options, dict):
        options = {}

    asked = None
    if not is_beta(request.user):
        asked = dict(options)
        _clamp_public_paging(options)
        emptied = (_withhold_embargoed_scope(options, request.user)
                   or _withhold_hidden_containers(options, request.user))
        if emptied is not None:
            return emptied

    withheld_scope = _withhold_hidden_dataset_scope(options, request.user)
    if withheld_scope is not None:
        return withheld_scope
    return _gateway_search_response(options, request.user, hit_record_urls=True, asked=asked)


def _echo_as_asked(sent, options, asked):
    """The request echo with what the public rules narrowed put back as the caller asked it. A
    locus recipe is built from the echo, and records the caller's own search: the rules apply
    again when it is resolved. (The narrowed source list names datasets as ``whg:<id>``, which
    a recipe cannot hold, so every public locus link failed.)"""
    if sent is None or asked is None:
        return sent
    sent = dict(sent)
    for key in ("namespaces", "contained_in", "size"):
        if options.get(key) != asked.get(key):
            if key in asked:
                sent[key] = asked[key]
            else:
                sent.pop(key, None)
    return sent


_DATASET_SCOPE_RE = re.compile(r"^whg:(\d+)$", re.IGNORECASE)


def _withhold_hidden_dataset_scope(options, user):
    """place#332: a ``namespaces`` scope entry ``whg:<dataset_id>`` (the Place
    List browsing one contributed dataset, or the Atlas filtering on one) names
    a dataset; one outside this user's circle is dropped from the scope BEFORE
    the gateway is asked. The hits would be withheld afterwards anyway
    (``_withhold_contributed_hits``), but the gateway's ``total`` and a
    ``withheld`` count would still give the dataset's size away. When every
    entry was hidden, the answer is the empty one a dataset with no places
    gets, and the gateway is not called: dropping the last entry must never
    turn a scoped request into an unscoped one. Returns that response, or None
    (``options`` possibly narrowed in place)."""
    requested = options.get("namespaces")
    if isinstance(requested, str):
        requested = [n.strip() for n in requested.split(",") if n.strip()]
    if not isinstance(requested, list) or not requested:
        return None
    ids = {i: int(m.group(1)) for i, n in enumerate(requested)
           if (m := _DATASET_SCOPE_RE.match(str(n).strip()))}
    if not ids:
        return None
    hidden = hidden_datasets(user)
    kept = [n for i, n in enumerate(requested) if not (i in ids and hidden.hides_pk(ids[i]))]
    if kept:
        options["namespaces"] = kept
        return None
    return _empty_scope_response([str(n).strip() for n in requested])


def _empty_scope_response(searched):
    """What a scope with nothing in it gets, without asking the gateway."""
    return JsonResponse({
        "hits": [], "total": 0, "edges": [], "facets": {},
        "clustering_params": None, "toponym_stoplist": [],
        "namespaces": [], "namespaces_searched": searched, "datasets_searched": searched,
        "request": None, "gateway": True,
    })


def _clamp_public_paging(options):
    """Bound what one public request may ask for (place#371). Mutates ``options``."""
    for key, low, high in (("size", 1, PUBLIC_MAX_SIZE), ("offset", 0, PUBLIC_MAX_OFFSET)):
        if key not in options:
            continue
        try:
            options[key] = max(low, min(high, int(options[key] or 0)))
        except (TypeError, ValueError, OverflowError):
            del options[key]


def _withhold_embargoed_scope(options, user):
    """place#371: narrow a public search to what its caller may see BEFORE the gateway is
    asked, so that its total and facet counts (aggregated over every candidate, and not
    correctable here) are right too. Embargoed namespaces are dropped; "whg" (all
    contributed data) becomes the datasets the caller may see, whenever the registry lists
    one they may not. Dropping the last entry must not turn a scoped request into an
    unscoped one. Mutates ``options``; returns a response only when nothing is left."""
    requested = options.get("namespaces")
    if isinstance(requested, str):
        requested = [n.strip() for n in requested.split(",") if n.strip()]
    scoped = isinstance(requested, list) and bool(requested)
    hidden = hidden_namespaces(user)
    datasets = _visible_dataset_scope(user)     # None: no dataset needs leaving out
    if not scoped:
        if not hidden and datasets is None:
            return None
        from api.models import GazetteerRegistryEntry
        known = set(GazetteerRegistryEntry.objects.exclude(namespace="")
                    .values_list("namespace", flat=True))
        # "gb" is left out because the gateway leaves it out of an unscoped search itself
        # (place#294); naming it would put it in.
        entries = sorted((known | {"whg"}) - hidden - {"gb"})
    else:
        entries = [n for n in requested if str(n).strip().split(":", 1)[0].lower() not in hidden]
    if datasets is not None and any(str(n).strip().lower() == "whg" for n in entries):
        entries = [n for n in entries if str(n).strip().lower() != "whg"]
        entries += [d for d in datasets if d not in entries]
    if scoped and entries == requested:
        return None
    if entries:
        options["namespaces"] = entries
        return None
    return _empty_scope_response([str(n).strip() for n in requested or []])


def _visible_dataset_scope(user):
    """``["whg:<pk>", …]``: the registry's contributed datasets this caller may see, or
    None when they may see all of them (so "whg" can be searched as it is). A dataset in
    the index with no registry row is not in the list."""
    from api.models import GazetteerRegistryEntry
    listed = set(GazetteerRegistryEntry.objects.filter(id__startswith="whg:")
                 .values_list("id", flat=True))
    if not listed:
        return None
    hidden = hidden_datasets(user)
    visible = [i for i in GazetteerRegistryEntry.objects.visible_to(user)
               .filter(id__startswith="whg:").values_list("id", flat=True)
               if not hidden.hides_contributed_id(i + ":x")]
    if len(visible) == len(listed):
        return None
    return sorted(visible)


def _namespace_of(hit) -> str:
    return str(hit.get("namespace") or str(hit.get("place_id") or "").split(":", 1)[0]).lower()


def _closed_namespaces() -> set:
    """Authority namespaces whose registry row says they may not be redistributed."""
    from api.models import GazetteerRegistryEntry
    return set(GazetteerRegistryEntry.objects
               .filter(entry_class="authority", redistributable=False)
               .values_list("namespace", flat=True))


def _bare_url(url: str) -> str:
    return re.sub(r"^https?://(www\.)?", "", url.strip(), flags=re.IGNORECASE).lower()


class _PublicRefs:
    """place#371: does an identifier carried INSIDE a record a public caller may see (a link, a
    relation, a hard-link edge, a search container) point at something they may not: an embargoed
    source, or a contributed dataset outside their circle? Built once per request.

    Recognised: ``ns:id`` and ``place:ns:id`` (a namespace's long spellings too: ``pleiades:``
    is ``pl``), a WHG entity, record or place URL, the two-part ``whg:<pk>`` and ``place:<pk>``
    (decided by that record's own visibility), a source's URL, and, for an embargoed source, a
    URL under its registry ``web_item`` template. ``prime`` reads many record ids at once."""

    def __init__(self, user):
        from api.models import GazetteerRegistryEntry
        self.namespaces = hidden_namespaces(user)
        self.datasets = hidden_datasets(user)
        self.url_prefixes = []
        self.user = user
        self._records = {}      # Place pk -> hidden from this caller
        # /api/places copies a matched Wikidata record's Wikipedia links onto other places.
        self.wikipedia = "wd" in self.namespaces
        if self.namespaces:
            templates = (GazetteerRegistryEntry.objects.filter(namespace__in=self.namespaces)
                         .values_list("web_item", flat=True))
            prefixes = (_bare_url(re.split(r"[<{]", t)[0]) for t in templates if t)
            self.url_prefixes = [p for p in prefixes if p]

    def hides(self, ref) -> bool:
        ref = str(ref or "").strip()
        path = unquote(ref)
        entity = _ENTITY_PATH.search(path)
        if entity:
            return self.hides(entity.group(1))
        pk = _record_pk(ref)
        if pk is not None:
            self.prime([ref])
            if self._records.get(pk):
                return True
        if "://" in ref:
            bare = _bare_url(ref)
            if self.wikipedia and "wikipedia.org/" in bare:
                return True
            if any(bare.startswith(p) for p in self.url_prefixes):
                return True
            from places.concordance import normalise_identifier
            return normalise_identifier(ref)[1] in self.namespaces
        if ref.startswith("place:"):
            ref = ref[len("place:"):]
        if ":" not in ref:
            return False
        from places.concordance import _NS_ALIASES
        raw, local = ref.split(":", 1)
        ns = _NS_ALIASES.get(raw.strip().lower(), raw.strip().lower())
        if ns in self.namespaces or raw.lower() in self.namespaces:
            return True
        if ns != "whg" or pk is not None or not self.datasets:
            return False
        return self.datasets.hides_contributed_id("whg:" + local.strip())

    def prime(self, refs) -> None:
        """Decide, in two queries, the records named by id in ``refs`` and not yet read."""
        if not self.datasets:
            return
        pks = {_record_pk(str(r or "").strip()) for r in refs} - {None} - set(self._records)
        if not pks:
            return
        from api.dataset_access import visible_places_q
        found = set(Place.objects.filter(pk__in=pks).values_list("pk", flat=True))
        seen = set(Place.objects.filter(pk__in=found).filter(visible_places_q(self.user))
                   .values_list("pk", flat=True))
        for pk in pks:
            # An id that names no record reveals nothing; the contributed text is left as it is.
            self._records[pk] = pk in found and pk not in seen


_ENTITY_PATH = re.compile(r"/entity/(place:[^/?#]+)")
_RECORD_REFS = (
    re.compile(r"^(?:place:)?(?:whg|whgazetteer):\s*([0-9]{1,15})$", re.IGNORECASE),
    re.compile(r"^place:([0-9]{1,15})$", re.IGNORECASE),
    re.compile(r"^(?:(?:https?:)?//(?:[a-z0-9-]+\.)*whgazetteer\.org(?::[0-9]+)?)?"
               r"/(?:places|atlas/place|api/place)/([0-9]{1,15})(?:[/?#.]|$)", re.IGNORECASE),
)


def _record_pk(ref: str):
    """The ``Place`` pk an identifier or WHG URL names, or None."""
    entity = _ENTITY_PATH.search(unquote(ref))
    if entity:
        ref = entity.group(1)
    for pattern in _RECORD_REFS:
        m = pattern.match(ref)
        if m:
            return int(m.group(1))
    return None


def _withhold_hidden_containers(options, user):
    """place#371: ``contained_in`` names places whose geometry the gateway uses as the search
    region, so naming a hidden record would answer with what lies inside it. Drop those before
    the gateway is asked; dropping the last must not widen the search to everywhere."""
    requested = options.get("contained_in")
    if isinstance(requested, str):
        requested = [c.strip() for c in requested.split(",") if c.strip()]
    if not isinstance(requested, list) or not requested:
        return None
    refs = _PublicRefs(user)
    kept = [c for c in requested if not refs.hides(c)]
    if len(kept) == len(requested):
        return None
    if kept:
        options["contained_in"] = kept
        return None
    return _empty_scope_response([])


def _facets_may_count_hidden_datasets(data, options, refs) -> bool:
    """The gateway's facets are aggregated over every candidate, not the page returned, and
    cannot be corrected here. They may describe a hidden contributed dataset (its source types
    included) when the search can reach contributed data and either a hit was just withheld or
    the registry lists a hidden dataset as indexed."""
    requested = options.get("namespaces")
    if isinstance(requested, str):
        requested = [n.strip() for n in requested.split(",") if n.strip()]
    if isinstance(requested, list) and requested:
        names = {str(n).strip().lower() for n in requested}
        if "whg" not in names:  # a "whg:<id>" entry left here is a dataset the caller may see
            return False
    if data.get("withheld"):
        return True
    if not refs.datasets:
        return False
    from api.models import GazetteerRegistryEntry
    indexed = GazetteerRegistryEntry.objects.filter(id__startswith="whg:").values_list("id", flat=True)
    return any(refs.datasets.hides_contributed_id(f"{i}:x") for i in indexed)


def restrict_public_places(places, user):
    """``_restrict_public_place`` for several records, reading the rules once."""
    places = list(places)
    refs, closed = _PublicRefs(user), _closed_namespaces()
    lent = _lent_locations(places, refs)
    for place in places:
        _restrict_public_place(place, user, refs=refs, closed=closed, lent=lent)


_LOCATION_KEYS = ("repr_point", "geometries", "geometry", "hull", "bbox")


def _lent_locations(records, refs) -> set:
    """The contributed records among ``records`` whose location was adopted from a source the
    caller may not see: the index holds that point as the record's own."""
    from datasets.location_adoption import records_with_hidden_location
    return records_with_hidden_location([r.get("place_id") for r in records if isinstance(r, dict)],
                                        {str(n).lower() for n in refs.namespaces})


def _restrict_public_place(place, user, refs=None, closed=None, lent=None):
    """place#371: the same rules for one ``/api/places`` record shown to a public caller: no
    link or relation pointing at something hidden, and no geometry lent by an embargoed source
    (or the outline of one lent by a source that may not be redistributed). Mutates ``place``."""
    refs = refs or _PublicRefs(user)
    lent = _lent_locations([place], refs) if lent is None else lent
    if place.get("place_id") in lent:
        for key in _LOCATION_KEYS:
            place.pop(key, None)
    for key, field in (("links", "identifier"), ("relations", "related_place_id")):
        if isinstance(place.get(key), list):
            place[key] = [x for x in place[key]
                          if not (isinstance(x, dict) and refs.hides(x.get(field)))]
    geometries = place.get("geometries")
    if not isinstance(geometries, list):
        return place
    closed = _closed_namespaces() if closed is None else closed
    kept, dropped = [], False
    for g in geometries:
        source = str((g or {}).get("source") or "").split(":", 1)[0].lower()
        if source and source in refs.namespaces:
            dropped = True
            continue
        if source in closed:
            g = {k: v for k, v in g.items() if k not in ("geom", "geometry", "hull")}
        kept.append(g)
    place["geometries"] = kept
    if dropped:  # the record's own point may have been the one just removed
        place["repr_point"] = next((g["repr_point"] for g in kept if g.get("repr_point")), None)
    return place


def _restrict_public_hits(data, user, options):
    """place#371: what a public caller's search results may not carry. Embargoed sources'
    hits go (with their edges and the facet counts, which would include them); links and
    edges pointing at an embargoed source or a hidden dataset go (``_PublicRefs``); hits from a
    source that may not be redistributed keep their name and representative point but lose
    their outline, which ``/atlas/geometry/`` refuses for the same reason. Mutates ``data``."""
    hits = data.get("hits")
    if not isinstance(hits, list):
        return data
    refs = _PublicRefs(user)
    hidden = refs.namespaces
    if hidden:
        dropped = {str(h.get("place_id")) for h in hits if _namespace_of(h) in hidden}
        if dropped:
            hits = data["hits"] = [h for h in hits if str(h.get("place_id")) not in dropped]
            if isinstance(data.get("total"), int):
                data["total"] = max(0, data["total"] - len(dropped))
            data["edges"] = [e for e in data.get("edges") or []
                             if not (isinstance(e, dict)
                                     and (str(e.get("a")) in dropped or str(e.get("b")) in dropped))]
            data["facets"] = {}
        for key in ("namespaces", "namespaces_searched"):
            if isinstance(data.get(key), list):
                data[key] = [n for n in data[key] if str(n).lower() not in hidden]
    if isinstance(data.get("edges"), list):
        # `source` is the namespace that asserted an authority edge.
        data["edges"] = [e for e in data["edges"]
                         if not (isinstance(e, dict)
                                 and (refs.hides(e.get("a")) or refs.hides(e.get("b"))
                                      or str(e.get("source") or "").lower() in hidden))]
    if _facets_may_count_hidden_datasets(data, options, refs):
        data["facets"] = {}
    closed = _closed_namespaces()
    lent = _lent_locations(hits, refs)
    for hit in hits:
        if hit.get("place_id") in lent:
            for key in _LOCATION_KEYS:
                hit.pop(key, None)
        if isinstance(hit.get("links"), list):
            kept = [x for x in hit["links"]
                    if not (isinstance(x, dict) and refs.hides(x.get("identifier")))]
            if isinstance(hit.get("links_total"), int):
                hit["links_total"] -= len(hit["links"]) - len(kept)
            hit["links"] = kept
        if _namespace_of(hit) in closed:
            for key in ("geometries", "geometry", "hull"):
                hit.pop(key, None)
    return data


def _gateway_search_response(options, user, extra=None, hit_record_urls=False, asked=None):
    """Run one gateway search for a beta user and answer as ``atlas_search``
    always has; shared with the locus resolver. ``extra`` is merged into a
    successful (or timed-out) body.

    The body actually posted to the gateway is echoed as ``request`` (Stage 1
    note on place#325): a cluster card builds its locus recipe from THAT, via
    ``retrievalFromSearchBody``, so a filter key the adapter does not know
    fails loudly instead of vanishing from the hash.
    """
    from api.crc_client import crc_search_status
    meta: dict = {}
    data, failure = crc_search_status(options, user=user, meta=meta, allow_anonymous=atlas_public())
    extra = extra or {}
    if data is None:
        empty = {
            "hits": [], "total": 0, "edges": [],
            "clustering_params": None, "toponym_stoplist": [],
            "request": _echo_as_asked(meta.get("request"), options, asked),
        }
        if failure == "invalid":
            # The gateway refused the wildcard pattern. A 400 with its message, not a 503: the service is
            # fine and the user can fix the query, so the client must not raise the "offline" banner.
            return JsonResponse({**empty, **extra, "gateway": True, "failure": "invalid",
                                 "error": "invalid search", "message": meta.get("message")}, status=400)
        if failure == "timeout":
            # A read timeout is NOT reported as gateway-down: the service is up
            # and merely slow for this query, and claiming otherwise raises a
            # sticky "search is offline" banner over a working search (the retry
            # in crc_search_status has already had a second go by this point).
            # Kept as a 200 so the client's "took too long" empty state renders.
            return JsonResponse({**empty, **extra, "gateway": True, "timeout": True})
        # Unreachable / gateway error / unconfigured: a real outage, said with a
        # real status — not an empty 200 the client renders as "no results,
        # modify your search".
        return _gateway_failure_response(failure or "error", **empty)
    _withhold_contributed_hits(data, user)
    if not is_beta(user):
        _restrict_public_hits(data, user, options)
    if hit_record_urls:
        _add_hit_record_urls(data, user)
    data["request"] = _echo_as_asked(meta.get("request"), options, asked)
    data.update(extra)
    data["gateway"] = True
    return JsonResponse(data)


def _withhold_contributed_hits(data, user):
    """place#310: drop gateway search hits whose ``whg:<dataset>:<id>`` names a
    dataset outside this user's circle (the gateway index is a snapshot that
    knows nothing of ``Dataset.public`` or the embargo row), and any edge that
    touches one. One query per request, no query per hit. Mutates ``data``."""
    hidden = hidden_datasets(user)
    hits = data.get("hits")
    if not hidden or not isinstance(hits, list):
        return data
    dropped = set()
    kept = []
    for hit in hits:
        pid = str((hit or {}).get("place_id") or "")
        if pid.lower().startswith("whg:") and hidden.hides_contributed_id(pid):
            dropped.add(pid)
            continue
        kept.append(hit)
    if dropped:
        data["hits"] = kept
        if isinstance(data.get("total"), int):
            data["total"] = max(0, data["total"] - len(dropped))
        if isinstance(data.get("edges"), list):
            data["edges"] = [e for e in data["edges"]
                             if not (isinstance(e, dict)
                                     and (str(e.get("a")) in dropped or str(e.get("b")) in dropped))]
        # place#172: withheld records are reported as a count and a reason,
        # never enumerated.
        data["withheld"] = {"count": len(dropped),
                            "reason": "records in datasets not visible to this account"}
    return data


def _add_hit_record_urls(data, user):
    """place#325: ``record_url`` (``/atlas/place/<pk>/``) on each contributed
    hit that has a Record page, for the Atlas's per-record "Record" action
    (Place List rows; gazetteerInteraction.js recordActionsHtml). Whoever may open
    that page: beta users, and everyone with ATLAS_PUBLIC (place#371; the endpoint
    is gated already, checked again so the rule lives with the field). Authority hits get nothing: they have no Record page, and
    ``_record_urls_for_hits``'s ``/entity/`` fallback is not one.

    Visibility: runs after ``_withhold_contributed_hits``, and checks the
    viewer's circle again itself (``hidden_datasets``, the complement of the
    ``visible_places_q`` that ``get_visible_place_or_404`` applies), so a pk is
    never put on a hit whose dataset this viewer cannot see. Computed per
    request: nothing here is cached (the gateway response is not cached either).
    At most two queries per response, none when there is no ``whg:`` hit.
    Mutates ``data``."""
    if not atlas_open_to(user):
        return data
    hits = data.get("hits")
    if not isinstance(hits, list):
        return data
    contributed = [h for h in hits
                   if isinstance(h, dict) and str(h.get("place_id") or "").lower().startswith("whg:")]
    if not contributed:
        return data
    hidden = hidden_datasets(user)
    visible = [h for h in contributed if not hidden.hides_contributed_id(str(h.get("place_id")))]
    urls = _record_urls_for_hits(visible)
    for h in visible:
        url = urls.get(str(h.get("place_id")))
        if url and url.startswith("/atlas/place/"):
            h["record_url"] = url
    return data


@atlas_endpoint("place")
def atlas_place(request):
    """Dynamic Atlas portal — resolve one place on demand from the CRC gateway
    (`/api/places`) and enrich it with the source's registry attribution.

    Per-place, not per-cluster: Atlas clusters are dynamic/client-side with no
    persistent cluster_id, so the portal resolves a place by id and the browser
    supplies the live cluster context. Open to the public with ``ATLAS_PUBLIC``.
    """
    pid = (request.GET.get("id") or request.GET.get("pid") or "").strip()
    # The entity form ("place:whg:5:1") is reduced BEFORE the checks below, as in
    # `atlas_geometry`: the gateway strips the prefix itself, so left on, both the embargo
    # and the dataset-visibility checks would be asked about a namespace called "place".
    if pid.startswith("place:"):
        pid = pid[len("place:"):]
    if not pid:
        return JsonResponse({"error": "missing id"}, status=400)

    # 🛑 Contributed data (`whg:<dataset>:<id>`) is in the gateway index whether
    # or not its dataset is still public — the index is rebuilt from a snapshot,
    # the Dataset row changes live — and the `whg` registry row says nothing
    # about one dataset. So the dataset's own visibility decides, BEFORE the
    # gateway is asked (place#310 rule, place#319): a stranger gets the same
    # 404 as for a place that does not exist. The record is served with the
    # dataset's own attribution, licence recorded or not, as every other
    # surface serves contributed records; the licence gate is the geometry
    # endpoint's (`atlas_geometry`), which hands out an adaptation.
    # An embargoed source's place answers a public caller as an unknown one does.
    if not is_beta(request.user) and pid.split(":", 1)[0].lower() in hidden_namespaces(request.user):
        return JsonResponse({"error": "not found", "id": pid}, status=404)

    contributed = None
    if pid.split(":", 1)[0].lower() in CONTRIBUTED_NAMESPACES:
        from api.dataset_access import dataset_visibility
        contributed = dataset_visibility(pid, request.user)
        if not contributed.allowed:
            return JsonResponse(contributed.body, status=contributed.status)

    from api.crc_client import crc_places
    meta: dict = {}
    data = crc_places([pid], user=request.user, meta=meta, allow_anonymous=atlas_public())
    places = (data or {}).get("places") or []
    if not places:
        # 503/504 first: only a gateway that ANSWERED can support a 404. A
        # timeout or refused connection used to come back as "not found"
        # (place#272). `disabled` (gateway unconfigured) is also a failure HERE:
        # the caller has already passed the beta gate, so "never asked" can only
        # mean the service is not available, not that the place is absent.
        if meta.get("error") or meta.get("disabled"):
            return _gateway_failure_response(meta.get("error") or "disabled", id=pid)
        return JsonResponse({"error": "not found", "id": pid}, status=404)
    place = places[0]
    if not is_beta(request.user):
        _restrict_public_place(place, request.user)

    if isinstance(place.get("links"), list):
        from places.link_addresses import addressed_links
        place["links"] = addressed_links(place["links"])

    if contributed is not None:
        place["attribution"] = contributed.attribution
        # Creator(s), licence and citation of the dataset, from the one builder
        # the Gazetteers panel and the Record page use (licensing.credit).
        from licensing.credit import dataset_credit, public_credit
        place["credit"] = public_credit(dataset_credit(contributed.dataset, request.user, request))
        # The Record page for this contributed record (place#325 Stage 2), so the
        # modal can open it; absent when the row cannot be found.
        url = _record_urls_for_hits([{"place_id": pid}]).get(pid) if atlas_open_to(request.user) else None
        if url and url.startswith("/atlas/"):
            place["record_url"] = url
        added = _location_provenance_for(pid, request.user)
        if added and not is_beta(request.user):
            hidden = hidden_namespaces(request.user)
            added = [a for a in added
                     if str(a.get("source") or "").split(":", 1)[0].lower() not in hidden]
        if added:
            place["location_provenance"] = added
        return JsonResponse(place)

    # Enrich with the source authority's attribution (registry, per-namespace).
    ns = place.get("namespace") or (pid.split(":", 1)[0] if ":" in pid else "")
    from api.attribution import registry_attribution
    attribution = registry_attribution(ns)
    # 🛑 Same rule as /entity/<id>/api (place#269): a source we may index and
    # search but may not re-serve gets 451, not its record. The portal hands
    # over the source's own content, so it is a redistribution surface even
    # behind the beta gate. The body still says whose it is and where to get it.
    if attribution and attribution.get("redistributable") is False:
        return _not_redistributable_response(pid, ns, attribution)
    if attribution:
        place["attribution"] = attribution
    return JsonResponse(place)


def _location_provenance_for(pid: str, user) -> list:
    """place#350: the adopted / placed-location labels for contributed record ``pid``, from the
    live Postgres row (the index carries no provenance, and may lag an Undo). The Record page's
    own visibility rule is applied again here, so a row the user may not see says nothing."""
    from django.http import Http404
    from api.dataset_access import get_visible_place_or_404
    from api.reconcile_helpers import resolve_legacy_place_pk
    from datasets.location_index import location_labels
    pk = resolve_legacy_place_pk(pid)
    if pk is None:
        return []
    try:
        row = get_visible_place_or_404(user, pk=pk)
    except Http404:
        return []
    return location_labels(row, viewer=user)


def _not_redistributable_response(pid: str, ns: str, attribution: dict,
                                  what: str = "its records") -> JsonResponse:
    """451 for a source whose registry row says ``redistributable = False``
    (place#269). Names the source and where to get it; carries none of it."""
    name = attribution.get("name") or ns or "this source"
    return JsonResponse({
        "error": "source not redistributable",
        "detail": (f"{name} is indexed and searchable through WHG, but its terms do "
                   f"not permit WHG to redistribute {what}. Obtain the data "
                   f"from the source under its own terms."),
        "id": pid,
        "namespace": ns,
        "source": {
            "name": attribution.get("name"),
            "rights_holder": attribution.get("rights_holder"),
            "source_url": attribution.get("source_url"),
            "license": attribution.get("license__spdx_id") or attribution.get("license__label"),
        },
    }, status=451)


# Namespaces whose registry row is an umbrella, not a per-record licence and
# visibility determination: a place id under them belongs to a contributed
# dataset (`whg:<dataset_id>:<id>`) whose terms must be looked up per dataset.
CONTRIBUTED_NAMESPACES = frozenset({"whg"})


# ── place#325 Stage 2: the unminted locus page ──────────────────────────────
# Route: /atlas/locus/?r=<token>  (search/locus.py explains the design.)
# BETA-gated (ruling D1) the way the Record page is: anonymous visitors are
# sent to sign in and come back (a shared link must survive a sign-in);
# signed-in users without beta access get the same 404 as every other
# unpublished beta surface (existence not disclosed, reconciliation_view
# pattern). With ATLAS_PUBLIC (place#371) it is open to everyone.

def _locus_gate(request):
    """None when the request may proceed; else the response to send."""
    from django.contrib.auth.views import redirect_to_login
    from django.http import Http404
    if atlas_open_to(request.user):
        return None
    if not request.user.is_authenticated:
        return redirect_to_login(request.get_full_path())
    raise Http404()


@public_limits("locus", page=True)
def atlas_locus(request):
    """The unminted locus page: the recipe, human-readable, and its members.

    The recipe is decoded and validated HERE, so a tampered or truncated token
    renders a plain error page with the offending path and reason (HTTP 400),
    never a 500. The current matches are fetched by the page's own script from
    ``atlas_locus_resolve`` and clustered in the browser.
    """
    from django.shortcuts import render
    from search.locus import LOCUS_TOKEN_PARAM, describe_recipe, load_token
    from search.views_locus import existing_locus
    refused = _locus_gate(request)
    if refused is not None:
        return refused
    public = is_public_caller(request.user)
    # ``public_sections``: About / Elsewhere / Environment for a public caller (only this
    # route sets it; the minted /entity/locus: pages are as they were).
    shared = {"public_sections": public, "public_test_note": public}
    token = (request.GET.get(LOCUS_TOKEN_PARAM) or "").strip()
    recipe, canonical_token, error = load_token(token)
    if error is not None:
        return render(request, "search/locus.html", {
            "error": error, "token": token, **shared,
        }, status=400)
    # A withdrawn or redacted locus's recipe is not shown from its share link either.
    from search.views_locus import render_suppressed_recipe, suppressed_entry
    gone = suppressed_entry(recipe)
    if gone is not None:
        return render_suppressed_recipe(request, gone)
    return render(request, "search/locus.html", {
        "recipe": recipe,
        "token": canonical_token,
        "token_was_normalised": canonical_token != token,
        "summary": describe_recipe(recipe),
        "resolve_url": "/atlas/locus/resolve/",
        # A recipe's minted page (/entity/locus:) stays beta-only: no link for others.
        "existing_locus": existing_locus(recipe) if is_beta(request.user) else None,
        **shared,
    })


@atlas_endpoint("search")
def atlas_locus_resolve(request):
    """Re-run a recipe's retrieval through the gateway: ``POST {"r": token}``.

    Answers like ``atlas_search`` (hits, edges, clustering fuel, ``request``
    echo, 503/504 when the gateway could not be asked) plus ``recipe`` (the
    canonical recipe the token decoded to) and ``record_urls`` (each hit's
    record page). The browser then clusters with the recipe's LITERAL
    parameters and THIS response's ``toponym_stoplist`` (the gateway's current
    list: not part of the recipe, place#325 ruling 3), and picks the cluster the
    recipe meant (locus_resolve.js).

    Before answering, the body that was actually sent is re-read through the
    recipe adapter and must canonicalise to the recipe's own retrieval; a
    resolver that cannot reproduce the question refuses (500, said plainly)
    rather than answer a different one.

    A public caller (ATLAS_PUBLIC) is charged as for a search and gets the same
    narrowing as ``atlas_search``; the round-trip check is made on the recipe's
    own values for whatever was narrowed.
    """
    from search.locus import (LOCUS_TOKEN_PARAM, load_token, retrieval_round_trips,
                              search_options_for_retrieval)
    if request.method != "POST":
        return JsonResponse({"error": "POST required"}, status=405)
    try:
        payload = json.loads(request.body or b"{}")
    except (ValueError, TypeError):
        payload = {}
    token = (payload.get(LOCUS_TOKEN_PARAM) if isinstance(payload, dict) else None) or ""
    recipe, canonical_token, error = load_token(str(token).strip())
    if error is not None:
        return JsonResponse({"error": "invalid recipe", **error}, status=400)
    # A withdrawn or redacted locus's recipe is never re-run (no gateway call).
    from search.views_locus import suppressed_entry, suppressed_json
    gone = suppressed_entry(recipe)
    if gone is not None:
        return suppressed_json(gone)

    options = search_options_for_retrieval(recipe["retrieval"])
    options["include_links"] = True     # Wikipedia links for the cluster's wd: members (not in the recipe)
    asked = dict(options)
    if not is_beta(request.user):
        _clamp_public_paging(options)
        emptied = (_withhold_embargoed_scope(options, request.user)
                   or _withhold_hidden_containers(options, request.user)
                   or _withhold_hidden_dataset_scope(options, request.user))
        if emptied is not None:
            return JsonResponse({**json.loads(emptied.content), "recipe": recipe})
    resp = _gateway_search_response(options, request.user, extra={"recipe": recipe})
    if resp.status_code != 200:
        return resp
    data = json.loads(resp.content)
    sent = _echo_as_asked(data.get("request") or {}, options, asked)
    drift = retrieval_round_trips(recipe, sent)
    if drift is not None:
        logger.error("atlas_locus_resolve: %s (token %s…)", drift, canonical_token[:40])
        return JsonResponse({
            "error": "resolver could not reproduce the recipe's retrieval",
            "detail": drift,
            "recipe": recipe,
        }, status=500)
    data["record_urls"] = _record_urls_for_hits(data.get("hits") or [])
    # The sources of these records and their licences (licensing.credit.source_terms,
    # which applies this viewer's visibility again); the page lists those of the
    # records it shows.
    from licensing.credit import ids_in, source_terms
    _ns, _ds = set(), set()
    ids_in(data.get("hits") or [], _ns, _ds)
    data["attribution"] = source_terms(_ns, _ds, request.user, request)
    return JsonResponse(data)


_OSM_ID_RE = re.compile(r"^(osm|ohm):([rnw])(\d+)$")


def _source_page_urls(pids) -> dict:
    """``{place_id: url}`` of each authority record's page on its source's own site:
    the registry's ``web_item`` template, or the element page for OSM and OHM. A record
    whose source publishes no per-item page is opened in the Atlas instead.
    (``/entity/place:<ns>:<id>/`` is not used: for these it answers with raw JSON.)"""
    from urllib.parse import quote
    from api.models import GazetteerRegistryEntry
    templates = dict(GazetteerRegistryEntry.objects.exclude(web_item__isnull=True)
                     .exclude(web_item="").exclude(id__startswith="whg:")
                     .values_list("namespace", "web_item"))
    out = {}
    for pid in pids:
        ns, _, local = pid.partition(":")
        osm = _OSM_ID_RE.match(pid)
        url = ""
        if osm:
            host = "openstreetmap" if osm[1] == "osm" else "openhistoricalmap"
            url = f"https://www.{host}.org/{ {'r': 'relation', 'n': 'node', 'w': 'way'}[osm[2]]}/{osm[3]}"
        elif local and str(templates.get(ns, "")).startswith(("https://", "http://")):
            url = templates[ns].replace("<id>", quote(local, safe=""))
        out[pid] = url or f"/atlas/?place={quote(pid, safe='')}"
    return out


def _record_urls_for_hits(hits) -> dict:
    """``{place_id: url}`` for every hit: a contributed record
    (``whg:<dataset>:<src_id>``) links to the beta Record page by its
    ``places.id`` (one query for the lot); an authority record links to its page
    on the source's own site (``_source_page_urls``)."""
    from api.dataset_access import parse_contributed_id
    from django.urls import NoReverseMatch, reverse
    out = {}
    wanted = {}
    authority = []
    for h in hits:
        pid = str((h or {}).get("place_id") or "")
        if not pid:
            continue
        parsed = parse_contributed_id(pid) if pid.lower().startswith("whg:") else None
        if parsed:
            wanted[pid] = parsed
        else:
            authority.append(pid)
    if authority:
        out.update(_source_page_urls(authority))
    if wanted:
        from django.db.models import Q
        q = Q()
        for ds, src in wanted.values():
            # Place.dataset is keyed by the dataset LABEL (to_field), so the
            # numeric id in the gateway's `whg:<dataset_id>:<src_id>` is reached
            # through the relation, not through `dataset_id`.
            q |= Q(dataset__id=ds, src_id=src)
        rows = Place.objects.filter(q).values_list("id", "dataset__id", "src_id")
        by_key = {(ds, src): pk for pk, ds, src in rows}
        for pid, key in wanted.items():
            pk = by_key.get(key)
            if pk is None:
                continue
            try:
                out[pid] = reverse("atlas-record", kwargs={"pk": pk})
            except NoReverseMatch:  # the Record page route is 2A's; absent until it lands
                out[pid] = f"/entity/place:{pk}/"
    return out


@atlas_endpoint("geometry")
def atlas_geometry(request):
    """One place's authoritative geometry for the Atlas area selection, proxied
    from the CRC gateway ``GET /api/geometry/<place_id>`` (geom store).

    The Areas panel used to turn a selected boundary into a search constraint
    by unioning its vector-tile fragments in the browser (place#156): a region
    larger than the viewport was silently truncated, and the outline was the
    zoom's own simplification. The client now asks here first and keeps the
    tile union as its fallback, so this view may ship before or after the
    gateway gains the route. Gated like the other Atlas endpoints.

    Answers: 200 with ``geometry`` (GeoJSON), ``bounds``, ``simplified``,
    ``tolerance``, ``vertex_count``; 404 ``error: "not found"`` or
    ``error: "no geometry"`` (point-only place); 451 when the source may not be
    redistributed — geometry is source content, so the place#269 rule applies
    exactly as on ``/atlas/place/``, checked against the registry BEFORE the
    gateway is asked and honoured again if the gateway itself withholds;
    503/504 when the gateway could not be asked (place#272 pattern).

    Contributed data (``whg:<dataset>:<id>``) is decided per dataset
    (``api.dataset_access``, place#319): 404 unless the dataset is visible to
    this user and not embargoed, 451 unless it carries a licence permitting
    redistribution, and otherwise fetched under a signed grant the gateway
    requires for any ``whg:`` id.
    """
    pid = (request.GET.get("id") or request.GET.get("pid") or "").strip()
    # The Reconciliation API's entity form ("place:kain_par:7") must be
    # reduced BEFORE the licence check, or the registry is asked about a
    # namespace called "place" and the withheld source slips through to the
    # gateway (which strips the prefix itself and would then refuse — but the
    # registry gate must not depend on it).
    if pid.startswith("place:"):
        pid = pid[len("place:"):]
    if not pid or ":" not in pid:
        return JsonResponse({"error": "missing or unnamespaced id"}, status=400)
    ns = pid.split(":", 1)[0]
    if not is_beta(request.user) and ns.lower() in hidden_namespaces(request.user):
        return JsonResponse({"error": "not found", "id": pid}, status=404)

    headers = None
    if ns in CONTRIBUTED_NAMESPACES:
        # Contributed data (`whg:<dataset>:<id>`). The `whg` registry row IS an
        # authority row (the umbrella seeded by api/migrations/0004) but says
        # nothing about the dataset the place belongs to, so the decision is
        # made per dataset here — visibility (404, the place#310 rule, embargo
        # included) then licence (451) — and carried to the gateway as a
        # signed grant it verifies before touching its store
        # (api/dataset_access.py; indexing gateway/geometry.py). The gateway
        # refuses `whg:` without the grant, so neither layer can serve a
        # contributed outline on its own say-so.
        from api.dataset_access import GRANT_HEADER, contributed_geometry_decision, sign_geometry_grant
        decision = contributed_geometry_decision(pid, request.user)
        if not decision.allowed:
            return JsonResponse(decision.body, status=decision.status)
        # place#371: a location adopted from a source this caller may not see is not served.
        from datasets.location_adoption import hidden_sources, records_with_hidden_location
        if records_with_hidden_location([pid], hidden_sources(request.user)):
            return JsonResponse({"error": "not found", "id": pid}, status=404)
        attribution = decision.attribution
        grant = sign_geometry_grant(pid)
        if grant is None:
            # No shared secret on this host: the gateway would refuse anyway.
            # A configuration failure, said as one — not "not found", and not
            # a 451 that would read as a determination about the data.
            logger.error("atlas_geometry: CRC_GATEWAY_API_KEY unset; cannot sign a grant for %s", pid)
            return _gateway_failure_response("unconfigured", id=pid)
        headers = {GRANT_HEADER: grant}
    else:
        from api.attribution import registry_attribution
        attribution = registry_attribution(ns)
        if not attribution:
            # A namespace with no authority row: withheld (451), not served on
            # an assumption. The gateway says the same for anything outside its
            # AUTHORITIES.
            return JsonResponse({
                "error": "source licence not determined",
                "detail": (f"'{ns}' is not a registered authority, so the terms and visibility "
                           f"of its geometry cannot be determined here; it is withheld rather "
                           f"than served on an assumption."),
                "id": pid,
                "namespace": ns,
            }, status=451)
        if attribution.get("redistributable") is False:
            return _not_redistributable_response(pid, ns, attribution, what="its geometry")

    from api.crc_client import crc_geometry
    meta: dict = {}
    data = crc_geometry(pid, user=request.user, meta=meta, headers=headers,
                        allow_anonymous=atlas_public())
    if data is None:
        if meta.get("status") in (404, 413, 451) and meta.get("body"):
            body = dict(meta["body"])
            body.setdefault("id", pid)
            return JsonResponse(body, status=meta["status"])
        return _gateway_failure_response(meta.get("error") or ("disabled" if meta.get("disabled") else "error"),
                                         id=pid)
    data["gateway"] = True
    if attribution:
        data["attribution"] = attribution
    return JsonResponse(data)


def _is_administrative_type(t) -> bool:
    """True for the gateway's OSM ``boundary=administrative`` type. Its ``identifier`` was the
    bare word ``administrative`` and is now the OSM wiki URI (2026-12-26), so the tag's own
    ``sourceLabel`` and the URI's ending are read as well as the old bare word."""
    if not isinstance(t, dict):
        return False
    ident = str(t.get("identifier") or "")
    return (ident == "administrative" or ident.endswith("boundary=administrative")
            or t.get("sourceLabel") == "boundary=administrative")


@atlas_endpoint("boundaries")
def atlas_boundaries(request):
    """Name search over the OSM/OHM administrative boundaries behind the Atlas
    Areas panel, so a region can be found by typing rather than only by
    spotting its polygon on the map.

    Replaces the ``/search/boundaries/`` endpoint the client had been calling,
    which never existed — every Areas search 404'd and reported "No matching
    areas found" (place#156).

    Boundary features are picked out of the gateway's hits by their source
    type: OSM and OHM both tag administrative areas ``boundary=administrative``,
    which the index normalises to a type whose identifier was ``administrative`` and is now the OSM
    wiki URI ending ``boundary=administrative`` (``_is_administrative_type`` reads both).
    The index holds no polygons for these features (only a representative
    point), so the client follows a selection up by locating the same
    ``place_id`` in the boundary tiles.

    The search response omits ``boundary``, so the surviving hits are re-read
    through ``/api/places`` to pick up each one's admin level. It is worth the
    extra round trip: the level is what lets the client label a result and put
    the map on the tier the region is drawn at, instead of dropping the user at
    a zoom where their chosen region is not rendered.
    """
    query = (request.GET.get("q") or "").strip()
    if len(query) < 2:
        return JsonResponse({"results": []})

    namespace = (request.GET.get("namespace") or "").strip()
    namespaces = [namespace] if namespace in ("osm", "ohm") else ["osm", "ohm"]
    if not is_beta(request.user):
        hidden = hidden_namespaces(request.user)
        namespaces = [n for n in namespaces if n not in hidden]
        if not namespaces:
            return JsonResponse({"results": [], "gateway": True})
    try:
        limit = max(1, min(50, int(request.GET.get("limit") or 20)))
    except (TypeError, ValueError):
        limit = 20
    mode = request.GET.get("mode")
    if mode not in ("exact", "starts", "in", "fuzzy"):
        mode = "in"

    from api.crc_client import crc_search_status
    # Over-fetch: the gateway cannot filter on feature type, so non-boundary
    # places (settlements sharing the name) are dropped here and would
    # otherwise eat into the caller's limit.
    data, failure = crc_search_status({
        "qstr": query,
        "mode": mode,
        "namespaces": namespaces,
        "size": limit * 5,
    }, user=request.user, allow_anonymous=atlas_public())
    if data is None:
        # Was a 200 with empty results, which the Areas box rendered as "No
        # matching areas found" — an outage presented as a fact about the name.
        return _gateway_failure_response(failure or "error", results=[])

    results = []
    for hit in (data.get("hits") or []):
        if not any(_is_administrative_type(t) for t in (hit.get("types") or [])):
            continue
        # No representative point means the client has nowhere to fly to and so
        # no way to find the polygon in the tiles — the result would be inert.
        if not hit.get("repr_point"):
            continue
        results.append({
            "id": hit.get("place_id"),
            "place_id": hit.get("place_id"),
            "name": hit.get("title"),
            "namespace": hit.get("namespace"),
            "ccodes": hit.get("ccodes") or [],
            "repr_point": hit.get("repr_point"),
            "boundary": None,
        })
        if len(results) >= limit:
            break

    ids = [r["place_id"] for r in results if r["place_id"]]
    if ids:
        from api.crc_client import crc_places
        detail = crc_places(ids, user=request.user, allow_anonymous=atlas_public()) or {}
        levels = {p.get("place_id"): p.get("boundary")
                  for p in (detail.get("places") or [])}
        for r in results:
            r["boundary"] = levels.get(r["place_id"])

    return JsonResponse({"results": results, "gateway": True})


def fetchArea(request):
    aid = request.GET.get('pk')
    area = Area.objects.filter(id=aid)
    return JsonResponse(area)


def makeGeom(pid, geom):
    # TODO: account for non-point
    geomset = []
    if len(geom) > 0:
        for g in geom:
            geomset.append(
                {"type": g['location']['type'],
                 "coordinates": g['location']['coordinates'],
                 "properties": {"pid": pid}}
            )
    return geomset


"""
  format search result items
"""


def suggestionItem(s):
    h = s['hit']
    unique_children = list(set(h['children']))
    timespans = []
    for span in h.get('timespans', []):
        if 'gte' in span and 'lte' in span:
            timespans.append([span['gte'], span['lte']])
        else:
            timespans.append(span)
    item = {
        "whg_id": h.get('whg_id', ''),
        "pid": h['place_id'],
        "index": s['_index'],
        "children": unique_children,
        "linkcount": s['linkcount'],
        "title": h['title'],
        "variants": [n for n in h['searchy'] if n != h['title']],
        "ccodes": h['ccodes'],
        "fclasses": h['fclasses'],
        # TODO: 'label' is an AAT value; sourceLabel is probably preferred if available
        "types": [t['label'] for t in h.get('types', []) if 'label' in t],
        "geom": makeGeom(h['place_id'], h['geoms']),
        "timespans": timespans
    }
    return item


"""
  performs the ES search of 'whg' and 'pub'
"""


def _fold(text):
    """Case- and diacritic-insensitive form of a name, for exact-match tests."""
    import unicodedata
    t = unicodedata.normalize("NFKD", str(text or "")).casefold()
    return " ".join("".join(c for c in t if not unicodedata.combining(c)).split())


def suggester(q, indices, qstr=None):
    # print('suggester q', q)
    # print('suggester indices', indices)
    try:
        es = settings.ES_CONN
    except:
        logger.debug(f'ES query failed: {sys.exc_info()}')

    suggestions = []

    try:
        # Search across multiple indices
        res = es.search(index=','.join(indices), body=q)
        hits = res['hits']['hits']
        if len(hits) > 0:
            for h in hits:
                suggestions.append(
                    {
                        "_id": h['_id'],
                        "_index": h['_index'],
                        "linkcount": len(set(h['_source']['children'])),
                        "hit": h['_source'],
                        "timespans": h['_source'].get('timespans', [])
                    }
                )
    except Exception as e:
        logger.debug(f"ES query failed: {e}")
        return []

    # place#354: sorting on linkcount alone put fuzzy near-misses (Helsingborg for
    # "Helsinki", Kochi for "Sochi") above the exact match whenever they had more
    # linked records. Exact-name matches come first; within each tier, more links
    # first; ties keep Elasticsearch's relevance order (sorted() is stable).
    target = _fold(qstr)

    def _tier(sug):
        # 0 = the title IS the query; 1 = a variant name is ("Rome" for Roman Empire,
        # "Sydney" for Sidney); 2 = fuzzy/partial only (Sydney Opera House for "sydney").
        if not target:
            return 2
        h = sug['hit']
        if _fold(h.get('title')) == target:
            return 0
        return 1 if target in {_fold(n) for n in (h.get('searchy') or [])} else 2

    tiers = {id(x): _tier(x) for x in suggestions}
    # Historical names: when no LINKED record is titled the query, the linked record that
    # merely carries it as a variant is the real place and the unlinked namesakes are
    # strays (Constantinople -> Istanbul, Peking -> Beijing, Bombay -> Mumbai). Promote
    # linked exact matches above unlinked ones then. Where a linked title match exists
    # (Rome, Vienna, Delhi) nothing is promoted, so those orders are unchanged, and a
    # fuzzy near-miss (tier 2) is never promoted whatever its links.
    promote = target and not any(tiers[id(x)] == 0 and x['linkcount'] for x in suggestions)

    def _key(x):
        t = tiers[id(x)]
        if promote:
            return (t == 2, x['linkcount'] == 0, t, -x['linkcount'])
        return (t, -x['linkcount'])

    sortedsugs = sorted(suggestions, key=_key)
    # TODO: there may be parents and children
    return sortedsugs


def TypeaheadSuggestions(request):
    """
    Typeahead suggestions using SearchViewV3 query building logic
    """
    q = request.GET.get('q', '')
    mode = request.GET.get('mode', 'default')

    if not q:
        return JsonResponse([], safe=False)

    # Build minimal params for SearchViewV3
    params = {
        "qstr": q,
        "mode": mode,
    }

    # Use SearchViewV3's query builder
    query_body = SearchViewV3.build_search_query(params)
    query_body["size"] = 20  # Limit typeahead results
    es_apply_visibility(query_body, request.user)  # place#310

    es = settings.ES_CONN
    indices = [settings.ES_WHG, settings.ES_PUB]

    try:
        res = es.search(index=','.join(indices), body=query_body)
        hits = res['hits']['hits']

        # Extract unique titles for typeahead
        unique_titles = list({
            hit['_source']['title']
            for hit in hits
            if 'title' in hit['_source']
        })

        return JsonResponse(unique_titles, safe=False)

    except Exception as e:
        logger.error(f"Typeahead ES query failed: {e}")
        return JsonResponse([], safe=False)


class SearchViewV3(View):
    """
    /search/index/?
    Performs Elastic search with extended parameters.
    """

    @staticmethod
    def build_search_query(params):
        qstr = params["qstr"]
        fields = STANDARD_FIELDS
        # Lexical search component (affects score)
        search_query = {"multi_match": {"query": qstr, "fields": fields, "fuzziness": "AUTO"}}

        # place#354: fuzzy matching alone let near-misses crowd the true match out of the
        # 100 hits returned. An un-fuzzy phrase match on the analysed name field is a
        # scoring-only `should` (it never excludes anything), so exact names are both
        # retrieved and ranked above their fuzzy neighbours.
        exact_boost = {"match_phrase": {"names.toponym.text": {"query": qstr, "boost": 10}}}

        # Initialize the query with the lexical search in the 'must' clause
        q = {
            "size": 100,
            "query": {
                "bool": {
                    "must": [
                        search_query
                    ],
                    "should": [exact_boost],
                    "filter": [
                        # Required for all records
                        {"exists": {"field": "whg_id"}}
                    ]
                }
            }
        }

        # Reference the filter list for easier manipulation
        filters = q['query']['bool']['filter']

        # --- 1. FEATURE CLASSES (FCLASS) ---
        if params.get("fclasses"):
            fclist = params["fclasses"].split(',')
            fclist.append('X')  # Include the 'Other/Unknown' class
            filters.append({"terms": {"fclasses": fclist}})

        # --- 2. TEMPORAL FILTERS ---
        if params.get("temporal"):
            current_year = datetime.now().year
            start_year = str(params["start"])
            end_year = str(params.get("end", current_year))
            temporal_range = {"range": {"timespans": {"gte": start_year, "lte": end_year}}}

            if params.get("undated"):
                filters.append({
                    "bool": {"should": [temporal_range, {"bool": {"must_not": {"exists": {"field": "timespans"}}}}]}
                })
            else:
                filters.append(temporal_range)

        # --- 3. COUNTRY CODES ---
        if params.get("countries"):
            countries = params["countries"]
            filters.append({"terms": {"ccodes": countries}})

        # --- 4. GEOMETRY FILTERS (Bounds/User Areas) ---
        geometry_filters = []

        if params.get("bounds"):
            bounds = params["bounds"]["geometries"]
            for geometry in bounds:
                geometry_filters.append({
                    "geo_shape": {
                        "geoms.location": {
                            "shape": {
                                "type": geometry['type'],
                                "coordinates": geometry['coordinates']
                            },
                            "relation": "intersects"
                        }
                    }
                })

        if params.get("userareas"):
            userareas = params["userareas"]
            for userarea_id in userareas:
                # Fetch user area by ID (assuming Area model is available)
                user_area = Area.objects.filter(id=userarea_id).values('geojson').first()
                if user_area:
                    geometry_filters.append({
                        "geo_shape": {
                            "geoms.location": {
                                "shape": user_area['geojson'],
                                "relation": "intersects"
                            }
                        }
                    })

        if len(geometry_filters) > 0:
            # Geometry constraints are combined using a strict 'should' clause (must match at least one area)
            filters.append({"bool": {"should": geometry_filters, "minimum_should_match": 1}})

        return q

    @staticmethod
    def handle_request(request):
        """
        args in request.POST:
            [string] qstr: query string
            [string] mode: search mode (starts, in, fuzzy)
            [string] idx: index to be queried
            [string] fclasses: filter on geonames class (A,H,L,P,S,T)
            [string] temporal: text of boolean for consideration of temporal parameters
            [string] start: filter for timespans
            [string] end: filter for timespans
            [string] undated: text of boolean for inclusion of undated results
            [string] bounds: text of JSON geometry
            [string] countries: text of JSON cccodes array
            [string] userareas: text of JSON userareas array
        """

        if request.method == 'GET':
            return JsonResponse({'error': 'GET requests are not allowed for this endpoint'}, status=400)

        qstr = request.POST.get('qstr')
        idx = request.POST.get('idx') or settings.ES_WHG
        fclasses = request.POST.get('fclasses')
        temporal = request.POST.get('temporal')
        start = request.POST.get('start')
        end = request.POST.get('end')
        undated = request.POST.get('undated')
        bounds = request.POST.get('bounds')
        spatial = request.POST.get('spatial')
        regions = request.POST.get('regions')
        countries = request.POST.get('countries')
        userareas = request.POST.get('userareas')
        mode = request.POST.get('mode')

        params = {
            "qstr": qstr,
            "idx": idx,
            "fclasses": fclasses,
            "temporal": temporal,
            "start": start,
            "end": end,
            "undated": undated,
            "bounds": bounds,
            "spatial": spatial,  # Spatial search mode (pass-through as not used in search)
            "regions": regions,  # Array of region codes (pass-through as not used in search)
            "countries": countries,  # Array of country codes
            "userareas": userareas,  # Array of userarea ids
            "method": request.method,
            "mode": mode
        }
        request.session["search_params"] = params

        if params.get("fclasses") == "":  # Return empty result if no feature classes are given
            result = {'parameters': params, 'suggestions': []}
        else:
            q = SearchViewV3.build_search_query(params)
            es_apply_visibility(q, request.user)  # place#310
            suggestions = suggester(q, [idx, 'pub'], qstr=qstr)
            suggestions = [suggestionItem(s) for s in suggestions]
            result = {'parameters': params, 'suggestions': suggestions}

        return JsonResponse(result, safe=False)

    def post(self, request):
        # Attempt to parse and decode any JSON data from the request body
        try:
            json_data = json.loads(request.body.decode('utf-8'))
        except json.JSONDecodeError:
            return JsonResponse({'error': 'Invalid JSON data'}, status=400)

        # Merge any JSON data with request.POST
        request.POST = request.POST.copy()
        request.POST.update(json_data)

        return self.handle_request(request)


class SearchView(View):
    @staticmethod
    def handle_request(request):
        # gets calling ip, useful for django-debug-toolbar
        """
          args in request.GET:
            [string] qstr: query string
            # [string] doc_type: place or trace
            # [string] scope: suggest or search
            [string] idx: index to be queried
            [int] year: filter for timespans including this
            [string[]] fclasses: filter on geonames class (A,H,L,P,S,T)
            [string] temporal: text of boolean for temporal filtering
            [int] start: filter for timespans
            [int] end: filter for timespans
            [string] undated: text of boolean for inclusion of undated results
            [string] bounds: text of JSON geometry
            [string] countries: text of JSON cccodes array
            [string] userareas: text of JSON userareas array
        """
        qstr = request.GET.get('qstr') or request.POST.get('qstr')
        mode = request.GET.get('mode') or request.POST.get('mode')
        idx = settings.ES_WHG
        fclasses = request.GET.get('fclasses') or request.POST.get('fclasses')
        temporal = request.GET.get('temporal') or request.POST.get('temporal')
        start = request.GET.get('start') or request.POST.get('start')
        end = request.GET.get('end') or request.POST.get('end')
        undated = request.GET.get('undated') or request.POST.get('undated')
        bounds = request.GET.get('bounds') or request.POST.get('bounds')
        countries = request.GET.get('countries') or request.POST.get('countries')
        userareas = request.GET.get('userareas') or request.POST.get('userareas')

        params = {
            "qstr": qstr,
            "mode": mode,
            "idx": idx,
            "fclasses": fclasses,
            "temporal": temporal,
            "start": start,
            "end": end,
            "undated": undated,
            "bounds": bounds,
            "countries": countries,  # Array of country codes
            "userareas": userareas  # Array of userarea codes
        }
        request.session["search_params"] = params

        q = {"size": 100,
             "query": {"bool": {
                 "must": [
                     {"exists": {"field": "whg_id"}},
                     {"multi_match": {
                         "query": qstr,
                         "fields": ["title^3", "names.toponym", "searchy"]
                     }}
                 ]
             }}}

        if fclasses:
            fclist = fclasses.split(',')
            fclist.append('X')
            q['query']['bool']['must'].append({"terms": {"fclasses": fclist}})

        if start:
            timespan_filter = {"range": {"timespans": {"gte": start, "lte": end if end else 2005}}}
            if undated:  # Include records with empty timespans
                q['query']['bool']['must'].append({
                    "bool": {"should": [timespan_filter, {"bool": {"must_not": {"exists": {"field": "timespans"}}}}]}
                })
            else:
                q['query']['bool']['must'].append(timespan_filter)

        if bounds:
            if request.method == 'GET':
                bounds = json.loads(bounds)
                # q['query']['bool']["filter"] = get_bounds_filter(bounds, 'whg')
                q['query']['bool']["filter"] = get_bounds_filter(bounds, settings.ES_WHG)
            elif request.method == 'POST' and len(bounds['geometries']) > 0:
                filters = []
                for geometry in bounds['geometries']:
                    filters.append({
                        "geo_shape": {
                            "geoms.location": {
                                "shape": {
                                    "type": geometry['type'],
                                    "coordinates": geometry['coordinates']
                                },
                                "relation": "intersects"
                            }
                        }
                    })
                q['query']['bool']["filter"] = {"bool": {"should": filters}}

        if countries:
            if request.method == 'GET':
                countries = json.loads(countries)
            q['query']['bool']['must'].append({
                "terms": {
                    "ccodes": countries
                }
            })

        suggestions = suggester(q, [idx, 'pub'])
        suggestions = [suggestionItem(s) for s in suggestions]
        # print('suggestions', suggestions)
        # return query params for ??
        result = {'parameters': params, 'suggestions': suggestions}

        return JsonResponse(result, safe=False)

    def get(self, request):
        return self.handle_request(request)

    def post(self, request):
        # Extract JSON data from the request body
        try:
            json_data = json.loads(request.body.decode('utf-8'))
        except json.JSONDecodeError:
            return JsonResponse({'error': 'Invalid JSON data'}, status=400)

        # Merge JSON data with request.POST for compatibility with existing code
        request.POST = request.POST.copy()
        request.POST.update(json_data)

        # Call the handle_request method
        return self.handle_request(request)


# speculative, adding mode to search
class SearchViewNew(View):
    @staticmethod
    def build_search_query(params, search_type):
        qstr = params["qstr"]
        fields = ["title^3", "names.toponym", "searchy"]

        # Default search query
        search_query = {"multi_match": {
            "query": qstr,
            "fields": fields
        }}

        # Modify search query based on search_type
        if search_type == "starts":
            search_query = {"bool": {"should": [{"prefix": {field: qstr}} for field in fields]}}
        elif search_type == "in":
            search_query = {"bool": {"should": [{"wildcard": {field: f"*{qstr}*"}} for field in fields]}}
        elif search_type == "fuzzy":
            search_query = {"multi_match": {
                "query": qstr,
                "fields": fields,
                "fuzziness": 2
            }}

        # Construct the full query with additional filters
        q = {
            "size": 100,
            "query": {"bool": {
                "must": [
                    {"exists": {"field": "whg_id"}},
                    search_query
                ]
            }}
        }

        if params.get('fclasses'):
            fclist = params.fclasses.split(',')
            fclist.append('X')
            q['query']['bool']['must'].append({"terms": {"fclasses": fclist}})

        if params.get('start'):
            timespan_filter = {"range": {"timespans": {"gte": params.start, "lte": params.end if params.end else 2005}}}
            if params.undated:  # Include records with empty timespans
                q['query']['bool']['must'].append({
                    "bool": {"should": [timespan_filter, {"bool": {"must_not": {"exists": {"field": "timespans"}}}}]}
                })
            else:
                q['query']['bool']['must'].append(timespan_filter)

        if params.get('bounds'):
            if params.request.method == 'GET':
                bounds = json.loads(params.bounds)
                # q['query']['bool']["filter"] = get_bounds_filter(bounds, 'whg')
                q['query']['bool']["filter"] = get_bounds_filter(bounds, settings.ES_WHG)
            elif params.request.method == 'POST' and len(params.bounds['geometries']) > 0:
                filters = []
                for geometry in params.bounds['geometries']:
                    filters.append({
                        "geo_shape": {
                            "geoms.location": {
                                "shape": {
                                    "type": geometry['type'],
                                    "coordinates": geometry['coordinates']
                                },
                                "relation": "intersects"
                            }
                        }
                    })
                q['query']['bool']["filter"] = {"bool": {"should": filters}}

        if params.get('countries'):
            if params.request.method == 'GET':
                countries = json.loads(params.countries)
            q['query']['bool']['must'].append({
                "terms": {
                    "ccodes": countries
                }
            })

        return q

    @staticmethod
    def handle_request(request):
        """
          args in request.GET:
            [string] qstr: query string
            # [string] doc_type: place or trace
            # [string] scope: suggest or search
            [string] idx: index to be queried
            [int] year: filter for timespans including this
            [string[]] fclasses: filter on geonames class (A,H,L,P,S,T)
            [int] start: filter for timespans
            [int] end: filter for timespans
            [string] undated: text of boolean for inclusion of undated results
            [string] bounds: text of JSON geometry
            [string] countries: text of JSON cccodes array
        """
        qstr = request.GET.get('qstr') or request.POST.get('qstr')
        idx = settings.ES_WHG
        fclasses = request.GET.get('fclasses') or request.POST.get('fclasses')
        start = request.GET.get('start') or request.POST.get('start')
        end = request.GET.get('end') or request.POST.get('end')
        undated = request.GET.get('undated') or request.POST.get('undated')
        bounds = request.GET.get('bounds') or request.POST.get('bounds')
        countries = request.GET.get('countries') or request.POST.get('countries')
        mode = request.GET.get('mode') or request.POST.get('mode')

        params = {
            "qstr": qstr,
            "idx": idx,
            "fclasses": fclasses,
            "start": start,
            "end": end,
            "undated": undated,
            "bounds": bounds,
            "countries": countries,  # Array of country codes
            "method": request.method,
            "mode": mode
        }
        request.session["search_params"] = params

        q = SearchViewNew.build_search_query(params, params.get('mode', 'default'))
        suggestions = suggester(q, [idx, 'pub'])
        suggestions = [suggestionItem(s) for s in suggestions]
        # return query params for ??
        result = {'parameters': params, 'suggestions': suggestions}

        return JsonResponse(result, safe=False)

    def get(self, request):
        return self.handle_request(request)

    def post(self, request):
        # Extract JSON data from the request body
        try:
            json_data = json.loads(request.body.decode('utf-8'))
        except json.JSONDecodeError:
            return JsonResponse({'error': 'Invalid JSON data'}, status=400)

        # Merge JSON data with request.POST for compatibility with existing code
        request.POST = request.POST.copy()
        request.POST.update(json_data)

        # Call the handle_request method
        return self.handle_request(request)


"""
  executes search on db.places /search/db
"""


class SearchDatabaseView(View):
    @staticmethod
    def get(request):
        pagesize = 200
        """
          args in request.GET:
            [string] name: query string
            [string] fclasses: geonames class (A,H,L,P,S,T)
            [int] year: within place.minmax timespan
            [string] bounds: text of JSON geometry
            [int] dsid: dataset.id
            
        """
        name = request.GET.get('name')
        name_contains = request.GET.get('name_contains') or None
        fclasses = request.GET.get('fclasses').split(',')
        year = request.GET.get('year')
        bounds = request.GET.get('bounds')
        dsid = request.GET.get('dsid')
        ds = Dataset.objects.get(pk=int(dsid)) if dsid else None

        from django.contrib.gis.geos import GEOSGeometry
        if bounds:
            bounds = json.loads(bounds)
            area = Area.objects.get(id=bounds['id'][0])
            ga = GEOSGeometry(json.dumps(area.geojson))

        # place#310: the one visibility rule, applied to the requester.
        qs = Place.objects.filter(visible_places_q(request.user))

        if bounds:
            qs = qs.filter(geoms__geom__within=ga)

        if fclasses and len(fclasses) < 7:
            qs.filter(fclasses__overlap=fclasses)

        if name_contains:
            qs = qs.filter(title__icontains=name_contains)
        elif name and name != '':
            # qs = qs.filter(title__istartswith=name)
            qs = qs.filter(names__jsonb__toponym__istartswith=name).distinct()

        qs = qs.filter(dataset=ds.label) if ds else qs
        count = len(qs)

        filtered = qs[:pagesize]

        # normalizes place.geoms objects for results display
        def dbsug_geoms(pobjs):
            suglist = []
            for p in pobjs:
                g = p.jsonb
                if 'citation' in g: del g['citation']
                g['src'] = 'db'
                g["properties"] = {"pid": p.place_id, "title": p.title}
                suglist.append(g)
            return suglist

        # mimics suggestion items from SearchView (index)
        suggestions = []
        for place in filtered:
            ds = place.dataset
            try:
                suggestions.append({
                    "pid": place.id,
                    "ds": {"id": ds.id, "label": ds.label, "title": ds.title},
                    "name": place.title,
                    "variants": [n.jsonb['toponym'] for n in place.names.all()],
                    "ccodes": place.ccodes,
                    "fclasses": place.fclasses,
                    "types": [t.jsonb['sourceLabel'] or t.jsonb['src_label'] for t in place.types.all()],
                    "geom": dbsug_geoms(place.geoms.all())
                })
            except:
                logger.debug(f"db sugbuilder error: {place.id} {sys.exc_info()}")

        result = {'get': request.GET, 'count': count, 'suggestions': suggestions}
        return JsonResponse(result, safe=False, json_dumps_params={'ensure_ascii': False})


'''
  returns 8000 index docs in current map viewport
  OR if task == 'count': count of features in area
'''


def contextSearch(idx, doctype, q, task):
    es = settings.ES_CONN
    count_hits = 0
    result_obj = {"hits": []}
    # TODO: convert calling map(s) to MapLibre.js to handle large datasets
    if task == 'count':
        res = es.count(index=idx, body=q)
        return {'count': res['count']}
    elif task == 'features':
        res = es.search(index=idx, body=q, size=8000)
    hits = res['hits']['hits']
    # TODO: refactor this bit
    if len(hits) > 0:
        # print('contextSearch() hit0 _source: ',hits[0]["_source"])
        for hit in hits:
            count_hits += 1
            if idx.startswith("whg"):
                # why normalize here?
                result_obj["hits"].append(hit['_source'])
            else:
                # this is traces
                result_obj["hits"].append(hit["_source"]['body'])
    result_obj["count"] = count_hits
    return result_obj


class FeatureContextView(View):
    @staticmethod
    def get(request):
        """
        args in request.GET:
            [string] idx: index to be queried
            [string] extent: geometry to intersect
            [string] doc_type: 'place' in this case
            [string] task: 'features' or 'count'
        """
        idx = request.GET.get('idx')
        extent = request.GET.get('extent')  # coordinates string
        doctype = request.GET.get('doc_type')
        task = request.GET.get('task')
        q_context_all = {"query": {
            "bool": {
                "must": [{"match_all": {}}],
                "filter": {"geo_shape": {
                    "geoms.location": {
                        "shape": {
                            "type": "polygon",
                            "coordinates": json.loads(extent)
                        },
                        "relation": "within"
                    }
                }}
            }
        }}
        es_apply_visibility(q_context_all, request.user)  # place#310
        response = contextSearch(idx, doctype, q_context_all, task)
        return JsonResponse(response, safe=False)


''' 
  Returns places in a trace body
'''


def getGeomCollection(idx, doctype, q):
    # q includes list of place_ids from a trace record
    es = settings.ES_CONN
    # try:
    # res = es.search(index='whg', body=q, size=300)
    res = es.search(index=settings.ES_WHG, body=q, size=300)
    # res = es.search(index='whg', body=q, size=300)
    # except:
    # print(sys.exc_info()[0])
    hits = res['hits']['hits']
    # geoms=[]
    collection = {"type": "FeatureCollection", "feature_count": len(hits), "features": []}
    for h in hits:
        if len(h['_source']['geoms']) > 0:
            # print('hit _source from getGeomCollection',h['_source'])
            collection['features'].append(
                {"type": "Feature",
                 "geometry": h['_source']['geoms'][0]['location'],
                 "properties": {
                     "title": h['_source']['title']
                     , "place_id": h['_source']['place_id']
                     , "whg_id": h['_id']
                 }
                 }
            )
    # print(str(len(collection['features']))+' features')
    return collection


class CollectionGeomView(View):
    @staticmethod
    def get(request):
        # print('CollectionGeomView GET:',request.GET)
        """
        args in request.GET:
            [string] coll_id: collection to be queried
        """
        coll_id = request.GET.get('coll_id')
        coll = Collection.objects.get(id=coll_id)
        # place#310: members from datasets outside the requester's circle are withheld.
        pids = list(coll.visible_places(request.user).values_list('id', flat=True))
        placegeoms = PlaceGeom.objects.filter(place_id__in=pids)
        features = [{"type": "Feature",
                     "geometry": pg.jsonb,
                     "properties": {"pid": pg.place_id, "title": pg.title}
                     } for pg in placegeoms]
        fcoll = {"type": "FeatureCollection", "features": features}

        return JsonResponse(fcoll, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2})


class TraceGeomView(View):
    @staticmethod
    def get(request):
        # print('TraceGeomView GET:',request.GET)
        """
        args in request.GET:
            [string] idx: index to be queried
            [string] search: whg_id
            [string] doc_type: 'trace' in this case
        """
        idx = request.GET.get('idx')
        trace_id = request.GET.get('search')
        doctype = request.GET.get('doc_type')
        q_trace = {"query": {"bool": {"must": [{"match": {"_id": trace_id}}]}}}

        # using contextSearch() to get bodyids (i.e. place_ids)
        bodies = contextSearch(idx, doctype, q_trace, 'features')['hits'][0]

        bodyids = [b['place_id'] for b in bodies if b['place_id']]
        q_geom = {"query": {"bool": {"must": [{"terms": {"place_id": bodyids}}]}}}
        es_apply_visibility(q_geom, request.user)  # place#310
        geoms = getGeomCollection(idx, doctype, q_geom)
        geoms['bodies'] = bodies

        return JsonResponse(geoms, safe=False, json_dumps_params={'ensure_ascii': False, 'indent': 2})
        # return JsonResponse(geoms, safe=False)
