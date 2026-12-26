// /whg/webpack/js/atlas.js
// WHG Atlas — Hero Map Explorer + Toponymic Search
//
// New entry point for /atlas/ page. Reuses existing modules
// (filterState, TypeTreeWidget, etc.) but wires them
// into the hero-map layout instead of the three-column search layout.

import { errorModal } from './error-modal.js';
import throttle from 'lodash/throttle';
import debounce from 'lodash/debounce';
import { geomsGeoJSON, formatYear, formatYearWindow } from './utilities';
import CountryParents from './countryParents';
import TypeTreeWidget from './typeTreeWidget';
import filterState from './filterState';
import heroMap, { isDebugEnabled } from './heroMap';
import LayerSourcesPalette, { describeBoundary } from './layerSourcesPalette';
import AreaSearchRouter from './areaSearchRouter';
import { startAtlasTour, hasSeenAtlasTour } from './atlasTour.js';
import { polygonToCells, latLngToCell, cellToParent } from 'h3-js';
import { clusterHits, suggestTheta, haversineKm, DEFAULT_PARAMS } from './clustering.js';
import { ATLAS_DEFAULT_THETA, ATLAS_DEFAULT_MATCH_MODE, ATLAS_DEFAULT_CLUSTERING } from './atlas_cluster_defaults.js';
import { encodeRecipeToken, decodeRecipeToken, recipePid, retrievalFromSearchBody, RecipeError } from './locus_recipe.js';
import PlaceList from './atlasPlaceList.js';
import { initPeriodPicker } from './atlasPeriod.js';
import { setWebTemplates, renderAttestControl, isBetaUser, canUseAtlas, LOCUS_PAGE_URL, LOCUS_TOKEN_PARAM, renderLocationProvenance, sourceRecordUrl } from './gazetteerInteraction.js';
import { idbGet, idbPut, loadAatVocab, aatVocabLoadError } from './aatVocab.js';
import { variantLabels } from './toponyms.js';
import { setTooltipText } from './tooltipHygiene';
import { atlasNotice, fetchJSON, failureHtml, messageHtml } from './atlasNotice.js';
import './toggle-truncate.js';
import '../css/typeahead.css';
import '../css/atlas.css';
import { formatArea } from './areaSize';

/* ═══════════════════════════════════════════════════════════════════
   State
   ═══════════════════════════════════════════════════════════════════ */

let results = null;
let searchDisabled = false;
let enteringPortal = false;
let typeTree = null;
let layerPalette = null;
let areaRouter = null;
// 'off' | 'possibly' | 'definitely' — the two readings the four-bound temporal
// encoding supports (place#164/#169). A source that records places as they were
// at one moment (OSM's dump, Index Villaris in 1680) constrains one side of each
// bound only, so it is *possibly* alive at earlier dates and *definitely* alive
// only where a core is attested. Replaces the old range + '+Undated' hatch.
let temporalMode = 'off';
let searchMode = 'areas';       // 'areas' | 'toponyms'
let searchMatchMode = ATLAS_DEFAULT_MATCH_MODE;   // main Places search match type: exact | starts | in (contains) | phonetic
let useViewport = false;       // viewport-constraint toggle (non-globe only)
let clusterResults = true;
let selectedRegions = [];        // Array of {id, label, namespace, geometry}
let areaSearchResults = [];      // Current area search dropdown results
let areaDropdownIndex = -1;

/* ── Gazetteers offcanvas mode-state caches ──
   Keep Filter and Explore selections separately so switching tabs restores the
   last-recorded selection instead of dropping it on each input-type swap. */
const filterSelections = new Set();   // namespaces ticked in Filter mode (multi-select)
let exploreSelection = null;          // single namespace selected in Explore mode

/* ── Temporal range state ── */
let temporalFrom = 800;
let temporalTo = 1800;
// place#234 item 2 — "as at year Y". When locked the window collapses to the
// degenerate [Y, Y]; the predicate needs no special case, since both modes are
// overlap tests and a zero-width window is a valid one. The span in force before
// locking is kept so unlocking restores the user's range rather than a default.
let temporalLocked = false;
let temporalSpanBeforeLock = 1000;
const TEMPORAL_MIN = -2000;
const TEMPORAL_MAX = 2100;
// place#366: the window was filled from a PeriodO period. Its true years may lie
// outside the slider's range; any manual change to the window ends this.
let temporalPeriod = null;
let periodPicker = null;

/* Default merge sensitivity (θ_query): ATLAS_DEFAULT_THETA, imported from
   atlas_cluster_defaults.js (the one place the Atlas's literal defaults live;
   the Record page's default-settings locus link mirrors them server-side). */

/* ═══════════════════════════════════════════════════════════════════
   Init: Load data dependencies
   ═══════════════════════════════════════════════════════════════════ */

const countryParents = new CountryParents();
await countryParents.dataLoaded;

/* ── Display-name helpers for cluster cards ──
   Gazetteer (namespace) names come from the gazetteer registry (/api/sources/,
   loaded once, non-blocking); a static map covers the common authorities before
   the registry resolves, with an uppercase fallback for anything unknown.
   Country names come from ``window.ccode_hash`` (loaded above via CountryParents). */
const NS_NAMES = {
    gn: 'GeoNames', wd: 'Wikidata', tgn: 'Getty TGN', osm: 'OpenStreetMap',
    ohm: 'OpenHistoricalMap', pl: 'Pleiades', pleiades: 'Pleiades',
    whg: 'World Historical Gazetteer', chgis: 'CHGIS', hgis: 'HGIS de las Indias',
    alc: 'Alcedo', gb: 'GB1900', gb1900: 'GB1900', ukhc: 'UK Historic Counties',
};
const _nsNames = {};
fetch('/api/sources/', { credentials: 'same-origin', headers: { Accept: 'application/json' } })
    .then(r => (r.ok ? r.json() : null))
    .then(d => {
        const webMap = {};
        ((d && d.sources) || []).forEach(s => {
            if (s.namespace && s.name) _nsNames[s.namespace] = s.name;
            if (s.namespace && s.web_item) webMap[s.namespace] = s.web_item;
        });
        // Feed per-source "view at source" templates to the popup renderer (place#121).
        setWebTemplates(webMap);
    })
    .catch(() => { /* fall back to the static NS_NAMES / built-in web templates */ });

function nsLabel(ns) {
    const k = String(ns || '').toLowerCase();
    // The gazetteer registry (/api/sources/) is the source of truth for names;
    // NS_NAMES is only a fallback before it resolves / for namespaces it lacks.
    // Short or acronym names (e.g. tgn→"TGN") are fixed in the authority metadata
    // on the indexing side, not patched here.
    return _nsNames[k] || NS_NAMES[k] || k.toUpperCase();
}
function ccLabel(cc) {
    const e = (window.ccode_hash || {})[cc];
    return (e && (e.gnlabel || e.tgnlabel)) || cc;
}
// Distinct toponyms attested by one place record, EXCLUDING the record's own
// canonical title (which is already shown as the card / member headline — no
// point repeating it in the variants list). Delegates to the shared extractor
// (js/toponyms.js) so clusters, the place list and popups agree.
function memberToponyms(m) {
    return variantLabels(m.names, m.title);
}
// Toponym variants for a cluster (common to all) or a member (extras), rendered
// as plain inline comma-separated text (chips waste space). The canonical title
// is already stripped upstream (memberToponyms → variantLabels), so every entry
// here is a genuine variant worth showing — even a lone one. A toggle that
// reveals only one or two names wastes a click, so show up to five inline;
// collapse only when at least three would be hidden (first three inline +
// "<n> more toponyms" toggle).
function toponymsList(toponyms, extraClass) {
    if (!toponyms || toponyms.length === 0) return '';
    const esc = t => escapeHtml(t);
    const cls = `toponyms-list${extraClass ? ' ' + extraClass : ''}`;
    if (toponyms.length <= 5) {
        return `<div class="${cls}"><span class="toponym-names">${toponyms.map(esc).join(', ')}</span></div>`;
    }
    const shown = toponyms.slice(0, 3).map(esc).join(', ');
    const rest = toponyms.slice(3);
    return `<div class="${cls}">`
        + `<span class="toponym-names">${shown}</span>`
        + `<details class="toponyms-more"><summary>${rest.length} more toponyms</summary>`
        + `<span class="toponym-names">, ${rest.map(esc).join(', ')}</span></details>`
        + `</div>`;
}
// Distinct type labels for one place record. Prefers AAT-resolved labels
// (normalised, cross-source) via the result-set facet map (aat_id → friendly
// label). Places whose source type has NO AAT mapping (custom types — place#122)
// carry no aat_ids, so fall back to the source's own ``types[].sourceLabel`` so
// their types are still surfaced (the popup already does this).
function placeTypeLabels(m, aatLabels) {
    const seen = new Set();
    const out = [];
    const add = (label) => {
        if (label == null || label === '') return;
        const s = String(label);
        const k = s.toLowerCase();
        if (!seen.has(k)) { seen.add(k); out.push(s); }
    };
    (m.aat_ids || []).forEach(id => add((aatLabels && aatLabels[id]) || null));
    if (!out.length) {
        (m.types || []).forEach(t => {
            if (t && typeof t === 'object') add(t.sourceLabel || t.label || t.identifier);
        });
    }
    return out;
}
// Back-compat alias — cluster cards call memberTypes(m, aatLabels).
function memberTypes(m, aatLabels) {
    return placeTypeLabels(m, aatLabels);
}
// Given a per-member array of display-string lists, split into the entries
// common to ALL members (intersection, case-insensitive) and each member's
// remaining (extra) entries. Preserves the first-seen surface form.
function splitCommonExtra(perMember) {
    const sets = perMember.map(arr => new Set(arr.map(s => s.toLowerCase())));
    const commonKeys = sets.length
        ? new Set([...sets[0]].filter(k => sets.every(s => s.has(k))))
        : new Set();
    const common = (perMember[0] || []).filter(s => commonKeys.has(s.toLowerCase()));
    const extras = perMember.map(arr => arr.filter(s => !commonKeys.has(s.toLowerCase())));
    return { common, extras };
}
// Inline chip row (namespaces / countries / types). Each chip may carry a hover title.
function chipRow(cls, items) {
    if (!items.length) return '';
    return `<div class="${cls}">`
        + items.map(it => `<span class="${it.chip}"${it.title ? ` title="${escapeHtml(it.title)}"` : ''}>${escapeHtml(it.text)}</span>`).join('')
        + `</div>`;
}
// Temporal formatting: a [start,end] range collapses to a single year when equal.
// Returns '' for undated (null/malformed) ranges. `formatYear` moved to
// ./utilities so the Regions panel can share it (place#234).
function formatRange(tr) {
    if (!Array.isArray(tr) || tr.length !== 2) return '';
    const [s, e] = tr;
    if (s == null && e == null) return '';
    if (s === e) return formatYear(s);
    // A null bound is unbounded, not zero: an open-start boundary (ukhc, kain_par)
    // or an ongoing one (un). Show the open side as an ellipsis rather than
    // printing a bound its source never claimed (place#169).
    const from = s == null ? '…' : formatYear(s);
    const to = e == null ? '…' : formatYear(e);
    return `${from}–${to}`; // en-dash
}
// The cluster's overall attested span: earliest start → latest end across the
// members that carry a temporal_range. Null when none are dated.
function clusterTemporalSpan(members) {
    const starts = [], ends = [];
    for (const m of members) {
        const tr = m.temporal_range;
        if (Array.isArray(tr) && tr.length === 2) {
            if (tr[0] != null) starts.push(tr[0]);
            if (tr[1] != null) ends.push(tr[1]);
        }
    }
    if (!starts.length && !ends.length) return null;
    return [starts.length ? Math.min(...starts) : null, ends.length ? Math.max(...ends) : null];
}

/* ═══════════════════════════════════════════════════════════════════
   Custom temporal range control
   ═══════════════════════════════════════════════════════════════════ */

let temporalRangeChanged = throttle(() => {
    filterState.set('temporal.start_year', temporalFrom);
    filterState.set('temporal.stop_year', temporalTo);
}, 300);

function fillTemporalSlider() {
    const fromSlider = document.getElementById('temporal_from_slider');
    const toSlider = document.getElementById('temporal_to_slider');
    if (!fromSlider || !toSlider) return;
    const range = TEMPORAL_MAX - TEMPORAL_MIN;
    const pct = (year) => Math.max(0, Math.min(100, ((year - TEMPORAL_MIN) / range) * 100));
    const fromPct = pct(temporalFrom);
    // A locked year is a zero-width window, which would paint no fill at all and
    // leave the track looking inert. Give it a hairline so the year is visible on
    // the timeline (place#234).
    const toPct = temporalLocked
        ? Math.min(100, fromPct + 0.6)
        : pct(temporalTo);
    toSlider.style.background = `linear-gradient(to right,
        #b0bec5 0%, #b0bec5 ${fromPct}%,
        #546e7a ${fromPct}%, #546e7a ${toPct}%,
        #b0bec5 ${toPct}%, #b0bec5 100%)`;

    // Keep the drag-band aligned with the fill, inset ~8px (half a thumb) from
    // each handle so it only covers the MIDDLE — the handles stay independently
    // grabbable. Hide it when the range is too narrow to leave a middle.
    const band = document.getElementById('temporal_range_band');
    if (band) {
        const THUMB = 8;
        const wrap = document.querySelector('.temporal-slider-wrap');
        const px = wrap ? wrap.getBoundingClientRect().width : 200;
        const midPx = ((toPct - fromPct) / 100) * px - 2 * THUMB;
        if (midPx > 6) {
            band.style.left = `calc(${fromPct}% + ${THUMB}px)`;
            band.style.width = `calc(${toPct - fromPct}% - ${2 * THUMB}px)`;
            band.style.display = 'block';
        } else {
            band.style.display = 'none';
        }
    }
}

function updateTemporalLabels() {
    const fromLabel = document.getElementById('temporal_from_label');
    const toLabel = document.getElementById('temporal_to_label');
    // formatYear so a negative year reads "500 BCE" rather than "-500", matching
    // the scale ticks underneath, which always did.
    if (fromLabel) fromLabel.textContent = formatYear(temporalFrom);
    if (toLabel) toLabel.textContent = formatYear(temporalTo);
    // Locked to a single year: "800 to 800" is noise, so drop the second half.
    const toGroup = document.getElementById('temporal_to_group');
    if (toGroup) toGroup.hidden = temporalLocked;
}

// Client-side mirror of the gateway temporal filter, so the range control can
// re-filter the LOADED results instantly, ahead of the debounced authoritative
// re-search. It must test the same bounds the server does for the active mode:
//   possibly   the envelope   `temporal_range` — the widest the bounds allow
//   definitely the core       `temporal_core`  — attested alive throughout
// A hit with no dates at all is unbounded, so it can never be ruled out of a
// *possibly* window, and can never satisfy a *definitely* one.
function temporalHitPasses(h) {
    if (temporalMode === 'off') return true;
    const definite = temporalMode === 'definitely';
    // `temporal_core` arrives from the gateway alongside `temporal_range`. Until
    // the gateway carrying it is restarted, fall back to the envelope: the preview
    // is then more permissive than the server for a moment, which the authoritative
    // re-query corrects — the reverse (hiding hits the server keeps) would read as
    // results flickering away.
    const span = definite ? (h.temporal_core || h.temporal_range) : h.temporal_range;
    if (!Array.isArray(span) || span.length !== 2) return !definite;
    const s = span[0] == null ? -Infinity : span[0];
    const e = span[1] == null ? Infinity : span[1];
    return s <= temporalTo && e >= temporalFrom;
}

// ── "As at year Y" lock (place#234 item 2) ──
// Collapses the two-handle range to a single year and steps through time. The
// filter predicate is untouched: a locked year is the window [Y, Y], and because
// both modes are interval-overlap tests that means "alive at Y" — *possibly* still
// admits undated places, *definitely* still demands an attested core spanning Y.

/** Move both handles to a single year, clamped to the slider's range. */
function setTemporalYear(year) {
    const y = Math.max(TEMPORAL_MIN, Math.min(TEMPORAL_MAX, Math.round(year)));
    temporalFrom = y;
    temporalTo = y;
    syncTemporalSliders();
}

/** Push the current from/to back onto the inputs and repaint the track. */
function syncTemporalSliders() {
    const fromSlider = document.getElementById('temporal_from_slider');
    const toSlider = document.getElementById('temporal_to_slider');
    if (fromSlider) fromSlider.value = temporalFrom;
    if (toSlider) toSlider.value = temporalTo;
    updateTemporalLabels();
    fillTemporalSlider();
    temporalRangeChanged();
}

// ── PeriodO periods (place#366) ──

const clampYear = (y) => Math.max(TEMPORAL_MIN, Math.min(TEMPORAL_MAX, y));

/** End period mode before a manual change: empty the period field and bring the window
 *  back within the slider. Leaves the inputs alone, since a dragged handle
 *  already holds the user's new value. */
function leaveTemporalPeriod() {
    if (!temporalPeriod) return;
    temporalPeriod = null;
    temporalFrom = clampYear(temporalFrom);
    temporalTo = clampYear(temporalTo);
    periodPicker?.clear();
}

function showTemporalLockState() {
    const btn = document.getElementById('temporal_lock_btn');
    if (btn) {
        btn.classList.toggle('active', temporalLocked);
        btn.setAttribute('aria-pressed', String(temporalLocked));
    }
    document.getElementById('temporal_control')?.classList.toggle('temporal-locked', temporalLocked);
}

/** Fill the window from a period. A side the record leaves open takes the
 *  slider's end. */
function applyTemporalPeriod(period) {
    temporalLocked = false;
    showTemporalLockState();
    temporalPeriod = period;
    let from = Number.isFinite(period.start) ? period.start : Math.min(TEMPORAL_MIN, period.stop);
    let to = Number.isFinite(period.stop) ? period.stop : Math.max(TEMPORAL_MAX, period.start);
    if (from > to) [from, to] = [to, from];
    temporalFrom = from;
    temporalTo = to;
    syncTemporalSliders();
    // A period with the filter Off would do nothing visible; a mode already chosen is kept.
    if (temporalMode === 'off') {
        document.querySelector('#temporal_control .temporal-mode-toggle .btn[data-temporal-mode="possibly"]')?.click();
    } else {
        applyTemporalLive();
    }
}

function removeTemporalPeriod() {
    leaveTemporalPeriod();
    syncTemporalSliders();
    applyTemporalLive();
}

function setTemporalLock(locked) {
    if (locked === temporalLocked) return;
    if (locked) {
        leaveTemporalPeriod();
        // Lock to the middle of what the user was already looking at, so the map
        // does not jump to an unrelated period on the way in.
        temporalSpanBeforeLock = Math.max(0, temporalTo - temporalFrom);
        temporalLocked = true;
        setTemporalYear((temporalFrom + temporalTo) / 2);
    } else {
        // Restore the previous span centred on the year being left, rather than
        // snapping back to wherever the handles were before.
        const centre = temporalFrom;
        const half = temporalSpanBeforeLock / 2;
        temporalLocked = false;
        temporalFrom = Math.max(TEMPORAL_MIN, Math.round(centre - half));
        temporalTo = Math.min(TEMPORAL_MAX, Math.round(centre + half));
        syncTemporalSliders();
    }
    showTemporalLockState();
    applyTemporalLive();
}

/** Step the locked year. Shift multiplies the step, as it does on a range input. */
function stepTemporalYear(delta) {
    if (!temporalLocked) return;
    setTemporalYear(temporalFrom + delta);
    applyTemporalLive();
}

// Live temporal interaction: throttled instant re-filter/re-cluster of the loaded
// set + a debounced authoritative re-query of the whole index within the range.
const throttledTemporalRender = throttle(() => { if (gatewayData) renderClusters(); }, 100);
const debouncedTemporalResearch = debounce(() => {
    const input = document.getElementById('atlas_search_input');
    if (gatewayData && input && input.value.trim()) initiateToponymSearch({ preserveFacets: true });
}, 550);
// Explore Place List — reflect the active Date Range as an indicator and
// re-query the gazetteer within the range (the gateway filters browse/search by
// the temporal params already carried in gatherToponymOptions).
function temporalFilterLabel() {
    if (temporalMode === 'off') return '';
    const range = formatYearWindow(temporalFrom, temporalTo);
    return `${range} (${temporalMode})`;
}
function updatePlaceListTemporal() {
    PlaceList.setTemporalFilter(temporalFilterLabel());
}
const debouncedPlaceListRefresh = debounce(() => PlaceList.refresh(), 400);
function applyTemporalLive() {
    throttledTemporalRender();     // instant preview on what's already loaded
    // Explore map: filter the gazetteer's own tile layers by the same window and
    // mode the gateway is being asked for (place#176 §3). Purely client-side, so
    // it needs no re-query and tracks the sliders as they move.
    heroMap.setTemporalFilter(temporalMode, temporalFrom, temporalTo);
    // Regions panel: the tier is unchanged, but how much of it falls in the
    // window is not — re-read the status line (place#234).
    if (layerPalette) layerPalette.refreshTemporalStatus();
    debouncedTemporalResearch();   // authoritative top-N in-range from the index
    applyGazetteerCoverageFilter(); // re-filter the Gazetteers list if its Date Range switch is on
    updatePlaceListTemporal();     // Explore list: update the date-filter indicator
    debouncedPlaceListRefresh();   // Explore list: re-query within the range
}

// ── Gazetteers coverage maps (temporal + coarse H3) ──
// Fetched from /atlas/registry/coverage/ and cached in IndexedDB, keyed by the
// page's `registry_version`, so the ~200 KB coarse-H3 payload is downloaded once
// per registry change instead of inlined on every Atlas page load.
let coverageTemporal = {};   // namespace → [earliest, latest]
let coverageH3 = {};         // namespace → "global" | [res-2 cells]

// The IndexedDB helpers (idbGet/idbPut, DB whg-atlas / store registry) and the
// AAT-vocab loader now live in ./aatVocab.js so Map-your-Data and the Workbench
// share the same cache (place#134). Coverage still uses the same store below.

// Populate coverageTemporal/coverageH3 — from IndexedDB when the cached version
// matches the page's registry_version (no network), else fetch + re-cache.
async function loadRegistryCoverage() {
    const version = (typeof registry_version !== 'undefined') ? registry_version : null;
    const useMaps = (t, h) => { coverageTemporal = t || {}; coverageH3 = h || {}; applyGazetteerCoverageFilter(); };
    try {
        if (version) {
            const cached = await idbGet('coverage');
            if (cached && cached.version === version) { useMaps(cached.temporal, cached.h3); return; }
        }
        const data = await fetch('/atlas/registry/coverage/', { credentials: 'same-origin' })
            .then(r => { if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json(); });
        useMaps(data.temporal, data.h3);
        if (data.version) { try { await idbPut('coverage', { version: data.version, temporal: data.temporal, h3: data.h3 }); } catch (e) { /* best-effort cache */ } }
    } catch (e) {
        console.warn('Atlas: registry coverage load failed (coverage filters will keep all gazetteers visible)', e);
        atlasNotice('Gazetteer coverage could not be loaded, so the date and area filters in the Gazetteers panel will show every gazetteer.');
    }
}

// The AAT place-type vocabulary (id → label + scope note) is prefetched into the
// shared IndexedDB store (key 'aat_vocab') by loadAatVocab() in ./aatVocab.js and
// handed to the popup renderer so type chips get an aat:<id> + description
// tooltip (place#122). It's now shared with Map-your-Data + the Workbench
// (place#134); see waitDocumentReady().then(loadAatVocab) below.

// ── Gazetteers coverage filtering (client-side) ──
function temporalCoverageOverlaps(extent, from, to) {
    if (!Array.isArray(extent) || extent.length < 2) return true;   // unknown → keep visible
    const e0 = extent[0], e1 = extent[1];
    if (e0 == null && e1 == null) return true;                       // fully undated → keep visible
    const lo = (e0 == null) ? -Infinity : e0;
    const hi = (e1 == null) ? Infinity : e1;
    return lo <= to && hi >= from;                                   // interval overlap
}
// Res-2 H3 cells the selected area(s) touch — matches the registry's
// `h3_coverage_coarse` resolution. polygonToCells covers big areas; the per-
// vertex cells catch areas smaller than a (huge, ~86,000 km²) res-2 hex.
const COVERAGE_H3_RES = 2;
function computeAreaH3Cells() {
    const cells = new Set();
    // Area geometries arrive as Polygon, MultiPolygon, OR GeometryCollection
    // (the boundary sources wrap selections in a GeometryCollection) — recurse.
    const addGeom = (geom) => {
        if (!geom) return;
        if (geom.type === 'GeometryCollection') { (geom.geometries || []).forEach(addGeom); return; }
        const polys = geom.type === 'MultiPolygon' ? geom.coordinates
            : (geom.type === 'Polygon' ? [geom.coordinates] : []);
        for (const polyCoords of polys) {
            try { polygonToCells(polyCoords, COVERAGE_H3_RES, true).forEach(c => cells.add(c)); } catch (e) { /* */ }
            for (const pt of (polyCoords[0] || [])) {
                try { cells.add(latLngToCell(pt[1], pt[0], COVERAGE_H3_RES)); } catch (e) { /* */ }
            }
        }
    };
    for (const r of selectedRegions) addGeom(r && r.geometry);
    return cells;
}

function applyGazetteerCoverageFilter() {
    const temporalMap = coverageTemporal;
    const h3Map = coverageH3;
    const periodSw = document.getElementById('gazetteer_filter_period');
    const periodOn = periodSw && periodSw.checked && !periodSw.disabled;
    const areaSw = document.getElementById('gazetteer_filter_area');
    const areaOn = areaSw && areaSw.checked && !areaSw.disabled;
    const areaCells = areaOn ? computeAreaH3Cells() : null;
    document.querySelectorAll('#gazetteers_offcanvas .authority-item[data-namespace]').forEach(item => {
        const ns = item.dataset.namespace;
        let hide = false;
        if (periodOn && !temporalCoverageOverlaps(temporalMap[ns], temporalFrom, temporalTo)) {
            hide = true;
        }
        if (!hide && areaOn && areaCells) {
            const cov = h3Map[ns];
            if (cov === 'global') { /* global coverage always overlaps */ }
            else if (Array.isArray(cov) && cov.length) {
                // The coarse set is COMPACTED (cells at res 0–2). A res-2 area
                // cell overlaps if it, or either coarser ancestor (res-1/res-0),
                // is in the set.
                const covSet = new Set(cov);
                let overlap = false;
                for (const c of areaCells) {
                    if (covSet.has(c) || covSet.has(cellToParent(c, 1)) || covSet.has(cellToParent(c, 0))) {
                        overlap = true; break;
                    }
                }
                if (!overlap) hide = true;
            } /* else: no coarse coverage → unknown → keep visible */
        }
        item.classList.toggle('coverage-hidden', hide);
    });
}

function wireTemporalControl() {
    const fromSlider = document.getElementById('temporal_from_slider');
    const toSlider = document.getElementById('temporal_to_slider');
    if (!fromSlider || !toSlider) return;

    fromSlider.addEventListener('input', () => {
        leaveTemporalPeriod();
        if (temporalLocked) {
            // Locked: either handle drags the single year (place#234).
            setTemporalYear(parseInt(fromSlider.value));
            applyTemporalLive();
            return;
        }
        temporalFrom = parseInt(fromSlider.value);
        if (temporalFrom >= temporalTo) {
            temporalTo = temporalFrom;
            toSlider.value = temporalTo;
        }
        updateTemporalLabels();
        fillTemporalSlider();
        temporalRangeChanged();
        applyTemporalLive();
    });

    toSlider.addEventListener('input', () => {
        leaveTemporalPeriod();
        if (temporalLocked) {
            setTemporalYear(parseInt(toSlider.value));
            applyTemporalLive();
            return;
        }
        temporalTo = parseInt(toSlider.value);
        if (temporalTo <= temporalFrom) {
            temporalFrom = temporalTo;
            fromSlider.value = temporalFrom;
        }
        updateTemporalLabels();
        fillTemporalSlider();
        temporalRangeChanged();
        applyTemporalLive();
    });

    // ── "As at year Y" lock + keyboard stepping (place#234 item 2) ──
    const lockBtn = document.getElementById('temporal_lock_btn');
    if (lockBtn) {
        lockBtn.addEventListener('click', () => setTemporalLock(!temporalLocked));
    }
    // Arrow keys step the locked year. Scoped to the temporal control so they do
    // not steal the arrow keys from the map or the search box; a range input
    // already handles them itself, so only act when the focus is elsewhere in
    // the control (the lock button, typically, right after clicking it).
    document.getElementById('temporal_control')?.addEventListener('keydown', (e) => {
        if (!temporalLocked) return;
        if (e.target === fromSlider || e.target === toSlider) return;
        if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
        e.preventDefault();
        const step = (e.shiftKey ? 10 : 1) * (e.key === 'ArrowLeft' ? -1 : 1);
        stepTemporalYear(step);
    });

    // Temporal mode toggle
    document.querySelectorAll('#temporal_control .temporal-mode-toggle .btn').forEach(btn => {
        btn.addEventListener('click', () => {
            document.querySelectorAll('#temporal_control .temporal-mode-toggle .btn')
                .forEach(b => b.classList.remove('active'));
            btn.classList.add('active');
            temporalMode = btn.dataset.temporalMode;
            const tc = document.getElementById('temporal_control');
            tc.classList.toggle('temporal-off', temporalMode === 'off');
            updateGazetteerPeriodSwitch();
            applyTemporalLive();
        });
    });
    updateGazetteerPeriodSwitch();

    // Drag the whole range band (shift both handles, preserving span).
    const wrap = document.querySelector('.temporal-slider-wrap');
    const band = document.getElementById('temporal_range_band');
    if (wrap && band) {
        let dragging = false, startX = 0, startFrom = 0, span = 0;
        band.addEventListener('pointerdown', (e) => {
            if (temporalPeriod) removeTemporalPeriod();
            dragging = true;
            startX = e.clientX;
            startFrom = temporalFrom;
            span = temporalTo - temporalFrom;
            band.classList.add('dragging');
            try { band.setPointerCapture(e.pointerId); } catch (_) { /* noop */ }
            e.preventDefault();
        });
        band.addEventListener('pointermove', (e) => {
            if (!dragging) return;
            const px = wrap.getBoundingClientRect().width || 1;
            const deltaYears = Math.round(((e.clientX - startX) / px) * (TEMPORAL_MAX - TEMPORAL_MIN));
            let newFrom = startFrom + deltaYears;
            if (temporalLocked) {
                // Zero-width window: dragging the band slides the single year.
                setTemporalYear(newFrom);
                applyTemporalLive();
                return;
            }
            // Clamp so the span stays within bounds (both handles move together).
            newFrom = Math.max(TEMPORAL_MIN, Math.min(newFrom, TEMPORAL_MAX - span));
            temporalFrom = newFrom;
            temporalTo = newFrom + span;
            fromSlider.value = temporalFrom;
            toSlider.value = temporalTo;
            updateTemporalLabels();
            fillTemporalSlider();
            temporalRangeChanged();
            applyTemporalLive();
        });
        const endDrag = (e) => {
            if (!dragging) return;
            dragging = false;
            band.classList.remove('dragging');
            try { band.releasePointerCapture(e.pointerId); } catch (_) { /* noop */ }
        };
        band.addEventListener('pointerup', endDrag);
        band.addEventListener('pointercancel', endDrag);
    }

    periodPicker = initPeriodPicker({ onPick: applyTemporalPeriod, onRemove: removeTemporalPeriod });

    // Initial fill
    fillTemporalSlider();
}

function resetTemporalControl() {
    temporalPeriod = null;
    periodPicker?.clear();
    temporalFrom = 800;
    temporalTo = 1800;
    temporalMode = 'off';
    temporalLocked = false;
    const lockBtn = document.getElementById('temporal_lock_btn');
    if (lockBtn) {
        lockBtn.classList.remove('active');
        lockBtn.setAttribute('aria-pressed', 'false');
    }
    document.getElementById('temporal_control')?.classList.remove('temporal-locked');
    const fromSlider = document.getElementById('temporal_from_slider');
    const toSlider = document.getElementById('temporal_to_slider');
    if (fromSlider) fromSlider.value = temporalFrom;
    if (toSlider) toSlider.value = temporalTo;
    updateTemporalLabels();
    fillTemporalSlider();
    document.querySelectorAll('#temporal_control .temporal-mode-toggle .btn')
        .forEach(b => b.classList.remove('active'));
    const offBtn = document.querySelector('#temporal_control .temporal-mode-toggle .btn[data-temporal-mode="off"]');
    if (offBtn) offBtn.classList.add('active');
    document.getElementById('temporal_control')?.classList.add('temporal-off');
    heroMap.setTemporalFilter('off', temporalFrom, temporalTo);
    updateGazetteerPeriodSwitch();
}

// The Gazetteers "Hide gazetteers outside Date Range filter" switch only makes
// sense while a Date Range filter is active — disable + clear it otherwise.
function updateGazetteerPeriodSwitch() {
    setGazetteerCoverageSwitch('gazetteer_filter_period', temporalMode !== 'off');
}

// Likewise, the "Hide gazetteers outside Area filter" switch only makes sense
// once one or more areas have been selected.
function updateGazetteerAreaSwitch() {
    setGazetteerCoverageSwitch('gazetteer_filter_area', selectedRegions.length > 0);
}

// Wrapper tooltips explaining why a coverage switch is disabled (a disabled
// input can't fire hover, so the tooltip lives on the enclosing .form-check).
const COVERAGE_TOOLTIPS = {
    gazetteer_filter_area: {
        off: 'Select one or more areas (in Areas mode) first — then this hides gazetteers whose coverage doesn’t include the selected area.',
        on: 'Hides gazetteers whose coverage doesn’t overlap the selected area(s).',
    },
    gazetteer_filter_period: {
        off: 'Turn on the Date Range filter first — then this hides gazetteers whose dates don’t overlap it.',
        on: 'Hides gazetteers whose date coverage doesn’t overlap the Date Range.',
    },
};

// Enable/disable a coverage-filter switch, clearing it (and its stub note) when
// disabled, dimming its label, and updating its wrapper tooltip.
function setGazetteerCoverageSwitch(id, active) {
    const sw = document.getElementById(id);
    if (!sw) return;
    sw.disabled = !active;
    if (!active && sw.checked) {
        sw.checked = false;
        sw.dispatchEvent(new Event('change', { bubbles: true })); // hides the stub note if now all-off
    }
    const wrap = sw.closest('.form-check');
    if (wrap) {
        const label = wrap.querySelector('.form-check-label');
        if (label) label.classList.toggle('text-muted', !active);
        const tips = COVERAGE_TOOLTIPS[id];
        if (tips) {
            const text = active ? tips.on : tips.off;
            wrap.setAttribute('data-bs-title', text);
            try {
                if (window.bootstrap) {
                    const tt = window.bootstrap.Tooltip.getOrCreateInstance(wrap, { trigger: 'hover' });
                    tt.setContent({ '.tooltip-inner': text });
                }
            } catch (e) { /* bootstrap not ready — initAtlasTooltips picks it up */ }
        }
    }
}

// Hoisted ABOVE the map-init block on purpose: waitMapLoad() reads
// basemapForMode(atlasMapMode) to tell heroMap.init() which basemap to build on
// (place#237). `const`/`let` are NOT hoist-initialised, so with these left ~700
// lines further down they sat in the temporal dead zone and the Atlas threw
// "Cannot access ... before initialization" before the map was ever created.

/* ── Basemap style switcher (per-mode, persisted) ──
   The Atlas map remembers a basemap style per mode (Areas / Places / Explore)
   in localStorage, so e.g. Gazetteer Explore can use a detailed OSM/Satellite
   backdrop while Areas stays on the minimal WHG Context style. The swap keeps
   all overlays intact (heroMap.setBasemapStyle). */
const ATLAS_STYLE_KEY = 'whg.atlas_style';
const ATLAS_BASEMAPS = [
    { id: 'whg-context', label: 'WHG Context', hint: 'Minimal, low-clutter' },
    { id: 'whg-enhanced', label: 'WHG Enhanced', hint: 'More physical / terrain context' },
    { id: 'OSM', label: 'OpenStreetMap', hint: 'Roads, settlements, labels' },
    { id: 'Satellite', label: 'Satellite', hint: 'Aerial imagery' },
];
const ATLAS_DEFAULT_BASEMAP = 'whg-context';
const ATLAS_MODE_LABELS = { areas: 'Areas', places: 'Places', explore: 'Gazetteer Explore' };
let atlasMapMode = 'areas';   // 'areas' | 'places' | 'explore'

/* ═══════════════════════════════════════════════════════════════════
   Map init
   ═══════════════════════════════════════════════════════════════════ */

function waitMapLoad() {
    // Tell init which basemap this mode wants. It builds straight onto it when that
    // style carries the Areas>Regions boundary sources, and otherwise builds on
    // Context and swaps as before (place#237).
    return heroMap.init(basemapForMode(atlasMapMode)).then(() => {
        // A no-op when init already built on (or swapped to) the right style —
        // setBasemapStyle returns early on a matching id. Kept so the menu
        // highlight refreshes and later mode changes route through one place.
        applyBasemapForMode();
        // Reflect the current zoom in the URL so a shared link restores it.
        heroMap.map.on('zoomend', () => updateZoomUrl(heroMap.map.getZoom()));
        // Wire click on result features
        heroMap.map.on('click', function (e) {
            const features = heroMap.map.queryRenderedFeatures(e.point);
            if (features.length > 0 && features[0].layer.id.startsWith('places_')) {
                const idx = features[0].id;
                if (clusterFC && clusterFC.features[idx]) {
                    // Gateway/cluster mode: highlight the marker + scroll to /
                    // highlight the cluster card that contains this hit.
                    const pid = clusterFC.features[idx].properties.pid;
                    highlightHits([idx]);
                    openResultPopup(pid);   // place#392
                    const $card = $(`#atlas_search_results .cluster-card[data-pids~="${pid}"]`);
                    $('#atlas_search_results .cluster-card').removeClass('cluster-highlight');
                    $card.addClass('cluster-highlight');
                    if ($card.length) $card[0].scrollIntoView({ behavior: 'smooth', block: 'nearest' });
                } else {
                    $('#atlas_search_results .result').eq(idx)
                        .attr('data-map-clicked', 'true').click();
                }
            }
        });
        heroMap.map.on('mousemove', function (e) {
            const features = heroMap.map.queryRenderedFeatures(e.point);
            if (features.length > 0 && features[0].layer.id.startsWith('places_')) {
                heroMap.map.getCanvas().style.cursor = 'pointer';
            }
        });
    });
}

function waitDocumentReady() {
    return new Promise((resolve) => $(document).ready(() => resolve()));
}

// Readiness flag for automation (scripts/atlas_smoke.py). Set as the LAST
// statement of the boot below, so a harness can wait on the Atlas's own
// "booted" rather than on MapLibre state: on a plain /atlas/ load the globe
// spins until the first interaction (heroMap.startSpin), which keeps
// map.loaded() false and `idle` from ever firing, so library readiness is the
// wrong signal for this page. Behind the same debug gate as
// window.heroMapInstance; nothing is set otherwise. A harness that enables the
// gate with an injected localStorage value (not ?debug) is immune to the
// replaceState URL rewrites this page performs.
function markAtlasBooted(error) {
    if (!isDebugEnabled()) return;
    try {
        window.__whgAtlas = {
            booted: !error,
            error: error ? String(error) : null,
            t: Math.round(performance.now()),
            // Open a gazetteer place popup as a map click would (a harness has
            // no vector tiles to click: search.tests_atlas_actions_browser).
            openPlacePopup: (pid, lngLat) => heroMap.openPlacePopup(pid, lngLat),
        };
    } catch (e) { /* */ }
}

// ── Welcome panel ──────────────────────────────────────────────────────────
// Persisted opt-out (mirrors atlasTour.js's TOUR_SEEN_KEY): once the user
// clicks "Don't show this again" the panel never returns, and the first-visit
// auto-tour is suppressed too (the tour stays relaunchable via the bottom-left
// button). The panel is shown immediately in the template, so its controls are
// wired on document-ready — NOT behind the map-load gate below — otherwise a
// slow/failed map load would trap the user behind an undismissable panel.
const WELCOME_DISMISSED_KEY = 'whg_atlas_welcome_dismissed';
function isWelcomeDismissed() {
    try { return localStorage.getItem(WELCOME_DISMISSED_KEY) === 'true'; }
    catch (e) { return false; }
}
// Shared so the map-drag handler (added after map load) can also fade the panel.
let fadeOutWelcome = () => {};

function setupWelcomePanel() {
    const welcomePanel = document.getElementById('atlas_welcome');
    if (!welcomePanel) return;
    if (isWelcomeDismissed()) {
        // Opted out: hide the welcome, but show a lightweight "please wait"
        // placeholder so a returning user still sees something while the map
        // loads. It auto-hides once the map is ready (map-gated .then() below);
        // a fallback timeout clears it if the map load never signals.
        welcomePanel.style.display = 'none';
        const loading = document.getElementById('atlas_loading');
        if (loading) {
            loading.style.display = '';
            setTimeout(() => { loading.style.display = 'none'; }, 20000);
        }
        return;
    }
    fadeOutWelcome = () => {
        welcomePanel.classList.add('atlas-welcome-hidden');
        welcomePanel.addEventListener('transitionend', () => {
            welcomePanel.style.display = 'none';
        }, { once: true });
    };

    // Dismiss button (this visit only)
    const dismissBtn = document.getElementById('atlas_welcome_dismiss');
    if (dismissBtn) dismissBtn.addEventListener('click', fadeOutWelcome);

    // "Don't show this again" — persist the opt-out, then fade out.
    const dontShowBtn = document.getElementById('atlas_welcome_dontshow');
    if (dontShowBtn) {
        dontShowBtn.addEventListener('click', () => {
            try { localStorage.setItem(WELCOME_DISMISSED_KEY, 'true'); } catch (e) { /* private mode */ }
            fadeOutWelcome();
        });
    }

    // Fade when any (already-present) control receives focus/click.
    const controlSelectors = [
        '#atlas_search_input',
        '.search-mode-toggle .btn',
        '.atlas-control-buttons .btn',
        '#temporal_control',
        '#atlas_initiate_search',
        '#atlas_searchmode_btn',
        '#atlas_clear_search',
        '.maplibregl-ctrl-zoom-in',
        '.maplibregl-ctrl-zoom-out',
        '.maplibregl-ctrl-globe',
    ];
    controlSelectors.forEach(sel => {
        document.querySelectorAll(sel).forEach(el => {
            el.addEventListener('focus', fadeOutWelcome, { once: true });
            el.addEventListener('click', fadeOutWelcome, { once: true });
        });
    });

    // Tour link inside welcome panel
    const tourLink = document.getElementById('atlas_start_tour_link');
    if (tourLink) {
        tourLink.addEventListener('click', (e) => {
            e.preventDefault();
            fadeOutWelcome();
            setTimeout(() => startAtlasTour(), 400);
        });
    }
}
waitDocumentReady().then(setupWelcomePanel);
// Load the gazetteer coverage maps (IndexedDB-cached, version-gated) — decoupled
// from the map, so the coverage filters work even if the map is slow/unavailable.
waitDocumentReady().then(loadRegistryCoverage);
waitDocumentReady().then(() => loadAatVocab()).then(() => {
    if (aatVocabLoadError()) {
        atlasNotice('Place-type names could not be loaded; types will show as identifiers for now.', { level: 'info' });
    }
});

/* ═══════════════════════════════════════════════════════════════════
   DOM wiring — runs after map + DOM ready
   ═══════════════════════════════════════════════════════════════════ */

Promise.all([
    waitMapLoad(),
    waitDocumentReady(),
    Promise.all(select2_CDN_fallbacks.map(loadResource)),
]).then(() => {

    // Map is ready — clear the "please wait" placeholder (opted-out users).
    const atlasLoadingEl = document.getElementById('atlas_loading');
    if (atlasLoadingEl) atlasLoadingEl.style.display = 'none';

    // ── Start globe spin on load ──
    heroMap.startSpin();

    // ── Initialise Layer Sources palette (inside offcanvas) ──
    layerPalette = new LayerSourcesPalette(
        '#layer_sources_panel', null,
        typeof available_sources !== 'undefined' ? available_sources : []
    );

    // ── Initialise Area Search Router ──
    areaRouter = new AreaSearchRouter(layerPalette);

    // ── Initialise custom temporal range control ──
    wireTemporalControl();

    // ── Wire boundary click events ──
    document.addEventListener('boundary-click', (e) => {
        const detail = e.detail;
        if (!detail || !detail.geometry) return;
        const regionId = `boundary:${detail.namespace || 'osm'}:${detail.id || detail.name}`;
        const item = {
            id: regionId,
            label: detail.name || 'Unnamed',
            namespace: detail.namespace || 'osm',
            place_id: detail.place_id || null,
            boundary: detail.boundary,
            start: detail.start,
            end: detail.end,
            geometry: detail.geometry,
        };
        // Places mode: say what was clicked and offer to use it (place#408). It
        // used to be highlighted and nothing more.
        if (searchMode !== 'areas') {
            if (detail.lngLat) toggleAreaPopup(item, detail.lngLat);
            return;
        }
        // A second click on a selected area removes it (place#390). Picking one
        // already selected from the name search leaves it selected.
        if (detail.toggle && selectedRegions.some(r => r.id === regionId)) {
            removeRegionSelection(regionId);
            return;
        }
        // The tile-fragment union is shown at once; the authoritative polygon
        // replaces it when /atlas/geometry/ answers (or never, if it cannot).
        addRegionSelection(item, { fit: false });   // it was clicked, so it is already in view (place#407)
        upgradeRegionGeometry(regionId, detail.place_id);
    });

    // The highlight of a selected area, where no boundary lies under it (place#390).
    document.addEventListener('area-highlight-click', (e) => {
        const id = e.detail && e.detail.id;
        const region = selectedRegions.find(r => r.id === id);
        if (!region) return;
        if (searchMode === 'areas') removeRegionSelection(id);
        else toggleAreaPopup(region, e.detail.lngLat);
    });

    // A click on no area at all deselects. Several areas are a deliberate
    // selection, so a stray click does not discard them: "Clear all areas" does.
    document.addEventListener('region-miss-click', () => {
        if (searchMode !== 'areas') closeAreaPopup();
        else if (selectedRegions.length === 1) removeRegionSelection(selectedRegions[0].id);
    });

    // A low-zoom coverage footprint is not an area that can be selected.
    document.addEventListener('boundary-coverage-click', (e) => {
        showCopyToast(`Zoom in to see and select individual ${layerPalette.getSourceLabel(e.detail.source)} areas.`);
    });
    document.addEventListener('whg:place-shown', closeAreaPopup);   // one popup at a time

    // ── Search mode toggle ──
    document.querySelectorAll('.search-mode-toggle .btn').forEach(btn => {
        btn.addEventListener('click', () => {
            document.querySelectorAll('.search-mode-toggle .btn')
                .forEach(b => b.classList.remove('active'));
            btn.classList.add('active');
            switchSearchMode(btn.dataset.searchMode);
        });
    });

    // ── Wire search input ──
    const searchInput = document.getElementById('atlas_search_input');
    const debouncedAreaSearch = debounce(() => performAreaSearch(), 250);

    searchInput.addEventListener('input', () => {
        if (searchMode === 'areas') {
            debouncedAreaSearch();
        }
    });

    searchInput.addEventListener('keydown', (e) => {
        if (searchMode === 'areas') {
            handleAreaDropdownKeydown(e);
        }
    });

    searchInput.addEventListener('keyup', (e) => {
        if (e.key === 'Enter' && searchMode === 'toponyms') {
            initiateToponymSearch();
        }
    });

    // ── Wire buttons ──
    document.getElementById('atlas_initiate_search').addEventListener('click', () => {
        if (searchMode === 'toponyms') initiateToponymSearch();
        else performAreaSearch();
    });

    document.getElementById('atlas_clear_search').addEventListener('click', () => {
        clearAll();
    });

    document.getElementById('atlas_close_results').addEventListener('click', () => {
        hideResultsPanel();
        switchSearchMode('areas');
    });

    // Relocate Regions/Gazetteers/Categories into the fixed panel as views.
    initPanelViews();

    // BETA: Gazetteer → Explore "Place Lists" panel (place#125). Inject the
    // atlas.js collaborators it needs (search-option builder, portal opener,
    // panel switcher, CSRF token) so the module stays free of a circular import.
    PlaceList.configure({
        getBaseOptions: gatherToponymOptions,
        openPortal: openAtlasPortal,
        showPanelView: showPanelView,
        getCsrf: () => csrfToken,
        canUseGateway: canUseAtlas,              // gated endpoints: ask only when the answer can be 200
        onGatewayStatus: setGatewayAvailable,   // report gateway up/down from list fetches
        onPlaceFocused: updatePlaceUrl,         // reflect the opened place in the URL
        copyLink: copyPlaceLink,                // row share button → clipboard
        emailLink: emailPlaceLink,              // row envelope button → invitation dialog
        nativeShare: nativeSharePlace,          // row share-sheet button (touch devices)
    });

    // Copy-link delegate for the map popup's share button (the popup HTML is
    // re-rendered freely, so bind once at document level).
    document.addEventListener('click', (e) => {
        const share = e.target.closest && e.target.closest('.popup-share');
        if (!share) return;
        e.preventDefault();
        copyPlaceLink(share.getAttribute('data-share-pid'));
    });

    // Native share sheet from the popup (touch devices only — the button isn't
    // rendered otherwise).
    document.addEventListener('click', (e) => {
        const btn = e.target.closest && e.target.closest('.popup-nativeshare');
        if (!btn) return;
        e.preventDefault();
        nativeSharePlace(btn.getAttribute('data-share-pid'), btn.getAttribute('data-share-title'));
    });

    // Same, for the popup's "email this link" button (signed-in users only — the
    // button isn't rendered otherwise).
    document.addEventListener('click', (e) => {
        const invite = e.target.closest && e.target.closest('.popup-invite');
        if (!invite) return;
        e.preventDefault();
        emailPlaceLink(invite.getAttribute('data-invite-pid'));
    });

    // "Search for similar records" (map popup and Place List rows; the
    // button is rendered for Atlas users only, gazetteerInteraction.js
    // recordActionsHtml): the record's title as a Places search, run here, in
    // place. Not a navigation to /atlas/<name>, which would reload the page and
    // lose the explored gazetteer and the focused place.
    document.addEventListener('click', (e) => {
        const btn = e.target.closest && e.target.closest('.atlas-similar');
        if (!btn) return;
        e.preventDefault();
        const q = btn.getAttribute('data-similar-q');
        if (!q) return;
        try { heroMap.closePlacePopup(); } catch (err) { /* map not ready */ }
        runPlacesSearchFor(q);
    });

    // "Link" (gazetteerInteraction.renderAttestControl) is handled by attest.js's
    // own document delegate, so it needs no handler here.
    // Keep the ?place= link in step with map-driven selections + popup close.
    document.addEventListener('whg:map-place-click', (e) => {
        if (e.detail && e.detail.placeId) updatePlaceUrl(e.detail.placeId);
    });
    let popupPid = null;
    document.addEventListener('whg:place-shown', (e) => {
        popupPid = (e.detail && e.detail.placeId) || null;
        updatePlaceUrl(popupPid);
    });
    document.addEventListener('whg:map-popup-close', () => {
        popupPid = null;
        updatePlaceUrl(null);
    });
    // Closing the details panel hands the link back to any popup behind it.
    document.getElementById('atlas_portal_modal')
        ?.addEventListener('hidden.bs.modal', () => updatePlaceUrl(popupPid));

    // Gateway-down notice: wire the dismiss button and run a proactive liveness
    // probe so the "limited functionality" banner appears on load, not only
    // after a failed search.
    const gwBanner = document.getElementById('atlas_gateway_banner');
    if (gwBanner) {
        const dismissBtn = gwBanner.querySelector('.agb-dismiss');
        if (dismissBtn) dismissBtn.addEventListener('click', () => {
            gatewayBannerDismissed = true;
            gwBanner.hidden = true;
        });
    }
    // Probe only for viewers who may search: /atlas/status/ answers gateway:false
    // for anyone it never probes for, which would raise a false "offline" banner.
    if (canUseAtlas()) fetch('/atlas/status/', { credentials: 'same-origin' })
        .then(r => (r.ok ? r.json() : Promise.reject(new Error(`HTTP ${r.status}`))))
        .then(d => { if (d) setGatewayAvailable(d.gateway !== false); })
        .catch((e) => {
            // The probe itself failed (our own server, not the gateway), so we
            // know nothing about search — say so once rather than staying silent.
            console.warn('Atlas: /atlas/status/ probe failed', e);
            atlasNotice('Could not check whether the search service is available. Search may not work until the page is reloaded.');
        });

    // Per-mode basemap style switcher (persisted in localStorage).
    initBasemapSwitcher();

    // ── BETA: cluster merge-sensitivity (θ) slider — re-clusters live ──
    const thetaSlider = document.getElementById('atlas_cluster_theta');
    if (thetaSlider) {
        const thetaVal = document.getElementById('atlas_cluster_theta_val');
        // Seed the control to the Atlas default so the displayed value matches.
        thetaSlider.value = clusterThetaOverride;
        if (thetaVal) thetaVal.textContent = clusterThetaOverride.toFixed(2);
        const applyTheta = () => {
            clusterThetaOverride = parseFloat(thetaSlider.value);
            if (thetaVal) thetaVal.textContent = clusterThetaOverride.toFixed(2);
            // Manual drag → the user owns θ now; stop auto-fitting + drop the badge.
            thetaUserSet = true;
            thetaAutoFitted = false;
            const autoBadge = document.getElementById('atlas_cluster_theta_auto');
            if (autoBadge) autoBadge.style.display = 'none';
            if (gatewayData) renderClusters();
        };
        thetaSlider.addEventListener('input', debounce(applyTheta, 120));
    }

    // ── BETA: per-signal weight sliders — re-cluster live ──
    const applyWeights = debounce(() => { if (gatewayData) renderClusters(); }, 120);
    document.querySelectorAll('.weight-slider').forEach(sl => {
        sl.addEventListener('input', () => {
            const f = sl.dataset.facet;
            weightOverrides[f] = parseFloat(sl.value);
            const rd = document.querySelector(`.weight-val[data-facet="${f}"]`);
            if (rd) rd.textContent = parseFloat(sl.value).toFixed(2);
            applyWeights();
        });
    });
    // ── BETA: same-gazetteer repulsion — re-cluster live ──
    const nsPenaltySlider = document.getElementById('atlas_ns_penalty');
    if (nsPenaltySlider) {
        nsPenaltySlider.addEventListener('input', () => {
            sameNsPenaltyOverride = parseFloat(nsPenaltySlider.value);
            const rd = document.getElementById('atlas_ns_penalty_val');
            if (rd) rd.textContent = sameNsPenaltyOverride.toFixed(2);
            applyWeights();
        });
    }

    // ── Bootstrap tooltips: initialise every static trigger in the Atlas controls
    //    so they all render as consistent styled tooltips (not native title tips).
    //    Bootstrap loads via a deferred CDN script, so it may not be ready at init
    //    time — try now, then on window.load, then poll briefly until it appears. ──
    const initAtlasTooltips = () => {
        const bs = window.bootstrap;
        if (!bs || !bs.Tooltip) return false;
        document.querySelectorAll(
            '#floating_search [data-bs-toggle="tooltip"], .gazetteer-coverage-filters [data-bs-toggle="tooltip"], ' +
            // ADVISORY tooltips (disabled download / disabled-anon attest, etc.):
            // give them their OWN instance rather than relying on the body-delegated
            // tooltip (which doesn't reliably fire on a wrapped disabled control).
            // getOrCreateInstance reads their data-bs-custom-class="tt-advisory", so
            // the rendered tip carries that class and survives the tooltips-off toggle.
            '#gazetteers_offcanvas [data-bs-custom-class~="tt-advisory"]'
        ).forEach(el => {
            // Move the native `title` into a BS data attr and drop it, so the
            // browser's own tooltip doesn't ALSO pop up alongside the styled one.
            const t = el.getAttribute('title');
            if (t != null) {
                if (!el.getAttribute('data-bs-title')) el.setAttribute('data-bs-title', t);
                el.removeAttribute('title');
            }
            // tt-nopointer: an informational tip must never take a click meant
            // for the control beside it (the Areas tip sits over Places, place#321).
            // Advisory tips keep their own custom class from the markup.
            const cfg = { trigger: 'hover' };
            if (!el.getAttribute('data-bs-custom-class')) cfg.customClass = 'tt-nopointer';
            bs.Tooltip.getOrCreateInstance(el, cfg);
        });
        return true;
    };
    if (!initAtlasTooltips()) {
        window.addEventListener('load', initAtlasTooltips, { once: true });
        let tries = 0;
        const ttTimer = setInterval(() => { if (initAtlasTooltips() || ++tries > 20) clearInterval(ttTimer); }, 150);
    }

    // ── Tooltip on/off preference (for experienced users) — persisted; hides
    //    every rendered tooltip on this page via a body class. ──
    const TT_OFF_KEY = 'whg_atlas_tooltips_off';
    const ttToggle = document.getElementById('atlas_tooltips_toggle');
    const applyTooltipPref = () => {
        const off = localStorage.getItem(TT_OFF_KEY) === '1';
        document.body.classList.toggle('atlas-tooltips-off', off);
        if (ttToggle) ttToggle.checked = !off;
    };
    if (ttToggle) {
        ttToggle.addEventListener('change', () => {
            const off = !ttToggle.checked;
            localStorage.setItem(TT_OFF_KEY, off ? '1' : '0');
            document.body.classList.toggle('atlas-tooltips-off', off);
        });
    }
    applyTooltipPref();

    // ── Wire search-type dropdown (Exact / Starts / Contains / Phonetic) ──
    document.querySelectorAll('.atlas-searchmode-menu .dropdown-item[data-searchmode]').forEach(item => {
        item.addEventListener('click', () => {
            setSearchMatchMode(item.dataset.searchmode);
            // Re-run the current search under the new match type.
            const input = document.getElementById('atlas_search_input');
            if (searchMode === 'toponyms' && input && input.value.trim()) {
                initiateToponymSearch({ preserveFacets: true });
            }
        });
    });

    // ── Wire viewport constraint toggle ──
    const viewportBtn = document.getElementById('atlas_viewport_btn');
    const viewportWrap = document.getElementById('atlas_viewport_wrap');
    if (viewportBtn) {
        viewportBtn.addEventListener('click', function () {
            if (this.disabled) return;
            useViewport = !useViewport;
            this.classList.toggle('active', useViewport);
            setViewportFrame(useViewport);
            updateViewportTooltip();

            // Hide boundaries when viewport mode is active; restore when deactivated
            if (useViewport) {
                heroMap.hideBoundaries();
                // Viewport & Regions are mutually-exclusive spatial constraints —
                // turning viewport on closes the Regions panel + clears its button.
                showResultsView();
            } else if (layerPalette) {
                layerPalette.refreshBoundaries();
            }
        });
    }
    // Click on the wrapper when the button is disabled → switch to flat map
    if (viewportWrap) {
        viewportWrap.addEventListener('click', function () {
            if (viewportBtn && viewportBtn.disabled && heroMap.isGlobeMode()) {
                heroMap.map.setProjection({ type: 'mercator' });
                // The projection-change listener will enable the button;
                // give it a moment then activate viewport constraint.
                setTimeout(() => {
                    if (viewportBtn && !viewportBtn.disabled) {
                        viewportBtn.click();
                    }
                }, 350);
            }
        });
    }

    // ── Listen for projection changes to enable/disable viewport button ──
    heroMap.onProjectionChange((isGlobe) => {
        updateViewportButtonState(isGlobe);
    });
    // Set initial state after a short delay (projection may need time to settle)
    setTimeout(() => updateViewportButtonState(heroMap.isGlobeMode()), 500);

    // ── Initialise the Filter-mode selection cache from the default-checked HTML state. ──
    document.querySelectorAll('#gazetteers_offcanvas .standard-gazetteers-list .authority-cb').forEach(cb => {
        if (cb.checked) filterSelections.add(cb.value);
    });

    // ── Wire authority checkboxes ──
    // Clustering is now controlled by the similarity-threshold slider at the top of
    // the Results panel (see Master Plan §1.3, §4.1, §4.2). The legacy
    // #atlas_clustering_toggle checkbox has been removed from atlas.html; clusterResults
    // remains as a constant `true` until the new slider replaces this signal end-to-end.
    //
    // Use event delegation so that authority controls in either the standard or the
    // My-Gazetteers placeholder list fire the same handler. Inputs are swapped between
    // type=checkbox (Filter mode) and type=radio (Explore mode) by setGazetteerMode;
    // the per-mode selection caches are kept in sync so flipping tabs restores state.
    document.querySelector('#gazetteers_offcanvas').addEventListener('change', (e) => {
        if (!e.target.classList.contains('authority-cb')) return;
        const offcanvasBody = document.querySelector('#gazetteers_offcanvas .offcanvas-body');
        const mode = (offcanvasBody && offcanvasBody.dataset.mode) || 'filter';
        // Reference + Contributed gazetteers are now peers in one list, so any
        // checked row contributes directly — no parent tri-state to reconcile.
        emitGazetteerSelection(mode);
    });

    // Re-clicking the ALREADY-selected Explore gazetteer fires no 'change' (a
    // radio only changes once), so a Place List closed via its back button
    // couldn't be reopened without first picking a different gazetteer. Catch the
    // re-click and reopen the existing list for the current selection.
    document.querySelector('#gazetteers_offcanvas').addEventListener('click', (e) => {
        const cb = e.target.closest && e.target.closest('.authority-cb');
        if (!cb || cb.type !== 'radio') return;
        const body = document.querySelector('#gazetteers_offcanvas .offcanvas-body');
        const mode = (body && body.dataset.mode) || 'filter';
        if (mode === 'explore' && cb.value === exploreSelection) PlaceList.reopen();
    });

    // ── Gazetteers offcanvas: Filter | Explore mode toggle (Master Plan §1.4) ──
    // Sketch only — backend support for the unified /suggest list and the Explorer view
    // arrives in Phases 2 and 4.
    document.querySelectorAll('#gazetteers_offcanvas .gazetteer-mode-toggle .btn').forEach(btn => {
        btn.addEventListener('click', () => setGazetteerMode(btn.dataset.gazetteerMode));
    });

    // ── Gazetteers coverage filters ──
    // Both switches are now FUNCTIONAL, client-side: Date Range = temporal
    // overlap (registry temporal_extent); Area = res-2 H3 intersection with the
    // selected area(s) (registry h3_coverage_coarse + h3-js).
    document.querySelectorAll('#gazetteers_offcanvas .gazetteer-stub-switch').forEach(sw => {
        sw.addEventListener('change', () => applyGazetteerCoverageFilter());
    });

    // ── Per-gazetteer metadata expander: lazily build the citation widget on
    //    first open (place#136). The CSL-JSON lives on the .gaz-meta collapse as
    //    data-gaz-csl; we copy it onto the inner .gaz-citation and hand it to the
    //    globally-exposed CitationFormatter (base bundle sets window.WHGCitationFormatter).
    //    Deferred so we don't build one citation-js instance per gazetteer up-front. ──
    const gazOffcanvasEl = document.getElementById('gazetteers_offcanvas');
    if (gazOffcanvasEl) {
        gazOffcanvasEl.addEventListener('shown.bs.collapse', (e) => {
            const meta = e.target;
            if (!meta || !meta.classList || !meta.classList.contains('gaz-meta')) return;
            initGazCitation(meta);
            // Accordion: only one metadata section open at a time — close any
            // other open .gaz-meta (updates its toggle's aria/collapsed too).
            gazOffcanvasEl.querySelectorAll('.gaz-meta.show').forEach((other) => {
                if (other !== meta && window.bootstrap && window.bootstrap.Collapse) {
                    window.bootstrap.Collapse.getOrCreateInstance(other).hide();
                }
            });
        });
    }

    // ── Gazetteer list filters (place#136 restructure): source-group pill
    //    (All | Reference | Contributed), type pill (All | Standard | Itinerary |
    //    Network) and corpus-wide name search. Group + type selections persist to
    //    localStorage; search filters within the active group. ──
    initGazetteerListFilters();

    // ── Tileset gating for ``no_explore`` gazetteers (OSM, OHM in Explore mode). ──
    applyTilesetGating(document.querySelector('#gazetteers_offcanvas .offcanvas-body')?.dataset.mode || 'filter');

    // ── Initialise type tree in categories offcanvas ──
    typeTree = new TypeTreeWidget('#atlas_type_tree', {
        onchange: () => {
            const ids = typeTree.getSelectedIdentifiers();
            filterState.set('place_types', ids);
            updateTreeBadge();
        },
    });
    typeTree.init();

    document.getElementById('atlas_tree_clear').addEventListener('click', (e) => {
        e.preventDefault();
        if (typeTree) {
            typeTree.clearAll();
            filterState.set('place_types', []);
            updateTreeBadge();
        }
    });

    // ── Portal link handler ──
    $(document).on('click', '.portal-link', function (e) {
        enteringPortal = true;
        e.preventDefault();
        const id = $(this).data('whg-id') || $(this).data('pid');
        const path = $(this).data('whg-id') ? 'portal/' : 'detail';
        window.location.href = `/places/${id}/${path}`;
    });

    // ── BETA cluster panel → map sync ──
    // Click a cluster card head → highlight + fit all its members' markers.
    $(document).on('click', '#atlas_search_results .cluster-head', function () {
        const $card = $(this).closest('.cluster-card');
        const pids = String($card.data('pids') || '').split(' ').filter(Boolean);
        if (!pids.length) return;
        highlightHits(pidsToIndices(pids), { fit: true });
        $('#atlas_search_results .cluster-card').removeClass('cluster-highlight');
        $card.addClass('cluster-highlight');
        // A one-place card opens that place's popup, as a pin click would;
        // a merged card highlights all its members and leaves the choice of
        // popup to the member rows (place#360).
        if (pids.length === 1) openResultPopup(pids[0]);
    });
    // Fold / unfold a big cluster card (place#363). The choice is kept per card.
    $(document).on('click', '#atlas_search_results .cluster-collapse-toggle', function (e) {
        e.stopPropagation();
        const $card = $(this).closest('.cluster-card');
        const collapse = this.getAttribute('aria-expanded') === 'true';
        this.setAttribute('aria-expanded', collapse ? 'false' : 'true');
        this.setAttribute('aria-label', `${collapse ? 'Show' : 'Hide'} the merged places`);
        setTooltipText(this, collapse ? 'Expand this card' : 'Collapse this card');
        $(this).find('i').toggleClass('fa-chevron-up', !collapse).toggleClass('fa-chevron-down', collapse);
        $card.toggleClass('cluster-collapsed', collapse).find('.cluster-members').first().prop('hidden', collapse);
        clusterCollapseState.set(String($card.data('collapse-key')), collapse);
    });
    // Click a single member → highlight + fit just that marker.
    $(document).on('click', '#atlas_search_results .cluster-member', function (e) {
        e.stopPropagation();
        const pid = $(this).data('pid');
        if (pid == null) return;
        highlightHits(pidsToIndices([String(pid)]), { fit: true });
        $('#atlas_search_results .cluster-card').removeClass('cluster-highlight');
        $(this).closest('.cluster-card').addClass('cluster-highlight');
        openResultPopup(String(pid));
    });

    // Keyboard access: cluster heads, members and flat result rows are
    // role="button" divs, so Enter / Space must activate them like a click.
    // Ignore keys that originate in a nested control (e.g. the details button).
    $(document).on('keydown', '#atlas_search_results .cluster-head, #atlas_search_results .cluster-member, #atlas_search_results .result', function (e) {
        if (e.key !== 'Enter' && e.key !== ' ') return;
        if (e.target !== this) return;
        e.preventDefault();
        $(this).trigger('click');
    });

    // ── BETA dynamic portal: open place detail (from cluster cards/members and
    //    from the portal's own live-cluster links). ──
    $(document).on('click', '.atlas-portal-open', function (e) {
        e.preventDefault();
        e.stopPropagation();
        openAtlasPortal($(this).data('portal-pid'));
    });
    // ── BETA locus link on a cluster card: a real <a>, so its default
    //    navigation stands; only the card head's highlight-and-fit must not
    //    fire underneath it (place#325 Stage 2). ──
    $(document).on('click', '.cluster-locus-open', function (e) {
        e.stopPropagation();
    });

    // ── BETA AAT type facet: toggle a hierarchical type filter, re-search ──
    $(document).on('click', '#atlas_type_facets .type-facet-chip-custom', function (e) {
        // Custom (non-AAT) source type — toggle an exact `types` identifier filter.
        e.stopPropagation();
        const id = $(this).data('type-id');
        if (id == null || id === '') return;
        const key = String(id);
        const i = selectedTypes.indexOf(key);
        if (i >= 0) selectedTypes.splice(i, 1); else selectedTypes.push(key);
        initiateToponymSearch({ preserveFacets: true });
    });
    $(document).on('click', '#atlas_type_facets .type-facet-chip:not(.type-facet-chip-custom)', function () {
        const id = parseInt($(this).data('aat-id'), 10);
        if (Number.isNaN(id)) return;
        const i = selectedAatTypes.indexOf(id);
        if (i >= 0) selectedAatTypes.splice(i, 1); else selectedAatTypes.push(id);
        initiateToponymSearch({ preserveFacets: true });
    });
    $(document).on('click', '#atlas_type_facets .type-facet-clear', function () {
        selectedAatTypes = [];
        selectedTypes = [];
        initiateToponymSearch({ preserveFacets: true });
    });

    // ── Result item click handler ──
    $(document).on('click', '#atlas_search_results .result', function () {
        const $el = $(this);
        const index = $el.index('#atlas_search_results .result');

        heroMap.map.removeFeatureState({ source: 'places' });
        heroMap.map.setFeatureState({ source: 'places', id: index }, { highlight: true });

        const fc = heroMap.map.getSource('places')._data?.geojson;

        if ($el.attr('data-map-clicked') === 'true') {
            $el.removeAttr('data-map-clicked');
            scrollToResult($el);
        } else if (fc?.features?.length > index) {
            const bb = bbox(fc.features[index]);
            heroMap.revealPlace(bb, [(bb[0] + bb[2]) / 2, (bb[1] + bb[3]) / 2]);
        }

        $('#atlas_search_results .result').removeClass('selected');
        $el.addClass('selected');
    });

    // ── Handle pre-populated toponym from URL ──
    // The boot has already waited for the map, so the search runs now, once.
    if (typeof atlas_toponym !== 'undefined' && atlas_toponym) {
        runPlacesSearchFor(atlas_toponym);
    }

    // ── Handle Gazetteers deep link from sitewide navbar ──
    // /atlas/?panel=gazetteers&gmode=explore opens the Atlas in Places mode
    // with the Gazetteers offcanvas in view and the requested Filter|Explore
    // tab pre-selected. We trigger native click() on the existing buttons so
    // that all wired side-effects (.active class updates, etc.) fire exactly
    // as if the user had clicked them by hand.
    {
        const params = new URLSearchParams(location.search);
        // A ?gazetteer=<ns> deep link implies Places → Explore on that gazetteer
        // (the Place List's shareable URL), even without an explicit panel/gmode.
        // ?place=<id> focuses a specific record; when it's given without an
        // explicit gazetteer, derive the gazetteer from the id's namespace.
        const wantPlace = params.get('place');
        let wantGazetteer = params.get('gazetteer');
        if (!wantGazetteer && wantPlace && wantPlace.indexOf(':') > 0) {
            // A contributed record (whg:<dataset>:<src_id>) belongs to its
            // dataset's gazetteer, whg:<dataset>; there is no "whg" gazetteer.
            const ds = /^(whg:\d+):/i.exec(wantPlace);
            wantGazetteer = ds ? ds[1] : wantPlace.slice(0, wantPlace.indexOf(':'));
        }
        // Shared-view zoom: applied to the focused place, or used by the
        // gazetteer's own framing (setting it on a timer instead cut that flight
        // short wherever it had got to, off the gazetteer's centre: place#409).
        const zParam = params.get('z');
        if (zParam != null && !isNaN(parseFloat(zParam))) pendingZoom = parseFloat(zParam);
        if (wantGazetteer && !wantPlace) heroMap.sharedZoom = pendingZoom;
        else if (pendingZoom != null && !wantPlace) {
            setTimeout(() => {
                if (heroMap.map && pendingZoom != null) {
                    try { heroMap.map.setZoom(pendingZoom); } catch (e) { /* */ }
                    pendingZoom = null;
                }
            }, 1400);
        }
        // The gazetteer cannot be opened after all: the zoom applies as it stands.
        const zoomWithoutGazetteer = () => {
            if (heroMap.sharedZoom == null) return;
            try { heroMap.map.setZoom(heroMap.sharedZoom); } catch (e) { /* */ }
            heroMap.sharedZoom = null;
        };
        if (params.get('panel') === 'gazetteers' || wantGazetteer) {
            const placesBtn = document.querySelector(
                '.search-mode-toggle .btn[data-search-mode="toponyms"]'
            );
            if (placesBtn) placesBtn.click();
            // The toponym-only-btn group (#open_gazetteers_modal, #open_categories_modal)
            // is unhidden by switchSearchMode; clicking the trigger opens the offcanvas
            // via Bootstrap's data-bs-target wiring.
            setTimeout(() => {
                const trigger = document.getElementById('open_gazetteers_modal');
                if (trigger) trigger.click();
                const gmode = (params.get('gmode') === 'explore' || wantGazetteer) ? 'explore' : 'filter';
                if (gmode === 'explore') {
                    const exploreBtn = document.querySelector(
                        '#gazetteers_offcanvas .gazetteer-mode-toggle .btn[data-gazetteer-mode="explore"]'
                    );
                    if (exploreBtn) exploreBtn.click();
                    // Pre-select the requested gazetteer radio → opens its Place
                    // List. On a slow cold load the authority list / radio swap can
                    // lag, so poll (≤2s) until the (enabled) radio exists, then tick
                    // it and fire change to run the normal selection flow LAST.
                    if (wantGazetteer) {
                        const sel = `#gazetteers_offcanvas .authority-cb[value="${wantGazetteer.replace(/"/g, '\\"')}"]`;
                        let tries = 0;
                        const pick = () => {
                            const radio = document.querySelector(sel);
                            if (radio && radio.disabled) {
                                // The gazetteer exists but is flagged no_explore (OSM, OHM,
                                // OSM misc, PO, Cliopatria, NL ... have no browsable place
                                // list), so Explore can't open it. Say so and fall back to
                                // Filter mode with it ticked, rather than failing silently.
                                const row = radio.closest('.authority-item');
                                const nm = row && row.querySelector('.form-check-label');
                                const label = (nm && nm.textContent.trim()) || wantGazetteer;
                                const filterBtn = document.querySelector(
                                    '#gazetteers_offcanvas .gazetteer-mode-toggle .btn[data-gazetteer-mode="filter"]');
                                if (filterBtn) filterBtn.click();
                                const cb = document.querySelector(sel);
                                if (cb && cb.type === 'checkbox' && !cb.checked) {
                                    cb.checked = true;
                                    cb.dispatchEvent(new Event('change', { bubbles: true }));
                                }
                                zoomWithoutGazetteer();
                                if (wantPlace) PlaceList.focusPlace(wantPlace, pendingZoom);
                                else atlasNotice(`${label} can't be browsed in Explore mode. It is selected as a search filter instead.`, { level: 'info' });
                            } else if (radio && radio.type === 'radio') {
                                radio.checked = true;
                                radio.dispatchEvent(new Event('change', { bubbles: true }));
                                // emitGazetteerSelection → PlaceList.open ran; queue the
                                // requested place (+ shared zoom) to focus once its
                                // first page loads.
                                if (wantPlace) PlaceList.setPendingFocus(wantPlace, pendingZoom);
                            } else if (++tries < 20) {
                                setTimeout(pick, 100);
                            } else {
                                zoomWithoutGazetteer();
                                if (wantPlace) PlaceList.focusPlace(wantPlace, pendingZoom);
                                else atlasNotice(`The gazetteer "${wantGazetteer}" was not found in this registry.`, { level: 'info' });
                            }
                        };
                        pick();
                    }
                }
            }, 50);
        }
    }

    // ── Welcome panel: fade on map interaction ──
    // The panel's own controls (dismiss, "don't show again", control-focus
    // fade, tour link) are wired on document-ready in setupWelcomePanel(),
    // independent of map load; here we add the map-drag fade now the map exists.
    heroMap.map.on('mousedown', fadeOutWelcome);
    heroMap.map.on('touchstart', fadeOutWelcome);

    // ── Tour relaunch button (bottom-left) ──
    const tourBtn = document.getElementById('atlas_tour_btn');
    if (tourBtn) {
        tourBtn.addEventListener('click', () => startAtlasTour());
    }

    // ── Auto-start tour on first visit ──
    // Not when the URL already carries Atlas state (a shared link into
    // Explore, a place, a panel): the tour's cleanup would reset it under the
    // visitor (place#320). Same treatment as a pre-populated toponym.
    const urlHasAtlasState = (() => {
        try {
            const p = new URLSearchParams(location.search);
            return ['gazetteer', 'place', 'panel', 'gmode'].some(k => p.has(k));
        } catch (e) { return false; }
    })();
    if (!hasSeenAtlasTour() && !isWelcomeDismissed() && !urlHasAtlasState
        && !(typeof atlas_toponym !== 'undefined' && atlas_toponym)) {
        // And not once the visitor has started using the search bar during the
        // delay: typing or a mode click means they are busy, and the tour stays
        // a click away on its bottom-left button (place#320). The map itself is
        // deliberately not watched: spinning the globe is not "busy".
        let busy = false;
        const noteBusy = () => { busy = true; };
        const fs = document.getElementById('floating_search');
        if (fs) {
            fs.addEventListener('pointerdown', noteBusy, { capture: true, once: true });
            fs.addEventListener('keydown', noteBusy, { capture: true, once: true });
        }
        // Delay slightly to let the map finish rendering
        setTimeout(() => {
            if (fs) {
                fs.removeEventListener('pointerdown', noteBusy, { capture: true });
                fs.removeEventListener('keydown', noteBusy, { capture: true });
            }
            if (busy) return;
            const wp = document.getElementById('atlas_welcome');
            if (wp) {
                wp.classList.add('atlas-welcome-hidden');
                wp.addEventListener('transitionend', () => {
                    wp.style.display = 'none';
                }, { once: true });
            }
            startAtlasTour();
        }, 1500);
    }

    // ── Close area dropdown on outside click ──
    document.addEventListener('click', (e) => {
        const dropdown = document.querySelector('.atlas-region-dropdown');
        if (dropdown && !dropdown.contains(e.target) &&
            e.target.id !== 'atlas_search_input') {
            closeAreaDropdown();
        }
    });

    // Last statement of the boot on purpose (see markAtlasBooted).
    markAtlasBooted();
}).catch(error => {
    console.error('Atlas init error:', error);
    atlasNotice('The map did not finish loading, so some Atlas controls may not work. Reloading the page usually fixes this.', { level: 'danger', delay: 15000 });
    markAtlasBooted(error);
});

/* ═══════════════════════════════════════════════════════════════════
   Helper functions
   ═══════════════════════════════════════════════════════════════════ */

function updateTreeBadge() {
    if (!typeTree) return;
    const count = typeTree.selectionCount();
    const $badge = $('#atlas_tree_badge');
    if (count > 0) $badge.text(count + ' selected').show();
    else $badge.hide();
}


function readBasemapPrefs() {
    try { return JSON.parse(localStorage.getItem(ATLAS_STYLE_KEY)) || {}; }
    catch (e) { return {}; }
}
function basemapForMode(mode) {
    const id = readBasemapPrefs()[mode];
    return ATLAS_BASEMAPS.some(s => s.id === id) ? id : ATLAS_DEFAULT_BASEMAP;
}
function persistBasemapForMode(mode, id) {
    const prefs = readBasemapPrefs();
    prefs[mode] = id;
    try { localStorage.setItem(ATLAS_STYLE_KEY, JSON.stringify(prefs)); } catch (e) { /* private mode */ }
}

// Apply the persisted basemap for the current mode + refresh the menu highlight.
function applyBasemapForMode() {
    heroMap.setBasemapStyle(basemapForMode(atlasMapMode));
    updateBasemapMenu();
}
// Record the map's current mode and re-apply its remembered basemap.
function setAtlasMapMode(mode) {
    if (mode === atlasMapMode) { updateBasemapMenu(); return; }
    atlasMapMode = mode;
    applyBasemapForMode();
}

function updateBasemapMenu() {
    const menu = document.getElementById('atlas_basemap_menu');
    if (!menu) return;
    const modeLabel = menu.querySelector('.basemap-menu-mode');
    if (modeLabel) modeLabel.textContent = ATLAS_MODE_LABELS[atlasMapMode] || atlasMapMode;
    const active = basemapForMode(atlasMapMode);
    menu.querySelectorAll('.basemap-option').forEach(el => {
        const on = el.dataset.styleId === active;
        el.classList.toggle('active', on);
        el.setAttribute('aria-checked', on ? 'true' : 'false');
    });
}

function initBasemapSwitcher() {
    const btn = document.getElementById('atlas_basemap_btn');
    const menu = document.getElementById('atlas_basemap_menu');
    if (!btn || !menu) return;
    const optionsWrap = menu.querySelector('.basemap-menu-options');
    optionsWrap.innerHTML = ATLAS_BASEMAPS.map(s =>
        `<button type="button" class="basemap-option" role="menuitemradio" aria-checked="false" data-style-id="${escapeHtml(s.id)}">`
        + `<span class="basemap-option-label">${escapeHtml(s.label)}</span>`
        + `<span class="basemap-option-hint">${escapeHtml(s.hint)}</span>`
        + `</button>`
    ).join('');

    const closeMenu = () => { menu.hidden = true; btn.setAttribute('aria-expanded', 'false'); };
    const openMenu = () => { updateBasemapMenu(); menu.hidden = false; btn.setAttribute('aria-expanded', 'true'); };
    btn.addEventListener('click', (e) => {
        e.stopPropagation();
        if (menu.hidden) openMenu(); else closeMenu();
    });
    optionsWrap.addEventListener('click', (e) => {
        const opt = e.target.closest('.basemap-option');
        if (!opt) return;
        const id = opt.dataset.styleId;
        persistBasemapForMode(atlasMapMode, id);
        heroMap.setBasemapStyle(id);
        updateBasemapMenu();
        closeMenu();
    });
    // Dismiss on outside click / Escape.
    document.addEventListener('click', (e) => {
        if (!menu.hidden && !menu.contains(e.target) && e.target !== btn) closeMenu();
    });
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && !menu.hidden) closeMenu(); });
    updateBasemapMenu();
}

/** Run ONE Places (toponym) search for ``text``, as if typed: the
 *  ``/atlas/<toponym>`` deep link and the beta "Search for similar records"
 *  action. Mode FIRST, then the text: switchSearchMode() ends by clearing the
 *  input, so the old order (text, then mode) searched an empty box and stopped
 *  at "need a search term" with nothing on screen. The mode goes through the
 *  Places toggle's own click so the toggle shows Places, not Areas. */
function runPlacesSearchFor(text) {
    const placesBtn = document.querySelector(
        '.search-mode-toggle .btn[data-search-mode="toponyms"]'
    );
    if (placesBtn) placesBtn.click();
    else switchSearchMode('toponyms');
    document.getElementById('atlas_search_input').value = text;
    initiateToponymSearch();
}

function switchSearchMode(mode) {
    searchMode = mode;
    closeAreaPopup();
    renderSelectionChips();   // the area hint belongs to Areas mode only
    // Mode tint on the floating search bar (Areas = indigo, Places = burgundy).
    const fs = document.getElementById('floating_search');
    if (fs) { fs.classList.remove('mode-areas', 'mode-toponyms'); fs.classList.add('mode-' + mode); }
    // A settings view (Regions/Gazetteers/Categories) is mode-specific, so leave
    // it on a mode switch — otherwise it lingers under the wrong mode's controls.
    showResultsView();
    const input = document.getElementById('atlas_search_input');
    const toponymBtns = document.querySelectorAll('.toponym-only-btn');
    const areasBtns = document.querySelectorAll('.areas-only-btn');

    if (mode === 'areas') {
        input.placeholder = buildAreasPlaceholder();
        toponymBtns.forEach(btn => btn.style.display = 'none');
        areasBtns.forEach(btn => btn.style.display = '');
        hideResultsPanel();
        heroMap.clearResultFeatures();

        heroMap.ensureContextStyle();
        showRegionLayer();   // an explored gazetteer gives way to the regions
        setAtlasMapMode('areas');   // apply the basemap remembered for Areas
    } else {
        input.placeholder = buildPlacesPlaceholder();
        toponymBtns.forEach(btn => btn.style.display = '');
        areasBtns.forEach(btn => btn.style.display = 'none');
        // Places mode: apply its basemap unless a gazetteer is being explored
        // (Explore keeps its own basemap, set on gazetteer selection).
        const exploring = resumeExploredGazetteer() || heroMap.isExploring();
        setAtlasMapMode(exploring ? 'explore' : 'places');
    }
    input.value = '';
    closeAreaDropdown();
}

/** Show the region boundaries again if an explored gazetteer had replaced them. */
function showRegionLayer() {
    if (!layerPalette) return;
    layerPalette.restoreRegionSource();
    if (useViewport) heroMap.hideBoundaries();   // the viewport constraint hides them
}

/** Back in Places with Explore still open on a gazetteer: draw it again where the
 *  map is. Areas mode took it down. Returns whether there was one to draw. */
function resumeExploredGazetteer() {
    const body = document.querySelector('#gazetteers_offcanvas .offcanvas-body');
    if (!layerPalette || !exploreSelection || !body || body.dataset.mode !== 'explore') return false;
    if (!layerPalette.isActive(exploreSelection)) layerPalette.setActiveSource(exploreSelection, { fit: false });
    return true;
}

function buildPlacesPlaceholder() {
    if (useViewport && !heroMap.isGlobeMode()) return 'Search within viewport…';
    const names = selectedRegions.map(r => r.label).join(', ');
    return names ? `Search within ${names}…` : 'Search for place names…';
}

function buildAreasPlaceholder() {
    if (layerPalette && layerPalette.getAdminLevel() !== null) {
        return `Search for regions…`;
    }
    return 'Search for regions…';
}

/**
 * Switch the Gazetteers offcanvas between Filter and Explore mode (Master Plan §1.4).
 *
 * Sketch only. This updates the visible UI (active tab, mode-specific help copy,
 * Explore-mode-only controls) and physically swaps every authority input between
 * type=checkbox (Filter mode, multi-select) and type=radio (Explore mode,
 * single-select via shared `name` attribute). Selection state is preserved per mode
 * via filterSelections / exploreSelection so flipping tabs restores the previously
 * recorded selection rather than dropping it on the type swap.
 */
function setGazetteerMode(mode) {
    if (mode !== 'filter' && mode !== 'explore') return;
    const offcanvas = document.getElementById('gazetteers_offcanvas');
    if (!offcanvas) return;

    const body = offcanvas.querySelector('.offcanvas-body');
    const previousMode = (body && body.dataset.mode) || 'filter';
    if (mode === previousMode) return;

    // ── Save current selection into the cache for the previous mode. ──
    const inputs = offcanvas.querySelectorAll('.authority-cb');
    const currentChecked = Array.from(inputs).filter(i => i.checked).map(i => i.value);
    if (previousMode === 'filter') {
        filterSelections.clear();
        currentChecked.forEach(v => filterSelections.add(v));
    } else {
        exploreSelection = currentChecked[0] || null;
    }

    if (body) body.dataset.mode = mode;

    offcanvas.querySelectorAll('.gazetteer-mode-toggle .btn').forEach(btn => {
        btn.classList.toggle('active', btn.dataset.gazetteerMode === mode);
    });

    offcanvas.querySelectorAll('.gazetteer-mode-help').forEach(p => {
        p.classList.toggle('d-none', p.dataset.mode !== mode);
    });

    offcanvas.querySelectorAll('[data-mode-visible]').forEach(el => {
        el.classList.toggle('d-none', el.dataset.modeVisible !== mode);
    });

    // ── Swap input type to match the mode, then apply that mode's saved selection. ──
    // Two-pass to avoid browser quirks where setting `.checked` in the same iteration
    // that mutates `.type` can be silently dropped (the type change can reset state).
    if (mode === 'explore') {
        // Pass 1: convert every input to a radio in a shared name group, all unchecked.
        inputs.forEach(input => {
            input.type = 'radio';
            input.name = 'gazetteer_explore';
            input.checked = false;
        });
        // Pass 2: tick the one matching the saved Explore-mode selection (if any).
        if (exploreSelection !== null) {
            const target = Array.from(inputs).find(i => i.value === exploreSelection);
            if (target) target.checked = true;
        }
    } else {
        // Pass 1: convert every input to a checkbox, all unchecked.
        inputs.forEach(input => {
            input.type = 'checkbox';
            input.removeAttribute('name');
            input.checked = false;
        });
        // Pass 2: tick everything that was in the Filter-mode selection cache.
        inputs.forEach(input => {
            if (filterSelections.has(input.value)) input.checked = true;
        });
    }

    // Gazetteers flagged ``no_explore`` (e.g. OSM/OHM) are disabled in Explore
    // mode and re-enabled in Filter mode.
    applyTilesetGating(mode);

    // Re-apply the group/type/search visibility filter after the input-type swap
    // (also restores the standard-vs-My-Gazetteers list swap for the active group).
    applyGazetteerListFilter();

    // Mirror the resulting selection into filterState.
    emitGazetteerSelection(mode);
}

/* ── Explore-mode gating for ``no_explore`` gazetteers ──
   Disables the input and visually greys the row in Explore mode; restores it in
   Filter mode. ``no_explore`` is set on the GazetteerRegistryEntry for sources
   whose tilesets are not browsable in Explore mode (currently OSM and OHM).
   The original tooltip is preserved on a data-bs-title-original attribute so it
   can be swapped back when leaving Explore. */
function applyTilesetGating(mode) {
    const labels = document.querySelectorAll(
        '#gazetteers_offcanvas .authority-item[data-no-explore="1"]'
    );
    const disabled = (mode === 'explore');
    labels.forEach(label => {
        const input = label.querySelector('.authority-cb');
        if (input) {
            input.disabled = disabled;
            if (disabled) input.checked = false;
        }
        label.classList.toggle('disabled', disabled);
        // The descriptive tooltip lives on the inner .gaz-check label (the rich
        // rows split the checkbox/name into their own label so the badge/actions
        // sit outside it); fall back to the row itself for the legacy structure.
        const ttEl = label.querySelector('.gaz-check') || label;
        if (!ttEl.dataset.bsTitleOriginal) {
            ttEl.dataset.bsTitleOriginal = ttEl.getAttribute('data-bs-title') || '';
        }
        const newTitle = disabled
            ? 'This gazetteer is not available in Explore mode'
            : ttEl.dataset.bsTitleOriginal;
        // The attribute alone is not enough: once an element has been hovered,
        // Bootstrap holds its own instance whose title is a frozen string (see
        // tooltipHygiene.setTooltipText), hence the setContent call below.
        ttEl.setAttribute('data-bs-title', newTitle);
        ttEl.setAttribute('data-bs-original-title', newTitle);
        try {
            const tt = window.bootstrap && window.bootstrap.Tooltip.getInstance(ttEl);
            if (tt) tt.setContent({ '.tooltip-inner': newTitle });
        } catch (e) { /* no tooltip yet — picked up on next init */ }
    });
    // Clear a stale Explore selection that now points at a disabled row.
    if (disabled && exploreSelection) {
        const sel = document.querySelector(
            `#gazetteers_offcanvas .authority-cb[value="${CSS.escape(exploreSelection)}"]`
        );
        if (sel && sel.disabled) exploreSelection = null;
    }
}

/* ── Gazetteer rows are now server-rendered as peers (Reference + Contributed);
   see search/templates/search/_gaz_entry.html. atlas.js only wires behaviour:
   lazy citation init, the group/type/search filter, and selection emit. ── */

/** Lazily construct the citation inside an opened .gaz-meta panel.
 *  place#139 interim fix: when the registry carries a hand-authored
 *  `citation_text` (data-gaz-citation), show it VERBATIM — the auto-built CSL
 *  uses rights_holder as author + "(n.d.)" and silently drops the real creators
 *  (e.g. kain_par). Only when there's no citation_text do we fall back to the
 *  structured CSL widget (citationFormatter). */
function initGazCitation(meta) {
    if (!meta || meta.dataset.citationInit === '1') return;
    const el = meta.querySelector('.gaz-citation');
    if (!el) return;

    const verbatim = (meta.dataset.gazCitation || '').trim();
    if (verbatim) {
        el.innerHTML = '';
        const p = document.createElement('p');
        p.className = 'gaz-citation-verbatim';
        p.textContent = verbatim;
        el.appendChild(p);
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'btn btn-sm gaz-citation-copy';
        btn.innerHTML = '<i class="fas fa-copy me-1"></i>Copy citation';
        btn.addEventListener('click', () => {
            try { navigator.clipboard.writeText(verbatim); } catch (e) {}
            showCopyToast('Citation copied to clipboard.');
        });
        el.appendChild(btn);
        meta.dataset.citationInit = '1';
        return;
    }

    const csl = meta.dataset.gazCsl;
    const CF = window.WHGCitationFormatter;
    if (!csl || !CF) return;
    el.setAttribute('data-csl-json', csl);
    try {
        new CF(el);
        meta.dataset.citationInit = '1';
    } catch (err) {
        console.warn('[atlas] citation widget init failed', err);
    }
}

/* ── Gazetteer list filter: source group + type + name search ──
   All three narrow the single unified list (Reference authorities + Contributed
   WHG datasets). Group ('all'|'reference'|'contributed') and type
   ('all'|'standard'|'itinerary'|'network') are single-select pills persisted to
   localStorage; search matches the gazetteer name within the active group.
   Rows are hidden via .gaz-hidden, which is independent of the coverage filter's
   .coverage-hidden (either class hides the row). */
const GAZ_GROUP_KEY = 'whg_atlas_gaz_group';
const GAZ_TYPE_KEY = 'whg_atlas_gaz_type';

function _activePill(selector, attr) {
    const btn = document.querySelector(`#gazetteers_offcanvas ${selector} .btn.active`);
    return (btn && btn.dataset[attr]) || 'all';
}

function applyGazetteerListFilter() {
    const offcanvas = document.getElementById('gazetteers_offcanvas');
    if (!offcanvas) return;
    const group = _activePill('.gazetteer-group-pill', 'gazGroupPill');
    const type = _activePill('.gazetteer-type-pill-filter', 'gazTypePill');
    const searchEl = offcanvas.querySelector('.gazetteer-search');
    const q = (searchEl ? searchEl.value : '').trim().toLowerCase();

    // "Mine" is its own status-grouped view: swap the standard list for the
    // My-Gazetteers list and hide the type/search controls (they don't apply).
    const mine = group === 'mine';
    const standardList = offcanvas.querySelector('.standard-gazetteers-list');
    const myList = offcanvas.querySelector('.my-gazetteers-list');
    const typePill = offcanvas.querySelector('.gazetteer-type-pill-filter');
    if (standardList) standardList.classList.toggle('d-none', mine);
    if (myList) myList.classList.toggle('d-none', !mine);
    if (typePill) typePill.classList.toggle('d-none', mine);
    if (searchEl) searchEl.classList.toggle('d-none', mine);
    if (mine) return;

    let anyVisible = false;
    offcanvas.querySelectorAll('.standard-gazetteers-list .gaz-entry').forEach((row) => {
        const rowGroup = row.dataset.gazGroup || '';
        const rowType = row.dataset.gazetteerType || 'standard';
        const nameEl = row.querySelector('.form-check-label');
        const name = (nameEl ? nameEl.textContent : '').toLowerCase();
        const hide =
            (group !== 'all' && rowGroup !== group) ||
            (type !== 'all' && rowType !== type) ||
            (q && !name.includes(q));
        row.classList.toggle('gaz-hidden', hide);
        if (!hide) anyVisible = true;
    });
    const empty = offcanvas.querySelector('.gazetteer-no-matches');
    if (empty) empty.classList.toggle('d-none', anyVisible);
}

function _wireGazPillGroup(selector, attr, storageKey) {
    const group = document.querySelector(`#gazetteers_offcanvas ${selector}`);
    if (!group) return;
    // Restore the persisted choice.
    let saved = null;
    try { saved = localStorage.getItem(storageKey); } catch (e) {}
    const buttons = Array.from(group.querySelectorAll('.btn'));
    // A "planned" (aria-disabled) pill is never a valid saved choice.
    if (saved && buttons.some(b => b.dataset[attr] === saved && b.getAttribute('aria-disabled') !== 'true')) {
        buttons.forEach(b => b.classList.toggle('active', b.dataset[attr] === saved));
    }
    buttons.forEach((btn) => {
        btn.addEventListener('click', () => {
            if (btn.getAttribute('aria-disabled') === 'true') return;   // planned, not built
            buttons.forEach(b => b.classList.toggle('active', b === btn));
            try { localStorage.setItem(storageKey, btn.dataset[attr]); } catch (e) {}
            applyGazetteerListFilter();
        });
    });
}

function initGazetteerListFilters() {
    _wireGazPillGroup('.gazetteer-group-pill', 'gazGroupPill', GAZ_GROUP_KEY);
    _wireGazPillGroup('.gazetteer-type-pill-filter', 'gazTypePill', GAZ_TYPE_KEY);
    const searchEl = document.querySelector('#gazetteers_offcanvas .gazetteer-search');
    if (searchEl) searchEl.addEventListener('input', () => applyGazetteerListFilter());
    applyGazetteerListFilter();
}

// Reflect the current Explore-mode gazetteer selection in the URL as
// ``?gazetteer=<ns>`` so the view is shareable/bookmarkable and survives a
// reload (a cold load of such a URL opens Places → Explore on that gazetteer;
// see the deep-link handler on init). replaceState avoids polluting history as
// the user tries different gazetteers.
function updateExploreUrl(ns) {
    try {
        const url = new URL(window.location.href);
        if (ns) url.searchParams.set('gazetteer', ns);
        else url.searchParams.delete('gazetteer');
        window.history.replaceState(null, '', url);
    } catch (e) { /* URL API unavailable */ }
}

// Snapshot of the Atlas view for the beta "Report a snag" form (beta-diag.js
// reads window.WHGAtlasContext when it opens the form), so a report says which
// mode / panel / query the tester was in, not just a URL that doesn't carry them.
window.WHGAtlasContext = function () {
    const gazOpen = !!document.querySelector('#gazetteers_offcanvas.show');
    const input = document.getElementById('atlas_search_input');
    const gazBody = document.querySelector('#gazetteers_offcanvas .offcanvas-body');
    return {
        mode: searchMode,
        panel: gazOpen ? 'gazetteers' : '',
        gmode: gazOpen && gazBody ? (gazBody.dataset.mode || 'filter') : '',
        gazetteer: exploreSelection || '',
        query: input ? (input.value || '').trim().slice(0, 120) : '',
        feature: gazOpen ? 'Atlas: Gazetteers panel' : 'Atlas',
    };
};

// ── Shareable per-place deep link (?place=<place_id>) ──
// A place popup/modal focus is reflected in the URL so a shared link reopens the
// same place; on a cold load the deep-link handler resolves it (popup for placed
// records, detail modal for geometry-less ones — see PlaceList.focusPlace).
function updatePlaceUrl(pid) {
    try {
        const url = new URL(window.location.href);
        if (pid) url.searchParams.set('place', pid);
        else url.searchParams.delete('place');
        window.history.replaceState(null, '', url);
    } catch (e) { /* URL API unavailable */ }
}

// Keep the current map zoom in the URL (?z=) so a shared/bookmarked link
// reconstructs the same zoom level. Tracked live on zoomend.
let pendingZoom = null;   // ?z from a cold load, applied once the view settles
function updateZoomUrl(z) {
    try {
        if (z == null || isNaN(z)) return;
        const url = new URL(window.location.href);
        url.searchParams.set('z', Number(z).toFixed(2));
        window.history.replaceState(null, '', url);
    } catch (e) { /* URL API unavailable */ }
}

// The gazetteer a place belongs to — the active Explore selection, else the
// namespace prefix of its id (so a link carries enough to reload the tileset).
function gazetteerForPid(pid) {
    if (exploreSelection) return exploreSelection;
    return (pid && pid.indexOf(':') > 0) ? pid.slice(0, pid.indexOf(':')) : null;
}

// ── Anonymous share analytics (Plausible custom event) ───────────────────────
// Cookieless, no user id, no place id — just how a share was performed and which
// gazetteer it came from, so we can tell whether the mobile share sheet is worth
// keeping (place#155 follow-up: Atlas mobile traffic is currently near zero).
// Only clipboard and share-sheet are counted here; emailed invitations already
// leave a server-side row (InvitationSendLog), and counting them again client-side
// would double them. Mirrors the MyD track() helper in reconciliation.js.
function trackShare(method, pid) {
    try {
        if (typeof window.plausible !== 'function') return;
        window.plausible('Atlas: share', {
            props: { method, gazetteer: gazetteerForPid(pid) || 'unknown' },
        });
    } catch (e) { /* analytics must never break the map */ }
}

// A clean, shareable URL for a place: origin + path + ?gazetteer=&place=.
function buildPlaceShareUrl(pid) {
    const url = new URL(window.location.origin + window.location.pathname);
    const gz = gazetteerForPid(pid);
    if (gz) url.searchParams.set('gazetteer', gz);
    url.searchParams.set('place', pid);
    // Preserve the current zoom so the shared view reconstructs it.
    if (heroMap.map) {
        try { url.searchParams.set('z', heroMap.map.getZoom().toFixed(2)); } catch (e) { /* */ }
    }
    return url.toString();
}

// Copy a place's shareable link to the clipboard, with a small confirmation.
function copyPlaceLink(pid) {
    if (!pid) return;
    const link = buildPlaceShareUrl(pid);
    const ok = () => { trackShare('copy', pid); showCopyToast('Link copied to clipboard'); };
    const fallback = () => { try { window.prompt('Copy this link:', link); } catch (e) { /* */ } };
    if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(link).then(ok).catch(fallback);
    } else {
        fallback();
    }
}

// Email a place's shareable link to someone (place#155). Opens the invitation
// dialog with the link pre-filled; the server re-validates it against the
// WHG-origin allowlist, so this is convenience, not trust.
function emailPlaceLink(pid) {
    if (!pid) return;
    const url = `/invite/?kind=view&url=${encodeURIComponent(buildPlaceShareUrl(pid))}`;
    if (typeof window.openWHGModal === 'function') window.openWHGModal(url);
    else window.location.href = url;   // modal bundle absent — fall back to the page
}

// Hand a place's link to the device's native share sheet — the "drop a pin and
// share it" gesture from phone map apps. SMS, WhatsApp, Signal and email all appear
// there, and the message is sent by the user's own device: WHG neither sends an SMS
// nor ever sees the recipient's number. Only wired up where canNativeShare() is true
// (touch devices); desktop keeps copy-to-clipboard.
function nativeSharePlace(pid, title) {
    if (!pid || typeof navigator.share !== 'function') return;
    const url = buildPlaceShareUrl(pid);
    const name = title || 'this place';
    navigator.share({
        title: `${name} — World Historical Gazetteer`,
        text: `${name} on the World Historical Gazetteer`,
        url,
    }).then(() => trackShare('sheet', pid)).catch((err) => {
        // AbortError just means the user dismissed the sheet — not a failure, and not
        // a share, so it isn't counted.
        if (err && err.name === 'AbortError') return;
        // Anything else (no compatible target, permission refused): fall back to the
        // behaviour they'd have got on desktop rather than leaving the tap dead.
        copyPlaceLink(pid);
    });
}

// Lightweight transient toast (bottom-centre) for copy confirmation.
function showCopyToast(msg) {
    let t = document.getElementById('atlas_copy_toast');
    if (!t) {
        t = document.createElement('div');
        t.id = 'atlas_copy_toast';
        t.className = 'atlas-copy-toast';
        document.body.appendChild(t);
    }
    t.textContent = msg;
    t.classList.add('show');
    clearTimeout(t._hideTimer);
    t._hideTimer = setTimeout(() => t.classList.remove('show'), 1800);
}

/* ── Mirror the active gazetteer selection into filterState ──
   Reference (authority) and Contributed (WHG) gazetteers are peers in one list,
   so every checked row is sent verbatim by its id (authority namespace, or
   ``whg:<pk>`` for a contributed dataset). */
function emitGazetteerSelection(mode) {
    const offcanvas = document.getElementById('gazetteers_offcanvas');
    if (!offcanvas) return;
    const composed = Array.from(
        offcanvas.querySelectorAll('.standard-gazetteers-list .authority-cb:checked')
    ).map(el => el.value);

    if (mode === 'filter') {
        filterSelections.clear();
        composed.forEach(v => filterSelections.add(v));
        // Leaving Explore for Filter: dismiss the Place List if it's on screen and
        // drop the shareable ?gazetteer= param.
        PlaceList.close();
        updateExploreUrl(null);
        updatePlaceUrl(null);
        showRegionLayer();           // its map layer goes with it
        setAtlasMapMode('places');   // no longer exploring — Places basemap
    } else {
        closeAreaPopup();
        const previous = exploreSelection;
        exploreSelection = composed[0] || null;
        if (previous && previous !== exploreSelection) heroMap.closePlacePopup();
        // Mirror the Explore selection onto the map: load the gazetteer's
        // tileset and remove any others. Specialist gazetteers (e.g. ``whg:892``)
        // resolve to their tileserver name (``whg-892``) inside setActiveSource.
        if (layerPalette && exploreSelection) {
            layerPalette.setActiveSource(exploreSelection);
            // Open the browsable Place List for the selected gazetteer alongside
            // the map tileset (place#125) — the friendly name comes from the
            // ticked authority row's label span (excludes the "core" badge).
            let label = exploreSelection;
            const el = offcanvas.querySelector(`.authority-cb[value="${exploreSelection.replace(/"/g, '\\"')}"]`);
            const item = el && el.closest('.authority-item');
            const nameEl = item && item.querySelector('.form-check-label');
            if (nameEl) label = nameEl.textContent.trim();
            else if (item) label = item.textContent.trim();
            PlaceList.open(exploreSelection, label);
            updatePlaceListTemporal();   // reflect an already-active Date Range
            updateExploreUrl(exploreSelection);
            // New gazetteer → clear any stale ?place (a deep-linked focus restores
            // it after the first page loads via PlaceList.focusPlace).
            updatePlaceUrl(null);
            setAtlasMapMode('explore');   // apply the basemap remembered for Explore
        } else {
            PlaceList.close();
            updateExploreUrl(null);
            updatePlaceUrl(null);
            setAtlasMapMode('places');
        }
    }
    filterState.set('authorities', composed);
}

/* ── Viewport constraint helpers ── */

// Show/hide the on-map edge-marker frame that signals Viewport mode is active.
function setViewportFrame(on) {
    const frame = document.getElementById('atlas_viewport_frame');
    if (frame) frame.classList.toggle('active', on);
}

function updateViewportButtonState(isGlobe) {
    const btn = document.getElementById('atlas_viewport_btn');
    if (!btn) return;
    if (isGlobe) {
        // Disable viewport in globe mode
        btn.disabled = true;
        btn.style.pointerEvents = 'none';
        if (useViewport) {
            useViewport = false;
            btn.classList.remove('active');
            setViewportFrame(false);
            // Restore boundaries when viewport is auto-disabled
            if (layerPalette) layerPalette.refreshBoundaries();
        }
    } else {
        btn.disabled = false;
        btn.style.pointerEvents = '';
    }
    updateViewportTooltip();
}

function updateViewportTooltip() {
    const btn = document.getElementById('atlas_viewport_btn');
    const wrap = document.getElementById('atlas_viewport_wrap');
    if (!btn || !wrap) return;
    let text;
    if (btn.disabled) {
        text = 'Switch to flat map projection to enable viewport constraint';
    } else if (btn.classList.contains('active')) {
        text = 'Viewport constraint active — search will be limited to the visible map area. Click to disable.';
    } else {
        text = 'Constrain search to the current map viewport (clears any selected areas)';
    }
    // Use data-bs-title (not `title`) so no native tooltip pops up beside the BS one.
    wrap.setAttribute('data-bs-title', text);
    wrap.removeAttribute('title');
    // Update Bootstrap tooltip if initialised on the wrapper
    try {
        const tt = window.bootstrap && window.bootstrap.Tooltip.getInstance(wrap);
        if (tt) tt.setContent({'.tooltip-inner': text});
    } catch (e) { /* */ }
}


/* ── Area search (Explorer mode) ── */

async function performAreaSearch() {
    const query = document.getElementById('atlas_search_input').value.trim();
    if (query.length < 2) {
        closeAreaDropdown();
        return;
    }

    const results = await areaRouter.search(query, {
        // Deliberately unfiltered by admin level: the level picker sets what the
        // map *draws*, and a name search that silently ignored regions at other
        // levels would be one more way for the Areas panel to look broken
        // (place#156). "phonetic" has no boundary equivalent — fall back to
        // contains.
        mode: searchMatchMode === 'phonetic' ? 'in' : searchMatchMode,
        namespace: layerPalette ? layerPalette.getNamespace() : 'osm',
    });

    // Selectable results first, then any notices (planned-source hint, beta
    // access, service failure) — keeps dropdown indices == result indices.
    const found = results.filter(r => !r._stub);
    const notices = results.filter(r => r._stub);
    if (notices.some(n => n._failure === 'unavailable')) setGatewayAvailable(false);
    // "No matching areas" only when nothing else explains the empty list — a
    // failed search or a source with no name search yet is not "no match".
    if (!found.length && !notices.length) {
        found.push({
            _stub: true,
            label: 'No matching areas found',
            sublabel: 'Try a different name or adjust your admin level',
        });
    }
    const items = found.concat(notices);

    areaSearchResults = items;
    areaDropdownIndex = -1;
    renderAreaDropdown(items);
}

function renderAreaDropdown(items) {
    // Remove existing dropdown
    closeAreaDropdown();

    const dropdown = document.createElement('div');
    dropdown.className = 'atlas-region-dropdown';

    dropdown.innerHTML = items.map((item, i) => `
        <div class="region-result ${item._stub ? 'region-result--stub' : ''}" data-index="${i}">
            <div class="region-result-label">${item.labelHtml || escapeHtml(item.label || '')}</div>
            ${item.sublabel ? `<div class="region-result-sublabel">${escapeHtml(item.sublabel)}</div>` : ''}
            ${item.source_type ? `<span class="badge bg-secondary" style="font-size:0.6rem">${escapeHtml(item.source || '')}</span>` : ''}
        </div>
    `).join('');

    // Mount directly beneath the search input box (not the whole floating panel,
    // which would drop it below the temporal control).
    const anchor = document.querySelector('#floating_search .search-input-group')
        || document.getElementById('floating_search');
    anchor.appendChild(dropdown);

    // Wire clicks
    dropdown.querySelectorAll('.region-result:not(.region-result--stub)').forEach(el => {
        el.addEventListener('mousedown', (e) => {
            e.preventDefault();
            selectAreaResult(parseInt(el.dataset.index));
        });
    });
}

function closeAreaDropdown() {
    document.querySelectorAll('.atlas-region-dropdown').forEach(el => el.remove());
    areaDropdownIndex = -1;
}

function handleAreaDropdownKeydown(e) {
    const items = document.querySelectorAll('.atlas-region-dropdown .region-result:not(.region-result--stub)');
    if (!items.length) return;

    if (e.key === 'ArrowDown') {
        e.preventDefault();
        areaDropdownIndex = Math.min(areaDropdownIndex + 1, items.length - 1);
        highlightAreaDropdown(items);
    } else if (e.key === 'ArrowUp') {
        e.preventDefault();
        areaDropdownIndex = Math.max(areaDropdownIndex - 1, 0);
        highlightAreaDropdown(items);
    } else if (e.key === 'Enter' && areaDropdownIndex >= 0) {
        e.preventDefault();
        selectAreaResult(areaDropdownIndex);
    } else if (e.key === 'Escape') {
        closeAreaDropdown();
    }
}

function highlightAreaDropdown(items) {
    items.forEach((el, i) => {
        el.classList.toggle('region-result--active', i === areaDropdownIndex);
    });
}

/* Zoom to approach a boundary search hit at.
   Two constraints have to hold at once: the OSM/OHM tilesets are built in
   bands (country from z0, state from z3, district from z5, local from z7) so
   the feature only exists above a certain zoom, and the Regions panel's
   auto-by-zoom tier has to land on the tier that draws that level — otherwise
   the region arrives invisible. These values satisfy both. */
function zoomForAdminLevel(level) {
    const n = parseInt(level, 10);
    if (!Number.isFinite(n)) return 5;
    if (n <= 1) return 2;
    if (n === 2) return 3;
    if (n <= 4) return 5;
    if (n <= 6) return 7;
    return 9;
}

function selectAreaResult(index) {
    const item = areaSearchResults[index];
    if (!item) return;

    document.getElementById('atlas_search_input').value = '';
    closeAreaDropdown();

    if (item.geometry) {
        addRegionSelection({
            id: item.id,
            label: item.label,
            namespace: item.namespace || 'osm',
            boundary: item.boundary,
            geometry: item.geometry,
        });
        return;
    }

    // Boundary hit from the index: it has a point but no polygon, so fly to it
    // at a zoom where its tiles carry it and then pick the feature up by
    // place_id. Previously the result could only ever recentre the map and the
    // user had to find and click the polygon themselves (place#156).
    if (item._fromIndex && item.place_id && item.repr_point) {
        resolveBoundaryFromTiles(item);
        return;
    }

    if (item.bounds) {
        const [west, south, east, north] = item.bounds;
        try {
            heroMap.map.fitBounds([[west, south], [east, north]], { padding: 40, maxZoom: 8 });
        } catch (e) { /* */ }
    }
}

/**
 * Turn a boundary search hit into a region selection.
 *
 * First choice is the authoritative polygon from /atlas/geometry/, which needs
 * no tiles at all. Failing that (the gateway is down, has not yet got the
 * route, or withholds the source), fall back to the tiles: the map has to be
 * at the hit's own zoom band before its feature exists in them, and the tiles
 * then have to arrive, so this waits for the map to settle before looking. If
 * the feature still is not there — a level the tileset drops at this zoom,
 * say — the map is left framed on it and the user is told to click, which is
 * the old behaviour rather than a silent failure.
 */
async function resolveBoundaryFromTiles(item) {
    const source = item.namespace || 'osm';
    const zoom = zoomForAdminLevel(item.boundary);
    // Put the level picker on the tier that draws this region, or the polygon
    // would be neither visible nor clickable when we get there.
    if (layerPalette) layerPalette.setActiveSource(source);

    // Fly first, then ask: the map must move the moment the result is picked,
    // not after a gateway round trip. The exact polygon re-fits the view when
    // it arrives; otherwise the tiles at this zoom are what we pick from.
    try {
        heroMap.map.flyTo({ center: item.repr_point, zoom, duration: 900 });
    } catch (e) {
        return;
    }
    const exact = await fetchExactGeometry(item.place_id);
    if (exact) {
        // Same id the map-click path builds, so a click on the same region
        // afterwards is recognised as already selected.
        addRegionSelection({
            id: `boundary:${source}:${item.place_id}`,
            label: item.label,
            namespace: source,
            place_id: item.place_id,
            boundary: item.boundary,
            geometry: exact.geometry,
            exact: true,
        });
        return;
    }

    const onIdle = () => {
        if (heroMap.selectBoundaryByPlaceId(source, item.place_id)) return;
        showCopyToast(`Showing ${item.label} — click its outline to use it as an area filter.`);
    };
    // The flight (and its tiles) may already have settled while we waited on
    // the gateway, in which case `idle` has been and gone.
    let settled = false;
    try { settled = !heroMap.map.isMoving() && heroMap.map.areTilesLoaded(); } catch (e) { /* */ }
    if (settled) onIdle();
    else heroMap.map.once('idle', onIdle);
}

/* ── Exact region geometry (indexing plan §5.3) ──
   A selected boundary used to become a search constraint by unioning its tile
   fragments in the browser (place#156). Only fragments in loaded tiles are
   found, so a region larger than the viewport was silently truncated, and the
   outline was the current zoom's simplification. /atlas/geometry/ serves the
   geom store's polygon; the fragment union stays as the fallback so the Atlas
   works before the gateway gains the route and whenever it cannot answer. */

/**
 * The authoritative geometry for a place, or null when it cannot be had.
 * Never throws and never notifies: a fallback to the tiles is not a failure
 * the user needs to hear about (the reason is logged to the console).
 *
 * @param {string} placeId — e.g. ``osm:r62149``
 * @returns {Promise<Object|null>} the /atlas/geometry/ body, or null
 */
async function fetchExactGeometry(placeId) {
    if (!placeId) return null;
    const { kind, status, data } = await fetchJSON(
        '/atlas/geometry/?id=' + encodeURIComponent(placeId), { timeoutMs: 20000 });
    if (kind === 'ok' && data && data.geometry) return data;
    const why = (data && (data.error || data.failure)) || kind;
    console.debug(`Atlas: exact geometry not available for ${placeId} (${status || kind}: ${why}); using tile fragments`);
    return null;
}

/**
 * Replace a selected region's tile-fragment geometry with the exact polygon,
 * once it arrives. No-op if the region was dismissed meanwhile. The overlay,
 * the search constraint and the gazetteer coverage filter all read
 * ``selectedRegions``, so one swap updates all three. The map stays where the
 * user clicked it, even if the region reaches beyond the view (place#407).
 */
function upgradeRegionGeometry(regionId, placeId) {
    if (!placeId) return;
    const current = selectedRegions.find(r => r.id === regionId);
    if (!current || current.exact) return;   // not selected, or already exact
    fetchExactGeometry(placeId).then((data) => {
        if (!data) return;
        const region = selectedRegions.find(r => r.id === regionId);
        if (!region || region.exact) return;
        region.geometry = data.geometry;
        region.place_id = region.place_id || placeId;
        region.exact = true;
        renderSelectionChips();   // also re-applies the coverage filter
        updateSelectionOverlay();
        // A search already run against the fragments answered a different
        // question; re-ask it with the real constraint (as the temporal
        // re-query does), keeping the user's facet and θ choices.
        if (gatewayData) initiateToponymSearch({ preserveFacets: true });
    });
}

/* ── Region selections ── */

function addRegionSelection(item, { fit = true } = {}) {
    if (selectedRegions.some(r => r.id === item.id)) return;
    selectedRegions.push(item);

    // Update overlay on map
    updateSelectionOverlay();
    if (fit && item.geometry) {
        heroMap.fitTo({ type: 'Feature', geometry: item.geometry, properties: {} });
    }

    renderSelectionChips();
}

function removeRegionSelection(id) {
    selectedRegions = selectedRegions.filter(r => r.id !== id);
    // The clicked boundary stays highlighted in the tiles unless told otherwise;
    // areas still selected are drawn by the overlay.
    heroMap.clearBoundarySelection();
    if (selectedRegions.length === 0) {
        heroMap.clearOverlay();
    } else {
        updateSelectionOverlay();
    }
    renderSelectionChips();
    // Removing the last area clears the place results that were searched within
    // it (testing docs N1; place#359). Dropping one of several areas leaves them:
    // they would still be partly valid. An in-flight search is cancelled so it
    // cannot repopulate the panel.
    if (selectedRegions.length === 0 && (gatewayData || clusterFC
        || document.getElementById('atlas_search_results').childElementCount > 0)) {
        if (gatewaySearchCtrl) { gatewaySearchCtrl.abort(); gatewaySearchCtrl = null; }
        try { heroMap.closePlacePopup(); } catch (e) { /* map not ready */ }
        clusterFC = null;
        clusterPidToIndex = null;
        hideResultsPanel();
    }
}

function updateSelectionOverlay() {
    const features = selectedRegions
        .filter(r => r.geometry)
        .map(r => ({
            type: 'Feature',
            geometry: r.geometry,
            properties: { id: r.id, label: r.label },
        }));
    if (features.length > 0) {
        heroMap.setOverlay({ type: 'FeatureCollection', features });
    } else {
        heroMap.clearOverlay();
    }
}

/** Where a boundary comes from: the source (linked), its rights holder and its
 *  licence badge, all from that gazetteer's row in the Gazetteers panel. */
function areaSourceHtml(ns) {
    const info = licenceInfoFor(ns) || {};
    const name = escapeHtml(nsLabel(ns));
    const link = /^https?:\/\//i.test(info.sourceUrl || '')
        ? `<a class="area-source-name" href="${escapeHtml(info.sourceUrl)}" target="_blank" rel="noopener noreferrer">${name}</a>`
        : `<span class="area-source-name">${name}</span>`;
    return `<span class="area-source" data-source="${escapeHtml(ns)}">${link}`
        + (info.rights ? ` <span class="area-source-rights">· Rights: ${escapeHtml(info.rights)}</span>` : '')
        + ` ${info.badge || '<span class="area-source-rights">No licence recorded in WHG.</span>'}</span>`;
}

/* ── Area popup (Places mode, place#408) ──
   One at a time: a click on another area re-targets it, a click on the same area
   or on none closes it, and closing it drops the highlight. */
let areaPopup = null;
let areaPopupItem = null;

function closeAreaPopup() {
    if (areaPopup && areaPopup.isOpen()) areaPopup.remove();   // 'close' clears the highlight
}

function toggleAreaPopup(item, lngLat) {
    const open = areaPopup && areaPopup.isOpen();
    if (open && areaPopupItem && areaPopupItem.id === item.id) { closeAreaPopup(); return; }
    try { heroMap.closePlacePopup(); } catch (e) { /* map not ready */ }
    if (!areaPopup) {
        areaPopup = new whg_maplibre.Popup({
            closeButton: true, closeOnClick: false, focusAfterOpen: false,
            maxWidth: '320px', className: 'whg-area-popup',
        });
        areaPopup.on('close', () => { areaPopupItem = null; heroMap.clearBoundarySelection(); });
    }
    areaPopupItem = item;
    areaPopup.setLngLat(lngLat).setHTML(areaPopupHtml(item));
    // addTo on an open popup removes it first, which would clear the new highlight.
    if (!open) areaPopup.addTo(heroMap.map);
    const el = areaPopup.getElement();
    if (!el) return;
    showAreaPopupSize(item, el);
    el.querySelectorAll('[data-area-action]').forEach(btn => btn.addEventListener('click', () => {
        const action = btn.dataset.areaAction;
        closeAreaPopup();
        if (action === 'remove') { removeRegionSelection(item.id); return; }
        if (action === 'only') selectedRegions = [];
        addRegionSelection(item, { fit: false });   // clicked on the map (place#407)
        upgradeRegionGeometry(item.id, item.place_id);
        if (gatewayData) initiateToponymSearch({ preserveFacets: true });
    }));
}

/* Measured from the exact polygon only: the tile fragments under a click are
   whatever happens to be loaded, and would understate the area (place#277). */
async function showAreaPopupSize(item, el) {
    if (!item.place_id || !window.turf) return;
    const exact = await fetchExactGeometry(item.place_id);
    const out = el.querySelector('[data-area-size]');
    if (!exact || !exact.geometry || !out || areaPopupItem !== item) return;
    const size = formatArea(window.turf.area({ type: 'Feature', geometry: exact.geometry, properties: {} }) / 1e6);
    if (size) out.textContent = size.charAt(0).toUpperCase() + size.slice(1);
}

function areaPopupHtml(item) {
    const kind = describeBoundary(item.boundary);
    // Tiles use -9999 / 9999 for an unknown end. Only a dated start is worth
    // stating: it is what tells one version of a boundary from another.
    const start = Number(item.start);
    const end = Number(item.end);
    let dates = '';
    if (item.start != null && Number.isFinite(start) && start > -9999) {
        dates = Number.isFinite(end) && end < 9999 ? formatYearWindow(start, end) : `from ${formatYear(start)}`;
    }
    const about = [kind, dates].filter(Boolean).join(' · ');
    const recordUrl = sourceRecordUrl(item.place_id);
    const selected = selectedRegions.some(r => r.id === item.id);
    const button = (action, text, cls) =>
        `<button type="button" class="btn btn-sm ${cls}" data-area-action="${action}">${text}</button>`;
    let actions;
    if (selected) {
        actions = '<p class="area-popup-note">Place searches are limited to this area.</p>'
            + button('remove', 'Remove this area', 'btn-outline-secondary');
    } else {
        actions = button('only', 'Search inside this area', 'btn-primary')
            + (selectedRegions.length ? button('add', 'Add to selected areas', 'btn-outline-secondary') : '');
    }
    return `<div class="area-popup">
        <div class="area-popup-title">${escapeHtml(item.label)}</div>
        ${about ? `<div class="area-popup-about">${escapeHtml(about)}</div>` : ''}
        <div class="area-popup-about" data-area-size aria-live="polite"></div>
        <div class="area-popup-source">Boundary source: ${areaSourceHtml(item.namespace)}
            ${recordUrl ? `<a class="area-popup-record" href="${escapeHtml(recordUrl)}" target="_blank" rel="noopener noreferrer">View this boundary at source</a>` : ''}
        </div>
        <div class="area-popup-actions">${actions}</div>
    </div>`;
}

function renderSelectionChips() {
    updateGazetteerAreaSwitch();   // keep the coverage "Area" switch in sync with the selection
    applyGazetteerCoverageFilter(); // re-filter the gazetteer list if the Area switch is on
    if (searchMode !== 'areas') {
        document.getElementById('atlas_search_input').placeholder = buildPlacesPlaceholder();
    }
    const container = document.getElementById('selection_chips');
    if (selectedRegions.length === 0) {
        container.innerHTML = '';
        return;
    }
    const sources = [...new Set(selectedRegions.map(r => r.namespace).filter(Boolean))];
    const recordLink = (item) => {
        const url = sourceRecordUrl(item.place_id);
        const text = `View this boundary at ${nsLabel(item.namespace)}`;
        return url ? `<a class="filter-chip-source" href="${escapeHtml(url)}" target="_blank" rel="noopener noreferrer"
               aria-label="${escapeHtml(text)}" title="${escapeHtml(text)}"><i class="fas fa-arrow-up-right-from-square"></i></a>` : '';
    };
    container.innerHTML = selectedRegions.map(item => `
        <span class="filter-chip" data-region-id="${escapeHtml(item.id)}">
            <i class="fas fa-vector-square me-1"></i>
            ${escapeHtml(item.label)}
            ${recordLink(item)}
            <button type="button" class="filter-chip-dismiss" aria-label="Remove" data-dismiss-id="${escapeHtml(item.id)}">
                <i class="fas fa-times"></i>
            </button>
        </span>
    `).join(' ')
        + (selectedRegions.length > 1
            ? '<button type="button" class="filter-chip-clear">Clear all areas</button>' : '')
        + `<span class="area-source-line">Boundary source: ${sources.map(areaSourceHtml).join(' ')}</span>`
        + (searchMode === 'areas'
            ? '<span class="filter-chip-hint">Click other areas to add them, or a selected area again to remove it. Switch to Places to search inside.</span>'
            : '');
    const clearAllBtn = container.querySelector('.filter-chip-clear');
    if (clearAllBtn) {
        clearAllBtn.addEventListener('click', () => selectedRegions.map(r => r.id).forEach(removeRegionSelection));
    }

    container.querySelectorAll('.filter-chip-dismiss').forEach(btn => {
        btn.addEventListener('click', () => removeRegionSelection(btn.dataset.dismissId));
    });
}

/* ── Gateway availability banner ──
   Shows a prominent notice when the CRC gateway (the Pitt CRC VM / search
   service) is unreachable, so the limited functionality is obvious. Driven
   proactively by /atlas/status/ on load and reactively by any gateway response
   carrying ``gateway:false``. Once the user dismisses it, it stays hidden until
   the gateway recovers, so a flaky session doesn't nag. */
let gatewayBannerDismissed = false;
function setGatewayAvailable(up) {
    const banner = document.getElementById('atlas_gateway_banner');
    if (!banner) return;
    if (up) {
        gatewayBannerDismissed = false;   // recovered — re-arm a future warning
        banner.hidden = true;
    } else if (!gatewayBannerDismissed) {
        banner.hidden = false;
    }
}

/* ── Toponym search ── */

function initiateToponymSearch(opts = {}) {
    if (searchDisabled) return;
    // A fresh query clears the AAT type-facet selection; a facet toggle
    // (preserveFacets) re-searches with the same query + updated facet filter.
    // A fresh query also re-enables θ auto-fit; a preserved re-search (facets /
    // temporal) keeps the user's manual θ if they set one.
    if (!opts.preserveFacets) {
        selectedAatTypes = []; selectedTypes = []; thetaUserSet = false; thetaNeedsFit = true;
    }
    const input = document.getElementById('atlas_search_input');
    const qstr = input.value.trim();

    if (!qstr && !(typeTree && typeTree.selectionCount() > 0) && !selectedAatTypes.length) {
        console.log('Atlas: need a search term or type filter');
        return;
    }

    // Starting a search leaves Explore browsing behind — dismiss any open
    // gazetteer place popup so it doesn't linger over the new results.
    try { heroMap.closePlacePopup(); } catch (e) { /* map not ready */ }
    closeAreaPopup();

    const options = gatherToponymOptions(qstr);
    console.log('Atlas: initiating toponym search', options);

    showResultsPanel();
    // A fresh search returns focus to the results view — otherwise an open
    // Gazetteers/Categories/Regions panel would obscure the new results.
    showResultsView();
    const resultsDiv = document.getElementById('atlas_search_results');
    resultsDiv.innerHTML = '<div class="p-3 text-center"><i class="fas fa-spinner fa-spin"></i> Searching…</div>';

    // One search path (place#371): the CRC gateway, via /atlas/search/. A viewer
    // who may not use it is told so; the old /search/index/ fallback answered
    // every Atlas search with "no results".
    if (!canUseAtlas()) {
        resultsDiv.innerHTML = `<div class="p-3 text-body">${failureHtml('beta', 'Search')}</div>`;
        return;
    }
    if (!opts.preserveFacets) frameNextAnswer = true;
    initiateGatewaySearch(options);
}

// ── BETA: gateway-routed clustered search ───────────────────────────────────
// The gateway ships the clustering fuel (edges[], per-hit fields,
// clustering_params); clustering.js clusters it in the browser and we show
// cluster cards. The θ slider re-clusters the cached response live (no refetch).
let gatewayData = null;            // cached last gateway response
let clusterThetaOverride = ATLAS_DEFAULT_THETA;   // θ slider value (seeded to the Atlas default)
let thetaUserSet = false;          // true once the user drags θ → stop auto-seeding until a fresh query
let thetaAutoFitted = false;       // whether the current θ was auto-fitted to the result set
let thetaNeedsFit = true;          // re-fit θ only on a FRESH query; preserve it across reloads of a result set
let weightOverrides = {};          // per-facet weight slider overrides (merged over params.weights)
const ATLAS_DEFAULT_NS_PENALTY = ATLAS_DEFAULT_CLUSTERING.same_ns_penalty;  // clustering.js DEFAULT_PARAMS.same_ns_penalty
let sameNsPenaltyOverride = ATLAS_DEFAULT_NS_PENALTY; // same-gazetteer repulsion strength (slider)
let clusterFC = null;              // last plotted FeatureCollection (feature.id = hit index)
let clusterPidToIndex = null;      // place_id → feature/hit index (for panel↔map sync)
let lastClusters = [];             // last clusterHits() clusters (for the portal's live context)

// The camera moves only for a new answer, never for a re-clustering of the same
// one (place#378, #380): a fresh query frames its results; a re-search (facet,
// date window, match type) moves only if nothing it returned is on screen.
let frameNextAnswer = false;
let framedData = null;             // the gatewayData the camera last considered

// Results spread wider than this cannot usefully be shown whole (their middle is
// open ocean, or another continent), so one cluster is framed (place#379).
const FRAME_MAX_LNG_SPAN = 90;
const FRAME_MAX_LAT_SPAN = 60;
const FRAME_NEIGHBOURHOOD_KM = 200;

/** A cluster's first plotted-point member, as [lon, lat]. */
function clusterPoint(cluster) {
    return (cluster.members.find(m => Array.isArray(m.repr_point)) || {}).repr_point;
}

/** The cluster to show when the results cannot all be shown: the one attested by
 *  most sources, and among equals the one with most results around it. Not the
 *  one with most records, which a river mapped as many segments would win. */
function mainCluster(clusters) {
    const points = clusters.flatMap(c => c.members).map(m => m.repr_point).filter(Array.isArray);
    const rank = c => {
        const p = clusterPoint(c);
        return [
            new Set(c.members.map(m => m.namespace)).size,
            points.filter(q => haversineKm(p[1], p[0], q[1], q[0]) <= FRAME_NEIGHBOURHOOD_KM).length,
        ];
    };
    return clusters.filter(clusterPoint)
        .map(c => ({ c, r: rank(c) }))
        .sort((x, y) => (y.r[0] - x.r[0]) || (y.r[1] - x.r[1]))
        .map(x => x.c)[0];
}

function frameResults(fc, clusters) {
    if (!fc.features.length || framedData === gatewayData) return;
    framedData = gatewayData;
    const fresh = frameNextAnswer;
    frameNextAnswer = false;
    // A search confined to the view must not move it: the next one reads it.
    if (useViewport && !heroMap.isGlobeMode()) return;
    if (!fresh) {
        const view = heroMap.map.getBounds();
        const onScreen = fc.features.some(f => {
            const b = bbox(f);
            return view.contains([(b[0] + b[2]) / 2, (b[1] + b[3]) / 2]);
        });
        if (onScreen) return;
    }
    let box = bbox(fc);
    const confined = selectedRegions.some(r => r.geometry);
    const wide = box[2] - box[0] > FRAME_MAX_LNG_SPAN || box[3] - box[1] > FRAME_MAX_LAT_SPAN;
    const main = wide && !confined && mainCluster(clusters);
    if (main) {
        const ids = new Set(main.memberIds);
        const features = fc.features.filter(f => ids.has(f.properties.pid));
        if (features.length) box = bbox({ type: 'FeatureCollection', features });
    }
    heroMap.frame(box, 9); // numeric maxZoom; avoid street-level on a tight result set
}

// Cards with the same name close by sit together, directly under the largest of
// them, so a small second card is not lost far down the list (place#377). Order
// only: nothing is merged.
const NAMESAKE_NEARBY_KM = 25;

function groupNamesakes(clusters) {
    const name = c => String((c.members[0] || {}).title || '').split(',')[0].trim().toLocaleLowerCase();
    const rest = clusters.slice();
    const ordered = [];
    while (rest.length) {
        const lead = rest.shift();
        ordered.push(lead);
        const key = name(lead);
        const p = clusterPoint(lead);
        if (!key || !p) continue;
        for (let i = 0; i < rest.length;) {
            const q = clusterPoint(rest[i]);
            if (q && name(rest[i]) === key && haversineKm(p[1], p[0], q[1], q[0]) <= NAMESAKE_NEARBY_KM) {
                ordered.push(...rest.splice(i, 1));
            } else {
                i += 1;
            }
        }
    }
    return ordered;
}
const CLUSTER_COLLAPSIBLE_AT = 5;  // cluster cards with this many members or more get a fold toggle (place#363)
const CLUSTER_COLLAPSE_AT = 10;    // ...and start folded from this many members
const clusterCollapseState = new Map(); // card key (first member's pid) → user's folded? choice
let selectedAatTypes = [];         // AAT concept ids selected in the type facet (hierarchical filter)
let selectedTypes = [];            // custom (non-AAT) source type identifiers selected in the facet (place#122)

// Render the result-driven AAT type facet from the gateway's facets.aat_types
// ([{aat_id,label,count}]). Clicking a chip toggles a hierarchical aat_types
// filter and re-runs the search (preserving the query + facet selection).
function renderTypeFacets(facets) {
    const el = document.getElementById('atlas_type_facets');
    if (!el) return;
    const types = (facets && facets.aat_types) || [];
    // Custom (non-AAT) source types, from the gateway's dedicated facet (place#122).
    const customTypes = (facets && facets.custom_types) || [];
    const anySelected = selectedAatTypes.length || selectedTypes.length;
    if (!types.length && !customTypes.length && !anySelected) { el.style.display = 'none'; el.innerHTML = ''; return; }
    el.style.display = '';
    let h = '<span class="type-facets-label">Types:</span>';
    types.forEach(t => {
        const sel = selectedAatTypes.includes(t.aat_id);
        h += `<button class="type-facet-chip${sel ? ' selected' : ''}" data-aat-id="${t.aat_id}" `
            + `title="${escapeHtml(t.label || '')} (aat:${t.aat_id})${sel ? ' — selected' : ''}">`
            + `${escapeHtml(t.label || String(t.aat_id))} <span class="type-facet-count">${t.count}</span></button>`;
    });
    // Custom source types — a distinct chip style, filtered via the exact-source
    // `types` identifier rather than the hierarchical AAT path.
    customTypes.forEach(t => {
        const sel = selectedTypes.includes(t.identifier);
        const label = t.label || t.identifier;
        h += `<button class="type-facet-chip type-facet-chip-custom${sel ? ' selected' : ''}" data-type-id="${escapeHtml(t.identifier)}" `
            + `title="Custom type ${escapeHtml(t.identifier)}${sel ? ' — selected' : ''}">`
            + `${escapeHtml(label)} <span class="type-facet-count">${t.count}</span></button>`;
    });
    // A "clear" affordance for any selected types not present in the current facet list.
    if (anySelected) {
        h += `<button class="type-facet-clear" title="Clear type filter"><i class="fas fa-times"></i> clear</button>`;
    }
    el.innerHTML = h;
}

// ── Dynamic Atlas portal ────────────────────────────────────────────────────
// Resolve one place on demand (/atlas/place/) and show it with its LIVE cluster
// context (the other members of its current client-side cluster) — no fixed
// cluster_id, so it reflects the current θ/weights.
function findClusterFor(pid) {
    return (lastClusters || []).find(c => c.memberIds && c.memberIds.includes(pid));
}

function openAtlasPortal(pid) {
    if (!pid) return;
    updatePlaceUrl(pid);
    if (clusterPidToIndex && clusterPidToIndex.has(pid)) {
        highlightHits([clusterPidToIndex.get(pid)], { fit: true });
    }
    const body = document.getElementById('atlas_portal_body');
    document.getElementById('atlas_portal_title').textContent = 'Place';
    body.innerHTML = '<div class="p-3 text-center"><i class="fas fa-spinner fa-spin"></i> Loading…</div>';
    window.bootstrap.Modal.getOrCreateInstance(document.getElementById('atlas_portal_modal')).show();
    fetchJSON('/atlas/place/?id=' + encodeURIComponent(pid), { timeoutMs: 30000 }).then(({ kind, data }) => {
        if (kind === 'ok' && data) { renderPortal(data, pid); return; }
        // 404 now means the gateway ANSWERED and has no such place; a timeout or
        // outage is 504/503 (or a client timeout / network failure) and must not
        // read as "not found" (place#272).
        if (kind === 'withheld') {
            // 451 (place#269): indexed and searchable, but its terms forbid WHG
            // re-serving the record. Say whose it is and where to get it.
            const src = (data && data.source) || {};
            let h = `<div class="p-3 text-body"><p><i class="fas fa-lock"></i> ${escapeHtml((data && data.detail) || 'This source does not permit WHG to redistribute its records.')}</p>`;
            if (src.source_url) h += `<p><a href="${escapeHtml(src.source_url)}" target="_blank" rel="noopener">Go to ${escapeHtml(src.name || 'the source')}</a></p>`;
            body.innerHTML = h + '</div>';
            return;
        }
        if (kind === 'unavailable') setGatewayAvailable(false);
        const cls = (kind === 'beta') ? 'text-body' : 'text-danger';
        body.innerHTML = `<div class="p-3 ${cls}">${failureHtml(kind, 'This place')}</div>`;
    });
}

// The details panel's source line, licence and "how to cite". A contributed record
// carries `credit` (licensing.credit: the same builder as the Gazetteers panel and
// the Record page); its people are the dataset's CREATORS, never a rights holder.
// A reference record carries the registry's attribution: rights holder, licence
// deed and the source's own citation, verbatim (place#139).
function licenceLinkHtml(spdx, label, url) {
    const text = escapeHtml(spdx || label || '');
    if (!text) return '';
    const title = label && label !== spdx ? ` title="${escapeHtml(label)}"` : '';
    return url
        ? `<a class="portal-license" href="${escapeHtml(url)}" target="_blank" rel="noopener noreferrer license"${title}>${text}</a>`
        : `<span class="portal-license"${title}>${text}</span>`;
}

function portalCiteHtml(citation) {
    if (!citation) return '';
    return `<details class="portal-cite small mb-2"><summary>How to cite</summary>`
        + `<p class="portal-cite-text mb-1">${escapeHtml(citation)}</p>`
        + `<button type="button" class="btn btn-sm btn-outline-secondary portal-cite-copy" data-citation="${escapeHtml(citation)}">`
        + `<i class="fas fa-copy me-1"></i>Copy citation</button></details>`;
}

function portalSourceHtml(place, pid) {
    const credit = place.credit;
    const attr = place.attribution || {};
    let h = '';
    if (credit) {
        const name = credit.page_url
            ? `<a href="${escapeHtml(credit.page_url)}" target="_blank" rel="noopener">${escapeHtml(credit.title || '')}</a>`
            : escapeHtml(credit.title || '');
        h += `<p class="portal-source mb-1"><strong>Source:</strong> ${name}`
            + ` <span class="text-muted small">${escapeHtml(pid)}</span></p>`;
        const people = (credit.creators || []).map(p => escapeHtml(p.name)).filter(Boolean);
        if (people.length) {
            h += `<p class="portal-source mb-1"><strong>Creator${people.length > 1 ? 's' : ''}:</strong> ${people.join('; ')}</p>`;
        }
        const lic = credit.licence;
        h += `<p class="portal-source mb-1"><strong>Licence:</strong> `
            + (lic ? licenceLinkHtml(lic.spdx_id, lic.label, lic.url)
                   : `<span class="portal-license-none">${escapeHtml(credit.licence_note || '')}</span>`)
            + `</p>`;
        h += portalCiteHtml(credit.citation);
        return h;
    }
    h += `<p class="portal-source mb-1"><strong>Source:</strong> ${escapeHtml(attr.name || place.namespace || '')}`;
    if (attr.rights_holder) h += ` — © ${escapeHtml(attr.rights_holder)}`;
    const deed = attr.license_url || attr.license__url || '';
    if (attr.license__spdx_id) h += ` (${licenceLinkHtml(attr.license__spdx_id, attr.license__label, deed)})`;
    h += ` <span class="text-muted small">${escapeHtml(pid)}</span></p>`;
    h += portalCiteHtml(attr.citation_text || '');
    return h;
}

function renderPortal(place, pid) {
    document.getElementById('atlas_portal_title').textContent = place.title || pid;
    let h = portalSourceHtml(place, pid);
    // A contributed record has a beta Record page (place#325 Stage 2); the
    // server says where when the row can be found.
    if (place.record_url && String(place.record_url).startsWith('/atlas/')) {
        h += `<p class="portal-record-link"><a href="${escapeHtml(place.record_url)}" target="_blank" rel="noopener">`
            + `<i class="fas fa-file-lines me-1"></i>Open the record page</a></p>`;
    }
    // place#350: an adopted or hand-placed location says where it came from.
    h += renderLocationProvenance(place);

    const names = (place.names || []).map(n => escapeHtml(n.label || n.toponym)).filter(Boolean);
    if (names.length) h += `<p><strong>Names:</strong> ${names.join(', ')}</p>`;
    const types = (place.types || []).map(t => escapeHtml(t.label || t.sourceLabel || t.identifier)).filter(Boolean);
    if (types.length) h += `<p><strong>Types:</strong> ${types.join(', ')}</p>`;
    if ((place.ccodes || []).length) h += `<p><strong>Countries:</strong> ${place.ccodes.map(escapeHtml).join(', ')}</p>`;
    const ts = place.timespans || [];
    if (ts.length) {
        h += `<p><strong>Chronology:</strong> ${ts.map(s => `${s.start ?? s[0] ?? '?'}–${s.end ?? s[1] ?? '?'}`).join(', ')}</p>`;
    }
    const links = place.links || [];
    if (links.length) {
        h += `<p class="mb-1"><strong>Links:</strong></p><ul class="portal-links">`;
        links.forEach(l => {
            const id = l.identifier || l.uri || '';
            // The server gives `href` only where the identifier has a web address.
            const name = l.href
                ? `<a href="${escapeHtml(l.href)}" target="_blank" rel="noopener noreferrer">${escapeHtml(id)}</a>`
                : escapeHtml(id);
            h += `<li><span class="text-muted">${escapeHtml(l.type || 'seeAlso')}:</span> ${name}</li>`;
        });
        h += `</ul>`;
    }

    // Live cluster context (dynamic — reflects current θ/weights, no stored id).
    const cl = findClusterFor(pid);
    const others = cl ? cl.members.filter(m => m.place_id !== pid) : [];
    if (others.length) {
        h += `<hr><p class="portal-cluster-note"><i class="fas fa-layer-group me-1"></i>`
            + `<strong>Currently grouped with ${others.length} other place${others.length !== 1 ? 's' : ''}</strong> `
            + `in your search — the live grouping at the current merge settings:</p><ul class="portal-cluster-members">`;
        others.forEach(m => {
            h += `<li><a href="#" class="atlas-portal-open" data-portal-pid="${escapeHtml(m.place_id)}">`
                + `${escapeHtml(m.title || m.place_id)}</a> <span class="text-muted small">${escapeHtml(m.namespace || '')}</span></li>`;
        });
        h += `</ul>`;
    } else {
        h += `<hr><p class="text-muted small">Not grouped with any other place at the current merge settings.</p>`;
    }
    // Per-place actions (Link) — same control as the map popup, for records
    // that lack geometry and so open in this overlay instead of a popup.
    const attest = renderAttestControl(pid, place.title || pid);
    if (attest) h += `<div class="portal-actions mt-2 pt-2 border-top">${attest}</div>`;
    const portalBody = document.getElementById('atlas_portal_body');
    portalBody.innerHTML = h;
    portalBody.querySelectorAll('.portal-cite-copy').forEach(btn => btn.addEventListener('click', () => {
        try { navigator.clipboard.writeText(btn.dataset.citation || ''); } catch (e) { /* no clipboard */ }
        showCopyToast('Citation copied to clipboard.');
    }));
    // Advisory tooltips (e.g. the disabled-anon Attest explanation) need their own
    // instance so they survive the "Show control tooltips" opt-out.
    try {
        const bs = window.bootstrap;
        if (bs && bs.Tooltip) {
            document.querySelectorAll('#atlas_portal_body [data-bs-custom-class~="tt-advisory"]')
                .forEach(el => bs.Tooltip.getOrCreateInstance(el, { trigger: 'hover' }));
        }
    } catch (e) { /* bootstrap not ready — delegated tooltip still applies */ }
}

// Fallback weights when the gateway ships no clustering_params (mirrors
// clustering.js DEFAULT_PARAMS / indexing clustering_params.json).
const DEFAULT_CLUSTER_WEIGHTS = ATLAS_DEFAULT_CLUSTERING.weights;

// Seed the θ + weight sliders from the shipped clustering_params (called once
// per search, before the user starts tuning). Resets any prior overrides.
function seedClusterControls(clusteringParams) {
    weightOverrides = {};
    const wts = Object.assign({}, DEFAULT_CLUSTER_WEIGHTS, (clusteringParams && clusteringParams.weights) || {});
    // θ: auto-fit a best-guess disambiguating value to THIS result set (the
    // natural valley in the pair-score distribution), unless the user has taken
    // manual control. Falls back to the Atlas default on small/degenerate sets.
    // Auto-fit θ only on a fresh query; a reload of the same result set (facet
    // toggle, temporal re-search) keeps the current θ. Manual θ always kept.
    if (!thetaUserSet && thetaNeedsFit) {
        const sug = suggestTheta({
            hits: (gatewayData && gatewayData.hits) || [],
            edges: (gatewayData && gatewayData.edges) || [],
            params: clusteringParams,
            stoplist: (gatewayData && gatewayData.toponym_stoplist) || [],
            fallback: ATLAS_DEFAULT_THETA,
        });
        clusterThetaOverride = sug.theta;
        thetaAutoFitted = sug.reason === 'gap';   // only badge a genuine fit, not the fallback
        thetaNeedsFit = false;
    }
    const thetaSlider = document.getElementById('atlas_cluster_theta');
    if (thetaSlider) {
        thetaSlider.value = clusterThetaOverride;
        const tv = document.getElementById('atlas_cluster_theta_val');
        if (tv) tv.textContent = clusterThetaOverride.toFixed(2);
        const autoBadge = document.getElementById('atlas_cluster_theta_auto');
        if (autoBadge) autoBadge.style.display = thetaAutoFitted ? '' : 'none';
    }
    document.querySelectorAll('.weight-slider').forEach(sl => {
        const f = sl.dataset.facet;
        if (wts[f] != null) {
            sl.value = wts[f];
            const rd = document.querySelector(`.weight-val[data-facet="${f}"]`);
            if (rd) rd.textContent = Number(wts[f]).toFixed(2);
        }
    });
    // Same-gazetteer repulsion: reset to the shipped/default strength each search.
    sameNsPenaltyOverride = (clusteringParams && clusteringParams.same_ns_penalty != null)
        ? clusteringParams.same_ns_penalty : ATLAS_DEFAULT_NS_PENALTY;
    const nsSlider = document.getElementById('atlas_ns_penalty');
    if (nsSlider) {
        nsSlider.value = sameNsPenaltyOverride;
        const rd = document.getElementById('atlas_ns_penalty_val');
        if (rd) rd.textContent = sameNsPenaltyOverride.toFixed(2);
    }
}

function clearMapHighlight() {
    try { heroMap.map.removeFeatureState({ source: 'places' }); } catch (e) { /* map not ready */ }
}

// Highlight the given hit indices on the map (+ optionally fit to them).
function highlightHits(indices, { fit = false } = {}) {
    if (!clusterFC) return;
    clearMapHighlight();
    indices.forEach(i => {
        try { heroMap.map.setFeatureState({ source: 'places', id: i }, { highlight: true }); } catch (e) { /* */ }
    });
    if (fit) {
        const feats = indices.map(i => clusterFC.features[i]).filter(Boolean);
        if (feats.length) revealOnMap(bbox({ type: 'FeatureCollection', features: feats }));
    }
}

// Zoom below which a result is too far out to read; selecting a card from here
// flies in to READABLE_ZOOM_TARGET (place#360/#361).
const READABLE_ZOOM = 10;
const READABLE_ZOOM_TARGET = 12;

/** Bring a selected card's place(s) into view WITHOUT disturbing the user's
 *  own framing: if the bbox [w,s,e,n] is already on screen and the zoom is
 *  readable, do nothing; if it is off screen, pan only (keeping the current
 *  zoom); never zoom out. Only when the map is too far out to read at all does
 *  it fly in. (Before, every selection refitted at a zoom of at most 6, which
 *  zoomed a working view out and recentred it on each click.) */
function revealOnMap(bb) {
    const map = heroMap.map;
    if (!map || !bb) return;
    try {
        const zoom = map.getZoom();
        const center = [(bb[0] + bb[2]) / 2, (bb[1] + bb[3]) / 2];
        const inView = heroMap.inClearView([bb[0], bb[1]]) && heroMap.inClearView([bb[2], bb[3]]);
        if (zoom >= READABLE_ZOOM) {
            if (!inView) map.easeTo({ center, duration: 500 });
            return;
        }
        // Too far out: fly in, to the bbox itself where it fits at a readable
        // zoom, otherwise to a fixed readable zoom on its centre. Never lower
        // than the current zoom.
        let target = READABLE_ZOOM_TARGET;
        const cam = map.cameraForBounds([[bb[0], bb[1]], [bb[2], bb[3]]], { padding: 40 });
        if (cam && Number.isFinite(cam.zoom)) target = Math.min(READABLE_ZOOM_TARGET, Math.max(cam.zoom, READABLE_ZOOM));
        map.flyTo({ center, zoom: Math.max(target, zoom), duration: 900 });
    } catch (e) { /* map not ready */ }
}

/** Open the map popup for a result place, as clicking its pin would (place#360). */
function openResultPopup(pid) {
    if (!clusterFC || !clusterPidToIndex || !clusterPidToIndex.has(pid)) return;
    const feat = clusterFC.features[clusterPidToIndex.get(pid)];
    if (!feat) return;
    let lngLat = null;
    if (feat.geometry && feat.geometry.type === 'Point') lngLat = feat.geometry.coordinates;
    else {
        const bb = bbox(feat);
        if (bb) lngLat = [(bb[0] + bb[2]) / 2, (bb[1] + bb[3]) / 2];
    }
    if (lngLat) heroMap.openPlacePopup(pid, lngLat);
}

function pidsToIndices(pids) {
    if (!clusterPidToIndex) return [];
    return pids.map(p => clusterPidToIndex.get(p)).filter(i => i != null);
}

// Client-side ceiling for one gateway search. The server already retries a
// read timeout once against a 10 s CRC_GATEWAY_TIMEOUT (so ~20 s worst case)
// and then answers 200 + timeout:true; this only catches a request that never
// comes back at all (dropped connection, stalled worker).
const GATEWAY_SEARCH_CLIENT_TIMEOUT_MS = 35000;
let gatewaySearchCtrl = null;      // AbortController of the in-flight search (a newer one supersedes it)

function initiateGatewaySearch(options) {
    const resultsDiv = document.getElementById('atlas_search_results');
    if (gatewaySearchCtrl) gatewaySearchCtrl.abort();
    const ctrl = new AbortController();
    gatewaySearchCtrl = ctrl;
    fetchJSON('/atlas/search/', {
        method: 'POST',
        body: JSON.stringify(options),
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrfToken },
        signal: ctrl.signal,
        timeoutMs: GATEWAY_SEARCH_CLIENT_TIMEOUT_MS,
    }).then(({ kind, status, data }) => {
        if (kind === 'aborted' || ctrl !== gatewaySearchCtrl) return;   // superseded
        gatewaySearchCtrl = null;
        if (kind === 'ok' && data) {
            setGatewayAvailable(data.gateway !== false);
            // `contained_in` names the selected places; the gateway builds the
            // region from their index entries, which can fail where
            // /atlas/geometry/ did not (a stored geometry the index does not
            // class as an area, or carries no H3 cover). It then fails CLOSED —
            // `scope.applied: false`, no hits — so ask once more with the
            // polygon we already hold, which is what the fragment path sent.
            if (options.contained_in && data.scope && data.scope.applied === false && !options._boundsRetry) {
                console.warn('Atlas: gateway could not apply contained_in', options.contained_in,
                    data.scope.message || '', '— retrying with the selected polygons as bounds');
                gatewaySearchCtrl = null;
                initiateGatewaySearch({
                    ...options,
                    contained_in: undefined, containment: undefined, relation: undefined,
                    bounds: selectedRegionsCollection(),
                    _boundsRetry: true,
                });
                return;
            }
            gatewayData = data;
            seedClusterControls(data.clustering_params);
            renderClusters();
            return;
        }
        console.error('Atlas: gateway search failed', status, kind, data);
        // 403 → beta-access wording (Decision Q4); 503/network → unavailable
        // and raise the banner; a client-side timeout is "slow", not "offline",
        // so it does NOT raise the banner (reference_atlas_gateway_failure_ux).
        if (kind === 'unavailable') setGatewayAvailable(false);
        const noRes = document.getElementById('atlas_no_results');
        if (noRes) noRes.style.display = 'none';
        const cls = (kind === 'beta') ? 'text-body' : 'text-danger';
        // A 400 that carries a message is the user's query being refused (e.g. a wildcard pattern that
        // would scan every name): say why, in the server's words, rather than "Search failed".
        const refusal = (kind === 'error' && data && data.failure === 'invalid' && data.message) ? data.message : null;
        resultsDiv.innerHTML = `<div class="p-3 ${refusal ? 'text-body' : cls}">${refusal ? messageHtml(refusal) : failureHtml(kind, 'Search')}</div>`;
    });
}

function hitsToFeatureCollection(hits, assignments) {
    const features = [];
    hits.forEach((h, i) => {
        let geometry = null;
        if (Array.isArray(h.geometries) && h.geometries.length) {
            geometry = h.geometries.length === 1
                ? h.geometries[0]
                : { type: 'GeometryCollection', geometries: h.geometries };
        } else if (Array.isArray(h.repr_point) && h.repr_point.length >= 2) {
            geometry = { type: 'Point', coordinates: [h.repr_point[0], h.repr_point[1]] };
        }
        if (!geometry) return;
        features.push({
            type: 'Feature',
            // Contiguous id == array position. Hits with no geometry are skipped,
            // so the ORIGINAL hit index `i` would leave gaps and break every
            // `clusterFC.features[id]` array lookup (card↔marker↔zoom sync).
            id: features.length,
            geometry,
            properties: {
                pid: h.place_id,
                title: h.title,
                namespace: h.namespace,
                cluster: assignments ? assignments.get(h.place_id) : null,
            },
        });
    });
    return { type: 'FeatureCollection', features };
}

// Source & licence footer for a cluster card: one badge per distinct source
// namespace among the members, cloned from the server-rendered licence pill on
// that gazetteer's row in the Gazetteers panel (same colours, deed link and
// tooltip as the portal / map popup). Search results are permitted for every
// source, but a source flagged non-redistributable (451 on its entity API) is
// marked "details withheld" so the Details button's refusal is not a surprise.
const _licenceCache = {};
function licenceInfoFor(ns) {
    const key = String(ns || '');
    if (!key) return null;
    if (_licenceCache[key] !== undefined) return _licenceCache[key];
    let info = null;
    // 'whg' is shared by EVERY contributed dataset, each under its own licence,
    // so any one row's pill would be wrong for the others. No badge here: the
    // record's own licence is shown in its portal.
    if (key === 'whg') {
        info = { badge: '<span class="text-muted small">licence per dataset (see Details)</span>', restricted: false };
        _licenceCache[key] = info;
        return info;
    }
    const row = document.querySelector(`#gazetteers_offcanvas .authority-item[data-namespace="${CSS.escape(key)}"]`);
    if (row) {
        const badge = row.querySelector('.whg-licence-badge');
        info = {
            badge: badge ? badge.outerHTML : '',
            restricted: row.dataset.redistributable === '0',
            sourceUrl: row.dataset.sourceUrl || '',
            rights: row.dataset.rightsHolder || '',
        };
    }
    _licenceCache[key] = info;
    return info;
}
function clusterLicenceFooter(members) {
    const seen = new Set();
    const parts = [];
    members.forEach(m => {
        const ns = m.namespace;
        if (!ns || seen.has(ns)) return;
        seen.add(ns);
        const info = licenceInfoFor(ns);
        if (!info) return;
        parts.push(`<span class="cluster-licence-item"><span class="cluster-licence-src">${escapeHtml(nsLabel(ns))}</span>`
            + (info.badge || '<span class="whg-licence-badge lic-unknown"><span class="whg-licence-code">©?</span></span>')
            + (info.restricted ? '<span class="cluster-licence-withheld"><i class="fas fa-lock"></i> details withheld (licence)</span>' : '')
            + '</span>');
    });
    return parts.length
        ? `<div class="cluster-licence"><span class="cluster-licence-label">Source &amp; licence</span>${parts.join('')}</div>`
        : '';
}

// ── BETA: the unminted locus link on a cluster card (place#325 Stage 2, place#172) ──
// A card used to link nowhere. It now links to /atlas/locus/?r=<token>, where the
// token is the canonical recipe (locus_recipe.js): the retrieval the gateway was
// actually sent (echoed back as `request`, read through retrievalFromSearchBody so
// an unknown key fails loudly instead of vanishing from the hash), the LITERAL
// clustering parameters this render used (the values clusterHits reports back,
// never a params version), and the cluster's member ids.
// LOCUS_PAGE_URL / LOCUS_TOKEN_PARAM: imported from gazetteerInteraction.js,
// which builds the single-record locus link with the same twin.

/** The recipe for `cluster` as rendered with `params` (clusterHits' report of
 *  what it used). Throws RecipeError when a recipe cannot honestly be built. */
function locusRecipeFor(cluster, params) {
    if (!gatewayData || !gatewayData.request) {
        throw new RecipeError('request', 'the search response carried no request echo');
    }
    const shipped = (gatewayData.clustering_params && gatewayData.clustering_params.thresholds) || {};
    const w = params.weights || {};
    return {
        v: 1,
        retrieval: retrievalFromSearchBody(gatewayData.request),
        clustering: {
            weights: { link: w.link, name: w.name, spatial: w.spatial, temporal: w.temporal, type: w.type },
            theta: params.theta,
            // Shipped with clustering_params but not read by clusterHits today;
            // frozen as literals anyway (place#172 lists them; recipe ruling 2).
            tau_name: shipped.tau_name ?? DEFAULT_PARAMS.thresholds.tau_name,
            tau_link: shipped.tau_link ?? DEFAULT_PARAMS.thresholds.tau_link,
            same_ns_penalty: params.sameNsMargin,
            respect_distinct: true,   // clusterHits' default; this page never overrides it
            // NO stoplist: it is gateway data, taken from the gateway response at
            // resolve time, not part of the recipe or its PID (place#325 ruling 3).
        },
        members: (cluster.memberIds || []).slice(),
    };
}

function locusLinkHtml(cluster, ci, params, debugSink) {
    try {
        const recipe = locusRecipeFor(cluster, params);
        const token = encodeRecipeToken(recipe);
        if (debugSink) debugSink.recipes.set(ci, recipe);
        const url = `${LOCUS_PAGE_URL}?${LOCUS_TOKEN_PARAM}=${token}`;
        return `<a class="cluster-locus-open" href="${escapeHtml(url)}" target="_blank" rel="noopener" `
            + `title="Open as a shareable (unminted) locus page, in a new tab" aria-label="Open as a shareable locus page, in a new tab">`
            + `<i class="fas fa-share-nodes"></i></a>`;
    } catch (e) {
        // Loud, not silent: a filter the recipe does not know must not vanish
        // from the hash. The card says there is no link and why.
        console.warn('Atlas: no locus link for cluster', ci, e && e.message);
        return `<span class="cluster-locus-open cluster-locus-unavailable" `
            + `title="No shareable link: ${escapeHtml(e && e.message)}" aria-label="No shareable link">`
            + `<i class="fas fa-share-nodes"></i></span>`;
    }
}

function renderClusters() {
    if (!gatewayData) return;
    // Apply the temporal filter client-side too, so dragging the date control
    // re-filters the loaded results live (idempotent when the server already
    // filtered — those hits all pass).
    const hits = (gatewayData.hits || []).filter(temporalHitPasses);
    const $resultsDiv = $('#atlas_search_results');
    $resultsDiv.empty();

    // Empty-state wording depends on WHY it's empty. A search the gateway was
    // too slow to answer is not "no results — modify your search": nothing is
    // wrong with the query and re-running it usually works, so say that instead
    // of sending the user off to change terms that were fine.
    const noResEl = document.getElementById('atlas_no_results');
    noResEl.style.display = hits.length === 0 ? 'block' : 'none';
    noResEl.textContent = (hits.length === 0 && gatewayData.timeout)
        ? 'That search took too long to come back. The service is running — please try again.'
        : 'No results — please modify your search terms or filters.';
    const controls = document.getElementById('atlas_cluster_controls');
    if (controls) controls.style.display = hits.length ? '' : 'none';
    const weightControls = document.getElementById('atlas_weight_controls');
    if (weightControls) weightControls.style.display = hits.length ? '' : 'none';

    const { clusters: bySize, assignments, params, debug } = clusterHits({
        hits,
        edges: gatewayData.edges || [],
        params: gatewayData.clustering_params || undefined,
        theta: clusterThetaOverride == null ? undefined : clusterThetaOverride,
        weights: weightOverrides,
        sameNsPenalty: sameNsPenaltyOverride == null ? undefined : sameNsPenaltyOverride,
        stoplist: gatewayData.toponym_stoplist || [],
    });
    const clusters = groupNamesakes(bySize);
    lastClusters = clusters;
    renderTypeFacets(gatewayData.facets);
    console.log('Atlas cluster', debug, params);
    // Behind the debug gate (as window.__whgAtlas is): the recipes behind this
    // render's locus links, and the recipe functions, so a harness can check a
    // card's token against the server for the same body.
    let locusDebug = null;
    if (isDebugEnabled()) {
        locusDebug = { recipes: new Map(), params, encodeRecipeToken, decodeRecipeToken, recipePid };
        try { window.__whgAtlasLocus = locusDebug; } catch (e) { /* */ }
    }

    // aat_id → friendly label, from the result-set facets (used for member types).
    const aatLabels = {};
    ((gatewayData.facets && gatewayData.facets.aat_types) || []).forEach(f => { aatLabels[f.aat_id] = f.label; });

    // Result count. The gateway caps `hits` at the requested page size, so the
    // rendered count alone makes a temporal mode look inert: "Berlin" is 395
    // matches unfiltered and 355 in *possibly* mode, and both render 100 places
    // — the mode switch appears to do nothing until you reach *definitely* (1).
    // The response's `total` is what actually moves, so show it as a denominator
    // whenever the page is capped (place#169).
    //
    // "matches", not "places": a toponym search is a fuzzy/n-gram candidate
    // retrieval, so `total` counts the records the query admitted rather than
    // asserting that many places are really called this — the same reason the
    // Place List shows "of Y" only when browsing (place#127).
    //
    // The denominator is only shown while the loaded page is intact: when the
    // client-side mirror has just dropped hits for a moved slider, `total` still
    // describes the PREVIOUS query until the debounced re-query lands, and
    // pairing the two would read as a count that disagrees with itself.
    const returned = (gatewayData.hits || []).length;
    const total = Number.isFinite(gatewayData.total) ? gatewayData.total : null;
    const capped = total != null && hits.length === returned && total > hits.length;
    const countEl = document.getElementById('atlas_results_count');
    countEl.textContent = (capped
        ? `${hits.length} of ${total.toLocaleString()} matches`
        : `${hits.length} place${hits.length !== 1 ? 's' : ''}`)
        + ` · ${clusters.length} cluster${clusters.length !== 1 ? 's' : ''}`;
    countEl.title = capped
        ? `${total.toLocaleString()} records match this search and its filters; `
          + `the ${hits.length} best-scoring are shown and clustered.`
        : '';

    clusters.forEach((cluster, ci) => {
        const members = cluster.members;
        const rep = members[0] || {};
        const multi = members.length > 1;
        const ccodes = [...new Set(members.flatMap(m => m.ccodes || []).filter(Boolean))];
        // Toponyms and AAT types shared by ALL members (cluster level) vs each
        // member's additional variants (member level).
        const { common: commonTop, extras: extraTop } = splitCommonExtra(members.map(memberToponyms));
        const { common: commonTypes, extras: extraTypes } = splitCommonExtra(members.map(m => memberTypes(m, aatLabels)));
        // Space-separated pids so the map-click handler can find this card via
        // an attribute selector ([data-pids~="<pid>"]).
        const pids = members.map(m => m.place_id).join(' ');
        // Big clusters can be folded down to their head so the user can scroll
        // past them (place#363). Default: folded from CLUSTER_COLLAPSE_AT members
        // up; a user's own toggle (kept per card, by its first member) wins.
        const collapsible = members.length >= CLUSTER_COLLAPSIBLE_AT;
        const collapseKey = String(rep.place_id || ci);
        const collapsed = collapsible && (clusterCollapseState.has(collapseKey)
            ? clusterCollapseState.get(collapseKey)
            : members.length >= CLUSTER_COLLAPSE_AT);
        let html = `<div class="cluster-card${multi ? ' cluster-multi' : ''}${collapsed ? ' cluster-collapsed' : ''}" data-cluster="${ci}" data-pids="${escapeHtml(pids)}" data-collapse-key="${escapeHtml(collapseKey)}">`;
        html += `<div class="cluster-head" role="button" tabindex="0" aria-label="${escapeHtml(rep.title || '(untitled)')}: show on map">
            <span class="cluster-title">${escapeHtml(rep.title || '(untitled)')}</span>`;
        if (multi) {
            html += `<span class="cluster-badge" title="places merged into this cluster">`
                + `${members.length}<i class="fas fa-layer-group ms-1"></i></span>`;
            if (collapsible) {
                html += `<button type="button" class="cluster-collapse-toggle btn btn-sm btn-link p-0" data-bs-toggle="tooltip" aria-expanded="${collapsed ? 'false' : 'true'}" aria-label="${collapsed ? 'Show' : 'Hide'} the ${members.length} merged places"><i class="fas fa-chevron-${collapsed ? 'down' : 'up'}"></i></button>`;
            }
        } else {
            // Single-place cluster: the "open details" affordance lives on the head.
            html += `<button class="atlas-portal-open btn btn-sm btn-link p-0" data-portal-pid="${escapeHtml(rep.place_id)}" title="Open place details" aria-label="Open place details"><i class="fas fa-circle-info"></i></button>`;
        }
        // The shareable (unminted) locus page for this cluster (place#325 Stage 2).
        // Public with the Atlas (place#371).
        if (canUseAtlas()) html += locusLinkHtml(cluster, ci, params, locusDebug);
        html += `</div>`;
        // Cluster-level facets: countries, AAT types common to all members, and
        // the overall attested date span. (Namespaces are shown per member below.)
        html += chipRow('cluster-countries', ccodes.map(c => ({ chip: 'cc-chip', text: c, title: ccLabel(c) })));
        html += chipRow('cluster-types', commonTypes.map(t => ({ chip: 'type-chip', text: t })));
        const clusterSpan = clusterTemporalSpan(members);
        if (clusterSpan) {
            html += chipRow('cluster-temporal', [{ chip: 'temporal-chip', text: formatRange(clusterSpan), title: 'Attested date span (earliest–latest across members)' }]);
        }
        // Toponyms common to ALL members (or, for a single-place cluster, simply all of them).
        html += toponymsList(commonTop);
        if (multi) {
            html += `<div class="cluster-members"${collapsed ? ' hidden' : ''}>`;
            members.forEach((m, mi) => {
                const mRange = formatRange(m.temporal_range);
                html += `<div class="cluster-member-wrap">`
                    + `<div class="cluster-member" role="button" tabindex="0" data-pid="${escapeHtml(m.place_id)}">`
                    + `<span class="member-title">${escapeHtml(m.title || m.place_id)}</span>`
                    + (mRange ? `<span class="member-temporal" title="Attested date range">${escapeHtml(mRange)}</span>` : '')
                    + `<span class="member-ns" title="${escapeHtml(nsLabel(m.namespace))}">${escapeHtml(m.namespace || '')}</span>`
                    + `<button class="atlas-portal-open btn btn-sm btn-link p-0 ms-1" data-portal-pid="${escapeHtml(m.place_id)}" title="Open place details" aria-label="Open place details"><i class="fas fa-circle-info"></i></button>`
                    + `</div>`
                    + chipRow('member-types', (extraTypes[mi] || []).map(t => ({ chip: 'type-chip', text: t })))
                    + toponymsList(extraTop[mi] || [], 'member-toponyms')
                    + `</div>`;
            });
            html += `</div>`;
        }
        html += clusterLicenceFooter(members);
        html += `</div>`;
        $resultsDiv.append(html);
    });
    $resultsDiv.find('.cluster-collapse-toggle').each(function () {
        setTooltipText(this, this.getAttribute('aria-expanded') === 'true' ? 'Collapse this card' : 'Expand this card');
    });

    // place#294: the gateway may report sources it leaves out unless asked for
    // explicitly. Tolerate absence (older gateway) and either placement.
    const excludedNs = gatewayData.namespaces_excluded
        || (gatewayData.meta && gatewayData.meta.namespaces_excluded) || [];
    if (Array.isArray(excludedNs) && excludedNs.length) {
        $resultsDiv.append(`<div class="atlas-ns-excluded small text-muted px-2 py-1">`
            + `Some sources are excluded by default: ${excludedNs.map(escapeHtml).join(', ')}</div>`);
    }

    // Plot on the hero map + cache the pid→index map for panel↔map sync.
    const fc = hitsToFeatureCollection(hits, assignments);
    clusterFC = fc;
    // Derive pid→index from the plotted features (contiguous ids), NOT from the
    // raw hits — so it stays aligned when no-geometry hits are dropped.
    clusterPidToIndex = new Map(fc.features.map(f => [f.properties.pid, f.id]));
    heroMap.showResultFeatures(fc);
    frameResults(fc, bySize);
}

// Search-type dropdown state → label + active item. Modes map 1:1 to the
// gateway match modes (exact | starts | in | phonetic).
// Labels chosen so the pill reads as a phrase with the text box to its right
// (e.g. "Exactly London", "Sounds like London"). Internal modes still map 1:1
// to the gateway match modes (exact | starts | in | phonetic).
const SEARCH_MODE_LABELS = { exact: 'Exactly', starts: 'Starts with', in: 'Contains', phonetic: 'Sounds like' };
function setSearchMatchMode(mode) {
    if (!SEARCH_MODE_LABELS[mode]) mode = ATLAS_DEFAULT_MATCH_MODE;
    searchMatchMode = mode;
    const label = document.getElementById('atlas_searchmode_label');
    if (label) label.textContent = SEARCH_MODE_LABELS[mode];
    document.querySelectorAll('.atlas-searchmode-menu .dropdown-item[data-searchmode]').forEach(el => {
        el.classList.toggle('active', el.dataset.searchmode === mode);
    });
}

/** The selected regions' geometries as one GeometryCollection (the `bounds`
 *  form of the area constraint; empty when nothing is selected). */
function selectedRegionsCollection() {
    return {
        type: 'GeometryCollection',
        geometries: selectedRegions.filter(r => r.geometry).map(r => r.geometry),
    };
}

// The visible map as a search region the gateway reads as written (place#385).
// An edge over 180° of longitude is taken to go the short way round, so a point
// is put at least every 90°, and a flat map showing past ±180 is wrapped into a
// box either side. Null when the whole world is in view: nothing to constrain.
const VIEWPORT_STEP_DEG = 90;

function viewportBounds([west, south, east, north]) {
    if (east - west >= 360) return null;
    const box = (w, e) => {
        const count = Math.max(1, Math.ceil((e - w) / VIEWPORT_STEP_DEG));
        const xs = Array.from({ length: count + 1 }, (_, i) => w + (i * (e - w)) / count);
        const ring = [
            ...xs.map(x => [x, south]),
            ...xs.slice().reverse().map(x => [x, north]),
            [w, south],
        ];
        return { type: 'Polygon', coordinates: [ring] };
    };
    const wrap = x => ((((x + 180) % 360) + 360) % 360) - 180;
    const w = wrap(west);
    const e = w + (east - west);
    if (e <= 180) return box(w, e);
    return { type: 'GeometryCollection', geometries: [box(w, 180), box(-180, e - 360)] };
}

function gatherToponymOptions(qstr) {
    const treeIds = typeTree ? typeTree.getSelectedIdentifiers() : [];

    // Build spatial constraint: viewport takes precedence over area selections
    let bounds;
    let spatialMode;
    let containedIn;

    if (useViewport && !heroMap.isGlobeMode()) {
        // Viewport constraint: use current map viewport as a bounding polygon
        const bb = heroMap.getBBox(); // [west, south, east, north]
        const visible = bb && viewportBounds(bb);
        if (visible) {
            bounds = visible;
            spatialMode = 'region';
        } else {
            bounds = { type: 'GeometryCollection', geometries: [] };
            spatialMode = 'none';
        }
    } else {
        // Area-selection constraint. When every selected region is a
        // gateway-served exact polygon, send the place ids (`contained_in`,
        // exact containment, intersects — the same relation `bounds` applies)
        // instead of the polygons: the gateway resolves them from its geom
        // store in a worker thread, rather than receiving up to 1 MB of
        // GeoJSON per search and polyfilling it on its event loop. Any region
        // still on tile fragments has no id the gateway could resolve to that
        // geometry, so a mixed selection falls back to sending all the shapes.
        const withGeometry = selectedRegions.filter(r => r.geometry);
        const allExact = withGeometry.length > 0 && withGeometry.every(r => r.exact && r.place_id);
        if (allExact) {
            containedIn = withGeometry.map(r => r.place_id);
            bounds = { type: 'GeometryCollection', geometries: [] };
        } else {
            bounds = selectedRegionsCollection();
        }
        spatialMode = withGeometry.length > 0 ? 'region' : 'none';
    }

    return {
        contained_in: containedIn,
        containment: containedIn ? 'exact' : undefined,
        relation: containedIn ? 'intersects' : undefined,
        qstr: qstr,
        idx: eswhg,
        fclasses: treeIds.join(','),
        // `types` = exact source-vocabulary identifiers. Preserve the AAT tree's
        // contribution and append custom (non-AAT) source-type facet selections
        // (place#122); the result-facet AAT chips drive `aat_types` separately.
        types: treeIds.concat(selectedTypes),
        temporal: temporalMode !== 'off',
        start: temporalFrom,
        end: temporalTo,
        temporal_mode: temporalMode === 'off' ? undefined : temporalMode,
        // A place with no temporal information at all is unbounded, so it cannot be
        // ruled out of a *possibly* window — and cannot satisfy a *definitely* one.
        // That is what the old "+Undated" toggle was groping towards.
        undated: temporalMode === 'possibly',
        // Match type chosen in the search-type dropdown. Default "in" (contains)
        // via the gateway n-gram index; "phonetic" is the opt-in sounds-like
        // similarity search (slower). (The Place List overrides mode itself.)
        mode: searchMatchMode,
        cluster: clusterResults,
        bounds: bounds,
        regions: [],
        countries: [],
        userareas: [],
        spatial: spatialMode,
        aat_types: selectedAatTypes.slice(),
    };
}

function renderToponymResults(data) {
    const $resultsDiv = $('#atlas_search_results');
    $resultsDiv.empty();

    let featureCollection = data.features ? data : geomsGeoJSON(data['suggestions']);
    results = featureCollection.features;

    const countEl = document.getElementById('atlas_results_count');
    countEl.textContent = `${results.length} result${results.length !== 1 ? 's' : ''}`;

    const noResultsEl = document.getElementById('atlas_no_results');
    noResultsEl.style.display = results.length === 0 ? 'block' : 'none';
    // Reset the wording — renderClusters may have left the timeout message here.
    noResultsEl.textContent = 'No results — please modify your search terms or filters.';

    results.forEach((feature, index) => {
        let r = feature.properties;
        const count = parseInt(r.linkcount) + 1;
        const pid = r.pid;
        const whg_id = r.whg_id;
        const children = r.children;
        const encodedChildren = encodeURIComponent(children.join(','));
        let resultIdx = count > 1 ? 'whg' : 'pub';

        let html = `<div class="result ${resultIdx}-result" role="button" tabindex="0">
            <span>
                <span class="red-head">${r.title}</span>
                <span class="float-end small">
                    ${resultIdx === 'pub'
                        ? '<i class="fas fa-chain-broken" title="Unlinked"></i>'
                        : (count > 1 ? `${count} linked <i class="fas fa-link"></i>` : '')}
                    <button class="btn btn-primary btn-sm m-1 portal-link"
                            data-whg-id="${whg_id}" data-pid="${pid}"
                            data-children="${encodedChildren}">Details</button>
                </span>
            </span>`;

        if (r.dataset) {
            html += `<span class="result-dataset-badge">${r.dataset}</span>`;
        }

        if (r.descriptions && r.descriptions.length > 0) {
            html += `<p class="result-description more-or-less">${r.descriptions[0].value}</p>`;
        }

        if (r.names && r.names.length > 0) {
            const nameItems = r.names
                .filter(n => n.toponym && n.toponym !== r.title)
                .map(n => n.toponym);
            if (nameItems.length > 0) {
                html += `<p class="more-or-less">Names (${nameItems.length}): ${nameItems.join(', ')}</p>`;
            }
        } else if (r.variants && r.variants.length > 0) {
            html += `<p class="more-or-less">Variants (${r.variants.length}): ${r.variants.join(', ')}</p>`;
        }

        if (r.types && r.types.length > 0) {
            html += `<p>Type(s): ${r.types.join(', ')}</p>`;
        }

        if (r.ccodes && r.ccodes.length > 0 && !(r.ccodes.length === 1 && r.ccodes[0] === '')) {
            html += `<p>Countries: ${r.ccodes.map(c => {
                const country = dropdown_data[1].children.find(ch => ch.id === c);
                return `<span title="${country ? country.text : ''}">${c}</span>`;
            }).join(', ')}</p>`;
        }

        if (r.timespans && r.timespans.length > 0) {
            r.timespans.sort((a, b) => a[0] - b[0]);
            html += `<p>Chronology: ${r.timespans.map(s => `${s[0]}–${s[1]}`).join(', ')}</p>`;
        }

        html += `</div>`;
        $resultsDiv.append(html);
    });

    $resultsDiv.find('.more-or-less').toggleTruncate();

    // Show results on the hero map
    heroMap.showResultFeatures(featureCollection);

    // Zoom to results
    if (results.length > 0) {
        heroMap.frame(bbox(featureCollection), 9); // numeric maxZoom
    }
}

/* ── Results panel show/hide ── */

// ── Fixed-panel views ──
// Relocate the Regions/Gazetteers/Categories offcanvas into the results panel as
// swappable views (Replace + back). IDs and inner content are preserved so all
// existing wiring (queried by id) keeps working; only the display changes.
function initPanelViews() {
    const panel = document.getElementById('atlas_results_panel');
    if (!panel) return;
    ['layers_offcanvas', 'gazetteers_offcanvas', 'categories_offcanvas'].forEach(id => {
        const el = document.getElementById(id);
        if (!el) return;
        el.classList.remove('offcanvas', 'offcanvas-end', 'atlas-offcanvas', 'show');
        el.classList.add('atlas-panel-view');
        el.removeAttribute('tabindex');
        // Drop the offcanvas × and add a labelled "Back to results" control that
        // only shows when a result set is loaded (see showPanelView).
        const header = el.querySelector('.offcanvas-header');
        if (header) {
            header.querySelectorAll('[data-bs-dismiss="offcanvas"]').forEach(b => b.remove());
            const back = document.createElement('button');
            back.type = 'button';
            back.className = 'btn btn-sm atlas-view-back';
            back.title = 'Back to results';
            back.innerHTML = '<i class="fas fa-arrow-left me-1"></i>Results';
            back.style.display = 'none';
            back.addEventListener('click', showResultsView);
            header.insertBefore(back, header.firstChild);
        }
        panel.appendChild(el);   // move into the fixed panel (keeps listeners)
    });
    // Toolbar buttons toggle their view (click again → back to results).
    document.querySelectorAll('[data-panel-view]').forEach(btn => {
        btn.addEventListener('click', () => {
            const view = document.getElementById(btn.dataset.panelView);
            if (view && view.classList.contains('active')) showResultsView();
            else showPanelView(btn.dataset.panelView);
        });
    });
}

function showPanelView(id) {
    const panel = document.getElementById('atlas_results_panel');
    if (!panel) return;
    // Opening the Regions panel deactivates Viewport (mutually-exclusive spatial
    // constraints — Viewport hides the boundaries Regions needs).
    if (id === 'layers_offcanvas' && useViewport) {
        useViewport = false;
        const vb = document.getElementById('atlas_viewport_btn');
        if (vb) vb.classList.remove('active');
        setViewportFrame(false);
        if (typeof updateViewportTooltip === 'function') updateViewportTooltip();
        if (layerPalette) layerPalette.refreshBoundaries();
    }
    panel.querySelectorAll('.atlas-panel-view').forEach(v => v.classList.remove('active'));
    const view = document.getElementById(id);
    // Highlight the toolbar button for the active view (none matches the results
    // view, so returning to results de-highlights all of them).
    document.querySelectorAll('[data-panel-view]').forEach(btn => {
        btn.classList.toggle('active', !!view && btn.dataset.panelView === id);
    });
    if (!view) return;
    view.classList.add('active');
    // "Back to results" is only meaningful once a result set exists.
    const back = view.querySelector('.atlas-view-back');
    if (back) back.style.display = gatewayData ? '' : 'none';
}

function showResultsView() {
    showPanelView('atlas_results_view');
}

// The panel is a permanent column; "show" just swaps the idle instructions out
// for results, "hide" (clear/close) swaps them back and resets the controls.
function showResultsPanel() {
    const dp = document.getElementById('atlas_default_panel');
    if (dp) dp.style.display = 'none';
    const hdr = document.querySelector('#atlas_results_panel .results-panel-header');
    if (hdr) hdr.style.display = '';   // header (with Clear ×) only while showing results
}

function hideResultsPanel() {
    const dp = document.getElementById('atlas_default_panel');
    if (dp) dp.style.display = '';
    const hdr = document.querySelector('#atlas_results_panel .results-panel-header');
    if (hdr) hdr.style.display = 'none';   // no Clear button on the idle instructions
    heroMap.clearResultFeatures();
    document.getElementById('atlas_search_results').innerHTML = '';
    document.getElementById('atlas_no_results').style.display = 'none';
    const count = document.getElementById('atlas_results_count');
    if (count) count.textContent = '';
    ['atlas_cluster_controls', 'atlas_weight_controls', 'atlas_type_facets'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.style.display = 'none';
    });
    gatewayData = null;
}

/* ── Clear all ── */

function clearAll() {
    searchDisabled = true;
    const input = document.getElementById('atlas_search_input');
    input.value = '';

    // Clear selections
    selectedRegions = [];
    renderSelectionChips();
    heroMap.clearOverlay();
    heroMap.clearSuggestions();
    heroMap.clearResultFeatures();

    // Reset temporal
    resetTemporalControl();

    // Reset admin level (via layer palette)
    if (layerPalette) layerPalette.resetAdminLevel();

    // Reset type tree
    if (typeTree) {
        typeTree.clearAll();
        filterState.set('place_types', []);
        updateTreeBadge();
    }

    // Reset search match type to the default (Contains)
    setSearchMatchMode(ATLAS_DEFAULT_MATCH_MODE);

    // Reset viewport constraint
    useViewport = false;
    const vpBtn = document.getElementById('atlas_viewport_btn');
    if (vpBtn) { vpBtn.classList.remove('active'); }
    setViewportFrame(false);
    updateViewportTooltip();

    // Reset clustering (always-on default; slider TBD per Master Plan §4.2)
    clusterResults = true;

    // Reset gazetteers (formerly authorities) — return to Filter mode + standard list,
    // restore default checkbox selection, and reset both per-mode caches.
    setGazetteerMode('filter');
    const defaults = ['gn', 'iv', 'ohm', 'pl', 'tgn', 'tm', 'wd', 'whg'];
    filterSelections.clear();
    defaults.forEach(v => filterSelections.add(v));
    exploreSelection = null;
    document.querySelectorAll('#gazetteers_offcanvas .authority-cb').forEach(cb => {
        cb.checked = filterSelections.has(cb.value);
    });
    // Reset the coverage switches + re-apply (clears any coverage filtering).
    document.querySelectorAll('#gazetteers_offcanvas .gazetteer-stub-switch').forEach(sw => {
        sw.checked = false;
    });
    applyGazetteerCoverageFilter();

    // Hide results
    hideResultsPanel();

    // Reset search mode to Areas
    switchSearchMode('areas');
    document.querySelectorAll('.search-mode-toggle .btn').forEach(b => b.classList.remove('active'));
    const areasBtn = document.querySelector('.search-mode-toggle .btn[data-search-mode="areas"]');
    if (areasBtn) areasBtn.classList.add('active');

    // Reset map
    if (heroMap.map) heroMap.map.reset();

    filterState.reset();
    searchDisabled = false;
    closeAreaDropdown();
}

/* ── Scroll helper ── */

function scrollToResult($elem) {
    const $container = $('#atlas_result_container');
    if (!$container.length) return;
    const containerTop = $container.offset().top;
    const containerScrollTop = $container.scrollTop();
    const containerHeight = $container.innerHeight();
    const elemTop = $elem.offset().top;
    const elemHeight = $elem.outerHeight(true);
    const target = Math.round(containerScrollTop + (elemTop - containerTop) - (containerHeight / 2) + (elemHeight / 2));
    $container.stop(true).animate({ scrollTop: target }, 400, function () {
        $elem.addClass('flash-border');
        setTimeout(() => $elem.removeClass('flash-border'), 3000);
    });
}

/* ── Utilities ── */

function escapeHtml(s) {
    return String(s)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
}


