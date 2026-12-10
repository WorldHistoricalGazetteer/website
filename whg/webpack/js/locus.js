// locus.js — the locus page: unminted, /atlas/locus/?r=<token>, and minted,
// /entity/locus:<PID>/ (place#325 Stages 2 and 4, place#172).
//
// The server has already decoded and validated the recipe (a bad token renders
// an error page and this script finds no recipe to run). This script:
//   1. POSTs the token to /atlas/locus/resolve/, which re-runs the recipe's
//      retrieval through the CRC gateway exactly as the Atlas does;
//   2. clusters the result in the browser with the recipe's LITERAL clustering
//      parameters (locus_resolve.js → clustering.js, the one clusterer there is);
//   3. picks the cluster the recipe meant (the fixed plurality rule) and shows
//      its current members, each linking to its record page, on a map.
// Both pages run the same recipe the same way; only the identity block differs.
//
// A withdrawn or redacted locus is a tombstone: the server renders no recipe
// for it, so there is nothing to re-run. The page offers no way to mint
// (removed 2026-12-03, place#365).
//
// Layout (place#325 Stage 5): the Record page's shared shell (recordShell.css).
// The recipe sits in a modal the template renders (#locus_recipe_modal, opened by
// Bootstrap's data API); this script still fills its stoplist row and marks its
// members. For a beta viewer the server also renders "About this cluster", an
// "Elsewhere" card and an Environment slot: once a cluster is selected, the gloss
// is fetched (themed cards, enrichment.js), the Wikipedia block is shown only when
// the gloss payload carries links, and the Environment card is mounted, fetching
// EDOPS only when someone clicks (its own button, or the cluster card's).
//
// Linking (place#337): where the page enables it, each member row carries attest.js's
// Link pick: Link on one member, then on another, opens the Link sheet for the pair.

import { yearLabel } from './years.js';
import bbox from '@turf/bbox';
import { fetchJSON, failureHtml, atlasNotice } from './atlasNotice.js';
import { resolveRecipe, canonicalMemberId } from './locus_resolve.js';
import { encodeRecipeToken } from './locus_recipe.js';
import { farApart, sharedIdentifiers, leaveOut, putBack, FAR_KM } from './locus_review.js';
import { numberedDiscs, pointOf } from './locus_pins.js';
import '../css/locus.css';
import { loadGlossCards, locusFetchers, mountEnvironmentCard, renderWikipediaLinks } from './enrichment.js';
import { edopsIconHTML } from './edopsIcon.js';
import { wikidataButtonsHTML, bindWikidataButtons, mountNearby } from './wikidataRelated.js';
import { linkButtonHtml } from './attest.js';
import { mountSourceTerms } from './sourceTerms.js';

const RESOLVE_TIMEOUT_MS = 35000;

function isDebugEnabled() {
    try { if (localStorage.getItem('whg.debug') === '1') return true; } catch (e) { /* */ }
    try { return /[?&]debug\b/.test(window.location.search); } catch (e) { /* */ }
    return false;
}

function escapeHtml(s) {
    return String(s == null ? '' : s)
        .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function formatYear(y) {
    return y == null ? '…' : yearLabel(y);
}

function formatRange(tr) {
    if (!Array.isArray(tr) || tr.length !== 2) return '';
    const [s, e] = tr;
    if (s == null && e == null) return '';
    if (s === e) return formatYear(s);
    return `${formatYear(s)}–${formatYear(e)}`;
}

/** Expose the outcome for harnesses, behind the same debug gate the Atlas uses. */
function publish(state) {
    if (!isDebugEnabled()) return;
    try { window.__whgLocus = { t: Math.round(performance.now()), ...state }; } catch (e) { /* */ }
}

// ── map ────────────────────────────────────────────────────────────────────
let whgMap = null;
let mapReady = false;
let pending = null;         // {hits, members}: what to plot once the map has loaded
let discs = null;
let fitBox = null;          // the bbox last fitted, refitted when the map box changes size

function initMap() {
    const container = document.getElementById('locus_map');
    if (!container || !window.whg_maplibre) return;
    try {
        whgMap = new window.whg_maplibre.Map({ container: 'locus_map', maxZoom: 12 });
    } catch (e) {
        console.warn('Locus: map could not be created', e);
        return;
    }
    whgMap.on('load', () => {
        mapReady = true;
        try {
            whgMap.newSource('locus').newLayerset('locus', null, 'plain');   // areas and lines only
            whgMap.addSource('locus-others', { type: 'geojson', data: { type: 'FeatureCollection', features: [] } });
            whgMap.addLayer({ id: 'locus-others', type: 'circle', source: 'locus-others', paint: {
                'circle-radius': 4, 'circle-color': '#6b7280', 'circle-opacity': 0.7,
                'circle-stroke-color': '#fff', 'circle-stroke-width': 1 } });
        } catch (e) { console.warn('Locus: layerset failed', e); return; }
        if (pending) showOnMap(pending.hits, pending.members);
    });
    // The square .rs-map box takes its size from CSS alone (recordShell.css): it
    // changes at the lg column switch, on window resize and as the column settles.
    // Keep the canvas tracking it and refit the cluster to the new size, as the
    // Record page's Concordance map does.
    let lastSize = '';
    const track = () => {
        const size = `${container.clientWidth}x${container.clientHeight}`;
        if (size === lastSize || !container.clientWidth) return;
        lastSize = size;
        try {
            whgMap.resize();
            if (mapReady && fitBox) whgMap.fitViewport(fitBox, 8);
        } catch (e) { /* */ }
    };
    if (window.ResizeObserver) new ResizeObserver(track).observe(container);
    else window.addEventListener('resize', track);
}

// The selected cluster's members are numbered discs, numbered as in the list; the
// retrieval's other records are small grey dots. Areas and lines are drawn as shapes.
function showOnMap(hits, members) {
    pending = { hits, members };
    if (!mapReady || !whgMap) return;
    try {
        const numberOf = new Map(members.map((m, i) => [canonicalMemberId(m.place_id), i + 1]));
        const shapes = [], others = [];
        hits.forEach((h) => {
            const pid = canonicalMemberId(h.place_id);
            const geoms = (Array.isArray(h.geometries) ? h.geometries : []).filter((g) => g && !/Point$/.test(g.type));
            geoms.forEach((geometry) => shapes.push({ type: 'Feature', id: shapes.length, geometry, properties: { pid } }));
            const at = pointOf(h);
            if (at && !numberOf.has(pid)) others.push({ type: 'Feature', geometry: { type: 'Point', coordinates: at }, properties: { pid } });
        });
        whgMap.getSource('locus').setData({ type: 'FeatureCollection', features: shapes });
        shapes.forEach((f) => {
            if (numberOf.has(f.properties.pid)) {
                try { whgMap.setFeatureState({ source: 'locus', id: f.id }, { highlight: true }); } catch (e) { /* */ }
            }
        });
        whgMap.getSource('locus-others').setData({ type: 'FeatureCollection', features: others });

        const items = members.map((m, i) => ({ pid: canonicalMemberId(m.place_id), number: i + 1,
            label: `${i + 1}: ${m.title || m.place_id} (${canonicalMemberId(m.place_id)})`, lngLat: pointOf(m) }))
            .filter((it) => it.lngLat);
        const points = items.length ? items.map((it) => ({ type: 'Feature', geometry: { type: 'Point', coordinates: it.lngLat } }))
            : others;
        if (points.length) {
            const b = bbox({ type: 'FeatureCollection', features: points });
            if (b && b.every(Number.isFinite)) {
                fitBox = b;
                whgMap.fitViewport(b, 8);
            }
        }
        if (discs) discs.remove();
        discs = numberedDiscs(whgMap, window.whg_maplibre.Marker, items, focusMember);
    } catch (e) { console.warn('Locus: could not plot', e); }
}

// A disc and its row in the list light up together.
function focusMember(pid, on, scroll = false) {
    if (discs) discs.highlight(pid, on);
    document.querySelectorAll('#locus_result li[data-member]').forEach((li) => {
        if (li.dataset.member !== pid) return;
        li.classList.toggle('is-active', on);
        if (scroll) li.scrollIntoView({ block: 'nearest' });
    });
}

function bindRows() {
    const el = document.getElementById('locus_result');
    const row = (e) => e.target.closest && e.target.closest('li[data-member]');
    [['mouseover', true], ['mouseout', false], ['focusin', true], ['focusout', false]].forEach(([name, on]) => {
        el.addEventListener(name, (e) => { const li = row(e); if (li && discs) discs.highlight(li.dataset.member, on); });
    });
}

// ── rendering ──────────────────────────────────────────────────────────────
function recordUrl(pid, recordUrls) {
    return (recordUrls && recordUrls[pid]) || `/atlas/?place=${encodeURIComponent(canonicalMemberId(pid))}`;
}

function markRecipeMembers(surviving) {
    const alive = new Set(surviving);
    document.querySelectorAll('#locus_recipe_members .locus-member-id').forEach((el) => {
        const gone = !alive.has(canonicalMemberId(el.dataset.member));
        el.classList.toggle('locus-member-gone', gone);
        el.title = gone ? 'Not in the current retrieval' : 'In the current retrieval';
    });
}

function renderResult(recipe, data, out) {
    const el = document.getElementById('locus_result');
    const { selection, clusters, hits } = out;
    const recipeSet = new Set(recipe.members.map(canonicalMemberId));
    const nRecipe = recipe.members.length;
    const withheld = data.withheld && data.withheld.count
        ? `<p class="locus-withheld"><i class="fas fa-lock me-1"></i>${data.withheld.count} record${data.withheld.count === 1 ? '' : 's'} withheld: ${escapeHtml(data.withheld.reason)}.</p>`
        : '';
    const dropped = (out.excluded || []).length;
    const returned = hits.length + dropped;
    const counts = `<p class="locus-counts">The retrieval currently returns ${returned} record${returned === 1 ? '' : 's'}`
        + (Number.isFinite(data.total) && data.total > returned ? ` (the ${returned} best of ${data.total.toLocaleString()} matches)` : '')
        + (dropped ? `, ${dropped} of them left out, the rest` : '')
        + ` in ${clusters.length} cluster${clusters.length === 1 ? '' : 's'}; `
        + `${selection.surviving.length} of the recipe's ${nRecipe} member${nRecipe === 1 ? '' : 's'} ${selection.surviving.length === 1 ? 'is' : 'are'} among them.</p>`;
    markRecipeMembers(selection.surviving);
    const leftOut = excludedHtml(recipe, out.excluded);

    if (!selection.cluster) {
        el.innerHTML = `<div class="locus-empty"><p><strong>No cluster can be selected.</strong> None of the recipe's members is in the current retrieval, so nothing says which of its clusters was meant.</p>${counts}${withheld}${leftOut}</div>`;
        return;
    }
    const cl = selection.cluster;
    const members = cl.members || [];
    const rep = members[0] || {};
    const reasonText = {
        plurality: `Selected as the cluster holding the most surviving recipe members (${selection.score} of ${selection.surviving.length}).`,
        tie_centroid: `${selection.candidates} clusters tied on surviving members; the one nearest the survivors' centroid was selected.`,
        tie_first_member: `${selection.candidates} clusters tied on surviving members; with no geometry to decide, the one holding the first surviving member id was selected.`,
    }[selection.reason] || selection.reason;
    // The Environment button opens the same modal as the right column's card; it
    // is rendered only where the server rendered that card's slot (beta viewers),
    // and stays hidden until the card is mounted (describeCluster).
    const envButton = document.getElementById('locus_environment_slot')
        ? '<div class="wd-btn-row"><button type="button" class="btn btn-link btn-sm locus-env-open" aria-haspopup="dialog" hidden '
            + 'title="From EDOPS, a research service outside WHG: river basin, climate and land use for this cluster">'
            + `${edopsIconHTML('me-1')}Environment</button>${wikidataButtonsHTML()}</div>`
        : '';
    let h = `<div class="rs-card locus-cluster">`
        + `<div class="locus-cluster-head"><h3 class="rs-card-title locus-cluster-title">`
        + `<i class="fa-solid fa-layer-group rs-icon" aria-hidden="true"></i>${escapeHtml(rep.title || rep.place_id || '(untitled)')}`
        + ` <span class="locus-unminted-badge">${members.length} record${members.length === 1 ? '' : 's'} now</span></h3>${envButton}</div>`
        + `<p class="small text-muted mb-0">${escapeHtml(reasonText)}</p>`
        + warningsHtml(members, out.edges)
        + `<ul class="locus-cluster-members">`;
    members.forEach((m) => {
        const pid = canonicalMemberId(m.place_id);
        const range = formatRange(m.temporal_range);
        const url = recordUrl(m.place_id, data.record_urls);
        // A source's own site opens in a new tab and says so.
        const away = /^https?:/i.test(url);
        const number = members.indexOf(m) + 1;
        h += `<li data-member="${escapeHtml(pid)}"><span class="locus-num${pointOf(m) ? '' : ' no-point'}"`
            + `${pointOf(m) ? '' : ' title="This record has no location, so it is not on the map"'}>${number}</span>`
            + `<a href="${escapeHtml(url)}" class="locus-record-link" data-pid="${escapeHtml(pid)}"`
            + (away ? ' target="_blank" rel="noopener noreferrer" title="Opens the record on its source\'s own site"' : '')
            + `>${escapeHtml(m.title || m.place_id)}${away ? ' <i class="fas fa-arrow-up-right-from-square small" aria-hidden="true"></i>' : ''}</a>`
            + (range ? `<span class="locus-temporal" title="Attested date range">${escapeHtml(range)}</span>` : '')
            + `<span class="locus-ns">${escapeHtml(m.namespace || '')}</span>`
            + (recipeSet.has(pid) ? `<span class="locus-was-member" title="Listed in the recipe">in recipe</span>` : `<span class="locus-was-member" style="background:#f1f3f5;color:#5a5f64" title="Joined since the recipe was made">new</span>`)
            + linkButtonHtml({ target: pid, targetLabel: m.title || pid, cls: 'btn btn-link btn-sm p-0 ms-2 align-baseline locus-link-btn' })
            + (members.length > 1 ? leaveOutButton(pid, m.title || pid) : '')
            + `</li>`;
    });
    h += `</ul>${counts}${withheld}${leftOut}</div>`;
    el.innerHTML = h;
}

// ── records left out, and the two checks (place#375) ──────────────────────────
function leaveOutButton(pid, label, text = 'Leave out') {
    return `<button type="button" class="btn btn-link btn-sm p-0 ms-2 align-baseline locus-leave-out" data-pid="${escapeHtml(pid)}" `
        + `aria-label="Leave out ${escapeHtml(label)} (${escapeHtml(pid)})" title="Run this locus again without this record">${escapeHtml(text)}</button>`;
}

// Both warnings say "check", not "wrong": a flagged group is right more often than not
// (measured 2026-12-05, place#375).
function warningsHtml(members, edges) {
    const number = (m) => members.indexOf(m) + 1;
    const name = (m) => `${m.title || m.place_id} (${canonicalMemberId(m.place_id)})`;
    const numbered = (m) => `<span class="locus-num">${number(m)}</span> ${escapeHtml(name(m))}`;
    const byId = new Map(members.map((m) => [canonicalMemberId(m.place_id), m]));
    const items = [];
    const far = farApart(members);
    if (far) {
        items.push(`<li class="locus-warn-far"><strong>Check: far apart.</strong> ${numbered(far.a)} and ${numbered(far.b)} are `
            + `${Math.round(far.km)} km apart (this is flagged above ${FAR_KM} km). They may be different places, or one large or historical place. `
            + [far.a, far.b].map((m) => leaveOutButton(canonicalMemberId(m.place_id), m.title || m.place_id,
                `Leave out ${number(m)}`)).join(' ')
            + `</li>`);
    }
    sharedIdentifiers(members, edges).forEach((s) => {
        const who = s.records.map((id) => `${numbered(byId.get(id))} ${leaveOutButton(id, byId.get(id).title || id, `Leave out ${number(byId.get(id))}`)}`).join('; ');
        items.push(`<li class="locus-warn-shared"><strong>Check: shared identifier.</strong> <code>${escapeHtml(s.identifier)}</code> is linked to `
            + `${s.records.length} records from one source, <span class="locus-ns">${escapeHtml(s.namespace)}</span>, which may be different places: ${who}</li>`);
    });
    return items.length ? `<ul class="locus-warnings alert alert-warning small" role="note">${items.join('')}</ul>` : '';
}

function excludedHtml(recipe, excludedHits) {
    const ids = recipe.exclude || [];
    if (!ids.length) return '';
    const titles = new Map((excludedHits || []).map((h) => [canonicalMemberId(h.place_id), h.title]));
    const items = ids.map((id) => `<li>${escapeHtml(titles.get(id) || id)} <span class="locus-ns">${escapeHtml(id)}</span>`
        + (titles.has(id) ? '' : ' <span class="small text-muted">(not in the current retrieval)</span>')
        + ` <button type="button" class="btn btn-link btn-sm p-0 ms-2 align-baseline locus-put-back" data-pid="${escapeHtml(id)}" `
        + `aria-label="Put back ${escapeHtml(id)}">Put back</button></li>`).join('');
    return `<div class="locus-left-out"><p class="small mb-1"><strong>Left out by this link's recipe</strong> (${ids.length}):</p><ul class="locus-cluster-members">${items}</ul></div>`;
}

// A change to what is left out is a different recipe, so a different address: the page is
// simply opened at it. Nothing is stored; Back undoes it.
function bindReview(recipe, clusterIds) {
    document.getElementById('locus_result').addEventListener('click', (e) => {
        const btn = e.target.closest('.locus-leave-out, .locus-put-back');
        if (!btn) return;
        const change = btn.classList.contains('locus-leave-out') ? leaveOut(recipe, btn.dataset.pid, clusterIds) : putBack(recipe, btn.dataset.pid);
        window.location.assign(`/atlas/locus/?r=${encodeRecipeToken(change)}`);
    });
}

function renderFailure(kind, data) {
    const el = document.getElementById('locus_result');
    if (kind === 'ok' && data && data.error === 'invalid recipe') {
        el.innerHTML = `<div class="locus-error"><p><strong>The recipe could not be run.</strong> ${escapeHtml(data.message || '')}</p></div>`;
        return;
    }
    if (data && data.error === 'resolver could not reproduce the recipe\'s retrieval') {
        el.innerHTML = `<div class="locus-error"><p><strong>The resolver refused.</strong> It could not reproduce this recipe's retrieval exactly, so it did not answer a different question instead: ${escapeHtml(data.detail || '')}</p></div>`;
        return;
    }
    const cls = kind === 'beta' ? 'text-body' : 'text-danger';
    el.innerHTML = `<div class="locus-empty ${cls}">${failureHtml(kind, 'The re-run')}</div>`;
}

// The generic-name stoplist is NOT part of the recipe (place#325 ruling 3): it is
// the gateway's current list, taken from the response this page resolved against.
function renderStoplist(stoplist) {
    const el = document.getElementById('locus_stoplist');
    if (!el) return;
    const n = stoplist.length;
    if (!n) {
        el.innerHTML = 'none (the gateway sent no list with this re-run)';
        return;
    }
    el.innerHTML = `<details class="locus-stoplist"><summary>${n} name${n === 1 ? '' : 's'}: the gateway's current list</summary>`
        + `<div class="locus-stoplist-body">${stoplist.map((s) => `<span class="locus-chip">${escapeHtml(s)}</span>`).join('')}</div></details>`;
}

// ── About this cluster, Elsewhere, Environment ────────────────────────────────
// The server renders these slots only for a viewer the endpoints answer (beta users;
// everyone on /atlas/locus/ with ATLAS_PUBLIC, place#371); with no slot there is
// nothing to do and nothing is fetched.
function showWikipedia(data) {
    const card = document.getElementById('locus_elsewhere');
    if (!card) return;
    const box = card.querySelector('.locus-wikipedia');
    renderWikipediaLinks(box, data && data.wikipedia, { total: data && data.wikipedia_total, headingTag: 'h3' });
    // Only where known: no links (the gateway search response drops them today), no card.
    card.hidden = !box.innerHTML.trim() && !card.querySelector('.locus-nearby').childElementCount;
}

// ``temporal``: the recipe's date window (retrieval.temporal) or null. The Dates card shows
// it beside the records' own dates, and the Wikidata searches are filtered on it.
function describeCluster(members, temporal = null) {
    const about = document.getElementById('locus_about');
    const envSlot = document.getElementById('locus_environment_slot');
    if ((!about && !envSlot) || !Array.isArray(members) || !members.length) return;
    const f = locusFetchers(members, { temporal });
    if (about) {
        about.hidden = false;
        loadGlossCards(about.querySelector('.locus-about-body'), f.gloss, { kind: 'locus', cap: f.cap, onData: showWikipedia });
    }
    if (envSlot) {
        // No side card: the cluster card's Environment button is the one control (its tooltip
        // and the modal itself say EDOPS is outside WHG).
        const env = mountEnvironmentCard(envSlot, { fetchEnvironment: f.environment, cap: f.cap, headingTag: 'h2',
            edopsModal: true, headless: true });
        if (!env) return;
        document.querySelectorAll('#locus_result .locus-env-open').forEach((b) => {
            b.hidden = false;
            b.addEventListener('click', () => env.open());
        });
        // "Nearby on Wikipedia", inside the Elsewhere card (shown once the cluster has a location).
        const located = members.some((m) => Array.isArray(m.repr_point) && m.repr_point.length === 2);
        const nearbySlot = document.querySelector('#locus_elsewhere .locus-nearby');
        if (nearbySlot && located) {
            mountNearby(nearbySlot, (langs) => f.wikidata('nearby', langs), { datedSearch: !!temporal });
            document.getElementById('locus_elsewhere').hidden = false;
        }
        // People / Archaeology / Events from Wikidata, beside Environment.
        const wd = bindWikidataButtons(document.getElementById('locus_result'), f.wikidata);
        if (wd && !members.some((m) => Array.isArray(m.repr_point) && m.repr_point.length === 2)) {
            wd.setAvailable(false, 'None of this cluster\'s records has a location');
        }
    }
}

// The sources of the records shown, and their licences: the server's block
// (licensing.credit.source_terms) narrowed to the namespaces and datasets of the
// cluster's current members.
function showSourceTerms(attribution, members) {
    const namespaces = new Set();
    const datasets = new Set();
    members.forEach((m) => {
        const parts = String(m.place_id || '').split(':');
        if (parts.length < 2) return;
        const ns = parts[0].toLowerCase();
        if (ns === 'whg') {
            if (parts.length >= 3 && /^\d+$/.test(parts[1])) datasets.add(Number(parts[1]));
        } else {
            namespaces.add(ns);
        }
    });
    const sources = ((attribution && attribution.sources) || []).filter((s) => (
        s.kind === 'contributed' ? datasets.has(Number(s.id)) : namespaces.has(String(s.key).toLowerCase())));
    mountSourceTerms(document.getElementById('locus_sources'), { sources, whg: attribution && attribution.whg }, {
        heading: 'Sources of these records, and their licences',
    });
}

// ── boot ───────────────────────────────────────────────────────────────────
async function resolve(root, recipe) {
    const token = root.dataset.token;
    const url = root.dataset.resolveUrl || '/atlas/locus/resolve/';
    const { kind, status, data } = await fetchJSON(url, {
        method: 'POST',
        body: JSON.stringify({ r: token }),
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': window.csrfToken || '' },
        timeoutMs: RESOLVE_TIMEOUT_MS,
    });
    if (kind !== 'ok' || !data || data.error) {
        console.error('Locus: resolve failed', status, kind, data);
        renderFailure(kind, data);
        publish({ resolved: false, kind, status, error: data && data.error });
        return;
    }
    if (data.timeout) {
        renderFailure('timeout', data);
        publish({ resolved: false, kind: 'timeout', status });
        return;
    }
    const out = resolveRecipe(recipe, data);
    renderStoplist(out.stoplist);
    renderResult(recipe, data, out);
    showSourceTerms(data.attribution, (out.selection.cluster && out.selection.cluster.members) || []);
    bindReview(recipe, out.selection.cluster ? out.selection.cluster.memberIds.map(canonicalMemberId) : []);
    // place#325: describe the selected cluster's current members (gloss now; EDOPS on click).
    if (out.selection.cluster) {
        describeCluster(out.selection.cluster.members || [], (recipe.retrieval && recipe.retrieval.temporal) || null);
    }
    bindRows();
    showOnMap(out.hits, (out.selection.cluster && out.selection.cluster.members) || []);   // records left out are not plotted
    publish({
        resolved: true,
        reason: out.selection.reason,
        selectedIds: out.selection.cluster ? out.selection.cluster.memberIds.map(canonicalMemberId) : [],
        surviving: out.selection.surviving,
        missing: out.selection.missing,
        hitCount: out.hits.length,
        clusterCount: out.clusters.length,
        recordUrls: data.record_urls || {},
        params: out.params,
        stoplistCount: out.stoplist.length,
        excluded: recipe.exclude || [],
    });
}

function copyText(text, doneMessage) {
    const done = () => atlasNotice(doneMessage, { level: 'info' });
    if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).then(done, () => atlasNotice('Copy failed; copy it from the page instead.', { level: 'warning' }));
    } else {
        atlasNotice('Copy it from the page instead.', { level: 'warning' });
    }
}

function initControls(root) {
    // Tooltips: the site-wide delegated one on <body> (base.js) covers [data-bs-toggle="tooltip"];
    // a second instance here doubled them, and text goes in data-bs-title, not title.
    const copy = document.getElementById('locus_copy_link');
    if (copy) {
        copy.addEventListener('click', () => {
            const minted = !!(root && root.dataset.pid);
            copyText(window.location.href, minted ? 'Link copied.' : 'Link copied. It is shareable but not permanent.');
        });
    }
    const copyPid = document.getElementById('locus_copy_pid');
    if (copyPid && root && root.dataset.entityUrl) {
        copyPid.addEventListener('click', () => copyText(root.dataset.entityUrl, 'Identifier copied. It is permanent; its membership is not.'));
    }
}

function init() {
    const root = document.getElementById('locus_page');
    const holder = document.getElementById('locus_recipe');
    if (!root || !holder) {                       // the error page, a frozen legacy locus, or a tombstone
        initControls(root);
        if (root && root.dataset.withdrawn === '1') publish({ resolved: false, kind: 'withdrawn', pid: root.dataset.pid });
        else publish({ resolved: false, kind: 'no_recipe' });
        return;
    }
    let recipe;
    try { recipe = JSON.parse(holder.textContent); } catch (e) { publish({ resolved: false, kind: 'bad_recipe_json' }); return; }
    initControls(root);
    if (root.dataset.withdrawn === '1') {         // a tombstone (place#308): shown, never re-run
        publish({ resolved: false, kind: 'withdrawn', pid: root.dataset.pid });
        return;
    }
    initMap();
    resolve(root, recipe);
}

// base_webpack.html injects entry bundles after the document is interactive, so a
// bare DOMContentLoaded listener would never fire (reference_deferred_scripts_readystate).
if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init);
else init();
