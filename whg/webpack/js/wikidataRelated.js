// whg/webpack/js/wikidataRelated.js
//
// Beta: three buttons (People, Archaeology, Events) on the Record and Locus pages, beside the
// EDOPS Environment button. Each opens a modal listing what Wikidata holds about the Wikidata
// record(s) in the group / cluster: people born or died there, archaeological sites in it, events
// held there. The server (places/wikidata_related.py, places/views_enrichment.py) runs a fixed
// SPARQL query per kind, sends Wikidata nothing but the QIDs, and caches the answer. On a Locus
// page whose recipe has a date window the search is filtered on it (data.window,
// data.date_filter), and the modal says how.
// Nothing is fetched until a button is clicked; a reopen never refetches.
//
// wikidataButtonsHTML(cls)                       the three buttons' markup
// bindWikidataButtons(scopeEl, fetchKind)        wire the buttons inside scopeEl;
//     fetchKind(kind, langs) -> Promise<{ok, status, data, timeout?}> (enrichment.js fetchers)
//     -> {setAvailable(bool, why)}  for pages that know up front there is no Wikidata record.
//
// Language: the request carries an ordered list (preferredLanguages): the user's preference
// (?lang=, else the Profile's, seeded into localStorage by the base template), then the browser's
// languages. The server adds English last. Labels, each item's Wikipedia article and its one-
// paragraph extract come in the first of them that has one.
//
// Readiness for tests: window.__whgWikidata = {kind: 'idle'|'loading'|'ready'|'error', fetches}.

import { yearLabel } from './years.js';
import '../css/wikidataRelated.css';
import { getPreferredLanguage } from './languages.js';

const KINDS = {
    people: { label: 'People', icon: 'fa-user-group', title: 'People born or died here, from Wikidata',
        heading: 'People', blurb: 'People Wikidata records as born or died at a place in this area.' },
    archaeology: { label: 'Archaeology', icon: 'fa-trowel', title: 'Archaeological sites here, from Wikidata',
        heading: 'Archaeology', blurb: 'Archaeological sites, and anything Wikidata ties to an archaeological culture, in this area.' },
    events: { label: 'Events', icon: 'fa-calendar-days', title: 'Events held here, from Wikidata',
        heading: 'Events', blurb: 'Dated events Wikidata records as held at a place in this area.' },
};

const state = (window.__whgWikidata = window.__whgWikidata || { fetches: 0 });
let modalSeq = 0;

function esc(s) {
    return String(s ?? '').replace(/[&<>"']/g, (c) => (
        { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

/** Ordered, de-duplicated primary language codes: preference first, then the browser's. */
export function preferredLanguages() {
    const out = [];
    const add = (c) => {
        const code = String(c || '').toLowerCase().split('-')[0].split('_')[0];
        if (/^[a-z]{2,3}$/.test(code) && !out.includes(code)) out.push(code);
    };
    try { const p = getPreferredLanguage(); if (p && p !== 'local') add(p); } catch (e) { /* */ }
    try { (navigator.languages && navigator.languages.length ? navigator.languages : [navigator.language]).forEach(add); } catch (e) { /* */ }
    return out.slice(0, 5);
}

function wpLang(u) {
    const m = /^https:\/\/([a-z]{2,3})\.wikipedia\.org\//.exec(u || '');
    return m ? m[1] : null;
}

function safeUrl(u) {
    return typeof u === 'string' && /^https:\/\/([a-z.]+\.)?(wikidata|wikipedia)\.org\//.test(u) ? u : null;
}

export function wikidataButtonsHTML(cls = '') {
    return Object.entries(KINDS).map(([kind, k]) => (
        `<button type="button" class="btn btn-link btn-sm wd-open ${esc(cls)}" data-wd-kind="${kind}" `
        + `aria-haspopup="dialog" title="${esc(k.title)}"><i class="fa-solid ${k.icon} me-1" aria-hidden="true"></i>${esc(k.label)}</button>`
    )).join('');
}

function dates(kind, it) {
    if (kind === 'people') {
        const bits = [];
        if (it.start != null) bits.push(`b. ${yearLabel(it.start)}`);
        if (it.end != null) bits.push(`d. ${yearLabel(it.end)}`);
        return bits.join(' · ');
    }
    if (kind === 'events') {
        if (it.start == null) return '';
        return it.end != null && it.end !== it.start ? `${yearLabel(it.start)}–${yearLabel(it.end)}` : yearLabel(it.start);
    }
    // archaeology: years come back only when the search was filtered by date
    const bits = [];
    if (it.start != null) bits.push(`from ${yearLabel(it.start)}`);
    if (it.end != null) bits.push(`until ${yearLabel(it.end)}`);
    return bits.join(' · ');
}

function roleChips(it) {
    return (it.roles || []).map((r) => `<span class="wd-role">${esc(r)}</span>`).join('');
}

// windowed: the search was filtered by the recipe's dates, so an item without any is marked.
function itemHTML(kind, it, windowed) {
    const wp = safeUrl(it.wikipedia_url);
    const wd = safeUrl(it.wikidata_url);
    const main = wp || wd;
    const d = dates(kind, it) || (windowed && it.start == null && it.end == null ? 'no date in Wikidata' : '');
    const lg = wpLang(wp);
    const extract = it.extract
        ? `<div class="wd-extract">${esc(it.extract)}${/[.!?…。]$/.test(it.extract) ? '' : '…'}</div>` : '';
    return `<li class="wd-item"><div class="wd-item-head">`
        + `<a href="${esc(main)}" target="_blank" rel="noopener noreferrer" class="wd-label">${esc(it.label)}</a>`
        + (d ? `<span class="wd-dates">${esc(d)}</span>` : '') + roleChips(it)
        + `</div>`
        + (it.description ? `<div class="wd-desc">${esc(it.description)}</div>` : '')
        + extract
        + `<div class="wd-links small">`
        + (wp ? `<a href="${esc(wp)}" target="_blank" rel="noopener noreferrer" lang="${esc(lg)}">Wikipedia${lg && lg !== 'en' ? ` (${esc(lg)})` : ''}</a> · ` : '')
        + `<a href="${esc(wd)}" target="_blank" rel="noopener noreferrer">Wikidata ${esc(it.qid)}</a></div></li>`;
}

function sentence(kind, data) {
    const k = KINDS[kind];
    switch (data.status) {
        case 'no_location':
            return 'None of the records here has a location, so there is no area to search. Nothing was looked up.';
        case 'timeout':
            return `Wikidata took too long to answer. This usually means the place is very large or the list very long; `
                + `that is not the same as "none found". You can try again.`;
        case 'busy':
            return 'Wikidata asked us to slow down just now. Try again in a minute. This is not "none found".';
        case 'unavailable':
            return `Wikidata could not be reached${data.detail ? ` (${data.detail})` : ''}. This is not "none found". You can try again.`;
        case 'ok':
            return data.window
                ? `Wikidata lists no ${k.label.toLowerCase()} in this area that pass the date filter. `
                    + 'That means none are recorded with such dates, not that there were none.'
                : `Wikidata lists no ${k.label.toLowerCase()} in this area. `
                    + 'That means none are recorded there, not that there were none.';
        default:
            return 'The answer could not be read.';
    }
}

function render(body, kind, data) {
    const k = KINDS[kind];
    if (data.public === false) {
        body.innerHTML = '<p class="text-muted small mb-0">Shown for records in public datasets only, and this record\'s dataset is not public. Nothing was looked up or sent anywhere.</p>';
        return;
    }
    const items = data.items || [];
    const c = data.circle;
    const area = c ? `Searched within ${c.radius_km} km of ${c.lat.toFixed(3)}, ${c.lon.toFixed(3)}: the extent of `
        + `${c.points} located record${c.points === 1 ? '' : 's'} plus a margin`
        + (c.capped ? `. The area was cut to ${c.radius_km} km, so records farther out are not covered` : '') + '.' : '';
    const windowed = !!data.window;
    // said above the list and above a failure alike: what the search was restricted to
    let h = data.date_filter && data.status !== 'no_location'
        ? `<p class="wd-datefilter small">${esc(data.date_filter)}</p>` : '';
    if (data.status !== 'ok' || !items.length) {
        const retry = ['timeout', 'busy', 'unavailable'].includes(data.status);
        h += `<p class="wd-status${retry ? ' wd-status-warn' : ''}">${esc(sentence(kind, data))}</p>`;
        if (retry) h += '<button type="button" class="btn btn-sm btn-outline-secondary wd-retry">Try again</button>';
    } else {
        const order = windowed && data.window.undated && kind !== 'events'
            ? 'Dated matches first, then items with no date; each most widely documented first.'
            : 'Most widely documented first.';
        h += `<p class="small mb-2">${esc(k.blurb)} ${order}</p><ul class="wd-list">`
            + items.map((it) => itemHTML(kind, it, windowed)).join('') + '</ul>';
        if (data.truncated) {
            h += `<p class="small text-muted mt-2 mb-0">Only the first ${items.length} are shown; Wikidata holds more. `
                + 'Run the query on Wikidata to see them all.</p>';
        }
    }
    if (data.unlabelled_omitted) {
        h += `<p class="small text-muted mt-2 mb-0">${data.unlabelled_omitted} item${data.unlabelled_omitted === 1 ? '' : 's'} with no label in any language ${data.unlabelled_omitted === 1 ? 'was' : 'were'} left out.</p>`;
    }
    if (c) {
        const hasExtract = (data.items || []).some((i) => i.extract);
        h += `<p class="wd-foot small text-muted mt-3 mb-0">${esc(area)} From Wikidata (CC0). `
            + (hasExtract ? 'Summaries are from Wikipedia (CC BY-SA 4.0), in the first of your languages that has an article; follow the link for the full text and its authors. ' : '')
            + 'Wikidata is edited by volunteers and is incomplete and uneven: rank is the number of Wikimedia language links, '
            + 'which reflects how widely an item is documented, not how important it is.'
            + ((data.query_url || '').startsWith('https://query.wikidata.org/#')
                ? ` <a href="${esc(data.query_url)}" target="_blank" rel="noopener noreferrer">Run this query on Wikidata</a>.` : '')
            + '</p>';
    }
    body.innerHTML = h;
}

export function bindWikidataButtons(scopeEl, fetchKind) {
    if (!scopeEl || typeof fetchKind !== 'function') return null;
    const buttons = Array.from(scopeEl.querySelectorAll('[data-wd-kind]'));
    if (!buttons.length) return null;
    const n = ++modalSeq;
    const cache = {};
    const inflight = {};
    let modalEl = null;
    let modal = null;
    let current = null;
    let available = true;

    function ensureModal() {
        if (modalEl) return;
        modalEl = document.createElement('div');
        modalEl.className = 'modal fade wd-modal';
        modalEl.id = `wd_modal_${n}`;
        modalEl.tabIndex = -1;
        modalEl.setAttribute('aria-labelledby', `wd_modal_${n}_h`);
        modalEl.setAttribute('aria-hidden', 'true');
        modalEl.innerHTML = `<div class="modal-dialog modal-lg modal-dialog-scrollable"><div class="modal-content">
            <div class="modal-header"><h2 class="modal-title h5" id="wd_modal_${n}_h"></h2>
            <button type="button" class="btn-close" data-bs-dismiss="modal" aria-label="Close"></button></div>
            <div class="modal-body wd-body"></div>
            <div class="modal-footer"><button type="button" class="btn btn-sm btn-secondary" data-bs-dismiss="modal">Close</button></div>
            </div></div>`;
        document.body.appendChild(modalEl);
        const Modal = window.bootstrap && window.bootstrap.Modal;
        modal = Modal ? (Modal.getOrCreateInstance ? Modal.getOrCreateInstance(modalEl) : new Modal(modalEl)) : null;
    }

    async function load(kind) {
        const body = modalEl.querySelector('.wd-body');
        body.innerHTML = '<div class="enr-loading" role="status"><div class="spinner-border spinner-border-sm text-secondary me-2" aria-hidden="true"></div>'
            + '<span>Asking Wikidata… large places can take up to a minute.</span></div>';
        state[kind] = 'loading';
        state.fetches = (state.fetches || 0) + 1;
        const res = await fetchKind(kind, preferredLanguages());
        if (current !== kind) { delete inflight[kind]; if (res && res.ok && res.data) cache[kind] = res.data; return; }
        delete inflight[kind];
        if (!res || !res.ok || !res.data) {
            const why = res && res.status === 403 ? 'This is a beta feature and this account cannot see it.'
                : res && res.status === 429 ? 'Asked for too often just now; try again in a minute.'
                : res && res.timeout ? 'The request took too long.'
                : `It could not be loaded${res && res.status ? ` (HTTP ${res.status})` : ''}.`;
            body.innerHTML = `<p class="wd-status wd-status-warn">${esc(why)}</p><button type="button" class="btn btn-sm btn-outline-secondary wd-retry">Try again</button>`;
            body.querySelector('.wd-retry').addEventListener('click', () => open(kind));
            state[kind] = 'error';
            return;
        }
        cache[kind] = res.data;
        paint(kind);
    }

    function paint(kind) {
        const body = modalEl.querySelector('.wd-body');
        const data = cache[kind];
        render(body, kind, data);
        const retry = body.querySelector('.wd-retry');
        if (retry) {
            // A failure is not cached: Try again asks afresh.
            retry.addEventListener('click', () => { delete cache[kind]; open(kind); });
            state[kind] = 'error';
        } else {
            state[kind] = 'ready';
        }
    }

    function open(kind) {
        if (!KINDS[kind] || !available) return Promise.resolve();
        ensureModal();
        current = kind;
        const k = KINDS[kind];
        modalEl.querySelector('.modal-title').innerHTML = `<i class="fa-solid ${k.icon} me-2" aria-hidden="true"></i>${esc(k.heading)} `
            + '<span class="enr-badge">Wikidata</span>';
        if (modal) modal.show(); else modalEl.classList.add('show');
        if (cache[kind]) { paint(kind); return Promise.resolve(); }
        if (!inflight[kind]) inflight[kind] = load(kind);
        return inflight[kind];
    }

    buttons.forEach((b) => b.addEventListener('click', () => open(b.dataset.wdKind)));
    state.kinds = Object.keys(KINDS);
    buttons.forEach((b) => { state[b.dataset.wdKind] = state[b.dataset.wdKind] || 'idle'; });

    function setAvailable(ok, why) {
        available = !!ok;
        buttons.forEach((b) => {
            b.disabled = !available;
            b.title = available ? KINDS[b.dataset.wdKind].title : (why || 'No Wikidata record here');
        });
    }
    return { open, setAvailable };
}

// ── Nearby Wikipedia articles (the Elsewhere panel) ───────────────────────────────────────────
// A "Nearby on Wikipedia" block inside the Elsewhere card: Wikipedia's own coordinate search
// around the same circle, summaries included. Asked only on click, like the buttons.
// mountNearby(slotEl, fetchNearby, {datedSearch}) -> {setAvailable(bool, why)};
// fetchNearby(langs) -> Promise<{ok,status,data}>. datedSearch: the page's recipe has a date
// window; the server filters the articles by their Wikidata dates (place#370) and the block says
// what was filtered (data.date_filter, data.filter).
const NEARBY_WORDS = {
    no_location: 'None of the records here has a location, so there is no area to search. Nothing was looked up.',
    timeout: 'Wikipedia took too long to answer. That is not the same as "none found". You can try again.',
    busy: 'Wikipedia asked us to slow down just now. Try again in a minute. This is not "none found".',
    unavailable: 'Wikipedia could not be reached. This is not "none found". You can try again.',
};
const NEARBY_DATE_WORDS = 'The dates of the nearby articles could not be checked: Wikidata did not answer. '
    + 'This is not "none found". You can try again.';

// "Checked 100 articles; 12 pass. Left out: 60 with no date, 28 outside the window."
function filterCounts(data) {
    const f = data.filter;
    if (!f) return '';
    const n = (k) => `${k} article${k === 1 ? '' : 's'}`;
    const kept = !!(data.window && data.window.undated);
    const out = [];
    if (!kept && f.undated) out.push(`${f.undated} undated`);
    if (f.outside) out.push(`${f.outside} outside the window`);
    return `Checked ${n(f.checked)}; ${f.passed} ${f.passed === 1 ? 'is' : 'are'} kept`
        + (kept && f.undated ? ` (${f.undated} of them undated)` : '') + '.'
        + (out.length ? ` Left out: ${out.join(', ')}.` : '')
        + (f.passed > (data.items || []).length ? ` The nearest ${(data.items || []).length} are shown, dated ones first.` : '')
        + (f.pool_cut ? ' Only the articles nearest the centre were checked, so there may be others farther out.' : '');
}

function nearbyDates(it) {
    if (it.dated === false) {
        return it.end_only == null ? 'no date in Wikidata' : `no start date in Wikidata (ends ${yearLabel(it.end_only)})`;
    }
    if (it.start == null && it.end == null) return '';
    if (it.start === it.end) return yearLabel(it.start);
    return `${it.start == null ? '…' : yearLabel(it.start)}–${it.end == null ? '…' : yearLabel(it.end)}`;
}

export function mountNearby(slotEl, fetchNearby, { datedSearch = false } = {}) {
    if (!slotEl || typeof fetchNearby !== 'function') return null;
    slotEl.innerHTML = '<h3 class="rs-card-subtitle"><i class="fa-brands fa-wikipedia-w rs-icon" aria-hidden="true"></i>Nearby on Wikipedia</h3>'
        + '<p class="small rs-muted mb-1">Articles Wikipedia places in the same area. Nothing is looked up until you ask, '
        + 'and then only a rounded location and a radius are sent to Wikipedia.</p>'
        + (datedSearch ? '<p class="small rs-muted mb-1 wd-nearby-dated">Filtered by the recipe\'s date window, using '
            + 'dates from Wikidata: the articles found are looked up there.</p>' : '')
        + '<button type="button" class="btn btn-sm btn-outline-secondary wd-nearby-show" aria-expanded="false">Show nearby articles</button>'
        + '<div class="wd-nearby-body mt-2" aria-live="polite"></div>';
    const button = slotEl.querySelector('.wd-nearby-show');
    const body = slotEl.querySelector('.wd-nearby-body');
    state.nearby = 'idle';
    let busy = false;
    let done = false;
    let available = true;

    function paint(data) {
        const items = data.items || [];
        const note = data.date_filter ? `<p class="wd-datefilter small">${esc(data.date_filter)}</p>` : '';
        if (data.status !== 'ok') {
            const why = data.failed_step === 'dates' ? NEARBY_DATE_WORDS : (NEARBY_WORDS[data.status] || 'The answer could not be read.');
            body.innerHTML = `${note}<p class="wd-status wd-status-warn small mb-1">${esc(why)}</p>`;
            state.nearby = 'error';
            button.textContent = 'Try again';
            return;
        }
        done = true;
        button.hidden = true;
        state.nearby = 'ready';
        const counts = filterCounts(data);
        const partial = data.partial
            ? '<p class="wd-status wd-status-warn small mb-1">Part of the search did not answer, so this list may be incomplete.</p>' : '';
        const tally = counts ? `<p class="small mb-1 wd-nearby-counts">${esc(counts)}</p>` : '';
        if (!items.length) {
            body.innerHTML = note + tally + (data.filter && data.filter.checked
                ? '<p class="small mb-0">None of the articles checked passes the date filter. That means none are '
                    + 'recorded with such dates, not that there is nothing from that time.</p>'
                : '<p class="small mb-0">Wikipedia lists no articles with a location in this area. '
                    + 'That means none are recorded there, not that there are none.</p>');
            return;
        }
        const cut = data.radius_cut ? ` Wikipedia searches at most ${data.radius_km} km, so the area was cut to that.` : '';
        body.innerHTML = `${note}${tally}${partial}<ul class="wd-list wd-nearby-list">${items.map((it) => {
            const url = safeUrl(it.url);
            return `<li class="wd-item"><div class="wd-item-head"><a href="${esc(url)}" target="_blank" rel="noopener noreferrer" `
                + `class="wd-label" lang="${esc(it.lang)}">${esc(it.title)}</a>`
                + (it.dist_km != null ? `<span class="wd-dates">${esc(it.dist_km)} km</span>` : '')
                + (data.window && nearbyDates(it) ? `<span class="wd-dates">${esc(nearbyDates(it))}</span>` : '')
                + (it.lang !== 'en' ? `<span class="wd-role">${esc(it.lang)}</span>` : '') + '</div>'
                + (it.extract ? `<div class="wd-extract">${esc(it.extract)}${/[.!?…。]$/.test(it.extract) ? '' : '…'}</div>` : '')
                + '</li>';
        }).join('')}</ul>`
            + `<p class="small text-muted mt-2 mb-0">${data.window && data.window.undated ? 'Dated matches first, then nearest' : 'Nearest first'}, within ${esc(data.radius_km)} km of the records.${esc(cut)} `
            + 'Summaries from Wikipedia (CC BY-SA 4.0); follow a link for the full article and its authors.</p>';
    }

    async function ask() {
        if (busy || done || !available) return;
        busy = true;
        button.disabled = true;
        body.innerHTML = '<div class="enr-loading" role="status"><div class="spinner-border spinner-border-sm text-secondary me-2" aria-hidden="true"></div><span>Asking Wikipedia…</span></div>';
        state.nearby = 'loading';
        const res = await fetchNearby(preferredLanguages());
        busy = false;
        button.disabled = false;
        if (!res || !res.ok || !res.data) {
            body.innerHTML = `<p class="wd-status wd-status-warn small mb-1">${esc(res && res.status === 403
                ? 'This is a beta feature and this account cannot see it.'
                : res && res.status === 429 ? 'Asked for too often just now; try again in a minute.'
                    : 'It could not be loaded.')}</p>`;
            state.nearby = 'error';
            button.textContent = 'Try again';
            return;
        }
        paint(res.data);
    }

    button.addEventListener('click', () => { button.setAttribute('aria-expanded', 'true'); ask(); });
    return {
        setAvailable(ok, why) {
            available = !!ok;
            button.disabled = !available;
            if (!available) button.title = why || 'No area to search';
        },
    };
}
