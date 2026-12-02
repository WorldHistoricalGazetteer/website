// atlasPeriod.js — choose the Atlas Date Range from a PeriodO period (place#366).
//
// The picker only FILLS the years: atlas.js owns the date window and applies it
// exactly as it would a hand-set one. The row is rendered by the template only
// for beta testers, since the PeriodO search goes through the gateway, which
// answers an anonymous caller with an empty list.

import debounce from 'lodash/debounce';
import { formatYear } from './utilities';

const ENDPOINT = '/reconcile/periods/suggest';
const LIMIT = 20;

function esc(s) {
    return String(s == null ? '' : s)
        .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}

/** "1368 to 1644", "800 BCE to ?" — a side the record does not bound reads "?". */
export function periodYears(p) {
    const side = (y) => (Number.isFinite(y) ? formatYear(y) : '?');
    return `${side(p.start)} to ${side(p.stop)}`;
}

/**
 * Wire the picker.
 *
 * @param {object} callbacks
 * @param {(period: object) => void} callbacks.onPick — a period with at least one year
 * @param {() => void} callbacks.onRemove — the field's remove button
 * @returns {{clear: () => void}} clear() empties the field without calling back
 */
export function initPeriodPicker({ onPick, onRemove }) {
    const control = document.getElementById('temporal_control');
    const openBtn = document.getElementById('temporal_period_btn');
    const panel = document.getElementById('temporal_period_panel');
    const input = document.getElementById('temporal_period_input');
    const list = document.getElementById('temporal_period_results');
    const value = document.getElementById('temporal_period_value');
    const actions = document.getElementById('temporal_period_actions');
    if (!control || !openBtn || !panel || !input || !list || !value || !actions) return { clear: () => {} };
    const placeholder = value.textContent;

    let results = [];
    let inFlight = null;

    const setOpen = (open) => {
        panel.hidden = !open;
        openBtn.setAttribute('aria-expanded', String(open));
        control.classList.toggle('temporal-period-open', open);
        if (open) input.focus();
    };

    const message = (text) => { list.innerHTML = `<div class="temporal-period-note">${esc(text)}</div>`; };

    const render = () => {
        if (!results.length) {
            message('No matching periods came back. If you expected some, try again.');
            return;
        }
        list.innerHTML = results.map((p, i) => {
            const usable = Number.isFinite(p.start) || Number.isFinite(p.stop);
            const where = (p.ccodes || []).slice(0, 6).join(', ') + ((p.ccodes || []).length > 6 ? ', …' : '');
            return `<button type="button" class="temporal-period-hit" data-i="${i}" ${usable ? '' : 'disabled'}>
                <span class="temporal-period-label">${esc(p.label)}</span>
                <span class="temporal-period-meta">${usable ? esc(periodYears(p)) : 'no years recorded'}${where ? ` · ${esc(where)}` : ''}</span>
            </button>`;
        }).join('');
    };

    const search = async () => {
        const q = input.value.trim();
        if (inFlight) inFlight.abort();
        if (q.length < 2) { results = []; list.innerHTML = ''; return; }
        inFlight = new AbortController();
        const { signal } = inFlight;
        message('Searching PeriodO…');
        try {
            const r = await fetch(`${ENDPOINT}?${new URLSearchParams({ q, limit: LIMIT })}`,
                { credentials: 'same-origin', signal, headers: { Accept: 'application/json' } });
            if (!r.ok) throw new Error(`HTTP ${r.status}`);
            const body = await r.json();
            if (signal.aborted) return;
            results = Array.isArray(body.result) ? body.result : [];
            render();
        } catch (e) {
            if (signal.aborted) return;
            results = [];
            message('The PeriodO search failed. Try again.');
        }
    };
    const debouncedSearch = debounce(search, 300);

    const show = (p) => {
        const href = String(p.uri || '').replace(/^http:\/\//, 'https://');
        const link = href.startsWith('https://')
            ? `<a href="${esc(href)}" target="_blank" rel="noopener" title="View this definition on PeriodO"><i class="fas fa-external-link-alt"></i></a>`
            : '';
        value.textContent = p.label;
        value.classList.remove('is-empty');
        openBtn.title = `${p.label} (${periodYears(p)})`;
        actions.innerHTML = `${link}<button type="button" class="temporal-period-remove" aria-label="Remove the period" title="Remove the period">&times;</button>`;
        actions.hidden = false;
    };

    const clear = () => {
        value.textContent = placeholder;
        value.classList.add('is-empty');
        openBtn.removeAttribute('title');
        actions.hidden = true;
        actions.innerHTML = '';
    };

    openBtn.addEventListener('click', () => setOpen(panel.hidden));
    input.addEventListener('input', debouncedSearch);
    input.addEventListener('keydown', (e) => { if (e.key === 'Enter') { e.preventDefault(); search(); } });
    panel.addEventListener('keydown', (e) => {
        // The date control steps a locked year with the arrow keys: not while typing here.
        e.stopPropagation();
        if (e.key === 'Escape') { setOpen(false); openBtn.focus(); }
    });
    list.addEventListener('click', (e) => {
        const hit = e.target.closest('.temporal-period-hit');
        if (!hit || hit.disabled) return;
        const period = results[Number(hit.dataset.i)];
        if (!period) return;
        setOpen(false);
        show(period);
        onPick(period);
    });
    actions.addEventListener('click', (e) => {
        if (!e.target.closest('.temporal-period-remove')) return;
        clear();
        onRemove();
    });
    document.addEventListener('click', (e) => {
        // Only a real click: MapLibre clicks its own attribution button as the map
        // loads, which would shut the list under the user's cursor.
        if (e.isTrusted && !panel.hidden && !e.target.closest('#temporal_period_row')) setOpen(false);
    });

    return { clear };
}
