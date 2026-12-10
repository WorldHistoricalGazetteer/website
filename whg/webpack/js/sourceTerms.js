// The "Sources and licences" footer for a page that shows records from several
// sources (the Record page's concordance, the Locus page's members).
//
// Renders the `attribution` block the server builds with
// licensing.credit.source_terms: `{sources: [...], whg: overlay}`. Each source is
// a reference gazetteer (its registry licence and its own citation, verbatim) or a
// contributed dataset (its recorded licence, or an honest "no licence recorded").
// The server has already left out every source the viewer may not see; this only
// draws what it was given.

function esc(s) {
    return String(s ?? '').replace(/[&<>"']/g, (c) => ({
        '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
    }[c]));
}

function isHttp(u) {
    const s = String(u || '');
    return /^https?:\/\//i.test(s) || (s.startsWith('/') && !s.startsWith('//'));
}

function licenceHTML(src) {
    const lic = src.licence;
    if (!lic) {
        return `<span class="src-terms-none">${esc(src.licence_note || 'No licence recorded in WHG.')}</span>`;
    }
    const text = esc(lic.spdx_id || lic.label);
    const title = lic.label ? ` title="${esc(lic.label)}"` : '';
    return isHttp(lic.url)
        ? `<a href="${esc(lic.url)}" target="_blank" rel="noopener noreferrer license"${title}>${text}</a>`
        : `<span${title}>${text}</span>`;
}

function sourceItemHTML(src) {
    let name = esc(src.name || src.key);
    if (src.kind === 'contributed' && isHttp(src.page_url)) {
        name = `<a href="${esc(src.page_url)}">${name}</a>`;
    } else if (src.kind === 'reference' && isHttp(src.source_url)) {
        name = `<a href="${esc(src.source_url)}" target="_blank" rel="noopener noreferrer">${name}</a>`;
    }
    let who = '';
    if (src.kind === 'contributed' && (src.creators || []).length) {
        who = ` <span class="text-muted">by ${src.creators.map(esc).join('; ')}</span>`;
    } else if (src.kind === 'reference' && src.rights_holder) {
        who = ` <span class="text-muted">© ${esc(src.rights_holder)}</span>`;
    }
    const cite = src.citation
        ? `<div class="src-terms-cite text-muted">Cite as: ${esc(src.citation)}</div>` : '';
    return `<li class="src-terms-item" data-source-kind="${esc(src.kind)}" data-source-key="${esc(src.key)}">`
        + `${name}${who}: ${licenceHTML(src)}${cite}</li>`;
}

/** HTML for the footer, or '' when there is nothing to attribute. */
export function sourceTermsHTML(attribution, { heading = 'Sources and licences', intro = '' } = {}) {
    const sources = (attribution && attribution.sources) || [];
    if (!sources.length) return '';
    const whg = attribution.whg;
    const overlay = whg && whg.label
        ? `<p class="mb-0 text-muted">WHG's own contribution (its Links and the aggregation) is offered under `
          + (isHttp(whg.url) ? `<a href="${esc(whg.url)}" target="_blank" rel="noopener noreferrer license">${esc(whg.label)}</a>`
                             : esc(whg.label))
          + `, alongside each source's terms and never instead of them.</p>`
        : '';
    return `<h3 class="h6 mt-3 mb-1">${esc(heading)}</h3>`
        + (intro ? `<p class="mb-1 text-muted">${esc(intro)}</p>` : '')
        + `<ul class="list-unstyled mb-1 src-terms-list">${sources.map(sourceItemHTML).join('')}</ul>`
        + overlay;
}

/** Fill (and unhide) `el` with the footer; leaves it hidden when there is nothing. */
export function mountSourceTerms(el, attribution, opts) {
    if (!el) return;
    const html = sourceTermsHTML(attribution, opts);
    el.innerHTML = html;
    el.hidden = !html;
}
