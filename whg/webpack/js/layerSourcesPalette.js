// /whg/webpack/js/layerSourcesPalette.js
/**
 * Layer Sources palette for the Atlas page.
 *
 * Renders radio-button source selector (OSM, OHM, PeriodO, etc.)
 * and a compact boundary-level dropdown (visible only when a
 * boundary source — OSM or OHM — is selected).
 *
 * Namespace (osm/ohm) is inferred from the selected source,
 * eliminating the separate Modern / Historical toggle.
 */

import heroMap from './heroMap';
import { formatYearWindow } from './utilities';

/* ── Boundary tier definitions ──
 *
 * A tier is a *group* of OSM/OHM ``admin_level`` values, not a single one, and
 * the groups are exactly those the whg-context style already uses for its
 * boundary line and label layers (``*-line-continental`` = 0,1; ``-country`` =
 * 2; ``-state`` = 3,4; ``-district`` = 5,6; ``-local`` = 7..11).
 *
 * Single levels were the root of place#156's "unpredictable" filtering:
 *   • the fill layer was filtered to one level while the outlines were drawn
 *     for the whole pair, so the map showed borders that could not be clicked;
 *   • ``admin_level`` is not comparable between countries — 3 and 5 are used by
 *     only a handful of them (a z4 tile over western Europe carries 14 features
 *     at level 3 against 206 at level 4), so those two settings looked broken;
 *   • levels 9–11 carry the dense urban data in OSM and had no setting at all.
 *
 * ``autoFrom`` is the zoom at which the tier takes over when *Auto by zoom* is
 * on, chosen to match the zoom range over which the style is willing to draw
 * that tier's linework. */
const BOUNDARY_TIERS = [
    { value: 'off',         label: 'Off',                     levels: null,  autoFrom: null },
    { value: 'continental', label: 'Continent / world region', levels: ['0', '1'], autoFrom: 0 },
    { value: 'country',     label: 'Country',                  levels: ['2'], autoFrom: 2.5 },
    { value: 'state',       label: 'State / province',         levels: ['3', '4'], autoFrom: 4 },
    { value: 'district',    label: 'District / county',        levels: ['5', '6'], autoFrom: 6 },
    { value: 'local',       label: 'Municipality / locality',  levels: ['7', '8', '9', '10', '11'], autoFrom: 8 },
];

/* Selectable tiers, coarsest first — BOUNDARY_TIERS without the Off row. */
const SELECTABLE_TIERS = BOUNDARY_TIERS.filter(t => t.levels);

function tierByValue(value) {
    return BOUNDARY_TIERS.find(t => t.value === value) || null;
}

/** Coarsest-to-finest tier whose ``autoFrom`` the given zoom has reached. */
function tierForZoom(zoom) {
    let chosen = SELECTABLE_TIERS[0];
    for (const t of SELECTABLE_TIERS) {
        if (zoom >= t.autoFrom) chosen = t;
    }
    return chosen;
}

/** "4" or "3–4" or "7–11" — the admin_level values a tier covers. */
function tierLevelRange(tier) {
    if (!tier || !tier.levels) return '';
    const first = tier.levels[0];
    const last = tier.levels[tier.levels.length - 1];
    return first === last ? first : `${first}–${last}`;
}

/**
 * What kind of area a boundary feature is, for display: "District / county
 * (admin level 6)" for an OSM/OHM admin level, "civil parish" for a tag value,
 * '' when the tile says nothing.
 */
export function describeBoundary(boundary) {
    const value = String(boundary ?? '').trim();
    const tier = SELECTABLE_TIERS.find(t => t.levels.includes(value));
    if (tier) return `${tier.label} (admin level ${value})`;
    return value.replace(/[_:-]+/g, ' ');
}

/**
 * The text of a tier's ``<option>``. A tier that *Auto by zoom* chose is
 * prefixed "Auto: " so the closed select never reads as a choice the user
 * made (place#317): the tier is picked from the opening zoom before anyone
 * has touched the control, and a bare "Municipality / locality" there looked
 * like a stray setting.
 */
function tierOptionLabel(tier, autoChosen) {
    const range = tier.levels ? ` (${tierLevelRange(tier)})` : '';
    return `${autoChosen ? 'Auto: ' : ''}${tier.label}${range}`;
}

/* Sources that support admin-tier filtering (the Boundary Level dropdown).
   osm_misc, po, clio, nl are boundary-bearing but untiered: their
   ``boundary`` field carries tag values or single class strings, not the
   string admin levels "0".."11" that osm/ohm use. */
const TIERED_SOURCES = new Set(['osm', 'ohm']);

/* Map a gazetteer / palette source id to the boundary tile source-layer
   in the whg-context style. After the OSM/OHM tileset rename the mapping
   is identity except for WHG-namespaced ids: ``whg:892`` becomes
   ``whg-892`` to match the tileserver naming. */
function tileSourceFor(sourceId) {
    return (sourceId || '').replace(':', '-');
}

/* Tooltip descriptions are now carried per-row by the registry-driven
   data feed (``available_sources`` in search/views.py::AtlasPageView).
   Each row provides a ``description`` string used as the tooltip text. */

export default class LayerSourcesPalette {
    /**
     * @param {string} panelSelector  – CSS selector for the panel container
     * @param {string} _toggleSelector – (unused, kept for API compat)
     * @param {Array}  sources        – [{id, label, enabled, coming_soon?}]
     */
    constructor(panelSelector, _toggleSelector, sources) {
        this._panel = document.querySelector(panelSelector);
        this._sources = sources || [];

        // With radio buttons only one source is active at a time
        const enabledSource = this._sources.find(s => s.enabled);
        this._activeSource = enabledSource ? enabledSource.id : (this._sources[0]?.id || 'osm');
        this._activeSources = [this._activeSource];
        // The region source last on show, to return to after exploring a gazetteer.
        this._regionSource = this._activeSource;
        this._regionTier = null;

        // Namespace is inferred from the selected source
        this._currentNamespace = this._inferNamespace(this._activeSource);

        this._currentTier = null;      // BOUNDARY_TIERS entry, or null when off
        this._shownSource = null;      // tile source the current tier was applied to
        this._autoAdmin = true;
        this._boundariesVisible = false;
        this._probeToken = 0;          // cancels a superseded empty-tier probe

        this._init();
    }

    /* ──────────────────────────────────────────────────────────────── */
    /*  Init                                                           */
    /* ──────────────────────────────────────────────────────────────── */

    _init() {
        // ── Source radio buttons ──
        let html = '<span class="layer-panel-section-label">Source</span>';

        this._sources.forEach(s => {
            const tooltip = s.description || s.label;
            const checked = s.id === this._activeSource ? 'checked' : '';
            const disabled = s.enabled === false ? 'disabled' : '';
            html += `
                <div class="layer-source-item">
                    <div class="form-check">
                        <input class="form-check-input layer-source-radio" type="radio"
                               name="layer_source" id="layer_src_${s.id}" value="${s.id}"
                               ${checked} ${disabled}>
                        <label class="form-check-label" for="layer_src_${s.id}"
                               data-bs-toggle="tooltip" data-bs-placement="right"
                               data-bs-title="${tooltip}">
                            ${s.label}
                        </label>
                    </div>
                </div>`;
        });

        // Untiered sources have no boundary-level section to explain them.
        html += `
            <p id="untiered_source_help" class="layer-panel-help-text"
               style="${TIERED_SOURCES.has(this._activeSource) ? 'display:none' : ''}">
                Click an area on the map to select it, zooming in first if only a
                shaded coverage area is shown. Name search isn't available for
                this source yet (planned).
            </p>`;

        // ── Boundary level section (hidden by default, shown for OSM/OHM) ──
        html += `
            <div id="boundary_level_section"
                 style="${TIERED_SOURCES.has(this._activeSource) ? '' : 'display:none'}">
                <hr class="layer-panel-divider">
                <span class="layer-panel-section-label">Boundaries</span>
                <p class="layer-panel-help-text">
                    Set the administrative level of boundaries displayed on the map.
                    Click a boundary polygon to select it as a region constraint.
                </p>
                <select id="boundary_level_select" class="form-select form-select-sm">
                    ${BOUNDARY_TIERS.map(t =>
                        `<option value="${t.value}">${tierOptionLabel(t, false)}</option>`
                    ).join('')}
                </select>
                <div class="admin-auto-toggle">
                    <div class="form-check form-switch">
                        <input class="form-check-input" type="checkbox" id="admin_auto_zoom" checked>
                        <label class="form-check-label" for="admin_auto_zoom">Auto by zoom</label>
                    </div>
                </div>
                <p id="boundary_level_status" class="layer-panel-help-text boundary-level-status"></p>
                <p class="layer-panel-help-text" style="margin-top:4px;">
                    Each setting groups the <em>admin_level</em> values that mean the
                    same thing across countries — they are not used consistently
                    worldwide, so some levels are empty in some places.
                    When <em>Auto by zoom</em> is on the level follows the zoom, and
                    steps to the nearest level that has anything to show here.
                </p>
            </div>`;

        this._panel.innerHTML = html;

        // ── Initialise Bootstrap tooltips ──
        this._panel.querySelectorAll('[data-bs-toggle="tooltip"]').forEach(el => {
            new bootstrap.Tooltip(el, { trigger: 'hover' });
        });


        // ── Wire source radio buttons ──
        this._panel.querySelectorAll('.layer-source-radio').forEach(radio => {
            radio.addEventListener('change', () => {
                if (!radio.checked) return;
                this._activeSource = radio.value;
                this._regionSource = radio.value;
                this._activeSources = [this._activeSource];
                this._currentNamespace = this._inferNamespace(this._activeSource);

                const isTiered = TIERED_SOURCES.has(this._activeSource);
                const boundarySection = this._panel.querySelector('#boundary_level_section');
                if (boundarySection) {
                    boundarySection.style.display = isTiered ? '' : 'none';
                }
                const untieredHelp = this._panel.querySelector('#untiered_source_help');
                if (untieredHelp) untieredHelp.style.display = isTiered ? 'none' : '';

                if (isTiered) {
                    // Apply the boundary tier filter — auto-pick by zoom if auto
                    // is on, otherwise reuse the tier the user chose. OSM and OHM
                    // populate wildly different admin levels, so a source change
                    // has to re-probe even when the tier is unchanged.
                    if (this._autoAdmin) {
                        this._applyAutoTier();
                    } else if (this._currentTier) {
                        this._updateBoundaryFilter();
                    }
                } else {
                    // Untiered: show every feature in this source's tileset.
                    this._currentTier = null;
                    this._shownSource = tileSourceFor(this._activeSource);
                    this._boundariesVisible = true;
                    this._setStatus('');
                    heroMap.showBoundaries({ source: this._shownSource });
                }

                this._onSourcesChange();
            });
        });

        // ── Wire boundary level dropdown ──
        const select = this._panel.querySelector('#boundary_level_select');
        if (select) {
            select.addEventListener('change', () => {
                // A manual pick switches auto off FIRST: _updateBoundaryFilter
                // re-labels the options through _syncSelect, and with auto
                // still on it would stamp the user's own choice "Auto: …".
                this._autoAdmin = false;
                const autoCheck = this._panel.querySelector('#admin_auto_zoom');
                if (autoCheck) autoCheck.checked = false;
                const tier = tierByValue(select.value);
                if (!tier || !tier.levels) {
                    this._currentTier = null;
                    this._boundariesVisible = false;
                    heroMap.hideBoundaries();
                    this._setStatus('');
                    this._syncSelect();
                } else {
                    this._currentTier = tier;
                    this._boundariesVisible = true;
                    this._updateBoundaryFilter();
                }
            });
        }

        // ── Wire auto-zoom toggle ──
        const autoCheck = this._panel.querySelector('#admin_auto_zoom');
        if (autoCheck) {
            autoCheck.addEventListener('change', () => {
                this._autoAdmin = autoCheck.checked;
                if (this._autoAdmin) {
                    this._applyAutoTier();
                } else {
                    // The tier stays; it is now the user's, so drop the "Auto:" prefix.
                    this._syncSelect();
                }
            });
        }

        // ── Setup zoom-based auto-switching ──
        this._setupZoomAutoSwitch();
    }

    /* ──────────────────────────────────────────────────────────────── */
    /*  Namespace inference                                             */
    /* ──────────────────────────────────────────────────────────────── */

    /** Map source id to the namespace used by boundary tiles. Identity:
     *  the layer-sources palette and the registry use the same id strings,
     *  so the namespace is just the source id. */
    _inferNamespace(sourceId) {
        return sourceId || 'osm';
    }

    /* ──────────────────────────────────────────────────────────────── */
    /*  Boundary filter                                                */
    /* ──────────────────────────────────────────────────────────────── */

    _updateBoundaryFilter() {
        if (!this._currentTier) {
            this._shownSource = null;
            heroMap.hideBoundaries();
            this._setStatus('');
            return;
        }
        // Only tiered sources reach this path (osm/ohm). Untiered sources
        // render via the radio change handler with no boundaryValues.
        this._shownSource = tileSourceFor(this._activeSource);
        heroMap.showBoundaries({
            source: this._shownSource,
            boundaryValues: this._currentTier.levels,
        });
        this._syncSelect();
        this._probeTier();
    }

    /**
     * Reflect the active tier in the dropdown (auto changes it behind the
     * user), and say so: while *Auto by zoom* is on, the tier it chose reads
     * "Auto: Country (2)" rather than a bare "Country (2)" (place#317).
     */
    _syncSelect() {
        const select = this._panel.querySelector('#boundary_level_select');
        if (!select) return;
        const current = this._currentTier ? this._currentTier.value : 'off';
        for (const opt of select.options) {
            const tier = tierByValue(opt.value);
            if (!tier) continue;
            const label = tierOptionLabel(tier, this._autoAdmin && !!tier.levels && opt.value === current);
            if (opt.textContent !== label) opt.textContent = label;
        }
        select.value = current;
    }

    _setStatus(text, muted = false) {
        const el = this._panel.querySelector('#boundary_level_status');
        if (!el) return;
        el.textContent = text;
        el.classList.toggle('boundary-level-status--empty', !!muted);
    }

    /**
     * The readout for a tier, distinguishing the two ways it can come up empty
     * (place#234).
     *
     * With a date filter active, "nothing here" is ambiguous and the two causes
     * want different responses: a level this source does not use here means try
     * another tier, whereas a populated level with nothing in the window means
     * widen the dates or switch mode. `countBoundaryFeatures` is therefore called
     * twice — once for the level alone, once with the date window AND-ed in — and
     * the pair says which it is. With the filter off the clause is null, so the
     * two counts are equal and the wording collapses to what it always was.
     *
     * @returns {[string, boolean]} the message and whether to style it as empty
     */
    _tierStatus(source, tier) {
        const label = tier.label.toLowerCase();
        const level = heroMap.countBoundaryFeatures(source, tier.levels);
        const temporal = heroMap.temporalState();
        if (!temporal) {
            return level > 0
                ? [`${level} ${level === 1 ? 'region' : 'regions'} here`, false]
                : [`No ${label} boundaries here — try another level`, true];
        }
        const window = formatYearWindow(temporal.fromYear, temporal.toYear);
        if (level === 0) {
            // Structurally absent: the date filter is irrelevant to this one, so
            // don't mention it and send the user to another tier.
            return [`No ${label} boundaries here — try another level`, true];
        }
        const inPeriod = heroMap.countBoundaryFeatures(source, tier.levels, { temporal: true });
        if (inPeriod === 0) {
            return [`${level} ${label} ${level === 1 ? 'boundary' : 'boundaries'} here, `
                + `but none in ${window} — widen the dates or switch mode`, true];
        }
        if (inPeriod === level) {
            return [`${level} ${level === 1 ? 'region' : 'regions'} here, all in ${window}`, false];
        }
        return [`${inPeriod} of ${level} ${label} `
            + `${level === 1 ? 'region' : 'regions'} in ${window}`, false];
    }

    /* ──────────────────────────────────────────────────────────────── */
    /*  Auto tier switching                                            */
    /* ──────────────────────────────────────────────────────────────── */

    _setupZoomAutoSwitch() {
        heroMap.init().then(() => {
            // ``moveend`` as well as ``zoomend``: which admin levels exist is a
            // property of *where* you are, not only how far in you are, so
            // panning from a country that uses level 4 to one that does not has
            // to re-pick. Both fire once per gesture, so this is not chatty.
            const reapply = () => {
                // The opening globe spin is a ``jumpTo`` per animation frame,
                // so it emits ``moveend`` ~60 times a second (place#317). Each
                // call here would re-arm an idle listener and a timer; and
                // nothing the spin changes (longitude only) can alter the
                // tier. Any zoom stops the spin before its ``zoomend``, so a
                // deep-linked ``?z=`` still gets through.
                if (heroMap.isSpinning) return;
                if (this._autoAdmin && TIERED_SOURCES.has(this._activeSource)) {
                    this._applyAutoTier();
                } else if (this._currentTier) {
                    this._probeTier();
                }
            };
            heroMap.map.on('zoomend', reapply);
            heroMap.map.on('moveend', reapply);
            // The opening view gets its tier deliberately, not as a side effect
            // of the first move: *Auto by zoom* is on from the start, so the
            // select shows what auto chose for the opening zoom (labelled
            // "Auto: …") rather than "Off" until something nudges the map.
            if (this._autoAdmin && TIERED_SOURCES.has(this._activeSource)) {
                this._applyAutoTier();
            }
        });
    }

    /**
     * Pick and apply the tier for the current view.
     *
     * The zoom proposes a tier; the data decides. ``admin_level`` coverage is
     * wildly uneven — OHM's data sits at levels 2–4 whatever the zoom, and
     * plenty of countries skip a level entirely — so a purely zoom-driven
     * choice regularly resolved to an empty map with nothing to explain it
     * (place#156). If the proposed tier has nothing here, the nearest tier that
     * does is substituted, and the panel says so.
     *
     * While the source is already on screen the substitution is resolved
     * *before* the filter is touched, from the source data rather than from
     * what is painted, so the map never flashes through an empty tier on the
     * way to a populated one. A source being switched *to* is different: a
     * tileset with no visible layer is never fetched, so there would be
     * nothing to count and the panel would wait for ever on a source it had
     * not yet asked for. There, the zoom's tier goes on first and is corrected
     * once the tiles land.
     */
    _applyAutoTier() {
        if (!heroMap.map) return;
        if (!TIERED_SOURCES.has(this._activeSource)) return;

        const wanted = tierForZoom(heroMap.map.getZoom());
        const showFirst = tileSourceFor(this._activeSource) !== this._shownSource;
        if (showFirst) this._showTier(wanted);
        this._whenSettled(() => {
            const source = tileSourceFor(this._activeSource);
            const count = heroMap.countBoundaryFeatures(source, wanted.levels);
            if (count > 0) {
                this._showTier(wanted);
                this._setStatus(...this._tierStatus(source, wanted));
                return true;
            }
            // Auto-tier falls back on the LEVEL count only, never the in-period
            // count: a tier that is populated but empty for the chosen window is
            // still the right tier, and jumping away from it would make the map
            // hop between levels as the date sliders move. The date situation is
            // explained in the status line instead (place#234).
            const next = this._nextNonEmptyTier(wanted, source);
            if (next) {
                this._showTier(next);
                const [detail] = this._tierStatus(source, next);
                this._setStatus(
                    `No ${wanted.label.toLowerCase()} boundaries here — showing `
                    + `${next.label.toLowerCase()} instead: ${detail.toLowerCase()}`);
                return true;
            }
            // Empty at every level is what a source whose tiles have not yet
            // arrived also looks like, so ask to be called again rather than
            // announcing a blank map that is really still loading.
            return false;
        });
    }

    /** Report how much the manually-chosen tier has to show, without changing it. */
    _probeTier() {
        if (!heroMap.map || !this._currentTier) return;
        this._whenSettled(() => {
            const tier = this._currentTier;
            if (!tier) return true;
            const source = tileSourceFor(this._activeSource);
            const count = heroMap.countBoundaryFeatures(source, tier.levels);
            if (count > 0) {
                this._setStatus(...this._tierStatus(source, tier));
                return true;
            }
            // Distinguish "this level is empty here" from "nothing has loaded".
            // Deliberately the untimed count: with a date filter on, a source
            // whose every feature falls outside the window would otherwise look
            // like tiles that had not arrived, and the panel would wait for ever.
            if (heroMap.countBoundaryFeatures(source, null) === 0) return false;
            this._setStatus(...this._tierStatus(source, tier));
            return true;
        });
    }

    /** Show a tier, skipping the work if it is already the one on screen. */
    _showTier(tier) {
        this._boundariesVisible = true;
        const source = tileSourceFor(this._activeSource);
        if (tier === this._currentTier && source === this._shownSource) return;
        this._currentTier = tier;
        this._shownSource = source;
        heroMap.showBoundaries({ source, boundaryValues: tier.levels });
        this._syncSelect();
    }

    /**
     * Run ``fn`` once the map has settled, cancelling any earlier pending call.
     * Tiles for a new view arrive asynchronously and an empty count taken
     * mid-flight would trigger a pointless substitution.
     *
     * Never reads on the current frame, even when the map claims to be
     * idle: immediately after ``moveend`` the tiles that are "loaded" are
     * still the *previous* view's, so a count taken then describes where the
     * user came from — which is exactly how a district-level view of Nebraska
     * came back empty and got substituted away.
     */
    _whenSettled(fn) {
        const token = ++this._probeToken;
        const map = heroMap.map;
        let finished = false;
        let waits = 0;
        const attempt = () => {
            if (finished || token !== this._probeToken) return;
            const settled = !map.isMoving() && map.areTilesLoaded();
            // ``fn`` returning false means it does not believe what it read
            // either — see _applyAutoTier, where "nothing at any level" is
            // indistinguishable from "this source's tiles have not arrived".
            if ((!settled || fn() === false) && waits++ < 10) {
                map.once('idle', attempt);
                setTimeout(attempt, 400 * waits);
                return;
            }
            finished = true;
        };
        map.once('idle', attempt);
        // ...but do not wait for ever: with nothing left to render, the 'idle'
        // subscribed above may never fire.
        setTimeout(attempt, 1200);
    }

    /**
     * Nearest tier to ``tier`` that has features here — one step coarser, then
     * one step finer, widening — or null if the source holds nothing at all at
     * this view. Nearest-first keeps the correction small and stable instead of
     * jumping to whichever level happens to be busiest.
     */
    _nextNonEmptyTier(tier, source) {
        const i = SELECTABLE_TIERS.indexOf(tier);
        for (let d = 1; d < SELECTABLE_TIERS.length; d++) {
            for (const candidate of [SELECTABLE_TIERS[i - d], SELECTABLE_TIERS[i + d]]) {
                if (!candidate) continue;
                if (heroMap.countBoundaryFeatures(source, candidate.levels) > 0) return candidate;
            }
        }
        return null;
    }

    /* ──────────────────────────────────────────────────────────────── */
    /*  Source change callback                                         */
    /* ──────────────────────────────────────────────────────────────── */

    _onSourcesChange() {
        heroMap.setActiveSources(this._activeSources);
        document.dispatchEvent(new CustomEvent('layer-sources-change', {
            detail: { activeSources: this._activeSources },
        }));
    }

    /* ──────────────────────────────────────────────────────────────── */
    /*  Public API                                                     */
    /* ──────────────────────────────────────────────────────────────── */

    /** Get currently active source IDs (single-element array). */
    getActiveSources() {
        return [...this._activeSources];
    }

    /**
     * Programmatically select a source by id, mirroring an Atlas Gazetteers
     * Explore-mode selection onto the map.
     *
     * TIERED admin sources (osm/ohm) are region-boundary layers with their own
     * admin-level UI, not explorable coverage gazetteers, so they keep the
     * radio/boundary path. Every other selection — including authority
     * gazetteers that the base whg-context style ALSO registers as a
     * region-source radio (clio, nl, po) — is loaded via the generic gazetteer
     * loader so its place#140 coverage footprint renders and the map zooms to
     * its bounds. (Previously any radio-backed id short-circuited to
     * ``showBoundaries``, so clio/nl/po never rendered as gazetteers — the map
     * neither zoomed nor changed and the prior gazetteer's markers persisted.)
     *
     * ``opts.fit: false`` draws a gazetteer without moving the camera.
     */
    setActiveSource(id, opts = {}) {
        if (!id) return;
        const radio = this._panel.querySelector(`.layer-source-radio[value="${id}"]`);
        if (radio && TIERED_SOURCES.has(id)) {
            if (!radio.checked) radio.checked = true;
            radio.dispatchEvent(new Event('change'));
            return;
        }
        // Untick any currently-checked Region Source radio so the UI doesn't
        // keep claiming a source the map is no longer showing.
        this._panel.querySelectorAll('.layer-source-radio').forEach(r => { r.checked = false; });
        const boundarySection = this._panel.querySelector('#boundary_level_section');
        if (boundarySection) boundarySection.style.display = 'none';
        const untieredHelp = this._panel.querySelector('#untiered_source_help');
        if (untieredHelp) untieredHelp.style.display = 'none';
        if (this._activeSource === this._regionSource) this._regionTier = this._currentTier;
        this._activeSource = id;
        this._activeSources = [id];
        this._currentNamespace = id;
        this._currentTier = null;
        this._shownSource = null;
        this._boundariesVisible = true;
        this._probeToken++;            // a tier probe still waiting on 'idle' must not land on this source
        this._syncSelect();
        // Tileset isn't in the base style — load it on demand via the generic
        // gazetteer-style loader.
        heroMap.showGazetteer(tileSourceFor(id), opts);
        this._onSourcesChange();
    }

    /**
     * Take down an explored gazetteer and put back the region source it
     * replaced. Without this, Areas mode after an Explore had no regions to
     * click and refused name searches on the gazetteer's behalf (place#408).
     * A no-op while a region source is already active.
     */
    restoreRegionSource() {
        // An explored gazetteer may be the region source itself (PeriodO, say).
        if (this._activeSource === this._regionSource && !heroMap._currentGazetteer) return;
        const radio = this._panel.querySelector(`.layer-source-radio[value="${this._regionSource}"]`);
        if (!radio) return;
        heroMap.hideGazetteer();       // showBoundaries does it too, but not when the level is Off
        this._currentTier = this._regionTier;
        radio.checked = true;
        radio.dispatchEvent(new Event('change'));
    }

    /** The name the panel shows for a source, or the bare id. */
    getSourceLabel(id) {
        const source = this._sources.find(s => s.id === id);
        return (source && source.label) || id;
    }

    /** Check if a given source is active. */
    isActive(sourceId) {
        return this._activeSources.includes(sourceId);
    }

    /** Admin levels the active tier covers, e.g. ``['3','4']``; null when off. */
    getBoundaryLevels() {
        return this._currentTier ? [...this._currentTier.levels] : null;
    }

    /**
     * Representative admin level of the active tier (its finest), or null.
     * Kept for callers that just want to know whether a tier is showing.
     */
    getAdminLevel() {
        if (!this._currentTier) return null;
        return parseInt(this._currentTier.levels[this._currentTier.levels.length - 1], 10);
    }

    /** Get current namespace (inferred from selected source). */
    getNamespace() {
        return this._currentNamespace;
    }

    /** Reset the boundary tier to off, re-enable auto. */
    resetAdminLevel() {
        this._currentTier = null;
        this._shownSource = null;
        this._boundariesVisible = false;
        this._autoAdmin = true;
        this._probeToken++;            // drop any probe still waiting on 'idle'
        heroMap.hideBoundaries();
        this._setStatus('');

        this._syncSelect();
        const autoCheck = this._panel.querySelector('#admin_auto_zoom');
        if (autoCheck) autoCheck.checked = true;
    }

    /** Re-apply the current boundary filter (show or hide based on current admin level). */
    refreshBoundaries() {
        this._updateBoundaryFilter();
    }

    /**
     * Re-read the status line against the current date window (place#234).
     *
     * The tier itself does not change when the dates move — only how much of it
     * falls in the window — so this re-probes rather than re-tiering. Cheap:
     * `_probeTier` is two synchronous `querySourceFeatures` calls over already
     * loaded tiles, and it no-ops when no tier is active.
     */
    refreshTemporalStatus() {
        if (!this._currentTier || !this._boundariesVisible) return;
        this._probeTier();
    }

    /**
     * Get the namespace value(s) for boundary queries.
     * Maps active source to namespace used by boundary tiles.
     */
    getActiveNamespaces() {
        const nsMap = { osm: 'osm', ohm: 'ohm', osm_misc: 'osm_misc' };
        return this._activeSources
            .filter(s => s in nsMap)
            .map(s => nsMap[s]);
    }
}

