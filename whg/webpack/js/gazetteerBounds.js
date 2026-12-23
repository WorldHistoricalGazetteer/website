// /whg/webpack/js/gazetteerBounds.js
/**
 * Where a gazetteer's places are (place#409).
 *
 * A tileset's declared bounds reach to its remotest place, so a dataset about
 * West Africa that also names Beijing and Bandung has its middle in Arabia,
 * where it has no places at all. The low-zoom tiles carry clusters with their
 * counts, which is enough to tell the body of the data from a few strays.
 */
import { VectorTile } from '@mapbox/vector-tile';
import Pbf from 'pbf';
import { mercY, RAD } from './mapFraming.js';

const SAMPLE_ZOOM = 2;            // at most 16 small tiles
const WIDE_DEG = 40;              // a smaller extent is shown whole: its edges are its own context
const WORLD_LAT_DEG = 130;        // pole to pole: worldwide, nothing to find
const MAX_STRAY_SHARE = 0.1;      // of the places
const STRAY_COST = 3;             // share of the frame a cut must save per share of places lost
const MIN_GAIN = 0.05;
const MAX_DENSITY = 0.1;          // strays are this thin on the ground, against the rest
const MAX_CORE_AREA = 0.6;        // keep the whole extent unless the core is clearly smaller

const boxOf = (a) => [Math.min(...a.map(i => i.w)), Math.min(...a.map(i => i.s)),
    Math.max(...a.map(i => i.e)), Math.max(...a.map(i => i.n))];
const areaOf = (b) => Math.max(b[2] - b[0], 1) * Math.max(b[3] - b[1], 1);

/** The box left when strays are cut from weighted boxes {w, s, e, n, k}. A
 *  ``footprint`` (a dissolved area, with no count of its places) is never cut. */
export function coreBox(items) {
    const total = items.reduce((t, i) => t + (i.footprint ? 0 : i.k), 0);
    let kept = items, budget = MAX_STRAY_SHARE;
    for (;;) {
        const frame = boxOf(kept), now = areaOf(frame);
        let best = null;
        for (const [outer, sign] of [['w', 1], ['s', 1], ['e', -1], ['n', -1]]) {
            const span = outer === 'w' || outer === 'e' ? frame[2] - frame[0] : frame[3] - frame[1];
            const sorted = [...kept].sort((a, b) => sign * (a[outer] - b[outer]));
            let share = 0;
            for (let c = 1; c < sorted.length; c++) {
                const cut = sorted[c - 1];
                share += cut.k / total;
                if (cut.footprint || share > budget) break;
                const saved = sign * (sorted[c][outer] - sorted[0][outer]) / span;
                if (share / saved > MAX_DENSITY * (1 - share) / (1 - saved)) continue;
                const rest = sorted.slice(c);
                const gain = 1 - areaOf(boxOf(rest)) / now - STRAY_COST * share;
                if (gain > MIN_GAIN && (!best || gain > best.gain)) best = { gain, share, kept: rest };
            }
        }
        if (!best) break;
        kept = best.kept;
        budget -= best.share;
    }
    return boxOf(kept);
}

/** Longitudes moved so the widest empty stretch lies outside: data either side
 *  of the antimeridian (Alaska and the Aleutians) becomes one box. */
export function joinAntimeridian(items) {
    const byWest = [...items].sort((a, b) => a.w - b.w);
    let reach = byWest[0].e, gap = 0, cut = null;
    for (const i of byWest) {
        if (i.w - reach > gap) { gap = i.w - reach; cut = i.w; }
        reach = Math.max(reach, i.e);
    }
    if (cut === null || gap <= byWest[0].w + 360 - reach) return items;
    return items.map(i => (i.w < cut ? { ...i, w: i.w + 360, e: i.e + 360 } : i));
}

/** The box to frame for a gazetteer tileset: its declared bounds, or the part
 *  of them that holds the places when a few strays stretch them. */
export async function gazetteerBounds(tilejson, timeoutMs = 2500) {
    const b = tilejson && tilejson.bounds;
    if (!Array.isArray(b) || b.length !== 4) return null;
    const template = tilejson.tiles && tilejson.tiles[0];
    const wide = b[2] - b[0] > WIDE_DEG || b[3] - b[1] > WIDE_DEG;
    if (!template || !wide || b[3] - b[1] > WORLD_LAT_DEG
        || (tilejson.minzoom || 0) > SAMPLE_ZOOM) return b;
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    try {
        const n = 2 ** SAMPLE_ZOOM;
        const col = (lng) => Math.max(0, Math.min(n - 1, Math.floor((lng + 180) / 360 * n)));
        const row = (lat) => Math.max(0, Math.min(n - 1, Math.floor((1 - mercY(lat) / Math.PI) / 2 * n)));
        const jobs = [];
        for (let x = col(b[0]); x <= col(b[2]); x++) {
            for (let y = row(b[3]); y <= row(b[1]); y++) jobs.push(readTile(template, x, y, ctrl.signal));
        }
        const items = (await Promise.all(jobs)).flat();
        if (!items.length) return b;
        const joined = joinAntimeridian(items);
        // The sample is coarse, so it only overrules the declared bounds when it
        // shows the places to occupy clearly less of them. A tileset of points
        // is judged by what was cut, not by its clusters' averaged positions.
        const core = coreBox(joined);
        const whole = joined.every(i => i.footprint) ? b : boxOf(joined);
        return areaOf(core) <= MAX_CORE_AREA * areaOf(whole) ? core : b;
    } catch (e) {
        console.debug('gazetteerBounds: using the declared bounds', e);
        return b;
    } finally {
        clearTimeout(timer);
    }
}

async function readTile(template, x, y, signal) {
    const url = template.replace('{z}', SAMPLE_ZOOM).replace('{x}', x).replace('{y}', y);
    const r = await fetch(url, { signal });
    if (r.status === 204 || r.status === 404) return [];   // no data in this tile
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    const buffer = await r.arrayBuffer();
    if (!buffer.byteLength) return [];
    const n = 2 ** SAMPLE_ZOOM;
    const out = [];
    for (const layer of Object.values(new VectorTile(new Pbf(buffer)).layers)) {
        const lng = (px) => (x + px / layer.extent) / n * 360 - 180;
        const lat = (py) => Math.atan(Math.sinh(Math.PI * (1 - 2 * (y + py / layer.extent) / n))) / RAD;
        for (let i = 0; i < layer.length; i++) {
            const f = layer.feature(i);
            if (f.properties.label) continue;   // a shape's label anchor, not a place
            const parts = f.loadGeometry();
            const isPoint = f.type === 1;
            const shapes = isPoint ? parts.flat().map(p => [p]) : parts;
            const k = (f.properties.point_count || 1) / Math.max(shapes.length, 1);
            for (const ring of shapes) {
                const xs = ring.map(p => p.x), ys = ring.map(p => p.y);
                const x0 = Math.max(0, Math.min(...xs)), x1 = Math.min(layer.extent, Math.max(...xs));
                const y0 = Math.max(0, Math.min(...ys)), y1 = Math.min(layer.extent, Math.max(...ys));
                // Tiles repeat their neighbours' edges; count each place once.
                if (x1 < x0 || y1 < y0 || (isPoint && (x0 >= layer.extent || y0 >= layer.extent))) continue;
                out.push({ w: lng(x0), e: lng(x1), n: lat(y0), s: lat(y1), k, footprint: !isPoint });
            }
        }
    }
    return out;
}
