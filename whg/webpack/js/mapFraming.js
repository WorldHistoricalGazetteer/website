// /whg/webpack/js/mapFraming.js
/** What zoom shows a box: the arithmetic behind ``map.fitViewport`` (place#409). */

const TILE_SIZE = 512;
export const RAD = Math.PI / 180;
export const mercY = (lat) => Math.asinh(Math.tan(Math.max(-85.05, Math.min(85.05, lat)) * RAD));

/**
 * The zoom at which ``bbox`` [w, s, e, n] fills a ``width`` x ``height`` px
 * area centred on its middle. Computed from the box alone: measuring it with
 * ``map.project()`` instead makes the answer depend on where the camera happens
 * to be, because on the globe a distant box is foreshortened, or behind the
 * horizon. Infinity for a single point.
 */
export function fitZoom(bbox, width, height, globe) {
    const [w, s, e0, n] = bbox;
    const e = e0 < w ? e0 + 360 : e0;
    let dx, dy;   // extent in px at zoom 0
    if (globe) {
        // Half-extents of the box seen from above its centre, in globe radii.
        const lat0 = (s + n) / 2 * RAD, half = Math.min((e - w) / 2, 180) * RAD;
        let x = 0, y = 0;
        for (let i = 0; i <= 16; i++) {
            for (let j = 0; j <= 16; j++) {
                const lat = (s + (n - s) * i / 16) * RAD, lng = half * j / 16;
                let px = Math.cos(lat) * Math.sin(lng);
                let py = Math.cos(lat0) * Math.sin(lat) - Math.sin(lat0) * Math.cos(lat) * Math.cos(lng);
                const front = Math.sin(lat0) * Math.sin(lat) + Math.cos(lat0) * Math.cos(lat) * Math.cos(lng);
                if (front < 0) {   // beyond the horizon: the limb is as far as can be seen
                    const r = Math.hypot(px, py) || 1;
                    px /= r; py /= r;
                }
                x = Math.max(x, Math.abs(px)); y = Math.max(y, Math.abs(py));
            }
        }
        // MapLibre keeps the scale at the centre's latitude equal to Mercator's.
        const radius = TILE_SIZE / (2 * Math.PI * Math.cos(lat0));
        dx = 2 * x * radius; dy = 2 * y * radius;
    } else {
        dx = (e - w) / 360 * TILE_SIZE;
        dy = (mercY(n) - mercY(s)) / (2 * Math.PI) * TILE_SIZE;
    }
    return Math.log2(Math.min(width / dx, height / dy));
}
