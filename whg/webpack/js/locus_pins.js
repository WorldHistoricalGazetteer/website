// locus_pins.js — numbered discs for the members of a locus cluster (place#375).
//
// DOM markers, not a symbol layer, so the numbers show whatever glyphs the base
// style has. Records of one place often share (nearly) one point, so discs that
// would overlap on screen are set side by side in a block around that point; they
// separate again on zooming in.

const DISC_PX = 22;
const GAP_PX = 2;

/** [lng, lat] for a hit: its representative point, else the middle of its geometries. */
export function pointOf(hit) {
	const p = hit && hit.repr_point;
	if (Array.isArray(p) && p.length >= 2 && p.every(Number.isFinite)) return [p[0], p[1]];
	let w = Infinity, s = Infinity, e = -Infinity, n = -Infinity;
	const walk = (c) => {
		if (!Array.isArray(c)) return;
		if (typeof c[0] === 'number') {
			w = Math.min(w, c[0]); e = Math.max(e, c[0]); s = Math.min(s, c[1]); n = Math.max(n, c[1]);
		} else c.forEach(walk);
	};
	const geometry = (g) => { if (g) { if (g.geometries) g.geometries.forEach(geometry); else walk(g.coordinates); } };
	((hit && hit.geometries) || []).forEach(geometry);
	return Number.isFinite(w) ? [(w + e) / 2, (s + n) / 2] : null;
}

/** Pixel offsets that set overlapping discs side by side. `points` are screen {x, y}. */
export function spread(points) {
	const groups = [];
	points.forEach((p, i) => {
		const g = groups.find((x) => Math.hypot(x.x - p.x, x.y - p.y) < DISC_PX);
		if (g) g.members.push(i); else groups.push({ x: p.x, y: p.y, members: [i] });
	});
	const out = points.map(() => [0, 0]);
	const step = DISC_PX + GAP_PX;
	groups.forEach((g) => {
		if (g.members.length < 2) return;
		const cols = Math.ceil(Math.sqrt(g.members.length));
		const rows = Math.ceil(g.members.length / cols);
		g.members.forEach((i, k) => {
			// Place the block about the group's first point, whatever each one's own offset from it.
			out[i] = [Math.round(g.x - points[i].x + (k % cols - (cols - 1) / 2) * step),
				Math.round(g.y - points[i].y + (Math.floor(k / cols) - (rows - 1) / 2) * step)];
		});
	});
	return out;
}

/** Draw one disc per located member. `items`: [{pid, number, label, lngLat}].
 *  `onFocus(pid, on)` reports hover and keyboard focus. Returns {highlight(pid, on), remove()}. */
export function numberedDiscs(map, Marker, items, onFocus) {
	const pins = items.map((it) => {
		const el = document.createElement('button');
		el.type = 'button';
		el.className = 'locus-disc';
		el.dataset.pid = it.pid;
		el.textContent = String(it.number);
		el.title = it.label;
		el.setAttribute('aria-label', it.label);
		['mouseenter', 'focus'].forEach((n) => el.addEventListener(n, () => onFocus(it.pid, true)));
		['mouseleave', 'blur'].forEach((n) => el.addEventListener(n, () => onFocus(it.pid, false)));
		el.addEventListener('click', () => onFocus(it.pid, true, true));
		return { ...it, el, marker: new Marker({ element: el, anchor: 'center' }).setLngLat(it.lngLat).addTo(map) };
	});
	const layout = () => spread(pins.map((p) => map.project(p.lngLat))).forEach((o, i) => pins[i].marker.setOffset(o));
	map.on('moveend', layout);
	map.on('resize', layout);
	layout();
	return {
		highlight(pid, on) { pins.forEach((p) => { if (p.pid === pid) p.el.classList.toggle('is-active', on); }); },
		remove() { map.off('moveend', layout); map.off('resize', layout); pins.forEach((p) => p.marker.remove()); },
	};
}
