// locus_review.js — what the locus page offers for checking a cluster (place#375).
// Pure: no DOM, no fetch.
//
// Two checks, ruled by SG on 2026-12-05. Both only WARN: nothing here changes how a
// recipe clusters.
//   * far apart: two records of the cluster more than FAR_KM apart, however they
//     were joined;
//   * shared identifier: one external identifier hard-linked to two or more records
//     of the SAME source in the cluster (the identifier itself need not be a hit).
// And the one remedy: leave a record out, which is part of the recipe (`exclude`).

import { haversineKm } from './clustering.js';
import { canonicalMemberId } from './locus_resolve.js';

export const FAR_KM = 10;

// The relations clustering.js treats as forced merges.
const MERGE_RELATIONS = new Set(['sameAs', 'exactMatch', 'closeMatch']);

function latLng(h) {
	if (h && Array.isArray(h.point) && h.point.length >= 2) return [h.point[0], h.point[1]];
	if (h && Array.isArray(h.repr_point) && h.repr_point.length >= 2) return [h.repr_point[1], h.repr_point[0]];
	return null;
}

const namespaceOf = (id) => id.slice(0, id.indexOf(':'));

/** The two members furthest apart, if more than FAR_KM: {a, b, km}; else null. */
export function farApart(members) {
	let worst = null;
	for (let i = 0; i < members.length; i++) {
		const a = latLng(members[i]);
		if (!a) continue;
		for (let j = i + 1; j < members.length; j++) {
			const b = latLng(members[j]);
			if (!b) continue;
			const km = haversineKm(a[0], a[1], b[0], b[1]);
			if (km > FAR_KM && (!worst || km > worst.km)) worst = { a: members[i], b: members[j], km };
		}
	}
	return worst;
}

/** [{identifier, namespace, records}] for each identifier linked to 2+ members of one
 *  source other than its own. Sorted, so the page reads the same on every visit. */
export function sharedIdentifiers(members, edges) {
	const ids = new Set(members.map((m) => canonicalMemberId(m.place_id)));
	const claims = new Map();   // "identifier|namespace" -> Set of member ids
	for (const e of (edges || [])) {
		if (!MERGE_RELATIONS.has(e.relation_type)) continue;
		const a = canonicalMemberId(e.a), b = canonicalMemberId(e.b);
		for (const [x, y] of [[a, b], [b, a]]) {
			if (!ids.has(y) || namespaceOf(x) === namespaceOf(y)) continue;
			const key = `${x}|${namespaceOf(y)}`;
			if (!claims.has(key)) claims.set(key, new Set());
			claims.get(key).add(y);
		}
	}
	return Array.from(claims.entries())
		.filter(([, records]) => records.size > 1)
		.map(([key, records]) => ({ identifier: key.split('|')[0], namespace: key.split('|')[1], records: Array.from(records).sort() }))
		.sort((p, q) => (p.identifier + p.namespace < q.identifier + q.namespace ? -1 : 1));
}

/** The recipe with `pid` left out. `clusterIds` (the cluster as shown) supplies the
 *  members if `pid` was the only one the recipe named: a recipe needs at least one. */
export function leaveOut(recipe, pid, clusterIds) {
	const gone = canonicalMemberId(pid);
	let members = recipe.members.filter((m) => m !== gone);
	if (!members.length) members = (clusterIds || []).map(canonicalMemberId).filter((m) => m !== gone);
	const exclude = Array.from(new Set([...(recipe.exclude || []), gone]));
	return { ...recipe, members, exclude: exclude.filter((x) => !members.includes(x)) };
}

/** The recipe with `pid` no longer left out. It is NOT added to the members: they only
 *  settle which cluster is meant, and a record that was never one must not become one
 *  (so undoing "Leave out" on a non-member gives back the original address exactly). */
export function putBack(recipe, pid) {
	const back = canonicalMemberId(pid);
	return { ...recipe, exclude: (recipe.exclude || []).filter((x) => x !== back) };
}
