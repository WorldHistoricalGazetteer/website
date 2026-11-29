// Pure helper (no imports) so it can be checked under plain node: npm run test:wikipedia-slug
// Turns a WWF biome/ecoregion label into a best-guess en.wikipedia.org article URL.
// Replaces ALL spaces and ampersands (a bare string .replace changes only the first).
//
// Case matters: Wikipedia titles are case-sensitive after the first letter.
//   - BIOME labels are Title Case ("Tropical & Subtropical Moist Broadleaf Forests") but the
//     article is sentence case ("Tropical_and_subtropical_moist_broadleaf_forests"): lowercase.
//   - ECOREGION labels are already WWF sentence case with proper nouns kept
//     ("Sahelian Acacia savanna", "Southwest Amazon moist forests"): keep them as they are.
//     Lowercasing them was the cause of place#90's 404s (Sahelian_acacia_savanna).
// Still a guess: some labels will not match a title (place#90 wants a lookup table).
export function wikipediaSlug(label, {keepCase = false} = {}) {
    // A label with no lowercase letters at all (ALL CAPS) has lost its casing: fall back to sentence case.
    const s = keepCase && /[a-z]/.test(label) ? label : label.charAt(0) + label.slice(1).toLowerCase();
    return s.replace(/&/g, 'and').replace(/ /g, '_');
}

export function wikipediaUrl(label, opts) {
    return `https://en.wikipedia.org/wiki/${wikipediaSlug(label, opts)}`;
}

// URL for an exact article title (as returned by the MediaWiki API, spaces not underscores).
export function wikipediaTitleUrl(title) {
    const path = encodeURIComponent(title.replace(/ /g, '_')).replace(/%2C/g, ',').replace(/%2F/g, '/');
    return `https://en.wikipedia.org/wiki/${path}`;
}

// Lookup first, generated slug second (place#90). `lookup` is ecoregionWikipedia.json:
//   label -> exact title  when the generated slug is missing/wrong on en.wikipedia.org;
//   label -> null         when there is no suitable article (caller shows the name without a link).
// Labels not in the lookup were verified (2026-11-29) to resolve via the generated slug.
// Passed in rather than imported so this file stays importable under plain node.
export function ecoWikipediaUrl(label, {lookup = {}, keepCase = false} = {}) {
    if (Object.prototype.hasOwnProperty.call(lookup, label)) {
        const title = lookup[label];
        return title === null ? null : wikipediaTitleUrl(title);
    }
    return wikipediaUrl(label, {keepCase});
}
