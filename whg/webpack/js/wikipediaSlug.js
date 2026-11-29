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
