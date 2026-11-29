// Pure helper (no imports) so it can be checked under plain node: npm run test:wikipedia-slug
// Turns a WWF biome/ecoregion label into a best-guess en.wikipedia.org article URL.
// Replaces ALL spaces and ampersands (a bare string .replace changes only the first).
// This is still a guess: many labels will not match a Wikipedia title (place#90 wants a lookup table).
export function wikipediaSlug(label) {
    return label.charAt(0) + label.slice(1).toLowerCase().replace(/&/g, 'and').replace(/ /g, '_');
}

export function wikipediaUrl(label) {
    return `https://en.wikipedia.org/wiki/${wikipediaSlug(label)}`;
}
