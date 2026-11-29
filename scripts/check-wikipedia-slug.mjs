#!/usr/bin/env node
// Check for whg/webpack/js/wikipediaSlug.js and ecoregionWikipedia.json (place#90).
// Run: npm run test:wikipedia-slug
import assert from 'assert';
import fs from 'fs';
import { wikipediaSlug, wikipediaUrl, wikipediaTitleUrl, ecoWikipediaUrl } from '../whg/webpack/js/wikipediaSlug.js';

const readJSON = rel => JSON.parse(fs.readFileSync(new URL(rel, import.meta.url), 'utf8'));
let n = 0;
const eq = (a, b, msg) => { assert.strictEqual(a, b, msg); n++; };

const cases = [
    ['Tropical & Subtropical Moist Broadleaf Forests', 'Tropical_and_subtropical_moist_broadleaf_forests'],
    ['Temperate Broadleaf & Mixed Forests', 'Temperate_broadleaf_and_mixed_forests'],
    ['Mediterranean Forests, Woodlands & Scrub', 'Mediterranean_forests,_woodlands_and_scrub'],
    ['Tundra', 'Tundra'],
    ['A & B & C d e', 'A_and_b_and_c_d_e'],
];
for (const [label, want] of cases) eq(wikipediaSlug(label), want, label);
eq(wikipediaUrl('Tundra'), 'https://en.wikipedia.org/wiki/Tundra');
// The old single-replace behaviour must fail this (guards against a check that cannot fail).
const old = l => l.charAt(0) + l.slice(1).toLowerCase().replace('&', 'and').replace(' ', '_');
assert.notStrictEqual(old(cases[0][0]), cases[0][1]);
// Ecoregions keep their own case (place#90): these titles were verified to exist on en.wikipedia.org.
const eco = [
    ['Sahelian Acacia savanna', 'Sahelian_Acacia_savanna'],
    ['Southwest Amazon moist forests', 'Southwest_Amazon_moist_forests'],
    ['Borneo lowland rain forests', 'Borneo_lowland_rain_forests'],
    ['SAHELIAN ACACIA SAVANNA', 'Sahelian_acacia_savanna'],   // no casing left to keep: sentence-case fallback
];
for (const [label, want] of eco) eq(wikipediaSlug(label, {keepCase: true}), want, label);
// and the biome behaviour (lowercase) is unchanged by default
eq(wikipediaSlug('Sahelian Acacia savanna'), 'Sahelian_acacia_savanna');

// ---- lookup (ecoregionWikipedia.json) --------------------------------------------------------
const lookup = readJSON('../whg/webpack/js/ecoregionWikipedia.json');
const labels = readJSON('./data/ecoregion-labels.json');
const all = new Set([...labels.biomes, ...labels.ecoregions]);

// The label list is the full tileset inventory: its size is pinned to the tilestats counts so a
// truncated list (e.g. the 100-value tilestats sample) cannot pass.
eq(labels.biomes.length, 14, 'biome label count');
eq(labels.ecoregions.length, 827, 'ecoregion label count');
eq(all.size, 14 + 827, 'biome and ecoregion labels are disjoint and unique');

// Every key in the lookup is a real tile label (catches typos, and labels changed in a re-tiling).
const keys = Object.keys(lookup);
assert.ok(keys.length > 0, 'lookup is not empty');
const strays = keys.filter(k => !all.has(k));
assert.deepStrictEqual(strays, [], `lookup keys that are not tile labels: ${strays.join(' | ')}`);
n++;
// Values are a non-empty title string or an explicit null; never an underscored slug or a URL.
for (const [k, v] of Object.entries(lookup)) {
    assert.ok(v === null || (typeof v === 'string' && v.trim() === v && v.length > 0 && !v.includes('_') && !v.startsWith('http')),
        `bad lookup value for ${k}: ${JSON.stringify(v)}`);
}
n++;

// Lookup wins over the generated slug; null means "no link"; absent labels fall back to the slug.
const lookupCases = [
    // biome whose generated slug is a 404
    ['Mediterranean Forests, Woodlands & Scrub', {}, 'https://en.wikipedia.org/wiki/Mediterranean_forests,_woodlands,_and_scrub'],
    // ecoregion label with a typo ("Cantebury")
    ['Cantebury-Otago tussock grasslands', {keepCase: true}, 'https://en.wikipedia.org/wiki/Canterbury%E2%80%93Otago_tussock_grasslands'],
    // "varzeá" in the tiles, "várzea" on Wikipedia
    ['Purus varzeá', {keepCase: true}, 'https://en.wikipedia.org/wiki/Purus_v%C3%A1rzea'],
    // generated slug lands on a disambiguation page
    ['Espinal', {keepCase: true}, 'https://en.wikipedia.org/wiki/Argentine_Espinal'],
    // generic non-ecoregion labels: no link
    ['Lake', {keepCase: true}, null],
    ['Rock and Ice', {keepCase: true}, null],
    // not in the lookup: generated slug unchanged
    ['Southwest Amazon moist forests', {keepCase: true}, 'https://en.wikipedia.org/wiki/Southwest_Amazon_moist_forests'],
    ['Tundra', {}, 'https://en.wikipedia.org/wiki/Tundra'],
];
for (const [label, opts, want] of lookupCases) {
    if (want === null || !label.startsWith('Southwest') && label !== 'Tundra') {
        assert.ok(Object.prototype.hasOwnProperty.call(lookup, label), `${label} should be in the lookup`);
    }
    eq(ecoWikipediaUrl(label, {lookup, ...opts}), want, label);
}
// Without the lookup the same labels give the (wrong) generated slug: proves the lookup is consulted.
assert.notStrictEqual(ecoWikipediaUrl('Espinal', {keepCase: true}), ecoWikipediaUrl('Espinal', {lookup, keepCase: true}));
eq(wikipediaTitleUrl('Temperate grasslands, savannas, and shrublands'),
    'https://en.wikipedia.org/wiki/Temperate_grasslands,_savannas,_and_shrublands');

console.log(`ok: ${n} checks; lookup has ${keys.length} entries (${Object.values(lookup).filter(v => v === null).length} null) over ${all.size} labels`);
