#!/usr/bin/env node
// Check for whg/webpack/js/wikipediaSlug.js (place#90). Run: npm run test:wikipedia-slug
import assert from 'assert';
import { wikipediaSlug, wikipediaUrl } from '../whg/webpack/js/wikipediaSlug.js';

const cases = [
    ['Tropical & Subtropical Moist Broadleaf Forests', 'Tropical_and_subtropical_moist_broadleaf_forests'],
    ['Temperate Broadleaf & Mixed Forests', 'Temperate_broadleaf_and_mixed_forests'],
    ['Mediterranean Forests, Woodlands & Scrub', 'Mediterranean_forests,_woodlands_and_scrub'],
    ['Tundra', 'Tundra'],
    ['A & B & C d e', 'A_and_b_and_c_d_e'],
];
for (const [label, want] of cases) assert.strictEqual(wikipediaSlug(label), want, label);
assert.strictEqual(wikipediaUrl('Tundra'), 'https://en.wikipedia.org/wiki/Tundra');
// The old single-replace behaviour must fail this (guards against a check that cannot fail).
const old = l => l.charAt(0) + l.slice(1).toLowerCase().replace('&', 'and').replace(' ', '_');
assert.notStrictEqual(old(cases[0][0]), cases[0][1]);
console.log(`ok: ${cases.length} cases`);
