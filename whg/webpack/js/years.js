// years.js — converting and labelling signed years in the browser (place#369).
//
// Astronomical numbering (ISO 8601): year 0 is 1 BCE, so -499 is 500 BCE.
// Historical numbering: no year 0, and -500 is 500 BCE. The years the app takes
// and sends (Atlas slider, search, locus recipes, dataset scope) are historical;
// ISO 8601 / LPF date strings and PeriodO are astronomical. utils/years.py is the
// server's twin of this module and says which source uses which.

// From here up, digits are grouped: geological periods run to hundreds of millions.
const GROUP_FROM = 10000;

// From this far back years are round figures and are never shifted (as utils/years.py).
const DEEP_TIME = -100000;
// "Unknown" written as a year by contributed data; never shifted either (utils/years.py)
const PLACEHOLDERS = [-9999, -10000, -99999];

export function toHistorical(y) {
    return y == null || y > 0 || y <= DEEP_TIME || PLACEHOLDERS.includes(Number(y)) ? y : y - 1;
}

export function toAstronomical(y) {
    return y != null && y < 0 && y > DEEP_TIME && !PLACEHOLDERS.includes(Number(y)) ? y + 1 : y;
}

function digits(y) {
    const n = Math.abs(y);
    return n >= GROUP_FROM ? n.toLocaleString('en-US') : String(n);
}

/** A HISTORICAL signed year for display: -500 is "500 BCE". '' for null. */
export function yearLabel(y) {
    if (y == null || y === '') return '';
    const n = Number(y);
    if (!Number.isFinite(n)) return String(y);
    return n < 0 ? `${digits(n)} BCE` : digits(n);
}

/** The year of an ISO 8601 date string ("-0499-01-01" is -499), still astronomical. */
export function isoYear(iso) {
    if (!iso) return null;
    const y = parseInt(iso, 10);
    return Number.isNaN(y) ? null : y;
}

/** An ISO 8601 (astronomical) date string with its year rewritten in historical numbering. */
export function isoToHistorical(iso) {
    const m = /^(-?)(\d+)(.*)$/.exec(iso || '');
    if (!m) return iso || '';
    const y = toHistorical(m[1] ? -Number(m[2]) : Number(m[2]));
    return `${y < 0 ? '-' : ''}${String(Math.abs(y)).padStart(4, '0')}${m[3]}`;
}

/** A historical signed year (as typed into a From/To box) as an ISO 8601 year string. */
export function historicalToIsoYear(y) {
    if (y == null || y === '') return '';
    const n = Number(y);
    if (!Number.isInteger(n)) return String(y);
    const a = toAstronomical(n);
    return `${a < 0 ? '-' : ''}${String(Math.abs(a)).padStart(4, '0')}`;
}
