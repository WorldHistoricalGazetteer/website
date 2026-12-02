#!/usr/bin/env node
/**
 * Year numbering and date parsing (place#369): the SHIPPED recon-dates.js, recon-calendars.js,
 * years.js and Map your Data's column rule, with utils/years.py's behaviour as the expectation.
 *
 * Parsed dates are astronomical ISO 8601 (0000 is 1 BCE). A bare signed number is historical
 * (-500 = 500 BC) unless the column is already ISO. Run with `npm run test:dates`, or through
 * `python manage.py test utils`. Exits non-zero listing every failure.
 */
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';

const ROOT = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');
const js = (f) => path.join(ROOT, 'whg', 'webpack', 'js', f);
const { parseDate } = await import(js('recon-dates.js'));
const years = await import(js('years.js'));

const failures = [];
let checks = 0;
const expect = (name, got, want) => {
	checks++;
	if (JSON.stringify(got) !== JSON.stringify(want)) {
		failures.push(`${name}\n    got  ${JSON.stringify(got)}\n    want ${JSON.stringify(want)}`);
	}
};
const span = (input, opts) => {
	const r = parseDate(input, opts);
	return r ? [r.startISO, r.endISO] : null;
};
const year = (y) => [`${y}-01-01`, `${y}-12-31`];

// One convention for words, signed numbers and other calendars
expect('500 BC', span('500 BC'), year('-0499'));
expect('500BCE', span('500BCE'), year('-0499'));
expect('1 BC is year zero', span('1 BC'), year('0000'));
expect('AD 500', span('AD 500'), year('0500'));
expect('typed -500 is 500 BC', span('-500'), year('-0499'));
expect('ISO -0499 is kept', span('-0499', { numbering: 'iso' }), year('-0499'));
expect('700 AUC (54 BC)', span('700 AUC'), year('-0053'));
expect('54 BC agrees with 700 AUC', span('54 BC'), span('700 AUC'));
expect('Ol. 1 agrees with 776 BC', span('Ol. 1'), span('776 BC'));
expect('3 March 44 BC', span('15 March 44 BC'), ['-0043-03-15', '-0043-03-15']);
expect('startYear is the ISO year', parseDate('500 BC').startYear, -499);
expect('29 February 1 BC (a leap year)', span('29/02/1 BC'), ['0000-02-29', '0000-02-29']);

// Centuries
expect('5th century BCE covers 500 to 401 BC', span('5th century BCE'), ['-0499-01-01', '-0400-12-31']);
expect('1st century BC covers 100 to 1 BC', span('1st century BC'), ['-0099-01-01', '0000-12-31']);
expect('15th century is unchanged', span('15th century'), ['1400-01-01', '1499-12-31']);
expect('century endYear', [parseDate('5th century BC').startYear, parseDate('5th century BC').endYear], [-499, -400]);

// Ranges, including the ISO interval an LPF import writes into a cell
expect('500 BC to 400 BC', span('500 BC to 400 BC'), ['-0499-01-01', '-0399-12-31']);
expect('LPF interval round-trips', span('-0499/-0400', { numbering: 'iso' }), ['-0499-01-01', '-0400-12-31']);
expect('LPF full-date interval', span('1400-01-01/1500-12-31', { numbering: 'iso' }), ['1400-01-01', '1500-12-31']);
expect('dual dating still reads', span('1641/2'), year('1642'));
expect('months run forwards in a BC year', span('March -500 to June -500'), ['-0499-03-01', '-0499-06-30']);

// Geological years (a PeriodO scope can put them in the From box)
expect('geological ISO year', span('-201300000', { numbering: 'iso' }), year('-201300000'));
expect('five digits without a sign is not a year', parseDate('12345'), null);

// years.js, the browser twin of utils/years.py
expect('toHistorical', [-499, 0, 1, null].map(years.toHistorical), [-500, -1, 1, null]);
expect('toAstronomical', [-500, -1, 1, null].map(years.toAstronomical), [-499, 0, 1, null]);
expect('labels', [-500, 800, -9999, -10000, -201300000, 12000, null].map(years.yearLabel),
	['500 BCE', '800', '9999 BCE', '10,000 BCE', '201,300,000 BCE', '12,000', '']);
expect('LP-TSV writes 500 BC as -500', years.isoToHistorical(parseDate('500 BC').startISO), '-0500-01-01');
expect('LP-TSV: year zero', years.isoToHistorical('0000-12-31'), '-0001-12-31');
expect('LP-TSV: CE untouched', years.isoToHistorical('1505-09-29'), '1505-09-29');
expect('LP-TSV: empty', years.isoToHistorical(''), '');
expect('LP-TSV in, LP-TSV out', years.isoToHistorical(parseDate('-320').startISO), '-0320-01-01');
expect('From box to ISO', [-500, -1, 800, null, -201300000].map(years.historicalToIsoYear),
	['-0499', '0000', '0800', '', '-201299999']);

// Map your Data's own column rule, evaluated from the real source
const src = fs.readFileSync(js('reconciliation.js'), 'utf8');
const fn = src.match(/^function dateParseOpts\([\s\S]*?^\}/m);
if (!fn) failures.push('dateParseOpts not found in reconciliation.js');
else {
	// eslint-disable-next-line no-new-func
	const opts = new Function('project', `${fn[0]}\nreturn dateParseOpts;`)({
		columns: [{ name: 'start' }, { name: 'when', numbering: 'iso' }, { name: 'date_start_iso' }],
	});
	expect('column numbering', [0, 1, 2].map((i) => opts(i).numbering), ['historical', 'iso', 'iso']);
}
// Every place that parses a column must say how it is numbered
expect('no parseDate call without the column rule',
	(src.match(/Dates\.parseDate\((?![^;]*dateParseOpts)[^;]*;/g) || []), []);
expect('parseDate is called', (src.match(/Dates\.parseDate\(/g) || []).length >= 5, true);

if (failures.length) {
	console.error(`FAILED ${failures.length} of ${checks} checks:\n  ${failures.join('\n  ')}`);
	process.exit(1);
}
console.log(`ok: ${checks} date checks`);
