import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { defineData, rows, summary, classify } from '../analysis.mjs';

const read = file => readFileSync(new URL('../' + file, import.meta.url));
const [d, jt, uat, areas] = ['fires_data', 'judete_timeseries', 'uat_stats', 'areas']
  .map(stem => JSON.parse(read(stem + '.json')));
for (const [file, hash] of Object.entries(areas.metadata.sha256)) {
  assert.equal(createHash('sha256').update(read(file)).digest('hex'), hash);
}
const years = d.daynight.map(r => r.YEAR).sort((a, b) => a - b);
const first = years[0], last = years.at(-1);
const total = a => a.reduce((x, y) => x + y, 0);
const nearly = (x, y, eps = 1e-8) => assert.ok(Number.isFinite(x) && Math.abs(x - y) < eps, x + ' ≠ ' + y);
defineData(d, jt, null, areas);
assert.deepEqual(rows('uat', first, last), []);
assert.equal(summary('uat', ['75098'], first, last).count, null);
assert.throws(() => defineData(d, jt, {...uat, total: -1}, areas));
defineData(d, jt, uat, areas);

// Test every annual or cumulative row, including exact rank tie order.
const layers = {
  choro: [d.by_judet, d.judet_year, r => r.JUDET_CODE],
  uat: [uat.by_uat, uat.uat_year, r => r.UAT_SIRUTA],
  grid: [d.grid, d.grid_time, r => [r.LAT_BIN ?? r.LAT2, r.LON_BIN ?? r.LON2].join(',')]
};
let checked = 0;
for (const [layer, [all, series, key]] of Object.entries(layers)) {
  for (const y of [null, ...years]) {
    const original = y === null ? all : series.filter(r => r.YEAR === y);
    const actual = rows(layer, y ?? first, y ?? last);
    assert.deepEqual(actual.map(r => r.id), original.map(key));
    for (let i = 0; i < original.length; i++) {
      const row = actual[i];
      for (const field of ['count', 'frp_max', 'frp_mean', 'frp_sum']) {
        assert.equal(row[field], original[i][field] ?? null);
      }
      if (layer === 'grid') {
        assert.equal(row.density, null);
        assert.equal(row.area, null);
      } else {
        const area = areas[layer][key(original[i])];
        nearly(row.density * area / 100, original[i].count);
      }
      checked++;
    }
  }
  // Aggregate a nontrivial interval separately from the JS index.
  const want = new Map();
  for (const r of series) {
    if (r.YEAR < 2010 || r.YEAR > 2019) continue;
    const id = key(r);
    want.set(id, (want.get(id) ?? 0) + r.count);
  }
  const period = rows(layer, 2010, 2019);
  assert.equal(period.length, want.size);
  for (const r of period) assert.equal(r.count, want.get(r.id));
}
console.log(checked, 'annual or cumulative map rows verified');

// Interval, national, territory, source availability and missing-value semantics.
const country = summary('choro', [], first, last);
assert.equal(country.count, total(d.heatmap.map(r => r.count)));
nearly(country.night, 100 * total(d.daynight.map(r => r.N)) / country.count);
nearly(country.density, 100 * country.count / total(Object.values(areas.choro)));
const combo = summary('uat', ['75098', '75098', '103960'], first, last);
const selected = uat.by_uat.filter(r => ['75098','103960'].includes(r.UAT_SIRUTA));
assert.equal(combo.count, total(selected.map(r => r.count)));
nearly(combo.frp_mean, total(selected.map(r => r.frp_sum)) / combo.count);
nearly(combo.area, areas.uat['75098'] + areas.uat['103960']);
assert.equal(combo.monthly, null);
assert.equal(combo.night, null);
const missing = Object.keys(areas.uat).find(id => !uat.by_uat.some(r => r.UAT_SIRUTA === id));
if (missing) {
  const absent = summary('uat', [missing], first, last);
  assert.equal(absent.count, null);
  assert.equal(absent.density, null);
  assert.ok(absent.yearly.every(y => y.count === null));
  assert.equal(summary('uat', [missing, '75098'], first, last).density, null);
}
assert.equal(summary('choro', [], 2000, 2000, 'NOAA21').count, null);
assert.equal(summary('choro', ['DJ'], first, last, 'SNPP').count, null);
assert.equal(summary('choro', [], 2000, 2000).monthly[0], null);
nearly(summary('choro', [], 2025, 2026).frp_sum, total(d.frp_year.filter(r=>[2025,2026].includes(r.year)).map(r=>r.frp_sum)));
assert.equal(summary('choro', ['DJ'], 2012, 2017).monthly, null);
assert.equal(summary('choro', ['DJ', 'GL'], first, last).monthly.reduce((x, y) => x + y),
  total(d.by_judet.filter(r => ['GL','DJ'].includes(r.JUDET_CODE)).map(r => r.count)));

// A brute force oracle enumerates every possible partition of a small population,
// independently of the optimized dynamic programming implementation.
function variance(values) {
  const mean = total(values) / values.length;
  return total(values.map(v => (v - mean) ** 2));
}
function optimum(sorted, k) {
  if (k === 1) return variance(sorted);
  let min = Infinity;
  for (let i = 1; i < sorted.length; i++) {
    if (sorted[i - 1] === sorted[i]) continue;
    min = Math.min(min, variance(sorted.slice(0, i)) + optimum(sorted.slice(i), k - 1));
  }
  return min;
}
function jenksTest(sorted, k) {
  const n = Math.min(k, new Set(sorted).size);
  const cuts = classify(sorted, 'jenks', k);
  assert.equal(cuts.length, n);
  assert.equal(cuts.at(-1), sorted.at(-1));
  const groups = cuts.map((hi, i) => sorted.filter(x => x <= hi && (!i || x > cuts[i-1])));
  assert.ok(groups.every(g => g.length));
  nearly(total(groups.map(variance)), optimum(sorted, n));
}
let cases = 0;
for (let mask = 1; mask < 256; mask++) {
  const sample = [-2, 0, 0, 1, 3, 5, 5, 12].filter((_, i) => mask & (1 << i));
  for (let n = 1; n <= 6; n++) {
    jenksTest(sample, n);
    cases++;
  }
}
assert.deepEqual(classify([null, NaN, Infinity, undefined], 'equal', 5), []);
assert.deepEqual(classify([5, 5, 5], 'equal', 5), [5]);
assert.deepEqual(classify([0, 5, 10], 'equal', 4), [2.5, 5, 7.5, 10]);
assert.deepEqual(classify([0, 0, 0, 0, 2, 3], 'quantile', 3), [0, 3]);
assert.deepEqual(classify([0, 5, 10], 'manual', 4, [7, 3, 3, null, -1, 15]), [3, 7, 10]);
console.log(cases, 'Jenks partitions verified with exhaustive oracle');
