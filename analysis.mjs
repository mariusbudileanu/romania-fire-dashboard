/** Public aggregates. A missing row is not a measurement of zero. */
const products = ['MODIS', 'SNPP', 'NOAA20', 'NOAA21'];
const finite = Number.isFinite;
let archive, counties, areas, years, annual, dayNight, radiative, firstPositive;
let indexes = {};

function key(layer, r) {
  if (layer === 'choro') return r.JUDET_CODE;
  if (layer === 'uat') return r.UAT_SIRUTA;
  return [r.LAT_BIN ?? r.LAT2, r.LON_BIN ?? r.LON2].join(',');
}

function index(layer, cumulative, yearly) {
  const groups = new Map(cumulative.map(r => [key(layer, r), {all: r, series: []}]));
  const byYear = new Map();
  for (const r of yearly) {
    const id = key(layer, r);
    const group = groups.get(id);
    group.series.push(r);
    if (!byYear.has(r.YEAR)) byYear.set(r.YEAR, new Map());
    byYear.get(r.YEAR).set(id, group);
  }
  groups.byYear = byYear;
  return groups;
}

/** Call again when the optional UAT table arrives. All periods are inclusive. */
export function defineData(d, jt, uat, areaTable) {
  if ((uat && uat.total !== d.kpis.total) || (jt && jt.national_stats.total_count !== d.kpis.total)) {
    throw new Error('Fișiere de date nesincronizate.');
  }
  archive = d;
  counties = jt;
  areas = areaTable;
  annual = new Map(d.by_year_src.map(r => [r.YEAR, r]));
  dayNight = new Map(d.daynight.map(r => [r.YEAR, r]));
  radiative = new Map(d.frp_year.map(r => [r.year, r]));
  years = [...annual.keys()].sort((a, b) => a - b);
  firstPositive = new Map(products.map(s => [s, years.find(y => annual.get(y)[s] > 0) ?? Infinity]));
  indexes = {
    choro: index('choro', d.by_judet, d.judet_year),
    grid: index('grid', d.grid, d.grid_time),
    uat: uat ? index('uat', uat.by_uat, uat.uat_year) : new Map()
  };
}

const entire = (from, to) => from === years[0] && to === years.at(-1);
const inRange = (year, from, to) => from <= year && year <= to;

function sumAvailable(values) {
  let total = null;
  for (const v of values) if (finite(v)) total = (total ?? 0) + v;
  return total;
}

function allKnown(values) {
  return values.length && values.every(finite) ? sumAvailable(values) : null;
}

function power(records, count) {
  const frp_sum = allKnown(records.map(r => r?.frp_sum));
  const frp_max = records.length && records.every(r => finite(r?.frp_max))
    ? Math.max(...records.map(r => r.frp_max)) : null;
  // Preserve published means where no sums exist. Never infer a sum by multiplying
  // a rounded mean by an observation count.
  const frp_mean = frp_sum !== null && count > 0 ? frp_sum / count
    : records.length === 1 ? records[0]?.frp_mean ?? null : null;
  return {frp_sum, frp_max, frp_mean};
}

function normalized(count, area) {
  return {area, density: finite(count) && area > 0 ? 100 * count / area : null};
}

function period(group, from, to) {
  if (entire(from, to)) return [group.all];
  return group.series.filter(r => inRange(r.YEAR, from, to));
}

/** Return only observed units. Render the remaining administrative polygons as NoData. */
export function rows(layer, from, to) {
  const result = [];
  // Annual rank ties retain the original annual order. For multi-year series,
  // use the cumulative file's order. No sort of the input rows is needed.
  const source = from === to ? indexes[layer]?.byYear?.get(from) : indexes[layer];
  for (const [id, group] of source ?? []) {
    const records = period(group, from, to);
    if (!records.length) continue;
    const r = group.all;
    const lat = r.LAT_BIN ?? null, lon = r.LON_BIN ?? null;
    const name = r.JUDET_NAME ?? r.UAT_NAME ?? (lat + '°N · ' + lon + '°E');
    const cc = r.JUDET_CODE ?? r.UAT_CC ?? null;
    const count = sumAvailable(records.map(v => v.count));
    const metrics = power(records, count);
    // Keep original precision (and ranking ties) for archived map means.
    if (records.length === 1 && finite(records[0].frp_mean)) metrics.frp_mean = records[0].frp_mean;
    result.push({id, name, cc, count, lat, lon, ...metrics,
      ...normalized(count, areas?.[layer]?.[id] ?? null)});
  }
  return result;
}

function nationalYear(year, source) {
  const row = annual.get(year);
  if (source === 'ALL') return allKnown(products.map(s => row[s]));
  if (source === 'D' || source === 'N') return dayNight.get(year)?.[source] ?? null;
  return year >= firstPositive.get(source) ? row[source] : null;
}

function months(layer, ids, from, to) {
  let records;
  if (!ids.size) {
    records = archive.heatmap.filter(r => inRange(r.YEAR, from, to));
  } else if (layer === 'choro' && counties && entire(from, to)) {
    records = counties.by_jud_month.filter(r => ids.has(r.JUDET_CODE));
  } else return null;
  const counts = Array(12).fill(null);
  for (const r of records) counts[r.MONTH - 1] = (counts[r.MONTH - 1] ?? 0) + r.count;
  return counts;
}

/** Empty IDs request national statistics regardless of displayed layer.
 * Yearly always spans the archive for the timeline. Other fields match the filter.
 */
export function summary(layer, ids, from, to, source = 'ALL') {
  const selected = new Set((ids ?? []).map(String));
  const national = !selected.size;
  const groups = [...selected].map(id => indexes[layer]?.get(id)).filter(Boolean);
  const localYears = new Map();
  if (source === 'ALL') {
    for (const g of groups) for (const r of g.series) {
      localYears.set(r.YEAR, (localYears.get(r.YEAR) ?? 0) + r.count);
    }
  }
  const yearly = years.map(year => ({
    year, count: national ? nationalYear(year, source) : localYears.get(year) ?? null
  }));
  const filtered = yearly.filter(r => inRange(r.year, from, to));
  const count = sumAvailable(filtered.map(r => r.count));
  const nightCount = allKnown(filtered.map(r => dayNight.get(r.year)?.N));
  const night = national && source === 'ALL' && count > 0 && nightCount !== null
    ? 100 * nightCount / count : null;
  const monthly = source === 'ALL' ? months(layer, selected, from, to) : null;
  const records = !national ? groups.flatMap(g => period(g, from, to))
    : entire(from, to) ? archive.by_judet : filtered.map(r => radiative.get(r.year));
  const powerValues = source === 'ALL' ? power(records, count) : power([], null);
  const unitAreas = national ? Object.values(areas?.choro ?? {})
    : [...selected].map(id => areas?.[layer]?.[id]);
  const area = allKnown(unitAreas);
  // No density if any selected unit has no observed row for the requested period.
  const covered = national || (groups.length === selected.size && groups.every(g => period(g, from, to).length));
  return {count, yearly, monthly, night, ...powerValues, ...normalized(covered ? count : null, area)};
}

// Exact one-dimensional Fisher–Jenks. Each distinct input belongs to one class,
// weighted by its frequency. Monotone optimal split indices permit divide-and-
// conquer DP in O(k n log n), avoiding a quadratic matrix on UAT comparisons.
function jenks(sorted, k) {
  const distinct = [], freq = [];
  for (const v of sorted) {
    if (distinct.at(-1) !== v) {
      distinct.push(v);
      freq.push(1);
    } else freq[freq.length - 1]++;
  }
  const n = distinct.length;
  if (k >= n) return distinct;
  const w = new Float64Array(n + 1);
  const sum = new Float64Array(n + 1);
  const sq = new Float64Array(n + 1);
  for (let i = 0; i < n; i++) {
    const d = distinct[i] - distinct[0];
    w[i + 1] = w[i] + freq[i];
    sum[i + 1] = sum[i] + freq[i] * d;
    sq[i + 1] = sq[i] + freq[i] * d * d;
  }
  const cost = (a, b) => Math.max(0, sq[b] - sq[a] - (sum[b] - sum[a]) ** 2 / (w[b] - w[a]));
  let prev = Float64Array.from(w, (_, i) => i ? cost(0, i) : 0);
  const cut = [];
  for (let c = 2; c <= k; c++) {
    const next = new Float64Array(n + 1);
    cut[c] = new Uint32Array(n + 1);
    function solve(left, right, low, high) {
      if (left > right) return;
      const end = (left + right) >> 1;
      let best = Infinity, at = low;
      for (let j = low; j <= high && j < end; j++) {
        const value = prev[j] + cost(j, end);
        if (value < best) { best = value; at = j; }
      }
      next[end] = best;
      cut[c][end] = at;
      solve(left, end - 1, low, at);
      solve(end + 1, right, at, high);
    }
    solve(c, n, c - 1, n - 1);
    prev = next;
  }
  const bounds = [distinct.at(-1)];
  let end = n;
  for (let c = k; c > 1; c--) {
    end = cut[c][end];
    bounds.push(distinct[end - 1]);
  }
  return bounds.reverse();
}

/** Inclusive upper limits. Tied values always remain together. */
export function classify(values, method = 'equal', n = 5, manual = []) {
  const sorted = values.filter(finite).sort((a, b) => a - b);
  if (!sorted.length) return [];
  const min = sorted[0], max = sorted.at(-1);
  if (min === max) return [max];
  const k = Math.min(20, Math.max(1, Math.trunc(n) || 1));
  if (method === 'jenks') return jenks(sorted, k);
  let breaks;
  if (method === 'manual') {
    breaks = manual.filter(x => finite(x) && min <= x && x < max).sort((a, b) => a - b);
  } else {
    breaks = Array.from({length: k - 1}, (_, i) => method === 'quantile'
      ? sorted[Math.ceil((i + 1) * sorted.length / k) - 1]
      : min + (max - min) * (i + 1) / k);
  }
  return [...new Set([...breaks, max])];
}
