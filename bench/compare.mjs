import { readFileSync, readdirSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';

export const conditions = ['scenario_version', 'sha', 'profile', 'seed', 'warmup_s', 'duration_s',
  'drain_s', 'books', 'rate', 'skew', 'think_ms', 'delay_ms', 'proxies', 'cache_max_ttl', 'limits'];

function requireValue(ok, message) {
  if (!ok) throw new Error(message);
}

function count(value, name) {
  requireValue(Number.isSafeInteger(value) && value >= 0, 'missing or invalid ' + name);
  return value;
}

function latencies(run) {
  const values = {};
  for (const step of ['card', 'authors']) {
    for (const p of ['p50', 'p95', 'p99']) {
      const v = run.latency_ms?.[step]?.[p];
      const key = step + '.' + p;
      requireValue(Number.isFinite(v) && v >= 0, 'missing or invalid ' + key);
      values[key] = v;
    }
  }
  return values;
}

export function measurements(run, paired) {
  const values = latencies(run);
  const n = count(run.requests, 'requests');
  requireValue(n > 0, 'zero requests');
  let sum = 0;
  for (const kind of ['client', 'prefetch', 'revalidate']) {
    const key = 'upstream_' + kind;
    const delta = run.server?.[key];
    requireValue(!(delta < 0), 'counter reset: ' + key);
    count(delta, key);
    if (paired || run.counter_start || run.counter_end) {
      const start = count(run.counter_start?.[kind], 'counter_start.' + kind);
      const end = count(run.counter_end?.[kind], 'counter_end.' + kind);
      requireValue(end >= start, 'counter reset: ' + key);
      requireValue(end - start === delta, 'inconsistent counter: ' + key);
    }
    sum += delta;
    values['load.' + kind] = delta / n;
  }
  values['load.total'] = sum / n;
  return values;
}

export function compare(id, base, mode, a, b, paired = false) {
  for (const [name, run] of [[base, a], [mode, b]]) {
    requireValue(run, 'missing mode ' + name);
    if (paired || run.mode !== undefined) requireValue(run.mode === name, 'wrong mode ' + name);
    if (paired || run.pair_id !== undefined) requireValue(run.pair_id === id, 'wrong pair_id ' + name);
    requireValue(!run.incomplete && !run.dropped_iterations && !run.total_dropped_iterations &&
      !run.warmup_dropped_iterations && !(run.failed_rate >= 0.01), 'incomplete or failed ' + name);
    if (paired) {
      requireValue(run.incomplete === false && Number.isFinite(run.failed_rate) &&
        run.requests === 2 * count(run.completed_iterations, 'completed_iterations'),
        'incomplete volume ' + name);
      for (const key of conditions) requireValue(run[key] != null && run[key] !== '', 'missing ' + key);
      for (const key of ['prefetch_rps', 'refresh_rps', 'workers']) count(run.limits[key], key);
    }
  }
  for (const key of conditions) {
    requireValue(isDeepStrictEqual(a[key], b[key]), 'different ' + key);
  }
  if (paired) requireValue(a.requests === b.requests, 'different requests');
  const before = measurements(a, paired);
  const after = measurements(b, paired);
  const changes = {};
  for (const [key, baseline] of Object.entries(before)) {
    const candidate = after[key];
    const unit = baseline ? '%' : key.startsWith('load.') ? 'calls/request' : 'ms';
    const value = baseline ? 100 * (candidate - baseline) / baseline : candidate;
    changes[key] = { baseline, candidate, value, unit };
  }
  return { pair_id: id, base, mode, changes };
}

export function summarize(pairs) {
  const groups = new Map();
  for (const { base, mode, changes } of pairs) {
    for (const [metric, { value, unit }] of Object.entries(changes)) {
      const key = JSON.stringify([base, mode, metric, unit]);
      if (!groups.has(key)) groups.set(key, { base, mode, metric, unit, values: [] });
      groups.get(key).values.push(value);
    }
  }
  return [...groups.values()].map(({ values, ...group }) => {
    values.sort((a, b) => a - b);
    const n = values.length;
    const median = (values[Math.floor((n - 1) / 2)] + values[Math.floor(n / 2)]) / 2;
    return { ...group, count: n, median, min: values[0], max: values[n - 1] };
  });
}

function read(file) {
  return JSON.parse(readFileSync(file, 'utf8').replace(/^\uFEFF/, ''));
}

// Accept prior runner filenames, simple off/on files and workflow records.
function legacyPlan(dir) {
  const groups = new Map();
  for (const file of readdirSync(dir).sort()) {
    const match = /^(?:prefetch-(false|true)-run(\d+)|(off|on))\.json$/.exec(file);
    if (!match) continue;
    const id = match[2] || 'legacy';
    const mode = match[3] || (match[1] === 'true' ? 'on' : 'off');
    if (!groups.has(id)) groups.set(id, { id, files: {} });
    groups.get(id).files[mode] = file;
  }
  if (!groups.size && existsSync(join(dir, 'record.json'))) {
    const record = read(join(dir, 'record.json'));
    groups.set('record', { id: 'record', runs: { off: record.prefetch_off, on: record.prefetch_on } });
  }
  return { modes: ['off', 'on'], repeats: [...groups.values()] };
}

export function report(dir) {
  const file = join(dir, 'plan.json');
  const paired = existsSync(file);
  const { modes, repeats } = paired ? read(file) : legacyPlan(dir);
  const [base, ...others] = modes;
  requireValue(others.length && repeats.length, 'no pairs found');
  const pairs = [], rejected = [], legacy = [];
  let reference;
  for (const { id, files, runs } of repeats) {
    for (const mode of others) {
      try {
        const get = name => {
          if (runs) return runs[name];
          const path = paired ? join(dir, id, name + '.json') : files[name] && join(dir, files[name]);
          if (!path || !existsSync(path)) throw new Error('missing mode ' + name);
          try { return read(path); }
          catch (e) { throw new Error('cannot read ' + name + ': ' + e.message); }
        };
        const a = get(base), b = get(mode);
        if (!paired && a && b) {
          legacy.push({ pair_id: id, [base]: latencies(a), [mode]: latencies(b) });
        }
        const pair = compare(id, base, mode, a, b, paired);
        reference ??= a;
        for (const key of conditions) {
          requireValue(isDeepStrictEqual(reference[key], a[key]), 'different series ' + key);
        }
        pairs.push(pair);
      } catch (e) {
        rejected.push({ pair_id: id, base, mode, reason: e.message });
      }
    }
  }
  return { pairs, rejected, legacy, summary: summarize(pairs) };
}
