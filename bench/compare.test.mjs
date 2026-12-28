import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync, mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { compare, report, summarize } from './compare.mjs';
import { experiment } from './paired.mjs';

function run(mode, p95) {
  return {
    scenario_version: 1, pair_id: 'p', mode, sha: 'fixture', seed: 1, profile: 'random',
    books: 100, rate: 5, warmup_s: 2, duration_s: 10, drain_s: 3, skew: 2,
    delay_ms: 0, think_ms: 150, proxies: 1, cache_max_ttl: '20s',
    limits: { prefetch_rps: 20, refresh_rps: 10, workers: 4 },
    requests: 100, completed_iterations: 50, incomplete: false, failed_rate: 0,
    latency_ms: { card: { p50: 1, p95: 2, p99: 3 }, authors: { p50: 2, p95, p99: 100 } },
    server: { upstream_client: 30, upstream_prefetch: mode === 'on' ? 5 : 0, upstream_revalidate: 10 },
    counter_start: { client: 20, prefetch: 0, revalidate: 3 },
    counter_end: { client: 50, prefetch: mode === 'on' ? 5 : 0, revalidate: 13 },
  };
}

const pair = (a, b) => compare('p', 'off', 'on', a, b, true);

test('paired percentiles, normalized load, zero base and median of changes', () => {
  const first = pair(run('off', 10), run('on', 8));
  assert.equal(first.changes['authors.p95'].value, -20);
  assert.equal(first.changes['card.p95'].value, 0);
  assert.equal(first.changes['load.total'].candidate, 0.45);
  assert.equal(first.changes['load.revalidate'].baseline, 0.1);
  const zero = run('off', 0);
  assert.deepEqual(pair(zero, run('on', 8)).changes['authors.p95'],
    { baseline: 0, candidate: 8, value: 8, unit: 'ms' });
  assert.deepEqual(first.changes['load.prefetch'],
    { baseline: 0, candidate: 0.05, value: 0.05, unit: 'calls/request' });
  const second = pair(run('off', 80), run('on', 88));
  const stats = summarize([first, second]).find(r => r.metric === 'authors.p95');
  assert.deepEqual([stats.min, stats.median, stats.max], [-20, -5, 10]);
});

test('reject invalid or mismatched pairs', () => {
  for (const [mutate, reason] of [
    [r => r.profile = 'switch', /profile/], [r => r.seed++, /seed/],
    [r => r.cache_max_ttl = '5s', /ttl/], [r => r.limits.workers++, /limits/],
    [r => r.pair_id = 'q', /pair_id/], [r => r.dropped_iterations = 1, /incomplete/],
    [r => r.counter_end.client = 0, /reset/], [r => r.server.upstream_client = -1, /reset/],
    [r => delete r.server.upstream_revalidate, /revalidate/],
    [r => r.latency_ms.card.p99 = null, /card.p99/],
    [r => delete r.requests, /volume|requests/],
  ]) {
    const b = run('on', 8);
    mutate(b);
    assert.throws(() => pair(run('off', 10), b), reason);
  }
});

function directory(t) {
  const dir = mkdtempSync(join(tmpdir(), 'proks-b2-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

test('runner resets each mode, alternates and preserves raw pairs', t => {
  const calls = [];
  function fake(cmd, args, settings) {
    if (cmd === 'docker') {
      if (args.includes('--force-recreate')) calls.push(settings.PREFETCH_ENABLED);
      return;
    }
    const params = Object.fromEntries(args.filter((_, i) => args[i - 1] === '-e')
      .map(value => value.split('=')));
    assert.equal(params.SEED, '42');
    assert.equal(params.CACHE_MAX_TTL, settings.CACHE_MAX_TTL);
    calls.push(params.MODE);
    writeFileSync(params.RESULT_FILE, JSON.stringify({
      ...run(params.MODE, params.MODE === 'off' ? 10 : 8), pair_id: params.PAIR_ID,
    }));
  }
  const dir = experiment(true, fake, directory(t), { RUNS: '2', SEED: '42' });
  assert.deepEqual(calls, ['false', 'off', 'true', 'on', 'true', 'on', 'false', 'off']);
  const data = report(dir);
  assert.equal(data.pairs.length, 2);
  assert.notEqual(data.pairs[0].pair_id, data.pairs[1].pair_id);
  assert.equal(data.summary.find(row => row.metric === 'authors.p95').median, -20);
});

test('three-mode runner pins each mode even with a conflicting environment', t => {
  const actual = [];
  function fake(command, args, settings) {
    if (command === 'docker' && args.includes('--force-recreate')) {
      actual.push(settings.PREFETCH_MODE);
      assert.equal(settings.PREFETCH_SHADOW, 'false');
      assert.equal(settings.PREFETCH_METRICS, 'true');
    }
    if (command === 'k6') assert.ok(args.includes('MODE=' + actual.at(-1)));
  }
  experiment(true, fake, directory(t), { RUNS: '2', MODES: 'off,on,adaptive',
    PREFETCH_MODE: 'adaptive', PREFETCH_SHADOW: 'true', PREFETCH_METRICS: 'false' });
  assert.deepEqual(actual, ['off', 'on', 'adaptive', 'adaptive', 'on', 'off']);
});

test('plan supports more modes, reports missing and unreadable files', t => {
  const dir = directory(t);
  mkdirSync(join(dir, 'p'));
  writeFileSync(join(dir, 'plan.json'), JSON.stringify({
    modes: ['off', 'on', 'other', 'missing'], repeats: [{ id: 'p' }],
  }));
  for (const name of ['off', 'on']) writeFileSync(join(dir, 'p', name + '.json'), JSON.stringify(run(name, 10)));
  writeFileSync(join(dir, 'p', 'other.json'), '{');
  const data = report(dir);
  assert.equal(data.pairs.length, 1);
  assert.match(data.rejected[0].reason, /cannot read other/);
  assert.match(data.rejected[1].reason, /missing mode missing/);
});

test('legacy filenames and workflow record, no fabricated denominator', t => {
  const dir = directory(t);
  const old = p => ({ latency_ms: run('off', p).latency_ms, requests: 100,
    server: { upstream_client: 10, upstream_prefetch: 0, upstream_revalidate: 1 } });
  const off = old(10), on = old(8);
  writeFileSync(join(dir, 'record.json'), JSON.stringify({ prefetch_off: off, prefetch_on: on }));
  assert.equal(report(dir).pairs[0].changes['authors.p95'].value, -20);
  delete off.requests;
  writeFileSync(join(dir, 'prefetch-false-run1.json'), JSON.stringify(off));
  writeFileSync(join(dir, 'prefetch-true-run1.json'), JSON.stringify(on));
  const data = report(dir);
  assert.equal(data.legacy[0].off['authors.p95'], 10);
  assert.match(data.rejected[0].reason, /requests/);
  assert.deepEqual(data.summary, []);
});
