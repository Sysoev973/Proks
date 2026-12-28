// node --test bench/prefetch-chain.test.mjs (requires local k6)
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { compare } from './compare.mjs';
import { promisify } from 'node:util';
import { inputPair } from '../k6/prefetch-input.mjs';

test('switch uses thirds of measure and predictable warmup', () => {
  const pair = (p, i, warm = false) => inputPair(p, 42, i, 300, 2000, 2, 2, warm);
  let matches = 0;
  for (let i = 0; i < 10000; i++) {
    const r = pair('random', i);
    if (r.card === r.authors) matches++;
    if (i >= 300) continue;
    assert.deepEqual(pair('switch', i), pair(i >= 100 && i < 200 ? 'random' : 'predictable', i));
    assert.deepEqual(pair('switch', i, true), pair('predictable', i, true));
    assert.equal(r.card, pair('predictable', i).card);
  }
  assert.ok(matches > 0 && matches < 100);
});

test('real k6 repeats pairs, separates snapshots and keeps legacy JSON', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'proks-b1-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const runs = new Map();
  const server = createServer((req, res) => {
    const [, name, route, id, step] = req.url.split('/');
    const run = runs.get(name);
    if (route === 'metrics') {
      run.snapshots.push(run.requests);
      res.end('proxy_cache_hits_total ' + run.requests + '\n' +
        'proxy_upstream_requests_total{kind="client"} ' + run.requests + '\n' +
        'proxy_upstream_requests_total{kind="prefetch"} 0\n' +
        'proxy_upstream_requests_total{kind="revalidate"} 0\n');
      return;
    }
    run.requests++;
    if (step) run.pairs.push([req.headers.referer, '/books/' + id]);
    if (name === 'legacy' && run.requests === 12) res.statusCode = 503;
    res.end('ok');
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  async function run(name, extra) {
    const state = { requests: 0, pairs: [], snapshots: [] };
    runs.set(name, state);
    const file = join(dir, name + '.json');
    const params = {
      PROXY_URLS: 'http://127.0.0.1:' + server.address().port + '/' + name,
      RATE: 4, BOOKS: 2000, WARMUP: '1150ms', DURATION: '1s400ms', THINK_MS: 5,
      LABEL: 'prefetch-false-run1', RESULT_FILE: file, ...extra,
    };
    try {
      await promisify(execFile)('k6', ['run', '--quiet', '--no-usage-report',
        ...Object.entries(params).flatMap(([k, v]) => ['-e', k + '=' + v]), 'k6/prefetch-chain.js']);
    } catch (e) {
      if (name !== 'legacy' || e.code !== 99) throw e;
    }
    const result = JSON.parse(await readFile(file));
    state.result = result;
    if (name === 'overload') {
      assert.ok(result.dropped_iterations > 0, JSON.stringify(result));
      assert.equal(result.total_dropped_iterations, result.dropped_iterations + result.warmup_dropped_iterations);
      assert.equal(result.incomplete, true);
      return;
    }
    assert.deepEqual(state.snapshots, [10, 22]);
    assert.equal(result.requests, 12);
    assert.equal(result.server.hits, 12);
    assert.equal(result.actual_rps, 12 / 1.4);
    assert.equal(result.errors, name === 'legacy' ? 1 : 0);
    assert.equal(result.incomplete, false);
    assert.equal(result.label, params.LABEL);
    assert.ok(result.latency_ms.authors.p95 >= 0);
    assert.equal(result.profile, extra.PROFILE || 'predictable');
    return state.pairs.slice(5);
  }
  const opts = { PROFILE: 'switch', SEED: 42, PAIR_ID: 'test', SHA: 'fixture', CACHE_MAX_TTL: '20s',
    BENCH_LIMITS: JSON.stringify({ prefetch_rps: 20, refresh_rps: 10, workers: 4 }) };
  const [a, b, legacy] = await Promise.all([
    run('a', { ...opts, MODE: 'off' }), run('b', { ...opts, MODE: 'on' }), run('legacy', {}),
    run('overload', { RATE: 10, THINK_MS: 6000, DURATION: '6s' }),
  ]);
  assert.deepEqual(a, b);
  const pair = compare('test', 'off', 'on', runs.get('a').result, runs.get('b').result, true);
  assert.equal(pair.changes['load.total'].baseline, 1);
  assert.equal(pair.changes['load.prefetch'].unit, 'calls/request');
  assert.deepEqual(a, [[1003, 1003], [1096, 1096], [2691, 2197], [1012, 1020],
    [2194, 2194], [1031, 1031]].map(pair => pair.map(id => '/books/' + id)));
  assert.ok(legacy.every(([x, y]) => x === y));
});
