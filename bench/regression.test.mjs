import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { evaluate, markdown } from './regression.mjs';

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), 'proks-r1-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const save = (path, data) => writeFileSync(path, JSON.stringify(data));
  function series(name, sha, change = () => {}, environment = 'local') {
    const dir = join(root, name);
    const repeats = [1, 2, 3].map(i => ({ id: name + i }));
    for (const [i, { id }] of repeats.entries()) {
      mkdirSync(join(dir, id), { recursive: true });
      const run = {
        sha, pair_id: id, mode: 'off', profile: 'random', seed: 1, scenario_version: 1,
        books: 100, rate: 10, skew: 2, delay_ms: 0, think_ms: 50, proxies: 1,
        warmup_s: 1, duration_s: 5, drain_s: 3, cache_max_ttl: '20s',
        limits: { workers: 4, refresh_rps: 10, prefetch_rps: 20 },
        completed_iterations: 50, requests: 100, failed_rate: 0, incomplete: false,
        dropped_iterations: 0, total_dropped_iterations: 0, warmup_dropped_iterations: 0,
        latency_ms: { card: { p50: 2, p95: 10, p99: 20 }, authors: { p50: 1, p95: 6, p99: 12 } },
        server: { hit_ratio: 0.8, upstream_client: 20, upstream_prefetch: 0, upstream_revalidate: 0 },
        counter_start: { client: 0, prefetch: 0, revalidate: 0 },
        counter_end: { client: 20, prefetch: 0, revalidate: 0 },
      };
      change(run, i);
      save(join(dir, id, 'off.json'), run);
    }
    save(join(dir, 'plan.json'), { environment, repeats, modes: ['off'] });
    return dir;
  }
  const base = series('base', 'aaa');
  const control = series('control', 'aaa', (r, i) => r.latency_ms.card.p95 += [0, -1, 0.5][i]);
  const config = evaluate(base, control, 'off').calibration;
  const path = join(root, 'config.json');
  save(path, config);
  const cli = candidate => spawnSync(process.execPath, ['bench/regression.mjs', 'compare',
    base, candidate, 'off', join(root, 'out'), path], { encoding: 'utf8' });
  return { base, series, config, cli, root };
}

test('noise requires distinct series of one SHA, equality and boundary pass', t => {
  const { base, series, config } = fixture(t);
  const candidate = series('equal', 'bbb');
  assert.equal(config.tolerances['card.p95'], 1);
  assert.ok(Date.parse(config.date));
  assert.equal(evaluate(base, base, 'off').status, 'недостаточно данных');
  assert.equal(evaluate(base, candidate, 'off').status, 'недостаточно данных');
  assert.equal(evaluate(base, candidate, 'off', config).status, 'в пределах шума');
  const edge = series('edge', 'bbb', r => r.latency_ms.card.p95++);
  assert.equal(evaluate(base, edge, 'off', config).status, 'в пределах шума');
});

test('degradation is advisory, hit ratio and errors use percentage points', t => {
  const { series, cli, root } = fixture(t);
  const candidate = series('slow', 'bbb', (r, i) => {
    r.latency_ms.card.p95 += [3, 5, 2][i];
    r.server.hit_ratio = 0.75;
    r.failed_rate = 0.02;
    r.server.upstream_client = r.counter_end.client = 25;
  });
  const result = cli(candidate);
  assert.equal(result.status, 0, result.stderr);
  const data = JSON.parse(readFileSync(join(root, 'out', 'regression.json')));
  const row = name => data.metrics.find(r => r.name === name);
  assert.equal(data.status, 'проверить');
  assert.equal(row('card.p95').delta, 3);
  assert.equal(row('hit_ratio').delta, -5);
  assert.equal(row('failed_rate').delta, 2);
  assert.equal(row('load.total').status, 'проверить');
  assert.match(markdown(data), /aaa.*bbb/);
  assert.match(readFileSync(join(root, 'out', 'regression.md'), 'utf8'), /hit_ratio.*п.п.*проверить/);
});

test('incompatible schema, settings or partial repeat cannot produce a verdict', t => {
  const { base, series, config } = fixture(t);
  const cases = [
    r => r.scenario_version++, r => r.mode = 'on', r => r.profile = 'switch',
    r => r.seed++, r => r.limits.workers++, r => r.incomplete = true,
    r => r.requests = 98, r => delete r.latency_ms.authors.p99,
    r => r.counter_start.client = 99, r => r.sha = 'ccc',
  ];
  for (const [i, change] of cases.entries()) {
    const dir = series('bad' + i, 'bbb', (r, n) => n === 1 && change(r));
    const data = evaluate(base, dir, 'off', config);
    assert.equal(data.status, 'недостаточно данных');
    assert.ok(data.reason);
    assert.deepEqual(data.metrics, []);
  }
  const different = series('other', 'bbb', undefined, 'other');
  assert.match(evaluate(base, different, 'off', config).reason, /environment/);
});

test('read errors are separate from informational results', t => {
  const { series, cli } = fixture(t);
  const dir = series('broken', 'bbb');
  writeFileSync(join(dir, 'broken1', 'off.json'), '{');
  const result = cli(dir);
  assert.equal(result.status, 2);
  assert.match(result.stderr, /Ошибка чтения.*off.json/);
  assert.equal(result.stdout, '');
});
