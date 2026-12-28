// Цепочка «карточка книги -> авторы» для A/B-замера предзагрузки.
//
// По умолчанию: GET /books/{id}, пауза THINK_MS, GET /books/{id}/authors
// с Referer на карточку. Переход предсказуем, поэтому при PREFETCH_ENABLED=true
// прокси успевает загрузить авторов, пока «пользователь думает».
//
// Метрики считаются только в фазе measure (после WARMUP). Счётчики прокси
// (/metrics) снимаются в конце прогрева и в teardown, поэтому RPS к upstream,
// hit ratio и доля бесполезных предзагрузок тоже относятся только к замеру.
//
// Параметры (-e NAME=value):
//   PROXY_URLS  список прокси через запятую; запрос уходит на случайную
//               реплику (балансировщик без привязки к ключу). По умолчанию
//               http://localhost:8080
//   METRICS_URLS реплики, с которых снимать /metrics, если запросы идут через
//               балансировщик (например, http://localhost:8080,http://localhost:8082
//               при PROXY_URLS=http://localhost:8090). По умолчанию PROXY_URLS
//   BOOKS       размер keyspace, книги 1001..1000+BOOKS (migrations/bench_seed.sql)
//   SKEW        перекос популярности, 1 = равномерно, больше = сильнее
//   RATE        цепочек в секунду
//   WARMUP, DURATION, THINK_MS, LABEL, RESULT_FILE, PROFILE, SEED
//   MODE, SHA, DELAY_MS — сведения о стенде, задержку задаёт сам upstream.
import exec from 'k6/execution';
import { inputPair } from './prefetch-input.mjs';
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Gauge, Rate } from 'k6/metrics';

const PROXIES = (__ENV.PROXY_URLS || 'http://localhost:8080').split(',').map((s) => s.trim()).filter(Boolean);
const METRICS = (__ENV.METRICS_URLS || PROXIES.join(',')).split(',').map((s) => s.trim()).filter(Boolean);
const BOOKS = parseInt(__ENV.BOOKS || '2000', 10);
const SKEW = parseFloat(__ENV.SKEW || '2');
const RATE = parseInt(__ENV.RATE || '40', 10);
const WARMUP = __ENV.WARMUP || '30s';
const DURATION = __ENV.DURATION || '2m';
const THINK_MS = parseInt(__ENV.THINK_MS || '150', 10);
const LABEL = __ENV.LABEL || '';
const PROFILE = __ENV.PROFILE || 'predictable';
const SEED = Number(__ENV.SEED || '1');
const DELAY_MS = Number(__ENV.DELAY_MS || '0');
const DRAIN_MS = 3000; // proxy_prefetch_executed_total flushes every 2s
const GRACE_MS = THINK_MS + 3000;
const SNAPSHOT_MS = 2000 * METRICS.length + 500;
const snapshotAt = Math.round(seconds(WARMUP) * 1000) + GRACE_MS + DRAIN_MS;
const planned = Math.ceil(seconds(DURATION) * RATE);
if (!['predictable', 'random', 'switch'].includes(PROFILE)) throw new Error('invalid PROFILE');
if (!Number.isInteger(SEED) || SEED < 0 || SEED > 0xffffffff) throw new Error('invalid SEED');
if (![0, 50].includes(DELAY_MS)) throw new Error('invalid DELAY_MS');
if (!(planned > 0 && snapshotAt > 0 && BOOKS > 0 && SKEW > 0)) throw new Error('invalid load parameters');

const COUNTERS = {
  hits: 'proxy_cache_hits_total',
  prefetch_hits: 'proxy_cache_prefetch_hits_total',
  stale: 'proxy_cache_stale_total',
  misses: 'proxy_cache_misses_total',
  bypasses: 'proxy_cache_bypasses_total',
  upstream_client: 'proxy_upstream_requests_total{kind="client"}',
  upstream_prefetch: 'proxy_upstream_requests_total{kind="prefetch"}',
  upstream_revalidate: 'proxy_upstream_requests_total{kind="revalidate"}',
  prefetch_executed: 'proxy_prefetch_executed_total',
};

const cacheHit = new Rate('cache_hit');
const startGauges = {};
const endGauges = {};
for (const name of Object.keys(COUNTERS)) {
  startGauges[name] = new Gauge(`srv_start_${name}`);
  endGauges[name] = new Gauge(`srv_end_${name}`);
}

const load = {
  executor: 'constant-arrival-rate',
  rate: RATE,
  timeUnit: '1s',
  preAllocatedVUs: Math.max(10, RATE),
  maxVUs: Math.max(50, RATE * 5),
  exec: 'chain',
};

export const options = {
  scenarios: {
    warmup: { ...load, duration: WARMUP, gracefulStop: `${GRACE_MS}ms`, tags: { phase: 'warmup' } },
    snapshot: {
      executor: 'shared-iterations',
      vus: 1,
      iterations: 1,
      startTime: `${snapshotAt}ms`,
      maxDuration: `${SNAPSHOT_MS}ms`,
      gracefulStop: '0s',
      exec: 'snapshot',
      tags: { phase: 'snapshot' },
    },
    measure: { ...load, startTime: `${snapshotAt + SNAPSHOT_MS}ms`, duration: DURATION, tags: { phase: 'measure' } },
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
  // Thresholds on tagged sub-metrics make k6 report them separately; only the
  // error rate is a real pass/fail condition.
  thresholds: {
    'http_req_failed{phase:measure}': ['rate<0.01'],
    'http_reqs{phase:measure}': ['count>=0'],
    'iterations{phase:measure}': ['count>=0'],
    'dropped_iterations{scenario:measure}': ['count>=0'],
    'dropped_iterations{scenario:warmup}': ['count>=0'],
    'http_req_duration{phase:measure}': ['p(99)>=0'],
    'http_req_duration{phase:measure,step:card}': ['p(99)>=0'],
    'http_req_duration{phase:measure,step:authors}': ['p(99)>=0'],
    'cache_hit{phase:measure,step:card}': ['rate>=0'],
    'cache_hit{phase:measure,step:authors}': ['rate>=0'],
  },
};

// STALE is a hit for the client: the response comes from memory at once and
// is refreshed in the background (stale-while-revalidate).
function isHit(res) {
  const status = res.headers['X-Cache-Status'];
  return status === 'HIT' || status === 'PREFETCH' || status === 'STALE';
}

export function chain() {
  const pair = inputPair(PROFILE, SEED, exec.scenario.iterationInTest, planned,
    BOOKS, SKEW, PROXIES.length, exec.scenario.name === 'warmup');
  const card = http.get(`${PROXIES[pair.cardProxy]}/books/${pair.card}`, { tags: { step: 'card', name: 'card' } });
  check(card, { 'card 200': (r) => r.status === 200 });
  cacheHit.add(isHit(card), { step: 'card' });

  sleep(THINK_MS / 1000);

  const authors = http.get(`${PROXIES[pair.authorsProxy]}/books/${pair.authors}/authors`, {
    headers: { Referer: `/books/${pair.card}` },
    tags: { step: 'authors', name: 'authors' },
  });
  check(authors, { 'authors 200': (r) => r.status === 200 });
  cacheHit.add(isHit(authors), { step: 'authors' });
}

function scrapeCounters() {
  const totals = {};
  for (const name of Object.keys(COUNTERS)) totals[name] = 0;
  for (const proxy of METRICS) {
    const res = http.get(`${proxy}/metrics`, { timeout: '2s', tags: { name: 'metrics' } });
    if (res.status !== 200) throw new Error(`scrape ${proxy}/metrics: HTTP ${res.status}`);
    const values = {};
    for (const line of res.body.split('\n')) {
      if (line === '' || line.startsWith('#')) continue;
      const cut = line.lastIndexOf(' ');
      values[line.slice(0, cut)] = parseFloat(line.slice(cut + 1));
    }
    for (const [name, series] of Object.entries(COUNTERS)) {
      if (__ENV.PAIR_ID && name.startsWith('upstream_') && !Number.isFinite(values[series])) {
        throw new Error(`missing counter ${series}`);
      }
      totals[name] += values[series] || 0;
    }
  }
  return totals;
}

export function snapshot() {
  const totals = scrapeCounters();
  for (const name of Object.keys(COUNTERS)) startGauges[name].add(totals[name]);
}

export function teardown() {
  // proxy_prefetch_executed_total is flushed by a 2s ticker in the proxy.
  sleep(DRAIN_MS / 1000);
  const totals = scrapeCounters();
  for (const name of Object.keys(COUNTERS)) endGauges[name].add(totals[name]);
}

function seconds(duration) {
  const parts = duration.match(/\d+(?:\.\d+)?(?:ms|s|m|h)/g);
  if (!parts || parts.join('') !== duration) return NaN;
  const factor = { ms: 0.001, s: 1, m: 60, h: 3600 };
  return parts.reduce((sum, part) => sum + parseFloat(part) * factor[part.match(/[a-z]+$/)[0]], 0);
}

function metricValue(data, name, stat) {
  const metric = data.metrics[name];
  return metric && metric.values ? metric.values[stat] : undefined;
}

function fmtMs(value) {
  return value === undefined ? 'n/a' : `${value.toFixed(2)}ms`;
}

function fmtRps(value) {
  return value === null || value === undefined ? 'n/a' : value.toFixed(1);
}

function fmtPct(value) {
  return value === undefined || Number.isNaN(value) ? 'n/a' : `${(value * 100).toFixed(1)}%`;
}

export function handleSummary(data) {
  const delta = {};
  for (const name of Object.keys(COUNTERS)) {
    delta[name] = (metricValue(data, `srv_end_${name}`, 'value') || 0) - (metricValue(data, `srv_start_${name}`, 'value') || 0);
  }
  const hits = delta.hits + delta.prefetch_hits + delta.stale;
  const served = hits + delta.misses + delta.bypasses;
  const upstreamTotal = delta.upstream_client + delta.upstream_prefetch + delta.upstream_revalidate;
  const window = seconds(DURATION);
  const latency = (tags, stat) => metricValue(data, `http_req_duration{${tags}}`, stat);

  const requests = metricValue(data, 'http_reqs{phase:measure}', 'count') ?? 0;
  const completed = metricValue(data, 'iterations{phase:measure}', 'count') ?? 0;
  const dropped = metricValue(data, 'dropped_iterations{scenario:measure}', 'count') ?? 0;
  const warmupDropped = metricValue(data, 'dropped_iterations{scenario:warmup}', 'count') ?? 0;
  const totalDropped = metricValue(data, 'dropped_iterations', 'count') ?? dropped + warmupDropped;
  const snapshotsOK = ['start', 'end'].every(point =>
    Number.isFinite(metricValue(data, `srv_${point}_hits`, 'value')));
  const result = {
    scenario_version: 1,
    profile: PROFILE,
    seed: SEED,
    sha: __ENV.SHA || __ENV.GITHUB_SHA || null,
    mode: __ENV.MODE || 'unknown',
    delay_ms: DELAY_MS,
    warmup_s: seconds(WARMUP),
    drain_s: DRAIN_MS / 1000,
    think_ms: THINK_MS,
    skew: SKEW,
    actual_rps: requests / window,
    completed_iterations: completed,
    dropped_iterations: dropped,
    total_dropped_iterations: totalDropped,
    warmup_dropped_iterations: warmupDropped,
    incomplete: !snapshotsOK || totalDropped > 0 || completed < planned || requests < 2 * completed,
    errors: metricValue(data, 'http_req_failed{phase:measure}', 'passes') ?? 0,
    label: LABEL,
    proxies: METRICS.length,
    books: BOOKS,
    rate: RATE,
    duration_s: window,
    latency_ms: {
      all: { p50: latency('phase:measure', 'p(50)'), p95: latency('phase:measure', 'p(95)'), p99: latency('phase:measure', 'p(99)') },
      card: { p50: latency('phase:measure,step:card', 'p(50)'), p95: latency('phase:measure,step:card', 'p(95)'), p99: latency('phase:measure,step:card', 'p(99)') },
      authors: { p50: latency('phase:measure,step:authors', 'p(50)'), p95: latency('phase:measure,step:authors', 'p(95)'), p99: latency('phase:measure,step:authors', 'p(99)') },
    },
    client_hit_ratio: {
      card: metricValue(data, 'cache_hit{phase:measure,step:card}', 'rate'),
      authors: metricValue(data, 'cache_hit{phase:measure,step:authors}', 'rate'),
    },
    server: {
      ...delta,
      hit_ratio: served > 0 ? hits / served : null,
      stale_share: served > 0 ? delta.stale / served : null,
      // The formula used before STALE was counted, for comparison with older results.
      hit_ratio_without_stale: served - delta.stale > 0 ? (delta.hits + delta.prefetch_hits) / (served - delta.stale) : null,
      upstream_rps: window > 0 ? upstreamTotal / window : null,
      upstream_prefetch_rps: window > 0 ? delta.upstream_prefetch / window : null,
      upstream_revalidate_rps: window > 0 ? delta.upstream_revalidate / window : null,
      useless_prefetch_share: delta.prefetch_executed > 0 ? 1 - delta.prefetch_hits / delta.prefetch_executed : null,
    },
    failed_rate: metricValue(data, 'http_req_failed{phase:measure}', 'rate'),
    requests: metricValue(data, 'http_reqs{phase:measure}', 'count'),
  };

  if (__ENV.PAIR_ID) {
    result.pair_id = __ENV.PAIR_ID;
    result.cache_max_ttl = __ENV.CACHE_MAX_TTL;
    result.limits = JSON.parse(__ENV.BENCH_LIMITS);
    for (const point of ['start', 'end']) {
      const counters = {};
      for (const kind of ['client', 'prefetch', 'revalidate']) {
        counters[kind] = metricValue(data, `srv_${point}_upstream_${kind}`, 'value') ?? null;
      }
      result[`counter_${point}`] = counters;
    }
  }
  const l = result.latency_ms;
  const s = result.server;
  const text = [
    `== prefetch-chain ${LABEL} (proxies=${METRICS.length}, entry=${PROXIES.length}, books=${BOOKS}, rate=${RATE}/s, measure=${DURATION})`,
    `latency all      p50=${fmtMs(l.all.p50)} p95=${fmtMs(l.all.p95)} p99=${fmtMs(l.all.p99)}`,
    `latency card     p50=${fmtMs(l.card.p50)} p95=${fmtMs(l.card.p95)} p99=${fmtMs(l.card.p99)}`,
    `latency authors  p50=${fmtMs(l.authors.p50)} p95=${fmtMs(l.authors.p95)} p99=${fmtMs(l.authors.p99)}`,
    `client hit ratio card=${fmtPct(result.client_hit_ratio.card)} authors=${fmtPct(result.client_hit_ratio.authors)}`,
    `server hit ratio ${fmtPct(s.hit_ratio)} (stale ${fmtPct(s.stale_share)}, without stale ${fmtPct(s.hit_ratio_without_stale)})`,
    `upstream ${fmtRps(s.upstream_rps)} rps (prefetch ${fmtRps(s.upstream_prefetch_rps)}, revalidate ${fmtRps(s.upstream_revalidate_rps)})`,
    `prefetch executed=${s.prefetch_executed} hits=${s.prefetch_hits} useless=${fmtPct(s.useless_prefetch_share === null ? undefined : s.useless_prefetch_share)}`,
    `failed requests  ${fmtPct(result.failed_rate)}`,
    `requests         ${requests} (${fmtRps(result.actual_rps)} rps), errors=${result.errors}, dropped=${dropped}, warmup dropped=${warmupDropped}, incomplete=${result.incomplete}`,
    '',
  ].join('\n');

  const out = { stdout: text };
  if (__ENV.RESULT_FILE) out[__ENV.RESULT_FILE] = JSON.stringify(result, null, 2);
  return out;
}
