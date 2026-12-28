import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { basename, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { report } from './compare.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
const results = join(root, 'bench', 'results');
const modes = {
  off: { PREFETCH_ENABLED: 'false', PREFETCH_MODE: 'off' },
  on: { PREFETCH_ENABLED: 'true', PREFETCH_MODE: 'on' },
  adaptive: { PREFETCH_ENABLED: 'true', PREFETCH_MODE: 'adaptive' },
};


function save(file, value) {
  writeFileSync(file, JSON.stringify(value, null, 2) + '\n');
}

function publish(dir) {
  const data = report(dir);
  save(join(dir, 'report.json'), data);
  console.table(data.summary);
  if (data.rejected.length) {
    console.table(data.rejected);
    process.exitCode = 1;
  }
}

function executeNative(cmd, args, settings, allowed = [0]) {
  const result = spawnSync(cmd, args, { cwd: root, env: settings, stdio: 'inherit' });
  if (result.error) throw result.error;
  if (!allowed.includes(result.status)) throw new Error(cmd + ' exited with ' + result.status);
}

export function experiment(raw, execute = executeNative, output = results, env = process.env) {
  const runs = Number(env.RUNS || 3);
  const names = (env.MODES || 'off,on').split(',');
  if (names.length < 2 || new Set(names).size !== names.length ||
      names.some(name => !Object.hasOwn(modes, name))) throw new Error('invalid MODES');
  if (!Number.isSafeInteger(runs) || runs < 1) throw new Error('invalid RUNS');
  const sha = spawnSync('git', ['rev-parse', 'HEAD'], { cwd: root, encoding: 'utf8' });
  if (sha.status !== 0) throw new Error('cannot resolve HEAD');
  const delay = env.DELAY_MS || '0';
  if (!['0', '50'].includes(delay)) throw new Error('invalid DELAY_MS');
  // Compose fixes the proxy image defaults for prefetch. Pin refresh and TTL
  // explicitly so local .env files cannot change them during the series.
  const settings = { ...env, PREFETCH_SHADOW: 'false', PREFETCH_METRICS: 'true', CACHE_MAX_TTL: env.CACHE_MAX_TTL || '20s',
    CACHE_TTL: '5m', CACHE_REFRESH_RPS: '10', CACHE_REFRESH_AHEAD: '0',
    CACHE_REFRESH_MIN_HITS: '3', BENCH_DELAY_MS: delay };
  const proxy = 'http://127.0.0.1:8080';
  const params = {
    SHA: sha.stdout.trim(), PROXY_URLS: proxy, METRICS_URLS: proxy,
    PROFILE: env.PROFILE || 'predictable', SEED: env.SEED || '1', DELAY_MS: delay,
    BOOKS: env.BOOKS || '2000', SKEW: env.SKEW || '2', RATE: env.RATE || '40',
    WARMUP: env.WARMUP || '30s', DURATION: env.DURATION || '2m', THINK_MS: env.THINK_MS || '150',
    CACHE_MAX_TTL: settings.CACHE_MAX_TTL,
    BENCH_LIMITS: JSON.stringify({ prefetch_rps: 20, refresh_rps: 10, workers: 4 }),
  };
  mkdirSync(output, { recursive: true });
  const dir = mkdtempSync(join(output, 'paired-' + Date.now() + '-'));
  console.log(dir);
  const repeats = Array.from({ length: runs }, (_, i) => ({
    id: basename(dir) + '-' + (i + 1), order: i % 2 ? [...names].reverse() : names,
  }));
  save(join(dir, 'plan.json'), { modes: names, repeats, environment: env.BENCH_ENV?.trim() });
  const compose = ['compose', '-f', 'docker-compose.yml'];
  try {
    execute('docker', [...compose, 'build', 'proxy', 'upstream'], settings);
    execute('docker', [...compose, 'up', '-d', '--no-deps', '--wait', 'upstream'], settings);
    for (const { id, order } of repeats) {
      mkdirSync(join(dir, id));
      for (const mode of order) {
        const current = { ...settings, ...modes[mode] };
        execute('docker', [...compose, 'up', '-d', '--force-recreate', '--no-deps', '--wait', 'proxy'], current);
        const args = { ...params, PAIR_ID: id, MODE: mode, LABEL: id + '-' + mode,
          RESULT_FILE: join(dir, id, mode + '.json') };
        execute('k6', ['run', '--quiet', '--no-usage-report',
          ...Object.entries(args).flatMap(([k, v]) => ['-e', k + '=' + v]),
          'k6/prefetch-chain.js'], current, [0, 99]);
      }
    }
  } finally {
    if (!raw) publish(dir);
  }
  return dir;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [command, arg] = process.argv.slice(2);
  if (command === 'report' && arg) publish(resolve(arg));
  else if (command === 'run' && (!arg || arg === '--raw')) experiment(Boolean(arg));
  else throw new Error('usage: node bench/paired.mjs run [--raw] | report DIR');
}
