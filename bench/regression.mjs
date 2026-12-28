import { readFileSync, realpathSync, mkdirSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { conditions, measurements } from './compare.mjs';

const OK = 'в пределах шума';
const REVIEW = 'проверить';
const UNKNOWN = 'недостаточно данных';
const minimum = 3;

function check(ok, reason) {
  if (!ok) throw new Error(reason);
}

function median(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

function read(file) {
  try {
    return JSON.parse(readFileSync(file, 'utf8').replace(/^\uFEFF/, ''));
  } catch (error) {
    throw new Error('Ошибка чтения ' + file + ' — ' + error.message, { cause: error });
  }
}

function load(dir, mode) {
  const plan = read(join(dir, 'plan.json'));
  check(Array.isArray(plan?.repeats) && plan.repeats.length >= minimum, 'Нужно минимум три повтора');
  check(Array.isArray(plan.modes) && plan.modes.includes(mode), 'Нет режима ' + mode);
  const ids = plan.repeats.map(r => r?.id);
  check(ids.every(id => typeof id === 'string' && /^[\w-]+$/.test(id)) &&
    new Set(ids).size === ids.length, 'Некорректные идентификаторы повторов');
  return {
    environment: plan.environment,
    runs: ids.map(id => ({ id, data: read(join(dir, id, mode + '.json')) })),
  };
}

function signature(r, environment) {
  check(typeof environment === 'string' && environment.trim(), 'Не указано окружение BENCH_ENV');
  check(r?.scenario_version === 1, 'Несовместимая версия сценария');
  const key = { environment, mode: r.mode };
  for (const field of conditions) {
    const value = r[field];
    if (['profile', 'sha', 'cache_max_ttl'].includes(field)) {
      check(typeof value === 'string' && value.trim(), 'Нет поля ' + field);
    } else if (field === 'limits') {
      for (const name of ['workers', 'prefetch_rps', 'refresh_rps']) {
        check(Number.isFinite(value?.[name]) && value[name] >= 0, 'Нет лимита ' + name);
      }
    } else check(Number.isFinite(value) && value >= 0, 'Некорректное поле ' + field);
    if (field !== 'sha') key[field] = value;
  }
  return key;
}

function match(expected, actual) {
  for (const field of Object.keys(expected)) {
    check(isDeepStrictEqual(expected[field], actual?.[field]), 'Различается ' + field);
  }
}

function metrics({ id, data: r }, sha, mode, environment, key) {
  match(key, signature(r, environment));
  check(r.mode === mode && r.sha === sha && r.pair_id === id, 'Несовместимый повтор ' + id);
  check(r.incomplete === false && r.total_dropped_iterations === 0 &&
    r.dropped_iterations === 0 && r.warmup_dropped_iterations === 0 &&
    Number.isInteger(r.completed_iterations) && r.requests === 2 * r.completed_iterations &&
    r.completed_iterations >= Math.floor(r.duration_s * r.rate), 'Неполный повтор ' + id);
  for (const ratio of [r.failed_rate, r.server?.hit_ratio]) {
    check(Number.isFinite(ratio) && ratio >= 0 && ratio <= 1, 'Нет доли ошибок или попаданий ' + id);
  }
  return { ...measurements(r, true), failed_rate: 100 * r.failed_rate, hit_ratio: 100 * r.server.hit_ratio };
}

function unit(name) {
  if (name.startsWith('load.')) return 'обращ./запрос';
  return name.includes('.') ? 'мс' : 'п.п.';
}

export function evaluate(baseDir, candidateDir, mode, config = null) {
  const calibration = config === null;
  const result = { mode, base_sha: null, candidate_sha: null, status: UNKNOWN, metrics: [] };
  try {
    check(/^[\w-]+$/.test(mode), 'Некорректный режим');
    const a = load(baseDir, mode);
    const b = load(candidateDir, mode);
    result.base_sha = a.runs[0].data?.sha ?? null;
    result.candidate_sha = b.runs[0].data?.sha ?? null;
    check(realpathSync(baseDir) !== realpathSync(candidateDir), 'Нужны две независимые серии');
    check(a.runs.length === b.runs.length, 'Разное число повторов');
    check(!calibration || result.base_sha === result.candidate_sha, 'Для оценки шума нужен один SHA');
    const key = signature(a.runs[0].data, a.environment);
    const values = series => series.runs.map(r =>
      metrics(r, series.runs[0].data.sha, mode, series.environment, key));
    const before = values(a), after = values(b);
    const names = Object.keys(before[0]);
    if (calibration) {
      config = {
        version: 1, date: new Date().toISOString(), sha: result.base_sha, conditions: key,
        repeats: before.length, method: 'max absolute paired difference', tolerances: {},
      };
    } else {
      check(config?.version === 1 && config.method && config.date && config.repeats >= minimum &&
        config.sha === result.base_sha, 'Нужна калибровка для SHA базы');
      match(key, config.conditions);
    }
    const rows = names.map(name => {
      const differences = before.map((r, i) => after[i][name] - r[name]);
      const delta = median(differences);
      if (calibration) config.tolerances[name] = Math.max(...differences.map(Math.abs));
      const tolerance = config.tolerances?.[name];
      check(Number.isFinite(tolerance) && tolerance >= 0, 'Нет допуска ' + name);
      const worse = name === 'hit_ratio' ? -delta : delta;
      return { name, unit: unit(name), base: median(before.map(r => r[name])),
        candidate: median(after.map(r => r[name])), delta, tolerance,
        status: worse > tolerance ? REVIEW : OK };
    });
    result.status = rows.some(row => row.status === REVIEW) ? REVIEW : OK;
    Object.assign(result, { repeats: before.length, calibration: config, metrics: rows });
  } catch (e) {
    if (e.cause) throw e;
    result.reason = e.message;
  }
  return result;
}

export function markdown(result) {
  const lines = ['# Проверка регрессий', '', '**' + result.status + '**', '',
    'База `' + result.base_sha + '`, кандидат `' + result.candidate_sha + '`, режим `' + result.mode + '`.', ''];
  if (result.reason) return lines.concat(result.reason, '').join('\n');
  const c = result.calibration;
  lines.push('Окружение `' + c.conditions.environment + '`, профиль `' + c.conditions.profile +
    '`, seed ' + c.conditions.seed + '. Пар повторов — ' + result.repeats + '.',
    'Калибровка ' + c.date + ', ' + c.repeats + ' пар, метод `' + c.method + '`.',
    'База и кандидат показаны медианами. Δ — медиана разностей внутри пар.', '',
    '| Метрика | Ед. | База | Кандидат | Δ | Допуск | Оценка |',
    '|---|---|---:|---:|---:|---:|---|');
  for (const r of result.metrics) {
    const values = [r.base, r.candidate, r.delta, r.tolerance].map(x => x.toFixed(5));
    lines.push('| ' + [r.name, r.unit, ...values, r.status].join(' | ') + ' |');
  }
  return lines.join('\n') + '\n';
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [action, base, candidate, mode, output, configPath] = process.argv.slice(2);
  try {
    check(output && (action === 'calibrate' || (action === 'compare' && configPath)),
      'node bench/regression.mjs calibrate|compare BASE CANDIDATE MODE OUTPUT [CONFIG]');
    const config = action === 'compare' ? read(configPath) : null;
    check(action !== 'compare' || config != null, 'Пустая конфигурация');
    const result = evaluate(base, candidate, mode, config);
    mkdirSync(output, { recursive: true });
    const stem = action === 'calibrate' ? 'noise' : 'regression';
    const write = (name, data) => writeFileSync(join(output, name + '.json'), JSON.stringify(data, null, 2) + '\n');
    write(stem, result);
    writeFileSync(join(output, stem + '.md'), markdown(result));
    if (action === 'calibrate' && result.calibration) write('tolerances', result.calibration);
    console.log(markdown(result));
  } catch (error) {
    console.error(error.message);
    process.exitCode = 2;
  }
}
