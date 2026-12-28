#!/usr/bin/env bash
# A/B-замер предзагрузки, аналог bench/prefetch-ab.ps1 для Linux/macOS.
#   RUNS=3 DURATION=2m ./bench/prefetch-ab.sh
# Итог по каждому прогону печатает сам k6; JSON лежит в bench/results/.
set -euo pipefail

RUNS="${RUNS:-3}"
BOOKS="${BOOKS:-2000}"
RATE="${RATE:-40}"
WARMUP="${WARMUP:-30s}"
DURATION="${DURATION:-2m}"
THINK_MS="${THINK_MS:-150}"
PROFILE="${PROFILE:-predictable}"
SEED="${SEED:-1}"
export BENCH_DELAY_MS="${DELAY_MS:-0}"
case "$PROFILE" in predictable|random|switch) ;; *) echo "invalid PROFILE" >&2; exit 1 ;; esac
case "$BENCH_DELAY_MS" in 0|50) ;; *) echo "invalid DELAY_MS" >&2; exit 1 ;; esac
[[ "$SEED" =~ ^[0-9]{1,10}$ ]] && (( 10#$SEED <= 4294967295 )) || { echo "invalid SEED" >&2; exit 1; }
PROXY_URL="${PROXY_URL:-http://localhost:8080}"
# Ограничение свежести: upstream отдаёт карточки с max-age, и без потолка
# записи не успевали бы истечь за прогон.
export CACHE_MAX_TTL="${CACHE_MAX_TTL:-20s}"

root="$(cd "$(dirname "$0")/.." && pwd)"
results="$root/bench/results"
mkdir -p "$results"
sha="$(git -C "$root" rev-parse HEAD)"
if [[ "$BENCH_DELAY_MS" == 50 ]]; then
  docker compose -f "$root/docker-compose.yml" build upstream
fi
docker compose -f "$root/docker-compose.yml" up -d --no-deps --wait upstream

for run in $(seq 1 "$RUNS"); do
  if (( run % 2 == 1 )); then modes="false true"; else modes="true false"; fi
  for mode in $modes; do
    export PREFETCH_ENABLED="$mode"
    state=off
    if [[ "$mode" == true ]]; then state=on; fi
    PREFETCH_MODE="$state" docker compose -f "$root/docker-compose.yml" up -d --force-recreate --no-deps --wait proxy
    label="prefetch-$mode-run$run"
    k6 run --quiet \
      -e PROFILE="$PROFILE" -e SEED="$SEED" -e SHA="$sha" -e MODE="$state" -e DELAY_MS="$BENCH_DELAY_MS" \
      -e PROXY_URLS="$PROXY_URL" -e BOOKS="$BOOKS" -e RATE="$RATE" -e WARMUP="$WARMUP" \
      -e DURATION="$DURATION" -e THINK_MS="$THINK_MS" -e LABEL="$label" \
      -e RESULT_FILE="$results/$label.json" \
      "$root/k6/prefetch-chain.js"
  done
done
