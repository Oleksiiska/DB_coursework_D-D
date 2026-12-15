#!/usr/bin/env bash
# Навчальна відмова з замірами (етап 21) — те саме, що scripts/drill.ps1.
#   ./scripts/drill.sh СЦЕНАРІЙ [--shard N] [--kill] [--baseline С] [--down С] [--recover С]
#                               [--promote-after С] [--keep-probes]
# Сценарії (R — ризик у docs/RISKS.md):
#   shard (R2), shard-primary (R1), config-primary (R3), network (R1), step-down (R1) —
#   останні чотири потребують наборів реплік (./scripts/replicas.sh on);
#   mongos (R4), postgres-primary (R5), postgres-standby (R6), clickhouse (R7),
#   elasticsearch (R8), neo4j (R9), redis (R10), api (R11).
# У фоні tools.drill watch двічі на секунду пише й читає пригоду в кожній зоні, пише лайк і
# читає з репліки PostgreSQL, звертається до API; скрипт ламає вузол, повертає його й
# друкує звіт: перерви кожного заміру й перевірку, що підтверджені записи не втрачено.
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
scenario="${1:-}"; shift || true
shard=2 kill=0 baseline=15 down=45 recover=45 promote_after=15 keep=0
while [ $# -gt 0 ]; do
  case "$1" in
    --shard) shard="$2"; shift 2 ;;
    --kill) kill=1; shift ;;
    --baseline) baseline="$2"; shift 2 ;;
    --down) down="$2"; shift 2 ;;
    --recover) recover="$2"; shift 2 ;;
    --promote-after) promote_after="$2"; shift 2 ;;
    --keep-probes) keep=1; shift ;;
    *) echo "невідомий параметр $1" >&2; exit 2 ;;
  esac
done
case "$scenario" in
  shard|shard-primary|config-primary|network|step-down|mongos|postgres-primary|postgres-standby|clickhouse|elasticsearch|neo4j|redis|api) ;;
  *) sed -n '2,13p' "$0" >&2; exit 2 ;;
esac
case "$shard" in 1|2|3) ;; *) echo "--shard: 1, 2 або 3" >&2; exit 2 ;; esac

cluster=(-f docker-compose.cluster.yml)
files=(-f docker-compose.cluster.yml -f docker-compose.tools.yml)
run="$(date +%Y%m%d-%H%M%S)-$scenario"
watch="drill-$run"
# засіб без залежностей: інакше docker compose run підняв би зупинене сховище
tool() { docker compose "${files[@]}" run --rm --no-deps -T tools tools.drill "$@"; }
stop_node() { if [ "$kill" = 1 ]; then docker compose "${cluster[@]}" kill "$1"; else docker compose "${cluster[@]}" stop -t 10 "$1"; fi; }
primary_of() { { tool primary --set "$1" || true; } | tail -1 | tr -d '\r'; }

replicated=0
if [ "${MONGO_REPLICAS:-}" = 3 ] || grep -Eq '^\s*MONGO_REPLICAS\s*=\s*3\s*$' .env 2>/dev/null; then replicated=1; fi
case "$scenario" in shard-primary|config-primary|network|step-down)
  [ "$replicated" = 1 ] || { echo "Сценарій $scenario потребує наборів реплік по 3 вузли: ./scripts/replicas.sh on" >&2; exit 2; }
  # вузол, що ще копіює дані первинного, не голосує: відмова первинного лишила б набір без більшості
  if ! ready="$(tool ready --members 3 2>&1)"; then
    echo "Набори реплік ще не готові до навчальної відмови:" >&2; echo "$ready" >&2
    echo "Зачекайте, доки нові вузли скопіюють дані (./scripts/replicas.sh status: усі PRIMARY чи SECONDARY), і повторіть." >&2
    exit 3
  fi ;;
esac

targets=() note="" network=""
case "$scenario" in
  shard) targets=("mongo-shard-$shard"); [ "$replicated" = 1 ] && targets+=("mongo-shard-${shard}b" "mongo-shard-${shard}c")
         note="усі вузли шарда $shard (${targets[*]})" ;;
  shard-primary|network) targets=("$(primary_of "shard$shard")"); note="первинний вузол shard$shard (${targets[0]})" ;;
  config-primary) targets=("$(primary_of cfg)"); note="первинний вузол сервера конфігурації (${targets[0]})" ;;
  step-down) note="планова поступка первинного вузла shard$shard" ;;
  mongos) targets=(mongos); note="маршрутизатор mongos (лишається mongos-2)" ;;
  postgres-primary|postgres-standby)
    primary="$(tool pg-primary | tail -1 | tr -d '\r')" || { echo "PostgreSQL: primary не визначено" >&2; exit 3; }
    if [ "$scenario" = postgres-primary ]; then targets=("$primary"); note="primary PostgreSQL ($primary)"
    else for n in postgres postgres-replica; do [ "$n" = "$primary" ] || targets=("$n"); done; note="standby PostgreSQL (${targets[0]})"; fi ;;
  *) targets=("$scenario"); note="$scenario" ;;
esac
[ "$scenario" = step-down ] || [ -n "${targets[0]:-}" ] || { echo "у наборі зараз немає первинного вузла" >&2; exit 3; }

total=$((baseline + down + recover))
echo "Навчальна відмова $run: $note; $([ "$kill" = 1 ] && echo 'docker kill' || echo 'docker stop'), простій $down с, заміри $total с"
echo "Наживо — сторінка «Система» в інтерфейсі."
docker compose "${files[@]}" run -d --no-deps --name "$watch" tools tools.drill watch --run "$run" --seconds "$total" --scenario "$scenario" >/dev/null

repair() {
  set +e
  if [ "$scenario" = network ] && [ -n "$network" ]; then
    docker network connect --alias "${targets[0]}" "$network" "$(docker compose "${cluster[@]}" ps -q "${targets[0]}" | head -1)" 2>/dev/null
  fi
  for t in "${targets[@]}"; do docker compose "${cluster[@]}" start "$t" >/dev/null 2>&1; done
  set -e
}
cleanup() { repair; docker rm -f "$watch" >/dev/null 2>&1 || true; }
trap cleanup EXIT

docker logs -f "$watch" 2>&1 &
follower=$!
sleep "$baseline"

tool mark --run "$run" --event fault --text "$note"
case "$scenario" in
  network)
    id="$(docker compose "${cluster[@]}" ps -q "${targets[0]}" | head -1)"
    network="$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$id" | awk '{print $1}')"
    docker network disconnect "$network" "$id" ;;
  step-down) tool step-down --set "shard$shard" ;;
  *) for t in "${targets[@]}"; do stop_node "$t"; done ;;
esac
echo ">>> Відмова: $note"

if [ "$scenario" = postgres-primary ] && [ "$promote_after" -gt 0 ]; then
  wait_promote=$(( promote_after < down ? promote_after : down ))
  sleep "$wait_promote"
  result="$(tool promote 2>&1 || true)"
  tool mark --run "$run" --event promote --text "$result"
  sleep $(( down > promote_after ? down - promote_after : 0 ))
else
  [ "$scenario" = postgres-primary ] && echo ">>> Підвищте standby кнопкою «Підвищити standby» на сторінці «Система»."
  sleep "$down"
fi

repair
tool mark --run "$run" --event repair --text "повернуто: $note"
echo ">>> Ремонт виконано; заміри тривають — видно час відновлення."
code="$(docker wait "$watch")"
kill "$follower" 2>/dev/null || true
trap - EXIT
docker rm -f "$watch" >/dev/null 2>&1 || true
[ "$keep" = 1 ] || tool cleanup --run "$run" || true
case "$code" in
  0) echo "Підтверджених записів не втрачено." ;;
  4) echo "Є втрачені ПІДТВЕРДЖЕНІ записи — див. звіт (для PostgreSQL з асинхронною реплікацією це очікувано: RPO > 0, docs/RISKS.md)." ;;
  *) echo "Заміри завершилися з кодом $code; журнал: logs/drill.log" ;;
esac
echo "Звіт: logs/drills/$run.report.json"
exit "$code"
