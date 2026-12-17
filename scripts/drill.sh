#!/usr/bin/env bash
# Навчальна відмова з замірами (етап 21) — те саме, що scripts/drill.ps1.
#   ./scripts/drill.sh СЦЕНАРІЙ [--shard N] [--server A|B|C|D] [--kill | --crash] [--baseline С] [--down С]
#                               [--recover С] [--promote-after С] [--squeeze ЧАСТКА] [--keep-probes]
# Сценарії (R — ризик у docs/RISKS.md):
#   shard (R2), shard-primary (R1), shard-majority (R1: 2 з 3 вузлів шарда — більшості немає),
#   config-primary (R3), network (R1), step-down (R1),
#   server (R21) — усі, крім shard, потребують наборів реплік (./scripts/replicas.sh on);
#   mongos (R4), postgres-primary (R5), postgres-standby (R6), clickhouse (R7),
#   elasticsearch (R8), neo4j (R9), redis (R10), api, ingest-worker, generator, reader (R11),
#   memory (R18) — межу пам'яті Redis знижено під поточний зріз: джерела стають на паузу, а не падають.
# --crash: процес у контейнері вбивається зсередини (kill -9), Docker його не зупиняє — піднімає
# політика restart, скрипт лише чекає й міряє (автоматичне підняття). --kill: docker kill.
# У фоні tools.drill watch двічі на секунду пише й читає пригоду в кожній зоні, пише лайк і
# читає з репліки PostgreSQL, звертається до API; скрипт ламає вузол, повертає його й
# друкує звіт: перерви кожного заміру й перевірку, що підтверджені записи не втрачено.
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
scenario="${1:-}"; shift || true
shard=2 server=A kill=0 crash=0 baseline=15 down=45 recover=45 promote_after=15 keep=0 squeeze=0.85
while [ $# -gt 0 ]; do
  case "$1" in
    --shard) shard="$2"; shift 2 ;;
    --server) server="$2"; shift 2 ;;
    --kill) kill=1; shift ;;
    --crash) crash=1; shift ;;
    --baseline) baseline="$2"; shift 2 ;;
    --down) down="$2"; shift 2 ;;
    --recover) recover="$2"; shift 2 ;;
    --promote-after) promote_after="$2"; shift 2 ;;
    --squeeze) squeeze="$2"; shift 2 ;;
    --keep-probes) keep=1; shift ;;
    *) echo "невідомий параметр $1" >&2; exit 2 ;;
  esac
done
case "$scenario" in
  shard|shard-primary|shard-majority|config-primary|network|step-down|server|mongos|postgres-primary|postgres-standby|clickhouse|\
  elasticsearch|neo4j|redis|api|ingest-worker|generator|reader|memory) ;;
  *) sed -n '2,16p' "$0" >&2; exit 2 ;;
esac
case "$shard" in 1|2|3) ;; *) echo "--shard: 1, 2 або 3" >&2; exit 2 ;; esac
case "$server" in A|B|C|D) ;; *) echo "--server: A, B, C або D" >&2; exit 2 ;; esac
[ "$kill" = 1 ] && [ "$crash" = 1 ] && { echo "--kill і --crash разом не вживаються" >&2; exit 2; }
case "$scenario" in network|step-down|memory)
  [ "$crash" = 1 ] && { echo "--crash не стосується сценарію $scenario" >&2; exit 2; } ;;
esac

cluster=(-f docker-compose.cluster.yml)
files=(-f docker-compose.cluster.yml -f docker-compose.tools.yml)
run="$(date +%Y%m%d-%H%M%S)-$scenario"
watch="drill-$run"
# засіб без залежностей: інакше docker compose run підняв би зупинене сховище
tool() { docker compose "${files[@]}" run --rm --no-deps -T tools tools.drill "$@"; }
stop_node() { if [ "$kill" = 1 ]; then docker compose "${cluster[@]}" kill "$1"; else docker compose "${cluster[@]}" stop -t 10 "$1"; fi; }
primary_of() { { tool primary --set "$1" || true; } | tail -1 | tr -d '\r'; }
container_of() { { docker compose "${cluster[@]}" ps -q "$1" 2>/dev/null || true; } | head -1; }
restarts_of() { local id; id="$(container_of "$1")"; [ -n "$id" ] && docker inspect -f '{{.RestartCount}}' "$id" 2>/dev/null || echo 0; }

# Аварія процесу без участі Docker: kill -9 усіх процесів контейнера, крім init (PID 1 — docker-init,
# init: true у docker-compose.cluster.yml). Контейнер завершується з кодом 137, і його піднімає
# політика restart — саме це й показує режим --crash
crash_node() { local id; id="$(container_of "$1")"; [ -z "$id" ] || docker exec "$id" sh -c 'kill -9 -1' >/dev/null 2>&1 || true; }

# Розміщення реплік за серверами (docs/RISKS.md, R21): кожен «сервер» тримає іншу комбінацію вузлів;
# падіння будь-якого лишає кожному набору (shard1–3, cfg) два вузли з трьох — більшість, тож запис триває
server_nodes() {
  case "$1" in
    A) echo "mongo-shard-1 mongo-shard-2b mongo-config mongos" ;;
    B) echo "mongo-shard-1b mongo-shard-3 mongo-config-b mongos-2" ;;
    C) echo "mongo-shard-2 mongo-shard-3b mongo-config-c" ;;
    D) echo "mongo-shard-1c mongo-shard-2c mongo-shard-3c" ;;
  esac
}

replicated=0
if [ "${MONGO_REPLICAS:-}" = 3 ] || grep -Eq '^\s*MONGO_REPLICAS\s*=\s*3\s*$' .env 2>/dev/null; then replicated=1; fi
case "$scenario" in shard-primary|shard-majority|config-primary|network|step-down|server)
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
  shard-majority)
    # первинний і ще один вузол набору: лишається один із трьох — менше за більшість (2)
    primary="$(primary_of "shard$shard")"
    for n in "mongo-shard-$shard" "mongo-shard-${shard}b" "mongo-shard-${shard}c"; do
      [ "$n" = "$primary" ] || { targets=("$primary" "$n"); break; }
    done
    note="2 з 3 вузлів shard$shard (${targets[*]}): більшості немає — первинного не буде" ;;
  config-primary) targets=("$(primary_of cfg)"); note="первинний вузол сервера конфігурації (${targets[0]})" ;;
  step-down) note="планова поступка первинного вузла shard$shard" ;;
  server) read -r -a targets <<< "$(server_nodes "$server")"
          note="сервер $server цілком — вузли різних шардів разом (${targets[*]})" ;;
  mongos) targets=(mongos); note="маршрутизатор mongos (лишається mongos-2)" ;;
  postgres-primary|postgres-standby)
    primary="$(tool pg-primary | tail -1 | tr -d '\r')" || { echo "PostgreSQL: primary не визначено" >&2; exit 3; }
    if [ "$scenario" = postgres-primary ]; then targets=("$primary"); note="primary PostgreSQL ($primary)"
    else for n in postgres postgres-replica; do [ "$n" = "$primary" ] || targets=("$n"); done; note="standby PostgreSQL (${targets[0]})"; fi ;;
  memory) note="межу пам'яті Redis знижено: зайнято $squeeze від нової межі (поріг паузи — 80 %)" ;;
  *) targets=("$scenario"); note="$scenario" ;;
esac
case "$scenario" in step-down|memory) ;; *)
  [ -n "${targets[0]:-}" ] || { echo "у наборі зараз немає первинного вузла" >&2; exit 3; } ;;
esac

# процеси застосунку: скільки разів Docker їх перезапускав до відмови — щоб показати, хто падав
# (змінні before_<назва> замість асоціативного масиву: bash 3.2 у macOS його не має)
apps=(api generator ingest-worker reader)
var_of() { local v="${1//-/_}"; echo "before_$v"; }
for a in "${apps[@]}" ${targets[@]+"${targets[@]}"}; do eval "$(var_of "$a")=$(restarts_of "$a")"; done
before_of() { eval "echo \${$(var_of "$1"):-0}"; }

mode="$([ "$crash" = 1 ] && echo 'аварія процесу (kill -9 зсередини; підйом — політика restart)' || { [ "$kill" = 1 ] && echo 'docker kill' || echo 'docker stop'; })"
total=$((baseline + down + recover))
echo "Навчальна відмова $run: $note; $([ "$scenario" = memory ] && echo 'межа пам'"'"'яті' || echo "$mode"), простій $down с, заміри $total с"
echo "Наживо — сторінка «Система» в інтерфейсі."
docker compose "${files[@]}" run -d --no-deps --name "$watch" tools tools.drill watch --run "$run" --seconds "$total" --scenario "$scenario" >/dev/null

repair() {
  set +e
  if [ "$scenario" = network ] && [ -n "$network" ]; then
    docker network connect --alias "${targets[0]}" "$network" "$(container_of "${targets[0]}")" 2>/dev/null
  fi
  if [ "$scenario" = memory ]; then tool redis-memory --restore --run "$run" >/dev/null 2>&1; fi
  for t in ${targets[@]+"${targets[@]}"}; do docker compose "${cluster[@]}" start "$t" >/dev/null 2>&1; done
  set -e
}
cleanup() { repair; docker rm -f "$watch" >/dev/null 2>&1 || true; }
trap cleanup EXIT

docker logs -f "$watch" 2>&1 &
follower=$!
sleep "$baseline"

tool mark --run "$run" --event fault --text "$note"
fault_at=$(date +%s)
case "$scenario" in
  network)
    id="$(container_of "${targets[0]}")"
    network="$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$id" | awk '{print $1}')"
    docker network disconnect "$network" "$id" ;;
  step-down) tool step-down --set "shard$shard" ;;
  memory) tool redis-memory --squeeze "$squeeze" --run "$run" ;;
  *) for t in ${targets[@]+"${targets[@]}"}; do if [ "$crash" = 1 ]; then crash_node "$t"; else stop_node "$t"; fi; done ;;
esac
echo ">>> Відмова: $note"

if [ "$crash" = 1 ]; then
  # ремонту немає: контейнери піднімає Docker; чекаємо на кожен (до 120 с) і позначаємо, коли піднявся
  for t in "${targets[@]}"; do
    up=0
    for _ in $(seq 1 240); do
      now="$(restarts_of "$t")"
      id="$(container_of "$t")"
      if [ "$now" -gt "$(before_of "$t")" ] && [ "$(docker inspect -f '{{.State.Running}}' "$id" 2>/dev/null)" = true ]; then
        exit_code="$(docker events --since "$fault_at" --until "$(date +%s)" --filter "container=$id" --filter event=die \
                  --format '{{.Actor.Attributes.exitCode}}' 2>/dev/null | tail -1)"
        tool mark --run "$run" --event restart --text "Docker перезапустив $t (код виходу ${exit_code:-?}, перезапусків ${now}) через $(( $(date +%s) - fault_at )) с"
        up=1; break
      fi
      sleep 0.5
    done
    if [ "$up" = 0 ]; then
      # процес не впав (PID 1 контейнера без init не вбити зсередини) чи політика restart не спрацювала
      tool mark --run "$run" --event restart --text "Docker не перезапустив $t за 120 с — повертаю вручну"
      docker compose "${cluster[@]}" start "$t" >/dev/null 2>&1 || true
    fi
  done
  sleep "$down"
  tool mark --run "$run" --event repair --text "ремонт не потрібен: ${targets[*]} піднято політикою restart"
elif [ "$scenario" = postgres-primary ] && [ "$promote_after" -gt 0 ]; then
  wait_promote=$(( promote_after < down ? promote_after : down ))
  sleep "$wait_promote"
  result="$(tool promote 2>&1 || true)"
  tool mark --run "$run" --event promote --text "$result"
  sleep $(( down > promote_after ? down - promote_after : 0 ))
else
  [ "$scenario" = postgres-primary ] && echo ">>> Підвищте standby кнопкою «Підвищити standby» на сторінці «Система»."
  [ "$scenario" = memory ] && echo ">>> Джерела мають стати на паузу (банер у «Кузні», «Що зараз не так»); підвищення швидкості — відмова 503."
  sleep "$down"
fi

if [ "$crash" != 1 ]; then
  repair
  tool mark --run "$run" --event repair --text "повернуто: $note"
  echo ">>> Ремонт виконано; заміри тривають — видно час відновлення."
fi
code="$(docker wait "$watch")"
kill "$follower" 2>/dev/null || true
trap - EXIT
docker rm -f "$watch" >/dev/null 2>&1 || true
[ "$keep" = 1 ] || tool cleanup --run "$run" || true
restarted=""
for a in "${apps[@]}"; do
  n="$(restarts_of "$a")"; b="$(before_of "$a")"; [ "$n" -gt "$b" ] && restarted+=" $a(+$((n - b)))"
done
echo "Перезапуски процесів застосунку за час відмови:${restarted:- немає}"
case "$code" in
  0) echo "Підтверджених записів не втрачено." ;;
  4) echo "Є втрачені ПІДТВЕРДЖЕНІ записи — див. звіт (для PostgreSQL з асинхронною реплікацією це очікувано: RPO > 0, docs/RISKS.md)." ;;
  *) echo "Заміри завершилися з кодом $code; журнал: logs/drill.log" ;;
esac
echo "Звіт: logs/drills/$run.report.json"
exit "$code"
