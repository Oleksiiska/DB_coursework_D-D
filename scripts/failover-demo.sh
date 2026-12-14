#!/usr/bin/env bash
# Демонстрація відмови шарда й повернення без втрат даних (етап F).
#   ./scripts/failover-demo.sh [--shard N] [--down СЕКУНД] [--rate ДОК/С] [--kill] [--cleanup]
# Кроки: у фоні — перевірочні пригоди в усі зони; шард зупиняється (--kill —
# docker kill); кожні 10 с — стан зон і відкладеного; шард запускається;
# очікування, поки черга й відкладене спорожніють; звірка трьох сховищ —
# «втрат 0». Кластер має працювати (scripts/start.sh).
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
shard=2 down=60 rate=20 kill=0 cleanup=0
while [ $# -gt 0 ]; do
  case "$1" in
    --shard) shard="$2"; shift 2 ;;
    --down) down="$2"; shift 2 ;;
    --rate) rate="$2"; shift 2 ;;
    --kill) kill=1; shift ;;
    --cleanup) cleanup=1; shift ;;
    *) echo "невідомий параметр $1" >&2; exit 2 ;;
  esac
done
case "$shard" in 1|2|3) ;; *) echo "--shard: 1, 2 або 3" >&2; exit 2 ;; esac
run="$(date +%Y%m%d%H%M%S)"
files=(-f docker-compose.cluster.yml -f docker-compose.tools.yml)
# З наборами реплік (scripts/replicas.sh on) зона недоступна, лише коли зупинено всі три
# вузли шарда; один первинний — це вже вибори, а не відмова зони (scripts/drill.sh)
nodes=("mongo-shard-$shard")
if [ "${MONGO_REPLICAS:-}" = 3 ] || grep -Eq '^\s*MONGO_REPLICAS\s*=\s*3\s*$' .env 2>/dev/null; then
  nodes+=("mongo-shard-${shard}b" "mongo-shard-${shard}c")
fi
tool() { docker compose "${files[@]}" run --rm tools tools.failover "$@"; }

echo "Запуск $run: шард $shard, простій $down с, $rate перевірочних док/с"
tool status
docker compose "${files[@]}" run -d --name "failover-probe-$run" tools tools.failover probe \
  --run "$run" --rate "$rate" --seconds "$((down + 60))" >/dev/null
sleep 20
tool mark --run "$run" --event stopped
if [ "$kill" = 1 ]; then docker compose -f docker-compose.cluster.yml kill "${nodes[@]}"
else docker compose -f docker-compose.cluster.yml stop "${nodes[@]}"; fi
echo "Шард $shard зупинено: зона $shard недоступна, решта зон записується, документи зони $shard відкладаються."
end=$((SECONDS + down))
while [ $SECONDS -lt $end ]; do sleep 10; tool status --run "$run"; done
docker compose -f docker-compose.cluster.yml start "${nodes[@]}"
tool mark --run "$run" --event started
echo "Шард $shard запущено; відкладені документи повертаються в чергу."
docker wait "failover-probe-$run" >/dev/null
docker logs --tail 3 "failover-probe-$run"
docker rm "failover-probe-$run" >/dev/null
code=0
tool wait --run "$run" --timeout 900 || code=$?
if [ "$code" = 0 ]; then tool verify --run "$run" || code=$?; fi
if [ "$cleanup" = 1 ] && [ "$code" = 0 ]; then tool cleanup --run "$run"; fi
exit "$code"
