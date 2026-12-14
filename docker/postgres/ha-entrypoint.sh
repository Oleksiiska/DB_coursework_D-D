#!/usr/bin/env bash
# Вузол PostgreSQL з потоковою реплікацією й поверненням після перемикання (етап 21).
#
# Обидва вузли (postgres, postgres-replica) запускаються цим самим скриптом;
# роль визначається станом даних і сусіда (PG_PEER), а не назвою контейнера:
#
#   даних немає:  PG_INITIAL_ROLE=primary і сусід не primary — ініціалізація
#                 як primary (docker-entrypoint.sh, initdb, init-скрипти);
#                 інакше — копія primary (pg_basebackup) і робота як standby;
#   дані є, standby.signal — standby, що стежить за сусідом;
#   дані є, standby.signal немає, а сусід — primary: це старий primary після
#                 перемикання (сусіда підвищили, поки цей вузол лежав). Щоб не
#                 було двох primary (split brain), вузол перемотує свої дані на
#                 нову лінію часу сусіда (pg_rewind) і повертається як standby;
#                 якщо перемотати не вдалося — повна копія (pg_basebackup);
#   дані є, сусід не primary — primary, але перші PG_GUARD_SECONDS (15 с)
#                 лише читає: якщо обидва вузли стартують разом після
#                 перемикання, кожен бачить сусіда ще не готовим. Сторож
#                 порівнює лінії часу (timeline): вузол старішої лінії — це
#                 старий primary, він зупиняється й під час перезапуску
#                 повертається як standby; вузол новішої лінії (або той, чий
#                 сусід — standby чи недоступний) вмикає запис.
#
# Перемикання (promote) — вручну: scripts\pg-failover.ps1 promote або кнопка
# «Підвищити standby» на сторінці «Система» (лише коли primary недоступний).
#
# PG_RUN_AS і PG_START — для перевірки скрипта поза образом (тест у пісочниці).
set -Eeuo pipefail

: "${PGDATA:=/var/lib/postgresql/data}"
: "${POSTGRES_USER:=postgres}"
: "${POSTGRES_DB:=$POSTGRES_USER}"
SELF="${PG_NODE_NAME:-$(hostname)}"
PEER="${PG_PEER:?PG_PEER — адреса іншого вузла}"
PEER_PORT="${PG_PEER_PORT:-5432}"
ROLE="${PG_INITIAL_ROLE:-primary}"
RUN_AS=(${PG_RUN_AS:-gosu postgres})
START=(${PG_START:-docker-entrypoint.sh postgres})
export PGPASSWORD="${POSTGRES_PASSWORD:-}"

# Параметри реплікації: журнал WAL для потокової реплікації, гарячий standby
# (читання на репліці), wal_log_hints для pg_rewind, запас WAL на час, поки
# standby недоступний; PG_SYNC_STANDBY='FIRST 1 (*)' — синхронна реплікація
PG_ARGS=(-c wal_level=replica -c max_wal_senders=10 -c hot_standby=on -c hot_standby_feedback=on
         -c wal_log_hints=on -c "wal_keep_size=${PG_WAL_KEEP_SIZE:-256MB}"
         -c "synchronous_standby_names=${PG_SYNC_STANDBY:-}" -c max_connections=${PG_MAX_CONNECTIONS:-200})

# Журнал вузла (і сервера PostgreSQL, якому дескриптори передаються через exec)
# дублюється в /logs — це logs/ проєкту на хості, поруч з журналами процесів
if [ -d /logs ] && [ -w /logs ] && [ -z "${PG_NO_LOG_FILE:-}" ]; then
  exec > >(tee -a "/logs/postgres-$SELF.log") 2>&1
fi

log() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) ha-entrypoint [$SELF]: $*" >&2; }

conninfo() {
  echo "host=$PEER port=$PEER_PORT user=$POSTGRES_USER password=$POSTGRES_PASSWORD application_name=$SELF"
}

peer_is_primary() {
  psql "host=$PEER port=$PEER_PORT user=$POSTGRES_USER dbname=$POSTGRES_DB connect_timeout=3" -Atqc \
    "SELECT NOT pg_is_in_recovery()" 2>/dev/null | grep -qx t
}

local_sql() {
  psql "host=${PG_LOCAL_HOST:-localhost} port=${PG_LOCAL_PORT:-5432} user=$POSTGRES_USER dbname=$POSTGRES_DB connect_timeout=3" -Atqc "$1" 2>/dev/null
}

peer_sql() {
  psql "host=$PEER port=$PEER_PORT user=$POSTGRES_USER dbname=$POSTGRES_DB connect_timeout=3" -Atqc "$1" 2>/dev/null
}

# поточна лінія часу primary — перші 8 шістнадцяткових цифр імені файлу WAL
TIMELINE_SQL="SELECT ('x' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8))::bit(32)::int"

guard() {
  # фоновий сторож: помилка окремої перевірки (сусід ще не відповідає) не має
  # завершувати його, як завершила б головний сценарій (set -e)
  set +e
  sleep 1
  until local_sql "SELECT 1" | grep -qx 1; do sleep 1; done
  local deadline=$((SECONDS + ${PG_GUARD_SECONDS:-15}))
  while [ $SECONDS -lt $deadline ]; do
    local recovery
    recovery=$(peer_sql "SELECT pg_is_in_recovery()")
    if [ "$recovery" = t ]; then
      break  # сусід — standby: другого primary немає
    fi
    if [ "$recovery" = f ]; then
      local mine theirs
      mine=$(local_sql "$TIMELINE_SQL"); theirs=$(peer_sql "$TIMELINE_SQL")
      if [ -n "$mine" ] && [ -n "$theirs" ]; then
        if [ "$theirs" -gt "$mine" ] || { [ "$theirs" -eq "$mine" ] && [ "$ROLE" != primary ]; }; then
          log "сусід $PEER — primary лінії часу $theirs (у мене $mine): я старий primary — зупиняюся, щоб повернутися standby"
          "${RUN_AS[@]}" pg_ctl -D "$PGDATA" -m fast stop >/dev/null 2>&1 || true
          return
        fi
        break  # моя лінія часу новіша — сусід повернеться сам
      fi
    fi
    sleep 2
  done
  local_sql "ALTER SYSTEM RESET default_transaction_read_only" >/dev/null
  local_sql "SELECT pg_reload_conf()" >/dev/null
  log "сусід не є primary новішої лінії часу — вузол приймає запис"
}

follow_peer() {
  # standby.signal і адреса primary в postgresql.auto.conf (там, де їх пише pg_basebackup -R)
  "${RUN_AS[@]}" touch "$PGDATA/standby.signal"
  if [ -f "$PGDATA/postgresql.auto.conf" ]; then
    "${RUN_AS[@]}" sed -i '/^primary_conninfo/d' "$PGDATA/postgresql.auto.conf"
  fi
  echo "primary_conninfo = '$(conninfo)'" | "${RUN_AS[@]}" tee -a "$PGDATA/postgresql.auto.conf" >/dev/null
}

clone_peer() {
  log "копіювання primary $PEER (pg_basebackup)"
  find "$PGDATA" -mindepth 1 -delete 2>/dev/null || true
  "${RUN_AS[@]}" pg_basebackup -h "$PEER" -p "$PEER_PORT" -U "$POSTGRES_USER" -D "$PGDATA" -X stream -c fast
}

if [ -s "$PGDATA/PG_VERSION" ]; then
  if [ -f "$PGDATA/standby.signal" ]; then
    log "дані є, вузол — standby, стежить за $PEER"
    follow_peer
  elif peer_is_primary; then
    log "primary тепер $PEER (було перемикання) — повертаюся як standby: pg_rewind"
    # pg_rewind відновлює вузол після аварійної зупинки з файлом конфігурації:
    # wal_log_hints і запас WAL мають бути в ньому, інакше перемотування неможливе
    if ! grep -qs '^wal_log_hints *= *on' "$PGDATA/postgresql.conf" "$PGDATA/postgresql.auto.conf"; then
      echo "wal_log_hints = on" | "${RUN_AS[@]}" tee -a "$PGDATA/postgresql.auto.conf" >/dev/null
    fi
    if ! grep -qs '^wal_keep_size' "$PGDATA/postgresql.conf" "$PGDATA/postgresql.auto.conf"; then
      echo "wal_keep_size = ${PG_WAL_KEEP_SIZE:-256MB}" | "${RUN_AS[@]}" tee -a "$PGDATA/postgresql.auto.conf" >/dev/null
    fi
    if "${RUN_AS[@]}" pg_rewind --target-pgdata="$PGDATA" --source-server="$(conninfo) dbname=$POSTGRES_DB" --progress; then
      log "pg_rewind виконано: дані перемотано на лінію часу $PEER"
    else
      log "pg_rewind не вдався — повна копія"
      clone_peer
    fi
    follow_peer
  else
    log "дані є, вузол — primary; перші ${PG_GUARD_SECONDS:-15} с лише читання, доки сторож не перевірить сусіда"
    if [ -f "$PGDATA/postgresql.auto.conf" ]; then
      "${RUN_AS[@]}" sed -i '/^default_transaction_read_only/d' "$PGDATA/postgresql.auto.conf"
    fi
    echo "default_transaction_read_only = 'on'" | "${RUN_AS[@]}" tee -a "$PGDATA/postgresql.auto.conf" >/dev/null
    guard &
  fi
else
  if [ "$ROLE" = standby ] || peer_is_primary; then
    log "даних немає — чекаю на primary $PEER"
    until peer_is_primary; do sleep 2; done
    mkdir -p "$PGDATA"
    chmod 700 "$PGDATA"
    if [ -n "${PG_RUN_AS+x}" ]; then :; else chown postgres:postgres "$PGDATA"; fi
    clone_peer
    follow_peer
  else
    log "даних немає — ініціалізація як primary"
  fi
fi

exec "${START[@]}" "${PG_ARGS[@]}" "$@"
