#!/usr/bin/env bash
# Виконується один раз під час ініціалізації primary (docker-entrypoint-initdb.d):
# дозвіл на з'єднання реплікації з мережі контейнерів, wal_log_hints і запас WAL
# у файлі конфігурації (а не лише в параметрах запуску): pg_rewind перед
# перемотуванням відновлює вузол в однокористувацькому режимі саме з файлом, і
# без запасу WAL контрольна точка наприкінці відновлення видалила б журнал, з
# якого перемотування починається. Standby отримує обидва
# файли разом з копією даних (pg_basebackup), тож після перемикання новий
# primary так само приймає реплікацію від старого.
set -e
echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"
echo "wal_log_hints = on" >> "$PGDATA/postgresql.conf"
echo "wal_keep_size = ${PG_WAL_KEEP_SIZE:-256MB}" >> "$PGDATA/postgresql.conf"
