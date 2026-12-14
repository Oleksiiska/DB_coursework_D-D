#!/bin/sh
# Резервна копія й відновлення бази документного сховища через mongos (етап 21).
#   backup [назва]  — архів mongodump (gzip) у /backups/<назва>/ з кількістю документів
#   restore <назва> — mongorestore у наявні шардовані колекції без --drop: відсутні
#                     документи додаються, наявні лишаються (версії не відкочуються)
# Запускає scripts/backup (сервіс backup-mongo у docker-compose.tools.yml).
set -eu
action=${1:-backup}
name=${2:-}
uri=${MONGO_URI:-mongodb://mongos:27017}
db=${MONGO_DATABASE:-dnd}

case "$action" in
  backup)
    name=${name:-$(date -u +%Y%m%d-%H%M%S)}
    dir="/backups/$name"
    mkdir -p "$dir"
    # Балансувальник зупиняється на час копіювання: переміщення фрагмента між
    # шардами посеред mongodump дало б дублі або пропуски документів
    mongosh --quiet "$uri" --eval 'sh.stopBalancer(); print("балансувальник зупинено")'
    trap 'mongosh --quiet "$uri" --eval "sh.startBalancer()" >/dev/null 2>&1 && echo "балансувальник запущено"' EXIT
    started=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    mongodump --uri="$uri" --db="$db" --gzip --archive="$dir/mongo-$db.archive.gz" --readPreference=secondaryPreferred
    finished=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    mongosh --quiet "$uri/$db" --eval '
      const counts = {};
      db.getCollectionNames().sort().forEach(c => { counts[c] = db.getCollection(c).estimatedDocumentCount(); });
      print(JSON.stringify(counts, null, 1));' > "$dir/mongo-counts.json"
    printf '{"database": "%s", "started": "%s", "finished": "%s"}\n' "$db" "$started" "$finished" > "$dir/mongo-meta.json"
    echo "копію MongoDB збережено: backups/$name ($(du -h "$dir/mongo-$db.archive.gz" | cut -f1))"
    ;;
  restore)
    [ -n "$name" ] || { echo "вкажіть назву копії: restore <назва>" >&2; exit 2; }
    file="/backups/$name/mongo-$db.archive.gz"
    [ -f "$file" ] || { echo "немає копії $file" >&2; exit 2; }
    count='let n = 0; db.getCollectionNames().forEach(c => { n += db.getCollection(c).countDocuments({}); }); print(n)'
    before=$(mongosh --quiet "$uri/$db" --eval "$count")
    echo "відновлення з backups/$name: документів у базі $db до відновлення — $before"
    # --quiet: наявні документи дають помилку дубля ключа на кожен документ — це
    # очікувано (лишається новіша версія), а рядок журналу на кожен був би мільйонами рядків
    mongorestore --quiet --uri="$uri" --gzip --archive="$file" --nsInclude="$db.*" --numInsertionWorkersPerCollection=2
    after=$(mongosh --quiet "$uri/$db" --eval "$count")
    echo "документів після відновлення — $after (додано $((after - before)))"
    ;;
  *)
    echo "дія: backup [назва] або restore <назва>" >&2
    exit 2
    ;;
esac
