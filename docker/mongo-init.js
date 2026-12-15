// Ініціалізація шардованого кластера MongoDB (п. 4.3, таблиці 3.7 і 4.7) і
// реплікація шардів та сервера конфігурації (етап 21).
//
// Запускає одноразовий контейнер mongo-init з docker-compose.cluster.yml:
//   mongosh --nodb --quiet /scripts/mongo-init.js
// Повторний запуск безпечний: кожен крок пропускається, якщо вже виконаний.
//
// 1. Набори реплік сервера конфігурації й трьох шардів. Кількість вузлів у
//    кожному — MONGO_REPLICAS: 1 (типово) або 3 (профіль replicas у Compose,
//    scripts\start.ps1 -Replicas). Набір створюється з першого вузла, решта
//    додаються по одному: новий вузол копіює дані первинного (initial sync) і
//    до кінця копіювання не голосує й не рахується в більшості w: majority,
//    тож запис під час додавання не зупиняється. Наступний вузол додається,
//    лише коли попередній скопіював дані (SECONDARY): кілька копіювань разом на
//    одній машині вичерпують пам'ять і диск. Перший вузол має пріоритет 2:
//    після відновлення він знову стає первинним (передбачувана демонстрація).
// 2. Шарди додаються до кластера через маршрутизатор mongos.
// 3. Кожен шард отримує свою зону — діапазон значень shard_key; поле _id
//    у межах зон дорівнює MinKey, наприклад { shard_key: "0342", _id: MinKey }.
//    Зону, за якою вже закріплено шард, повторний запуск не чіпає: так
//    переживає перезапуск перепризначення зон засобом tools/zones.
// 4. Колекція пригод шардується за складеним ключем { shard_key: 1, _id: 1 }.
//    Зони задано наперед, тож початкові фрагменти одразу створюються на
//    шардах своїх зон і розміщення документів не чекає на балансувальник.
//    Колекцію, уже шардовану за { shard_key: 1 }, переводить на складений
//    ключ команда refineCollectionShardKey.
// 5. Активність пригод (лічильники й відгуки користувачів, блок K)
//    шардується тим самим ключем і з тими самими зонами: документ активності
//    лежить на шарді своєї пригоди.
//
// Зменшення наборів (3 → 1 вузол) — лише явно: MONGO_REPLICAS_SHRINK=1
// (scripts\replicas.ps1 off) знімає зайві вузли звичайною зміною конфігурації,
// поки вони ще працюють; MONGO_REPLICAS_FORCE=1 — аварійна примусова зміна
// конфігурації на вузлі, що лишився (вузли, яких уже немає, не голосують).

const env = (typeof process !== "undefined" && process.env) ? process.env : {};
const REPLICAS = Number(env.MONGO_REPLICAS || 1);
const SHRINK = env.MONGO_REPLICAS_SHRINK === "1";
const FORCE = env.MONGO_REPLICAS_FORCE === "1";
// Скільки чекати, поки новий вузол скопіює дані первинного
const COPY_MINUTES = 180;
if (REPLICAS !== 1 && REPLICAS !== 3) {
  throw new Error(`MONGO_REPLICAS: 1 або 3, отримано ${env.MONGO_REPLICAS}`);
}

const CONFIG = { id: "cfg", configsvr: true,
                 hosts: ["mongo-config:27019", "mongo-config-b:27019", "mongo-config-c:27019"] };
const SHARDS = [
  { id: "shard1", hosts: ["mongo-shard-1:27018", "mongo-shard-1b:27018", "mongo-shard-1c:27018"], zone: "zone1" },
  { id: "shard2", hosts: ["mongo-shard-2:27018", "mongo-shard-2b:27018", "mongo-shard-2c:27018"], zone: "zone2" },
  { id: "shard3", hosts: ["mongo-shard-3:27018", "mongo-shard-3b:27018", "mongo-shard-3c:27018"], zone: "zone3" },
];
const MONGOS = "mongos:27017";
const NAMESPACE = "dnd.adventures";
const ACTIVITY_NAMESPACE = "dnd.adventure_activity";
const SHARD_KEY = { shard_key: 1, _id: 1 };

// Межі зон [нижня, верхня) — ті самі, що обчислює ShardKeyService.zone_bounds()
// у застосунку; їх збіг перевіряє тест tests/unit/test_shard_key.py.
// null означає MinKey або MaxKey.
const ZONE_BOUNDS = [
  [null, "0342"],
  ["0342", "0683"],
  ["0683", null],
];

function bsonMin() {
  try { return MinKey(); } catch (e) { return new MinKey(); }
}

function bsonMax() {
  try { return MaxKey(); } catch (e) { return new MaxKey(); }
}

// Пряме з'єднання з вузлом: до ініціалізації набору реплік вузол ще
// не має первинного, і без directConnection драйвер не обрав би сервер.
function connectWithRetry(host, attempts = 90) {
  for (let i = 1; i <= attempts; i++) {
    try {
      const conn = new Mongo(`mongodb://${host}/?directConnection=true&serverSelectionTimeoutMS=2000`);
      conn.getDB("admin").runCommand({ ping: 1 });
      return conn;
    } catch (e) {
      print(`очікування ${host} (${i}/${attempts}): ${e.message}`);
      sleep(2000);
    }
  }
  throw new Error(`${host} недоступний`);
}

function ok(result, what) {
  if (result.ok !== 1) {
    throw new Error(`${what}: ${JSON.stringify(result)}`);
  }
  return result;
}

// mongosh повертає помилку команди винятком, а не документом з ok: 0
function run(admin, command) {
  try {
    // результат — у змінну: mongosh дочікується команди всередині try лише так
    const result = admin.runCommand(command);
    return result;
  } catch (e) {
    return { ok: 0, codeName: e.codeName, code: e.code, errmsg: e.message };
  }
}

function initiate(host, config) {
  const admin = connectWithRetry(host).getDB("admin");
  const result = run(admin, { replSetInitiate: config });
  if (result.ok === 1) {
    print(`${config._id}: набір реплік створено`);
  } else if (result.codeName === "AlreadyInitialized" || /already initialized/i.test(result.errmsg || "")) {
    print(`${config._id}: набір реплік уже існує`);
  } else {
    throw new Error(`${config._id}: ${JSON.stringify(result)}`);
  }
}

// Первинний вузол набору: питаємо вузли по черзі, кого вони вважають первинним
function findPrimary(set, timeoutSeconds) {
  const deadline = Date.now() + timeoutSeconds * 1000;
  while (Date.now() < deadline) {
    for (const host of set.hosts) {
      let hello;
      try {
        hello = new Mongo(`mongodb://${host}/?directConnection=true&serverSelectionTimeoutMS=1500`)
          .getDB("admin").runCommand({ hello: 1 });
      } catch (e) {
        continue;
      }
      if (hello.isWritablePrimary) {
        return host;
      }
      if (hello.primary && set.hosts.includes(hello.primary)) {
        try {
          const conn = new Mongo(`mongodb://${hello.primary}/?directConnection=true&serverSelectionTimeoutMS=1500`);
          if (conn.getDB("admin").runCommand({ hello: 1 }).isWritablePrimary) {
            return hello.primary;
          }
        } catch (e) { /* первинний щойно змінився — наступна спроба */ }
      }
    }
    sleep(1000);
  }
  return null;
}

function currentConfig(admin) {
  return ok(run(admin, { replSetGetConfig: 1 }), "replSetGetConfig").config;
}

// Зміна конфігурації набору: mutate змінює свіжу конфігурацію; якщо попередня
// зміна ще не підтверджена більшістю, спроба повторюється з новим читанням
function reconfig(admin, mutate, what, force = false) {
  for (let attempt = 1; attempt <= 30; attempt++) {
    const config = currentConfig(admin);
    mutate(config);
    config.version += 1;
    const result = run(admin, force ? { replSetReconfig: config, force: true } : { replSetReconfig: config });
    if (result.ok === 1) {
      print(`${config._id}: ${what}`);
      return;
    }
    if (/CurrentConfigNotCommittedYet|ConfigurationInProgress|NewReplicaSetConfigurationIncompatible/.test(
        `${result.codeName} ${result.errmsg}`) && attempt < 30) {
      sleep(2000);
      continue;
    }
    throw new Error(`${config._id}: ${what}: ${JSON.stringify(result)}`);
  }
}

// Початкова синхронізація нового вузла: чекаємо, поки він стане SECONDARY.
// Так у кожен момент копіює лише один вузол — навантаження одного копіювання,
// а не всіх разом (ризик R18 у docs/RISKS.md)
function waitForCopy(set, host) {
  const started = Date.now();
  let reported = 0;
  for (;;) {
    let state = "—";
    const primary = findPrimary(set, 60);
    if (primary !== null) {
      try {
        const status = run(connectWithRetry(primary, 5).getDB("admin"), { replSetGetStatus: 1 });
        const member = (status.members || []).find(m => m.name === host);
        if (member) {
          state = member.stateStr;
        }
      } catch (e) { /* первинний щойно змінився — наступна спроба */ }
    }
    const seconds = Math.round((Date.now() - started) / 1000);
    if (state === "SECONDARY") {
      print(`${set.id}: ${host} скопіював дані за ${seconds} с`);
      return;
    }
    if (seconds > COPY_MINUTES * 60) {
      throw new Error(`${set.id}: ${host} не скопіював дані за ${COPY_MINUTES} хв (стан ${state}). ` +
        `Повернути один вузол: scripts\\replicas.ps1 off`);
    }
    if (seconds - reported >= 30) {
      print(`${set.id}: ${host} копіює дані первинного (${state}, ${seconds} с)…`);
      reported = seconds;
    }
    sleep(5000);
  }
}

// Привести набір до потрібної кількості вузлів (етап 21)
function reconcile(set) {
  const desired = set.hosts.slice(0, REPLICAS);
  let primary = findPrimary(set, REPLICAS === 1 && !FORCE ? 60 : 90);
  if (primary === null) {
    if (FORCE) {
      // Аварійне відновлення: первинного немає, бо більшість вузлів утрачено.
      // Примусова конфігурація на першому вузлі лишає лише вузли, що потрібні
      // (записи, яких не встигли отримати ці вузли, буде втрачено — RPO > 0).
      const admin = connectWithRetry(set.hosts[0], 15).getDB("admin");
      reconfig(admin, config => { config.members = config.members.filter(m => desired.includes(m.host)); },
               `ПРИМУСОВА конфігурація: ${desired.join(", ")}`, true);
      primary = findPrimary(set, 60);
    }
    if (primary === null) {
      throw new Error(`${set.id}: немає первинного вузла. Набір налаштовано на більше вузлів, ніж працює ` +
        `(MONGO_REPLICAS=${REPLICAS}). Запустіть з тими самими вузлами (scripts\\start.ps1 -Replicas) або ` +
        `аварійно зменшіть набір: scripts\\replicas.ps1 off -Force`);
    }
  }
  const admin = connectWithRetry(primary, 10).getDB("admin");
  const present = currentConfig(admin).members.map(m => m.host);

  // Додати відсутні вузли — по одному
  for (const host of desired) {
    if (present.includes(host)) {
      continue;
    }
    connectWithRetry(host, 60);
    reconfig(admin, config => {
      const nextId = Math.max(...config.members.map(m => m._id)) + 1;
      config.members.push({ _id: nextId, host: host, priority: 1, votes: 1 });
    }, `додано вузол ${host} (копіює дані первинного, до кінця копіювання не голосує)`);
    waitForCopy(set, host);
  }

  // Вузли, додані раніше, що ще копіюють дані (попередній запуск перервано)
  const copying = (run(admin, { replSetGetStatus: 1 }).members || [])
    .filter(m => desired.includes(m.name) && ["STARTUP", "STARTUP2"].includes(m.stateStr))
    .map(m => m.name);
  for (const host of copying) {
    waitForCopy(set, host);
  }

  // Зняти зайві вузли — лише явно і по одному
  const extra = present.filter(host => !desired.includes(host));
  if (extra.length && !SHRINK) {
    print(`${set.id}: УВАГА — у наборі ${present.length} вузли, а MONGO_REPLICAS=${REPLICAS}; зайві вузли ` +
      `не знято (scripts\\replicas.ps1 off)`);
  }
  if (extra.length && SHRINK) {
    if (primary !== set.hosts[0]) {
      // первинним має лишитися перший вузол: він залишається в наборі. Пріоритет 2
      // і поступка поточного первинного; вибори можуть спершу дати іншого
      // (перший вузол ще доганяє журнал або щойно сам поступився) — тоді ще раз
      reconfig(admin, config => { config.members.forEach(m => { m.priority = m.host === set.hosts[0] ? 2 : 1; }); },
               `пріоритет ${set.hosts[0]} — 2`);
      const deadline = Date.now() + 180 * 1000;
      while (primary !== set.hosts[0] && Date.now() < deadline) {
        if (primary !== null) {
          run(connectWithRetry(primary, 5).getDB("admin"), { replSetStepDown: 15, secondaryCatchUpPeriodSecs: 10 });
        }
        sleep(3000);
        primary = findPrimary(set, 30);
      }
      if (primary !== set.hosts[0]) {
        throw new Error(`${set.id}: ${set.hosts[0]} не став первинним за 3 хв — зменшення скасовано`);
      }
      print(`${set.id}: первинний — ${primary}`);
    }
    const home = connectWithRetry(primary, 10).getDB("admin");
    for (const host of extra) {
      reconfig(home, config => { config.members = config.members.filter(m => m.host !== host); },
               `знято вузол ${host}`);
    }
  }

  // Пріоритети: перший вузол — 2, решта — 1 (у наборі з одного вузла — 1)
  const leader = connectWithRetry(findPrimary(set, 60) || primary, 10).getDB("admin");
  const members = currentConfig(leader).members;
  const wanted = m => (members.length > 1 && m.host === set.hosts[0]) ? 2 : 1;
  if (members.some(m => m.priority !== wanted(m))) {
    reconfig(leader, config => { config.members.forEach(m => { m.priority = wanted(m); }); },
             members.length > 1 ? "пріоритети: перший вузол — 2, решта — 1" : "пріоритет єдиного вузла — 1");
  }
  const final = currentConfig(connectWithRetry(findPrimary(set, 60), 10).getDB("admin"));
  print(`${set.id}: вузлів ${final.members.length} (${final.members.map(m => m.host).join(", ")}), ` +
        `первинний ${findPrimary(set, 30)}`);
}

// 1. Набори реплік
initiate(CONFIG.hosts[0], { _id: CONFIG.id, configsvr: true, members: [{ _id: 0, host: CONFIG.hosts[0] }] });
for (const shard of SHARDS) {
  initiate(shard.hosts[0], { _id: shard.id, members: [{ _id: 0, host: shard.hosts[0] }] });
}
reconcile(CONFIG);
for (const shard of SHARDS) {
  reconcile(shard);
}

// 2. Шарди в кластері. Маршрутизатор приймає з'єднання лише після того,
// як набір реплік сервера конфігурації став доступним, тому — з очікуванням.
// Рядок підключення шарду — набір і перший вузол: решту вузлів маршрутизатор
// дізнається з конфігурації набору сам і стежить за її змінами.
const admin = connectWithRetry(MONGOS).getDB("admin");
const config = admin.getSiblingDB("config");
for (const shard of SHARDS) {
  if (config.shards.findOne({ _id: shard.id })) {
    print(`${shard.id}: уже в кластері`);
  } else {
    ok(admin.runCommand({ addShard: `${shard.id}/${shard.hosts[0]}`, name: shard.id }), `addShard ${shard.id}`);
    print(`${shard.id}: додано до кластера`);
  }
}

// 3. Зони: шард i зберігає діапазон ZONE_BOUNDS[i] — для пригод і їхньої активності.
// Зону, за якою вже закріплено шард, не чіпаємо: перепризначення зон
// (tools/zones, замір «1 вузол проти 3») переживає перезапуск кластера
for (const shard of SHARDS) {
  if (config.shards.findOne({ tags: shard.zone })) {
    print(`${shard.zone}: шард уже призначено`);
    continue;
  }
  ok(admin.runCommand({ addShardToZone: shard.id, zone: shard.zone }), `addShardToZone ${shard.id}`);
}
for (const namespace of [NAMESPACE, ACTIVITY_NAMESPACE]) {
  for (const [i, shard] of SHARDS.entries()) {
    const [lower, upper] = ZONE_BOUNDS[i];
    if (config.tags.findOne({ ns: namespace, tag: shard.zone })) {
      print(`${namespace} ${shard.zone}: діапазон уже задано`);
      continue;
    }
    // Межі складеного ключа: значення shard_key і MinKey для _id; верхня межа
    // останньої зони — MaxKey в обох полях
    ok(admin.runCommand({
      updateZoneKeyRange: namespace,
      min: { shard_key: lower === null ? bsonMin() : lower, _id: bsonMin() },
      max: upper === null ? { shard_key: bsonMax(), _id: bsonMax() } : { shard_key: upper, _id: bsonMin() },
      zone: shard.zone,
    }), `updateZoneKeyRange ${namespace} ${shard.zone}`);
    print(`${namespace} ${shard.zone}: shard_key [${lower ?? "MinKey"}, ${upper ?? "MaxKey"}) → ${shard.id}`);
  }
}

// 4. Колекція пригод. Решта колекцій, крім активності пригод (крок 5), не
// шардуються й лишаються на первинному шарді бази (п. 4.3).
const sharded = config.collections.findOne({ _id: NAMESPACE, unsplittable: { $ne: true } });
if (!sharded) {
  ok(admin.runCommand({ shardCollection: NAMESPACE, key: SHARD_KEY }), "shardCollection");
  print(`${NAMESPACE}: шардована за { shard_key: 1, _id: 1 }`);
} else if (JSON.stringify(sharded.key) === JSON.stringify({ shard_key: 1 })) {
  // Кластер зі старим ключем лише за shard_key: суфікс _id додається до
  // наявного ключа; потрібен індекс за складеним ключем
  const db = admin.getSiblingDB("dnd");
  ok(db.runCommand({ createIndexes: "adventures", indexes: [{ key: SHARD_KEY, name: "shard_key_1__id_1" }] }),
     "createIndexes");
  ok(admin.runCommand({ refineCollectionShardKey: NAMESPACE, key: SHARD_KEY }), "refineCollectionShardKey");
  print(`${NAMESPACE}: ключ розподілу доповнено до { shard_key: 1, _id: 1 }`);
} else {
  print(`${NAMESPACE}: уже шардована за ${JSON.stringify(sharded.key)}`);
}

// 5. Активність пригод — той самий ключ і ті самі зони
if (config.collections.findOne({ _id: ACTIVITY_NAMESPACE, unsplittable: { $ne: true } })) {
  print(`${ACTIVITY_NAMESPACE}: уже шардована`);
} else {
  ok(admin.runCommand({ shardCollection: ACTIVITY_NAMESPACE, key: SHARD_KEY }), "shardCollection activity");
  print(`${ACTIVITY_NAMESPACE}: шардована за { shard_key: 1, _id: 1 }`);
}

const shardIds = [];
for (const shard of config.shards.find().toArray()) {
  shardIds.push(`${shard._id} (${shard.host})`);
}
print(`кластер готовий: вузлів у наборі ${REPLICAS}; шарди ${shardIds.join(", ")}`);
