-- Пригоди в стовпцевому сховищі аналітики (п. 4.12, етап 16). Рядок — проєкція
-- пригоди на виміри й показники аналітики ніш: групи кожного виміру обчислено
-- до запису тими самими правилами, що й еталон NicheAggregator.
--
-- ReplacingMergeTree з версією й ознакою видалення: потік змін доставляє кожну
-- зміну щонайменше раз, тож рядок однієї пригоди може надійти кілька разів, а
-- видалення — окремим рядком-надгробком. Зі всіх рядків ключа лишається рядок
-- найбільшої версії (часу кластера документного сховища); надгробок прибирає
-- пригоду з результату (SELECT … FINAL).
CREATE TABLE IF NOT EXISTS adventures
(
    adventure_id   String,
    origin         LowCardinality(String),
    title          String,
    collected      UInt8,
    tag_keys       Array(String),
    system_key     LowCardinality(String),
    setting_key    String,
    tier_key       LowCardinality(String),
    year_key       LowCardinality(String),
    published_year Nullable(UInt16),
    rating         Nullable(Float64),
    rating_bin     Nullable(UInt8),
    ratings_count  UInt32,
    reviews_count  UInt32,
    is_free        UInt8,
    price          Nullable(Float64),
    duration_hours Nullable(Float64),
    created_at     Nullable(DateTime64(3, 'UTC')),
    synced_at      DateTime64(3, 'UTC') DEFAULT now64(3),
    _version       UInt64,
    _deleted       UInt8 DEFAULT 0
)
ENGINE = ReplacingMergeTree(_version, _deleted)
ORDER BY adventure_id;

-- Де зупинився потік змін: токен відновлення й час кластера останньої
-- застосованої зміни. Рядок пишеться після кожного пакета; лишається новіший.
CREATE TABLE IF NOT EXISTS sync_state
(
    stream     LowCardinality(String),
    phase      LowCardinality(String),
    token      Nullable(String),
    position   UInt64,
    events     UInt64,
    applied_at DateTime64(3, 'UTC'),
    started_at Nullable(DateTime64(3, 'UTC')),
    updated    UInt64
)
ENGINE = ReplacingMergeTree(updated)
ORDER BY stream;
