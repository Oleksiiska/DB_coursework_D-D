-- Користувачі, лайки й активність пригод (блок K), перенесені з MongoDB у
-- PostgreSQL (етап 16). Реляційні дані з посиланнями між таблицями: зовнішні
-- ключі тримають цілісність, а відгук разом із лічильниками змінюється однією
-- транзакцією. Пригоди лишаються в документному сховищі, тож adventure_id —
-- ключ без зовнішнього ключа: каскад при видаленні пригоди виконує сценарій
-- видалення (tools/purge).

CREATE TABLE users (
    user_id       text        PRIMARY KEY,
    login         text        NOT NULL,
    password_hash text        NOT NULL,
    role          text        NOT NULL DEFAULT 'user' CHECK (role IN ('user', 'admin')),
    created_at    timestamptz,
    is_active     boolean     NOT NULL DEFAULT true,
    CONSTRAINT users_login_unique UNIQUE (login)
);

-- Лайк — пара «користувач, пригода»: первинний ключ не дає лайкнути двічі
CREATE TABLE likes (
    user_id      text        NOT NULL REFERENCES users (user_id) ON DELETE CASCADE,
    adventure_id text        NOT NULL,
    created_at   timestamptz,
    PRIMARY KEY (user_id, adventure_id)
);
-- підрахунок лайків пригоди (звіряння лічильника) і лайки користувача за часом
CREATE INDEX likes_adventure ON likes (adventure_id);
CREATE INDEX likes_user_created ON likes (user_id, created_at DESC);

-- Лічильники пригоди: окремо від документа пригоди, тож повторна доставка
-- пригоди з черги їх не затирає; середня оцінка = rating_sum / reviews_count
CREATE TABLE adventure_activity (
    adventure_id    text        PRIMARY KEY,
    shard_key       text,
    likes_count     integer     NOT NULL DEFAULT 0,
    downloads_count bigint      NOT NULL DEFAULT 0,
    reviews_count   integer     NOT NULL DEFAULT 0,
    rating_sum      integer     NOT NULL DEFAULT 0,
    updated_at      timestamptz
);

-- Відгук користувача — один на користувача й пригоду (первинний ключ); рядок
-- активності пригоди існує, поки є її відгуки (зовнішній ключ з каскадом)
CREATE TABLE user_reviews (
    adventure_id text        NOT NULL REFERENCES adventure_activity (adventure_id) ON DELETE CASCADE,
    user_id      text        NOT NULL REFERENCES users (user_id) ON DELETE CASCADE,
    login        text        NOT NULL,
    rating       smallint    NOT NULL CHECK (rating BETWEEN 1 AND 5),
    text         text        NOT NULL DEFAULT '',
    created_at   timestamptz,
    edited_at    timestamptz,
    PRIMARY KEY (adventure_id, user_id)
);
-- останні відгуки пригоди для картки
CREATE INDEX user_reviews_recent ON user_reviews (adventure_id, created_at DESC);
