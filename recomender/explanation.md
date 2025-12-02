### Пояснение

Гибридная лента:

- для обычных пользователей и авторов с ≤ 500k подписчиков — fan-out-on-write в ScyllaDB
- для авторов c >500k подписчиков — автоматически fan-out-on-read + пред вычисленный горячий кэш
- комментарии — ScyllaDB (та же, что и для ленты), потому что бурсты до 10k RPS на запись
- события — только через Transactional Outbox → Kafka
- уведомления в реальном времени — WebSocket + Redis Pub/Sub
- кэш — Redis
- медиа — S3 + CDN

## Оценочные расчёты

1. количество пользователей — 50млн (столько у MAX), возьмем это как количество активных месячных пользователей
2. количество пользователей в день — 20% → 10 млн
3. из них писать посты будет 1% → 1 млн
4. пусть среднее количество подписчиков будет 150 (~ ср. подписчиков в вк)
5. каждый пользователь открывает ленту по 5 раз в день в среднем
6. кушает по 3 партии постов на каждый вход
7. секцию комментариев открывают только 20% всех пользователей
8. комментарии пишут 10% всех пользователей → 1 млн комментариев в сутки

#### RPS

- **Публикация постов**  
  100 000 постов/день → среднее 1.16 RPS → пик **11.6 RPS**

- **Доставка постов в ленты**  
  100 000 × 150 = 15 000 000 записей в ленты в сутки  
  среднее **174 RPS** → пик **1740 RPS**

- **Чтение ленты**  
  10 млн × 5 × 3 = 150 000 000 запросов в сутки  
  среднее **1736 RPS** → пик **17 360 RPS**

- **Запись комментариев** (самое важное требование лабы)  
  1 млн комментов/день → среднее 12 RPS
  Пик **10 000 RPS** для вирусных постов

- **Чтение комментариев**  
  открытий секции ≈ 150 000 000 × 20% = 30 000 000 в сутки  
  среднее **347 RPS** → пик **3470 RPS**

#### Размер записей

- **posts**:
    - post_id (uuid) = 16 байт
    - author_id (bigint) = 8 байт
    - content (text до 2000 символов) = в среднем 400 байт
    - media_refs (list<text>) = в среднем 3 ссылки × 60 байт = 180 байт
    - created_at = 20 байт
    - оверхед = 400 байт
    - Итого: **1.5 KB**
    - 1 год: **55 GB**
    - 3 года: **165 GB**
    - С учетом роста x3 это будет 165 и 495 GB

- **feed**:
    - user_id (bigint) = 8 байт
    - created_at (timestamp) = 8 байт
    - post_id (uuid) = 16 байт
    - author_id (bigint) = 8 байт
    - оверхед ScyllaDB = 24 байт
    - Итого: **64 байт**
    - 1 год: **350 GB**
    - 3 года: **1 TB**
    - С учетом роста x3 это будет 1 и 3 TB

- **comments_by_post**:
    - post_id (uuid) = 16 байт
    - comment_id (timeuuid) = 16 байт
    - author_id (bigint) = 8 байт
    - content (text) = в среднем 120 символов → 150 байт
    - created_at = 8 байт
    - оверхед = 120 байт
    - Итого: **500 байт**
    - 1 год: **182 GB**
    - 3 года: **546 GB**
    - С учетом роста x3 это будет 546 GB и 1.5 TB

- **subscriptions**:
    - user_id (bigint) = 8 байт
    - author_id (bigint) = 8 байт
    - created_at = 8 байт
    - оверхед = 40 байт
    - Итого: **64 байт**
    - текущее хранилище: 0.5 TB
    - При росте 10%/год:
    - 1 год: **0.55 TB**
    - 3 года: **0.66 TB**

- **outbox_events** (в Postgres):
    - id (uuid) = 16 байт
    - payload (jsonb до 2 KB) = в среднем 800 байт
    - метаданные = 50 байт
    - оверхед = 200 байт
    - Итого: **1.5 KB**
    - 1 год: **0.6 TB**
    - 3 года: **1.8 TB**
    - С учетом роста x3 это будет 1.8 и 5.4 TB

- **users** (в Postgres):
    - user_id (uuid) = 16 байт
    - username (varchar 50) = 20 байт
    - email (varchar 120) = 40 байт
    - password_hash tett = 60 байт
    - avatar_url (varchar 255) = в среднем 80 байт
    - created_at + updated_at = 40 байт
    - оверхед = 200 байт

- Суммарный объем данных:
    - на год 1.8 TB
    - на 3 года 4.2 TB
    - 3 года с учетом x3 = 12 TB


- **Кэш в Redis**:
    - feed:{user_id} (sorted set 100 элементов) = 100 × 40 B + overhead = 10 KB на активного юзера, для всех
      пользователей 100 GB
    - post:{post_id} = 3 KB, для 1 млн популярных постов будет 3 GB
    - comments:{post_id}:last100 = 100 × 600 B = 60 KB, для 100к активных постов будет 6 GB

- Суммарный объем кэша 160 GB
    - С учетом роста x3 будет 480 GB

## Модель данных

### Таблицы

```sql
CREATE TABLE users
(
    id            BIGSERIAL PRIMARY KEY,
    username      varchar(50) UNIQUE  NOT NULL,
    email         varchar(120) UNIQUE NOT NULL,
    password_hash TEXT                NOT NULL,
    avatar_url    varchar(255),
    created_at    TIMESTAMP WITH TIME ZONE DEFAULT now()
);
```

```sql
CREATE TABLE subscriptions
(
    user_id    BIGINT NOT NULL,
    author_id  BIGINT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now(),
    PRIMARY KEY (user_id, author_id),
    FOREIGN KEY (user_id) REFERENCES users (id),
    FOREIGN KEY (author_id) REFERENCES users (id)
);

CREATE INDEX ix_subscriptions_author ON subscriptions (author_id);
```

```sql
CREATE TABLE posts
(
    id         UUID PRIMARY KEY,
    event_type TEXT,
    payload    JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now(),
    processed  BOOLEAN                  DEFAULT FALSE
);
```

```sql
CREATE TABLE outbox_events
(
    id         UUID PRIMARY KEY,
    payload    JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now(),
    processed  BOOLEAN                  DEFAULT FALSE
);
-- запись в outbox делается в той же транзакции, что и создание поста.
```

Все таблицы ниже из-за большой возможной нагрузки на запись делаются в ScyllaDB.

```sql
CREATE TABLE post_comments
(
    post_id    UUID,
    created_at TIMESTAMP,
    comment_id UUID,
    user_id    UUID,
    text       TEXT,
    PRIMARY KEY (post_id, created_at, comment_id)
) WITH CLUSTERING ORDER BY (created_at DESC);

-- последние N комментариев по посту
SELECT *
FROM post_comments
WHERE post_id = ?
LIMIT N
```

```sql
CREATE TABLE feed
(
    user_id      bigint,
    posting_time timestamp,
    post_id      uuid,
    PRIMARY KEY (user_id, post_id, posting_time)
) WITH CLUSTERING ORDER BY (posting_time DESC);

-- заполнение идет по fan-out
```

```sql
CREATE TABLE processed_events
(
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMP DEFAULT now()
);
```

### Кэширование

#### Feed

Redis:

1. feed:{user_id}, TTL = 30 минут, обновляется при публикации нового поста и miss cache
2. post:{post_id}, LRU, read-through / write-through
3. post_comments:{post_id} → последние N комментариев, LRU, read-through / write-through

Порядок гидратации:

запрос id постов в feed-service → Cache (Redis) → на cache miss запрос в ScyllaDB (feed) → запрос post-service ->
Cache (Redis) → на cache miss запрос в ScyllaDB (post_comments) → client

## Технические решения

### Стратегия формирования ленты

Возможные стратегии:

1. Fan-out-on-write
    1. Плюсы — очень быстрый read
    2. Минусы — большая нагрузка на write, много бесполезной работы для заполнения ленты неактивных пользователей,
       деградация системы при постинге авторов с огромным количеством подписчиков
2. Fan-out-on-read
    1. Плюсы — меньше write нагрузка
    2. Минусы - высокий latency на read

Выбор:

Комбинация двух подходов, для обычных авторов идет fan-out-on-write, для популярных - fan-out-on-read.

### Пагинация для infinite scroll

Каждая страница возвращает posting_time последнего поста → следующий запрос: WHERE posting_time < last_cursor

Плюсы:

1. Быстрое чтение из ScyllaDB по партиции
2. Не ломается при добавлении новых постов

Размер батча: 20–40 постов

### Outbox / Transactional Messaging

Используем Transactional Outbox в Postgres:
запись поста + запись события в outbox в одной транзакции. Затем отдельный outbox-poller читает и публикует
в Kafka. Это гарантирует отсутствие потери событий.

### Идемпотентность и повторная доставка

Идемпотентность:

Каждое событие имеет id → consumer проверяет, обработано ли уже.
Защита от дублей на уровне ScyllaDB, при вставке записи с уже существующим primary key ничего не произойдет. Как
альтернативный вариант отдельная таблица для идемпотентности на каждую новую вставляемую сущность, но это требует много
памяти

### Гидратация: порядок источников, batch-размеры, таймауты, деградация

Порядок источников:

1. Redis cache: user_timeline:{user_id} → последние 20 постов
2. ScyllaDB user_timeline → fetch недостающих post_id
3. Posts Service → fetch метаданных (сначала кэш, дальше бд)

Размер батчей:

1. Feed: 100 постов за запрос, которые сразу отправляются в кэщ
2. Comments: 20 комментариев
3. Чтение из ScyllaDB: 60–100 постов для построения кэша ленты за раз

Таймауты:

1. Redis : 10ms
2. ScyllaDB: 50ms
3. Post Service: 100ms

Если превышен таймаут → отдаём пользователю то, что есть. Альтернативное решение — placeholder для поста

Деградация:

Если недоступен Post Service → отдаём placeholder
Горячие посты всегда в кэше post-service
Если сервис комментов недоступен → отдаем пустой список

### Бэкап/восстановление и репликация для разных хранилищ

1. Postgres: master-slave реплики, дампы каждые 24 часа и wal архив
    1. Для упрощения расчетов retention будет 30 дней
    2. Допустим, что изменение — 5% от данных в день
    3. 15 TB за 30 дней
2. ScyllaDB: георепликация с фактором не меньше 3 + снапшоты каждые 24 часа
    1. rf == 3 → общий объем данных для ScyllaDB 36 TB за 3 года с учетом роста x3
    2. retention для снапшотов 7 дней
    3. 5% от данных в день
    4. 4.2 за 7 дней
3. Redis: кластер без репликации, при падении можно заново построить по данным из бд

## Оценка стоимости инфраструктуры (AWS)

### ScyllaDB (для расчета возьмем Amazon Keyspaces)

- Требуемый объём данных: 3 года × 4.2 TB × рост x3 = ~12 TB
- С учётом репликации RF=3 суммарно: ~36 TB
- Добавим PITR для возможности делать бэкапы
- Итого: 36 TB * $0.45 = ~**$20000**

### Postgres (Amazon RDS)

- Суммарный объём: 5 TB + WAL-архив
- Для экономии возьмем тип хранилища gp3
- стоимость для 5 TB — $409.60
- 3 ноды: ~**$1200**

### Redis (Amazon ElastiCache)

- Объём кэша: 160 GB → рост x3 → 480 GB
- возьмем сбалансированный по производительности/цене узел cache.m6g.large
- Около: ~**$3000**

### Kafka (MSK)

- Кластер из 3 брокеров
- m5.large
- хранение 5–10 TB логов
- Итог: ~**$5000 в месяц**

### Итоговый _очень_ приблизительный бюджет:

**$30000 в месяц**