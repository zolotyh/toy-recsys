# Потоки данных

Схемы полного вертикального потока данных и разделения рантайма и обучения. Обе схемы описывают одну и ту же систему, что и `Spec.md`.

## Вертикальный поток данных

Один путь от регистрации пользователя до того, как его реакция стала обучающим примером и вернулась в ленту в виде новой модели.

```mermaid
flowchart TD
    client[Клиент]

    subgraph edge[Край]
        apisix[APISIX<br/>gateway, JWT auth, rate limit]
    end

    subgraph services[Сервисы приложения]
        auth[auth<br/>JWT, refresh токены]
        profile[profile<br/>анкета, признаки анкеты]
        embedding[embedding<br/>RetrievalEmbedding 384]
        feed[feed<br/>выдача, сбор признаков, скоринг]
        candidate[candidate<br/>пересчёт кандидатов]
        interaction[interaction<br/>реакция, матч]
        ml[ml<br/>обучение и скоринг]
        analytics[analytics<br/>воркер NATS в ClickHouse]
    end

    subgraph stores[Хранилища]
        pg[(PostgreSQL<br/>база на сервис)]
        redis[(Redis<br/>кэш кандидатов)]
        os[OpenSearch<br/>индекс profiles]
        nats[NATS JetStream<br/>поток событий]
        ch[(ClickHouse<br/>аналитика и обучение)]
    end

    client -->|HTTP| apisix
    apisix -->|HTTP| auth
    apisix -->|HTTP| profile
    apisix -->|HTTP| feed
    apisix -->|HTTP| interaction

    auth -->|own data| pg
    profile -->|own data| pg
    feed -->|own data| pg
    interaction -->|own data| pg
    candidate -->|own data| pg

    profile -->|gRPC| embedding
    embedding -->|RetrievalEmbedding| profile

    candidate -->|knn запрос| os
    profile -->|индексация| os
    feed -->|отбор кандидатов| redis
    candidate -->|пересчёт| redis

    feed -->|gRPC скоринг| ml
    ml -->|s_AB, s_BA, log p_mutual| feed

    profile -->|outbox, публикация| nats
    feed -->|outbox, публикация| nats
    interaction -->|outbox, публикация| nats
    candidate -->|заявка на пересчёт| nats
    ml -->|событие скоринга| nats
    nats -->|подписка| analytics
    analytics -->|вставка| ch

    ch -->|refreshable MV| pairs[training_pairs]
    pairs -->|Parquet| dataset[ml/datasets]
    dataset -->|ноутбук обучения| artifact[артефакт модели]
    artifact -->|образ| ml
```

**Ключевые точки этого потока.**

| Точка | Что происходит | Контракт |
| --- | --- | --- |
| Профиль обновлён | `profile` пишет анкету и строку `outbox` в одной транзакции, публикует `profile.updated` | `proto/events/profile.updated` |
| Индекс обновлён | Воркер индексации в `profile` читает `profile.updated`, вызывает `embedding`, пишет документ в OpenSearch | `knn_vector`, 384, `cosinesimil` |
| Кандидаты посчитаны | `candidate` берёт заявку из JetStream, делает knn, кладёт `retrieval_rank` в Redis | `feed:candidates:<user_id>` |
| Выдача собрана | `feed` читает кэш, считает `ProfileFeatures` и `PairFeatures`, скорит батчами через `ml`, сортирует | `proto/ml.proto` |
| Показ состоялся | `feed` пишет `impressions` в базу `feed` и строку `outbox`, публикует `impression.created` с признаками | `proto/events/impression.created` |
| Реакция принята | `interaction` проверяет по gRPC в `feed`, что `show_id` принадлежит смотревшему, пишет `reactions`, публикует `reaction.created` | `proto/interaction.proto` |
| Событие доехало | `analytics` читает JetStream и пишет в ClickHouse | `proto/events/*` |
| Пример собран | `training_pairs` соединяет показы с реакциями по `show_id`, метка 0 ставится после окна реакции | `sql/` |
| Модель обучена | Ноутбук читает Parquet, обучает, пишет артефакт | `ml/training.py` |
| Модель в строю | Образ ML собирается с артефактом, `ml` грузит артефакт при старте | `ml/models/` |

## Рантайм и обучение

Два контура, которые встречаются в трёх точках. Всё остальное они не разделяют.

```mermaid
flowchart LR
    subgraph runtime[Рантайм, онлайн]
        r1[Регистрация и профиль]
        r2[Выдача ленты]
        r3[Реакция]
        r4[Событие в брокере]
        r5[Запись в ClickHouse]
    end

    subgraph training[Обучение, оффлайн]
        t1[Пересборка training_pairs]
        t2[Выгрузка в Parquet]
        t3[Обучение, BCE направленный<br/>и listwise по log p_mutual]
        t4[Артефакт модели,<br/>две башни]
        t5[Пересборка образа ML]
    end

    r1 --> r2 --> r3 --> r4 --> r5
    r5 --> t1
    t1 --> t2 --> t3 --> t4 --> t5
    t5 -->|новый образ в кластере| r2

    r2 -.->|features в скоринг| r2
    t3 -.->|артефакт: веса, порядок признаков,<br/>версия схемы, метрики| t4
```

**Два направления в одном вызове.** Для пары нужны четыре вектора башен, `u_A` и `i_A` для смотревшего, `u_B` и `i_B` для кандидата. Из них получаются два логита, `s_AB = w · (u_A · i_B) + b` и `s_BA = w · (u_B · i_A) + b`, и ранжирующая величина `log p_mutual = log_sigmoid(s_AB) + log_sigmoid(s_BA)`. Оба логита считаются внутри одного RPC-вызова, батч 64 пары.

**Три точки соприкосновения.**

| Точка | Что передаётся | Как обеспечивается отсутствие расхождения |
| --- | --- | --- |
| Событие показа | `ProfileFeatures` и `PairFeatures` обеих анкет | Считаются в Go один раз в момент показа, кладются в событие |
| `training_pairs` | Метка и ссылка на `show_id` | Соединение точное по `show_id`, без окон времени |
| Артефакт модели | Веса, имена и порядок признаков, версия схемы, размерности башен, метрики | ML-сервис отклоняет запрос, если версия схемы в запросе не совпадает с версией в артефакте |

**Что не пересекает контуры.**

| Что | Почему разнесено |
| --- | --- |
| `feed_decisions` и `training_pairs` | Снимок это про объяснение, у отсеянных кандидатов метки нет. Мешать их нельзя |
| Признаки в кэше кандидатов | В кэше лежат только идентификаторы и `retrieval_rank`. Признаки считаются в момент показа |
| Деградация без модели | Порядок по `PairFeatures` из того же пакета, поэтому он воспроизводим и сравним с модельным |

## Порядок доставки и что происходит при повторе

```mermaid
sequenceDiagram
    participant S as Сервис
    participant DB as PostgreSQL
    participant OB as Outbox
    participant N as NATS JetStream
    participant W as Воркер аналитики
    participant C as ClickHouse

    S->>DB: транзакция, доменная запись
    S->>OB: та же транзакция, строка outbox
    DB-->>S: commit
    S->>OB: publisher читает неопубликованные
    S->>N: publish, event_id в конверте
    N-->>S: ack публикации
    S->>OB: помечает published_at
    N->>W: доставка, at-least-once
    W->>C: вставка, возможен дубль
    W->>N: ack
    Note over W,C: при падении после вставки<br/>до ack событие придёт повторно<br/>и даст дубль в сырой таблице
    Note over C: дедупликация логическая,<br/>в представлении и в training_pairs
```

**Где гарантия, а где её нет.**

| Участок | Гарантия |
| --- | --- |
| PostgreSQL в NATS | At-least-once через outbox. Ровно один раз не гарантировано |
| NATS в воркер | At-least-once, переотдача по таймауту подтверждения |
| Воркер в ClickHouse | Физически возможен дубль. Логический эффект устраняется дедупликацией по `event_id` |
| ClickHouse в training_pairs | Дубли исключены на уровне представления, ключ примера `show_id` |
