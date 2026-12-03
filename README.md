# Smart Warehouse

Домашнее задание №6 по сервис-ориентированным архитектурам. Сервис принимает складские события, передаёт их через Kafka и поддерживает остатки и заказы в Cassandra.

Стек: Python 3.11, FastAPI, Kafka, Avro, Schema Registry, Cassandra 4.1, Prometheus и Grafana.

## Запуск

Нужен запущенный Docker Desktop. Для трёх JVM Cassandra и остальных компонентов желательно выделить Docker 6 ГБ памяти или больше. Учебная конфигурация использует уменьшенные heap: 384 МБ на Cassandra, 256 МБ на Kafka, 192 МБ на Schema Registry. Первый запуск дольше последующих из-за загрузки образов и последовательного подключения нод.

```bash
docker compose up -d --build
```

Также поддерживается `docker-compose up`, если установлен Compose v1. Сервис `bootstrap` автоматически создаёт keyspace, применяет миграции, создаёт топики и регистрирует обе Avro-схемы. WMS и consumer запускаются после него. Успешный `bootstrap` имеет статус `Exited (0)`.

| Что открыть | Адрес |
| :-- | :-- |
| Swagger WMS, основная точка работы | http://localhost:8006/docs |
| Swagger consumer | http://localhost:8007/docs |
| Consumer health | http://localhost:8007/health |
| Consumer metrics | http://localhost:8007/metrics |
| Независимые метрики lag | http://localhost:8008/metrics |
| Schema Registry | http://localhost:8086/subjects |
| Prometheus | http://localhost:9096 |
| Grafana | http://localhost:3006/d/warehouse |

Grafana: логин `admin`, пароль `warehouse-admin`. Для другого пароля скопировать `.env.example` в `.env` перед первым запуском. Сервисы опубликованы только на localhost.

Остановка с сохранением данных: `docker compose down`. Volumes хранят Cassandra, Kafka и настройки мониторинга. Опция `-v` удаляет данные, для обычного перезапуска она не нужна.

## Как устроен поток

```mermaid
flowchart LR
    S[Swagger] --> W[WMS / Producer]
    W --> K[Kafka: warehouse-events]
    W <--> R[Schema Registry: Avro V1, V2]
    K --> C[Consumer: warehouse-state-consumer]
    C --> R
    C --> DB[(Cassandra: 3 nodes)]
    C --> D[Kafka: warehouse-events-dlq]
    W -->|Чтение представлений| DB
    C -->|metrics| P[Prometheus]
    K --> L[Lag exporter]
    L --> P
    P --> G[Grafana]
```

WMS записывает события только в Kafka. Ответ `202 ACCEPTED` означает подтверждение брокера, а обработка выполняется асинхронно. По возвращённому `event_id` можно проверить результат в `GET /events/{event_id}`. До обработки этот запрос возвращает 404.

При старте остатков и заказов нет. Товар появляется при обработке события. Зоны `ZONE-A`, `ZONE-B`, `ZONE-C` заданы в конфигурации, вместимость каждой 10 000 единиц. Занятое место считается как доступный плюс зарезервированный товар. `GET /zones` показывает зоны. Вместимость проверяется суммарно по всем товарам.

Ключ Kafka равен `warehouse_id`. Все события одного склада попадают в одну из трёх партиций и обрабатываются последовательно. Это упрощает заказы из нескольких товаров и проверку вместимости. Разные склады могут обрабатываться параллельно разными consumer. Число партиций после начала работы менять нельзя: изменится распределение ключей и нарушится порядок склада.

## Работа через Swagger

Открыть `POST /events`, нажать **Try it out**, выбрать пример в списке **Examples**, затем **Execute**. UUID и timestamp можно не указывать: WMS создаст их. По умолчанию склад `WH-001`, схема V2. Для повторной демонстрации использовать новый `warehouse_id` во всех запросах сценария.

Например, приёмка:

```json
{
  "event_type": "PRODUCT_RECEIVED",
  "product_id": "SKU-001",
  "zone_id": "ZONE-A",
  "quantity": 100
}
```

Далее выбрать примеры `reserve`, `move`, `ship`, `create_order`, `complete_order`. После каждого события дождаться статуса `APPLIED`. Остатки смотреть в `GET /inventory/products/{product_id}`, заказ в `GET /orders/{order_id}`.

| Шаг для SKU-001 | A available | A reserved | B available |
| :-- | --: | --: | --: |
| Приёмка 100 | 100 | 0 | 0 |
| Резерв 30 | 70 | 30 | 0 |
| Перемещение 20 из A в B | 50 | 30 | 20 |
| Отгрузка 10 из A | 40 | 30 | 20 |
| Создание ORD-001 на 15 из A | 25 | 45 | 20 |
| Завершение ORD-001 | 25 | 30 | 20 |

`ORDER_COMPLETED` уменьшает только reserved. Повторно уменьшать available нельзя: товар уже вычтен при резервировании.

| Событие | Изменение |
| :-- | :-- |
| PRODUCT_RECEIVED | Увеличивает available, записывает supplier_id последней приёмки |
| PRODUCT_SHIPPED | Уменьшает available |
| PRODUCT_MOVED | Уменьшает available источника, увеличивает available назначения |
| PRODUCT_RESERVED | Переносит количество из available в reserved |
| PRODUCT_RELEASED | Переносит количество из reserved в available |
| INVENTORY_COUNTED | Устанавливает available в counted_quantity, reserved сохраняется |
| ORDER_CREATED | Создаёт CREATED и резервирует все позиции |
| ORDER_COMPLETED | Ставит COMPLETED, списывает резервы этого заказа |

Отдельный резерв без `order_id` считается свободным резервом. Для резерва конкретного заказа передаётся `order_id`. Создание заказа уже резервирует позиции, ещё раз резервировать их не нужно. Снятие резерва одного заказа не может забрать резерв другого. Если часть резерва заказа снята, завершить его можно после восстановления резерва. Некорректная операция не меняет остатки и попадает в DLQ.

## Проверка требований

| Пункт | Реализация | Как проверить |
| :-- | :-- | :-- |
| 1. Consumer и offsets | `warehouse/consumer.py`, группа `warehouse-state-consumer`, ручной синхронный commit после обработки | Логи consumer и `GET /diagnostics/lag`, перезапуск consumer |
| 2. Модель Cassandra | Три представления остатков, заказ, аудит, служебные таблицы | API Inventory и миграции |
| 3. Все события | Чистая функция `transition` в `warehouse/domain.py` | Примеры Swagger и таблица выше |
| 4. Идемпотентность | `processed_events`, event_id и hash содержимого | Повторить целиком объект `event` из ответа приёмки 50, остаток остаётся 50 |
| 5. Согласованные представления | LOGGED BATCH с QUORUM, устойчивый план записи | Три запроса Inventory возвращают одинаковый остаток |
| 6. Старые события | Timestamp на товар и заказ, принимается только строго более новый | Приёмка 100 в 12:00, отгрузка 20 в 12:05, поздняя приёмка 50 в 12:02: итог 80 |
| 7. DLQ | Исходный объект, исходные bytes, ошибка и Kafka metadata | Пример `invalid`, затем `GET /dlq` и новая валидная приёмка |
| 8. Кластер | Три ноды, dc1, NetworkTopologyStrategy, RF=3, QUORUM | Отключение cassandra-2, остаток 200 после отгрузки 50 становится 150 |
| 9. Мониторинг | Четыре обязательные метрики, health, шесть панелей, алерты | Prometheus/Grafana, остановка consumer и отправка событий |
| 10. Эволюция | Avro V1/V2, BACKWARD, миграция supplier_id | `schema_version=1/2` в POST, `GET /schemas`, supplier_id в Inventory |

Для timestamp нужен полный ISO 8601 с часовым поясом, например `2026-04-01T12:05:00Z`. Проверка актуальности относится ко всему товару на складе, а не только к одной зоне: товар участвует в общем агрегате. При одинаковом timestamp второе событие считается старым. Для заказа проверяются все его товары и сам заказ. Политика соответствует условию: запоздалое изменение отбрасывается, пересчёта истории нет.

Повторять нужно весь исходный объект `event`, включая UUID и timestamp. Если тот же UUID использован с другими данными, это ошибка `EVENT_ID_CONFLICT`. Результат исходного события сохраняется, конфликт виден в DLQ и истории. Дедупликация действует в пределах склада.

## Модель Cassandra

Во всех ключах есть `warehouse_id`, чтобы склады не смешивались. Скобки в колонке PK обозначают составной partition key.

| Таблица | Partition key | Clustering key | Запрос |
| :-- | :-- | :-- | :-- |
| inventory_by_product_zone | (warehouse_id, product_id) | zone_id | Товар в зоне или во всех зонах |
| inventory_by_product | (warehouse_id, product_id) | нет | Суммарные available/reserved товара |
| inventory_by_zone | (warehouse_id, zone_id) | product_id | Все товары зоны |
| orders_by_id | (warehouse_id, order_id) | нет | Статус, позиции и резервы заказа |
| processed_events | (warehouse_id, event_id) | нет | Проверка повтора за один запрос |
| event_history | (warehouse_id, event_day) | partition_id, kafka_offset DESC | Аудит склада за день |
| processing_state | warehouse_id | нет | Состояние обработчика и незавершённый план |

У остатков три отдельные таблицы под три запроса. Для чтения зоны не требуется сканировать товары склада. JOIN, вторичные индексы и `ALLOW FILTERING` не используются. История разделена по дням, чтобы не складывать всю историю склада в одну партицию. Агрегат хранится готовым, а не считается сканированием на каждый GET.

`processing_state` содержит JSON-снимок склада, revision и pending-план. Это служебное состояние для расчёта следующих значений и восстановления после сбоя. API читает отдельные таблицы под запросы. Для учебного проекта снимок ограничен 1 МБ, заказ 20 позициями, зоны тремя. Для большого склада нужен другой размер агрегата обработки и отдельное решение для заказов, пересекающих агрегаты; текущий вариант не рассчитан на неограниченный рост склада.

## Повторная доставка и сбои

1. Consumer получает запись без auto commit и auto offset store.
2. Восстанавливает сохранённый pending-план, если предыдущая обработка не закончилась.
3. Проверяет event_id, актуальность timestamp и ограничения операции.
4. Вычисляет абсолютные новые значения. Через LWT сохраняет план, если revision не изменилась и другого pending нет.
5. Одним LOGGED BATCH записывает представления, заказ, маркер event_id и аудит.
6. Через LWT фиксирует новый снимок/revision и очищает pending.
7. Синхронно подтверждает offset конкретного сообщения в Kafka.

Если commit не подтверждён, consumer переподключается к группе и продолжает от сохранённых offsets. Это также позволяет восстановиться после истечения max.poll.interval при долгой недоступности БД.

При ошибке Cassandra offset не подтверждается. Consumer повторяет ту же запись, сохраняя порядок. После падения между BATCH и commit план или revision остаются в БД. Повтор плана записывает те же абсолютные значения с тем же Cassandra timestamp, а не повторяет `quantity += N`. Более старый повтор не может затереть новые значения. Timestamp записи вычисляется из постоянной базы и Kafka offset; он не равен бизнес-времени события. Бизнес-время проверяется отдельно.

LWT с `LOCAL_SERIAL` защищает захват плана при перекрытии работы consumer во время rebalance. Без этого одна проверка `SELECT event_id` перед обычным BATCH оставила бы гонку между двумя обработчиками.

Гарантия Kafka остаётся **at-least-once**. Идемпотентность реализована на уровне приложения. Общей транзакции Kafka + Cassandra нет. Это не заявление об exactly-once доставке.

LOGGED BATCH обеспечивает завершение всех его мутаций через batch log, но не изоляцию чтения между разными партициями. Во время записи прямой CQL-запрос может увидеть промежуточные значения. WMS проверяет pending/revision до и после чтения представлений, кратко повторяет чтение и при продолжающейся записи отвечает 503. После успешной обработки все представления согласованы. Эти ограничения BATCH описаны в [документации Cassandra](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/dml.html#batch).

Ошибка данных отправляется в `warehouse-events-dlq`. Подтверждение DLQ от брокера требуется до фиксации результата и исходного offset. Если подтверждение потеряно, физическая запись в DLQ может повториться; для её идентификации есть `record_id = topic:partition:offset`. Проблемы доступности Cassandra, Kafka или Registry повторяются с задержкой, поскольку корректное событие нельзя терять из-за временной недоступности инфраструктуры.

## Кластер и consistency levels

Keyspace: `NetworkTopologyStrategy`, `dc1: 3`. У каждой ноды свой volume и rack. Чтения и записи приложения используют QUORUM: нужны две реплики из трёх. Пересечение R=2 и W=2 при RF=3 уменьшает риск чтения старого подтверждённого значения. Это дороже ONE по задержке, зато подходит для вычисления новых остатков. Для LWT используется LOCAL_SERIAL.

```bash
docker exec cassandra-1 nodetool status
docker stop cassandra-2
```

При остановленной ноде через Swagger отправить приёмку 200 и отгрузку 50 для нового SKU, проверить остаток 150. В `GET /diagnostics/consistency` выбрать по очереди ONE, QUORUM, ALL:

| Уровень | Ответов реплик | При одной выключенной ноде |
| :-- | --: | :-- |
| ONE | 1 | Работает, может прочитать устаревшие данные |
| QUORUM | 2 | Работает |
| ALL | 3 | 503, всех реплик нет |

Диагностический endpoint меняет уровень только своего чтения контрольной строки. Основные операции всегда используют QUORUM. Ошибки ALL ожидаемы. После опыта вернуть ноду:

```bash
docker start cassandra-2
docker exec cassandra-1 nodetool status
```

Дождаться трёх `UN`. При потере двух нод QUORUM недоступен: health возвращает 503, consumer удерживает запись без commit. После восстановления обработка продолжается. Для Kafka здесь один брокер и RF=1, его отказоустойчивость этим заданием не демонстрируется.

## Мониторинг

Consumer отдаёт `consumer_lag{partition}`, `events_processed_total{event_type}`, `event_processing_duration_seconds` и `cassandra_write_errors_total`. Счётчик обработанных событий увеличивается для успешно применённых событий после commit. Дополнительный `event_outcomes_total{status}` разделяет APPLIED, DUPLICATE, IGNORED_STALE, DLQ и REPLAY. Счётчики относятся к текущему процессу, поэтому после рестарта сбрасываются; Prometheus `rate` учитывает сброс.

Lag считается как next offset в конце партиции минус committed offset группы. Отдельный `lag-exporter` не вступает в группу и продолжает наблюдение, когда consumer выключен. Именно его ряд используется на панели lag и в алерте. Prometheus также опрашивает обязательный `/metrics` самого consumer.

Для демонстрации без терминала можно вызвать `POST /demo/consumer/pause`, затем `POST /demo/burst?count=20`. В Prometheus на странице Alerts через 10 секунд высокого lag появится `WarehouseConsumerLag`. Вызов `resume` возобновляет обработку. При паузе health остаётся 200: подключения работают.

Полная проверка остановленного процесса:

```bash
docker compose stop consumer
```

Через Swagger вызвать `/demo/burst`, проверить lag в `/diagnostics/lag`, Grafana и Prometheus Alerts. Затем:

```bash
docker compose start consumer
```

Lag должен вернуться к нулю. Настроены также `WarehouseConsumerDown` и `WarehouseCassandraWriteErrors`. Алерты видны в Prometheus, внешние уведомления не настроены.

## Avro и миграции

Схемы лежат в `schemas/`. Subject: `warehouse-events-value`. Сообщение использует Confluent framing: magic byte, schema ID, Avro bytes. Consumer получает writer schema по ID из Schema Registry и читает её V2 reader schema.

V1 содержит общие поля складского события. V2 добавляет `supplier_id` с типом `["null", "string"]` и `default: null`. В Registry установлен BACKWARD: новый reader понимает старые записи. Совместимость проверяется перед регистрацией V2. В коде есть явная обработка V1: supplier_id устанавливается в null. Обе версии одновременно приходят в один топик. Выбор производится параметром `schema_version` у `POST /events`.

`001_initial.cql` создаёт таблицы, `002_supplier.cql` добавляет supplier_id в представления товара по зонам и зоны по товарам. Применённые миграции отмечаются в `schema_migrations`, повторный старт не удаляет данные. Поле означает поставщика последней приёмки в эту ячейку, учёт партий поставщиков не реализован. Последующая приёмка V1 устанавливает null; перемещение само по себе поставщика назначения не переписывает.

Как добавить следующую версию:

1. Добавить отдельный файл V3 с тем же полным именем Avro record. Новым полям задать значения по умолчанию.
2. Проверить новую схему через `POST /compatibility/subjects/warehouse-events-value/versions/latest`.
3. Добавить CQL-миграцию для нового поля, если его нужно хранить.
4. Обновить reader/обработчик и код регистрации/выбора версий, сохранив чтение V1 и V2.
5. Применить миграции, зарегистрировать V3, развернуть consumer, затем разрешить отправку V3 producer.
6. Проверить смесь старых и новых сообщений и сохранение поля.

BACKWARD проверяет предыдущую версию, а не автоматически всю историю. Для совместимости с каждой исторической схемой используют BACKWARD_TRANSITIVE либо проверяют их явно. Подробнее в [документации Schema Registry](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html).

## Проверки и структура

```bash
docker compose run --rm --no-deps wms pytest -q
docker compose run --rm --no-deps wms ruff check .
docker compose exec wms python scripts/e2e.py
```

Unit-тесты проверяют операции, ограничения, timestamps, восстановление после неопределённого результата BATCH, сбой отправки DLQ и Avro V1/V2. E2E работает через HTTP с настоящими Kafka, Registry и Cassandra, для каждого запуска создаёт отдельный warehouse_id. Инфраструктурные сценарии выполняются отдельно, чтобы обычный E2E не останавливал контейнеры. Для автоматической проверки отказов из папки проекта на компьютере выполнить `python3 scripts/check_infra.py`: скрипт остановит нужные контейнеры этого стенда и вернёт их в работу через finally.

- `warehouse/api.py`: WMS и Swagger.
- `warehouse/consumer.py`: цикл Kafka, commit, health и метрики.
- `warehouse/domain.py`: правила склада.
- `warehouse/engine.py`: дедупликация, pending-план, восстановление, DLQ.
- `warehouse/db.py`: Cassandra, LWT и LOGGED BATCH.
- `warehouse/avro.py`: Registry и сериализация.
- `warehouse/lag_exporter.py`: мониторинг committed offsets.
- `migrations/`, `schemas/`, `monitoring/`: схема БД, события, мониторинг.
- `tests/`, `scripts/e2e.py`: проверки.

Подробные результаты фактического прогона: [docs/verification.md](docs/verification.md).
