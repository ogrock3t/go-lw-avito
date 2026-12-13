# Trip Service

Сервис на Go для управления поездками по HTTP и gRPC. Сервис создает поездки, возвращает их по `id` и завершает поездки, принимает координаты и отдает маршрут. Фоновый сканер запрашивает координаты устаревших активных поездок через Push Service. Данные хранятся в PostgreSQL.

## Архитектура

Код разделён на слои и пакеты по действиям:

| Пакет | Назначение |
|---|---|
| `cmd/trip-service` | Чтение конфигурации, запуск сервера и обработка сигналов остановки |
| `internal/config` | Загрузка и валидация переменных окружения |
| `internal/container` | Создание конкретных реализаций и связывание зависимостей |
| `internal/domain/trip` | Сущности, статусы, доменные ошибки и переход состояния через `Trip.Finish` |
| `internal/model` | Структуры передачи данных между слоями |
| `internal/usecase/trip/{create,get,finish,savepositions,getpositions}` | Сценарии работы с поездками и координатами |
| `internal/http` | HTTP-обработчики, валидация, преобразование ответов и middleware |
| `internal/http/domainerror` | Единый маппинг доменных ошибок в HTTP Problem |
| `internal/grpc` | gRPC-сервер, обработчики, конвертация protobuf и interceptors |
| `internal/repository/trip` | SQL-запросы и преобразование данных PostgreSQL |
| `internal/worker/positions` | Сканер, ограниченная приоритетная очередь, пул воркеров и метрики опроса |
| `internal/gateway/push` | gRPC-клиент Push Service |
| `internal/infra/kafka` | Публикация событий в Redpanda |
| `internal/infra` | Пул PostgreSQL, менеджер транзакций и OpenTelemetry |
| `internal/generated` | Типы и серверные интерфейсы из OpenAPI и Protobuf |

HTTP и gRPC вызывают одни и те же usecase. Usecase использует доменные
модели и узкие интерфейсы репозитория, менеджера транзакций и бизнес-метрик.
Конкретные реализации находятся в repository, infra, worker и gateway. Домен не зависит от
HTTP, PostgreSQL и OpenTelemetry; usecase не зависит от транспорта и драйвера БД.

Интерфейсы объявлены в `contract.go` пакета-потребителя. Каждый обработчик и
usecase определяет только нужные ему методы, поэтому зависимости остаются
узкими, а реализации можно подменять в тестах. Моки генерируются через
`go:generate` в `mocks_test.go` рядом с тестируемым кодом.

Все зависимости собираются вручную в `internal/container`. Main читает
конфигурацию, вызывает `container.New` и `Start`, запускает сервер и обрабатывает
остановку приложения. `Start` запускает сканер и воркеров.

## Требования

- Go 1.26
- `tripgoctl`
- PostgreSQL
- `protoc` для генерации gRPC-кода и `grpcurl` для ручной проверки

## Быстрый запуск

```bash
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
```

`tripgoctl environment start` создает локальный `.env`. Файл `.env` не
коммитится. Пример переменных лежит в `.env.example`. Окружение лабораторной
работы 4 включает PostgreSQL, observability, Push Service и Redpanda. `tripgoctl connect`
показывает адреса сервисов и данные входа в Grafana.

```bash
make migrate
make run
```

## Makefile

```bash
make generate        # сгенерировать OpenAPI, Protobuf, gRPC и моки
make migrate         # алиас на migrate-up
make migrate-up      # применить миграции
make migrate-down    # откатить последнюю миграцию
make migrate-status  # показать статус миграций
make run             # запустить сервис
make test            # unit-тесты с race detector и итоговым покрытием
make test-integration # интеграционные тесты с PostgreSQL и Redpanda
make lint            # проверить код линтером
```

`make test` сохраняет профиль покрытия в `coverage.out` и в конце печатает
суммарное покрытие. Пакеты `internal/domain/...` и `internal/usecase/...`
покрываются этим же запуском.

## Тестирование

Unit-тесты запускаются без PostgreSQL. Тесты Push-гейтвея поднимают локальный
gRPC-сервер. Тесты остановки приложения проверяют HTTP и gRPC.

```bash
make test
```

Команда запускает тесты с `-race`, сохраняет профиль в `coverage.out` и печатает
общее покрытие. Репозитории и менеджер транзакций в unit-тестах usecase
подменяются через gomock. В тестах сканера используется управляемый тикер,
синхронизация выполняется через каналы. `goleak.VerifyTestMain` в пакетах
`internal/worker/positions` и `internal/container` проверяет отсутствие утечек
горутин.

Тесты фонового компонента покрывают дедупликацию, отмену, переполнение,
приоритет и вытеснение задач, ограничение числа одновременных отправок,
продолжение работы после ошибок, доработку очереди и отмену по таймауту
остановки. Тесты контейнера проверяют порядок остановки HTTP-сервера, сканера,
воркеров и закрытия ресурсов.

Требование покрытия domain/usecase не ниже 50% отдельно по пакетам проверяется
следующей командой.

```bash
go test -race -cover ./internal/domain/... ./internal/usecase/...
```

Интеграционные тесты используют PostgreSQL и Redpanda из окружения курса. Перед
запуском нужно поднять окружение и применить миграции:

```bash
tripgoctl cluster start
tripgoctl environment start
make migrate
make test-integration
```

`make test-integration` загружает `DATABASE_URL` и `BROKER_BROKERS` из `.env`
и запускает тесты с тегом `integration`, флагами `-race` и `-count=2`.
Тесты проверяют операции с поездками, откат транзакций, сохранение запоздалых
координат, выборку устаревших поездок и DB telemetry. Kafka-тест запускает
consumer с отдельными топиками и группой, проверяет создание поездки в БД,
обработку дубля, отправку битой команды в DLQ и коммит оффсета следующей команды.
Тесты сами создают и удаляют свои данные. Запускать Go-сервис для тестов не нужно.

Проверка линтером выполняется командой `make lint`.

## Переменные окружения

| Переменная | Описание |
|---|---|
| `HTTP_ADDR` | Адрес HTTP-сервера |
| `HTTP_READ_TIMEOUT` | Таймаут чтения запроса |
| `HTTP_READ_HEADER_TIMEOUT` | Таймаут чтения заголовков |
| `HTTP_WRITE_TIMEOUT` | Таймаут записи ответа |
| `HTTP_IDLE_TIMEOUT` | Таймаут неактивного соединения |
| `GRPC_ADDR` | Адрес gRPC-сервера, по умолчанию `:9091` |
| `LOG_LEVEL` | Уровень логирования |
| `SHUTDOWN_TIMEOUT` | Общий таймаут остановки HTTP, gRPC и фонового компонента |
| `DATABASE_URL` | Строка подключения к PostgreSQL |
| `DATABASE_MAX_CONNS` | Максимум соединений в пуле |
| `DATABASE_MIN_CONNS` | Минимум соединений в пуле |
| `DATABASE_MAX_CONN_LIFETIME` | Время жизни соединения |
| `DATABASE_CONNECT_TIMEOUT` | Таймаут подключения к БД |
| `DATABASE_QUERY_TIMEOUT` | Таймаут SQL-запросов |
| `OTEL_SERVICE_NAME` | Имя сервиса в telemetry, например `trip-service` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Базовый адрес коллектора из `.env`, созданного `tripgoctl` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Протокол экспорта; поддерживается только `http/protobuf` |
| `OTEL_RESOURCE_ATTRIBUTES` | Необязательные атрибуты ресурса в формате `ключ=значение` через запятую |
| `OTEL_TRACES_SAMPLER` | Политика сэмплирования: `always_on`, `always_off`, `parentbased_always_on` или `parentbased_always_off` |
| `POSITION_CHECK_INTERVAL` | Период сканирования устаревших поездок, по умолчанию `30s` |
| `POSITION_STALE_AFTER` | Допустимый возраст последней координаты или начала поездки, по умолчанию `60s` |
| `POSITION_WORKERS` | Число воркеров, по умолчанию `4` |
| `POSITION_QUEUE_SIZE` | Максимальное число ожидающих задач, по умолчанию `100` |
| `PUSH_GRPC_ADDR` | Обязательный gRPC-адрес Push Service из `.env`, созданного `tripgoctl` |
| `PUSH_REQUEST_TIMEOUT` | Таймаут одной отправки в Push Service, по умолчанию `1s` |
| `BROKER_BROKERS` | Обязательные адреса Kafka-брокеров через запятую |
| `TRIP_EVENTS_TOPIC` | Топик событий поездок, по умолчанию `trip.events.v1` |
| `BROKER_PUBLISH_TIMEOUT` | Таймаут ожидания подтверждения публикации, по умолчанию `1s` |
| `TRIP_COMMANDS_TOPIC` | Топик команд, по умолчанию `trip.commands.v1` |
| `TRIP_COMMANDS_DLQ_TOPIC` | Топик необработанных команд, по умолчанию `trip.commands.v1.dlq` |
| `CONSUMER_GROUP` | Группа consumer, по умолчанию `trip-service` |
| `CONSUMER_WORKERS` | Максимум параллельно обрабатываемых партиций, от 1 до 8, по умолчанию 4 |
| `CONSUMER_REQUEST_TIMEOUT` | Таймаут коммита оффсетов и запроса лага, по умолчанию `2s` |

Периоды, таймауты, размер очереди и число воркеров должны быть положительными.

## Реализованные ручки

| Метод | Путь | Что делает |
|---|---|---|
| `POST` | `/api/v1/trips` | Создает поездку |
| `GET` | `/api/v1/trips/{tripId}` | Возвращает поездку по `tripId` |
| `POST` | `/api/v1/trips/{tripId}/finish` | Завершает активную поездку |
| `POST` | `/api/v1/trips/{tripId}/positions` | Сохраняет координату активной поездки и возвращает `201` |
| `GET` | `/api/v1/trips/{tripId}/positions` | Возвращает все точки маршрута по `recorded_at`, затем по `id`, по возрастанию |
| `GET` | `/health` | Liveness probe: возвращает `200`, пока процесс жив, без обращения к БД |
| `GET` | `/ready` | Readiness probe: проверяет PostgreSQL и возвращает `200`, если БД доступна, иначе `503` |

Ошибки API возвращаются в формате `application/problem+json`.

### gRPC

Контракт сервиса `tripgo.trip.v1.TripService` описан в
[`contracts/proto/trip/v1/trip_service.proto`](contracts/proto/trip/v1/trip_service.proto).

| RPC | Что делает |
|---|---|
| `CreateTrip` | Создает поездку |
| `GetTrip` | Возвращает поездку по `trip_id` |
| `FinishTrip` | Завершает активную поездку |
| `AddPosition` | Сохраняет координату активной поездки |
| `ListPositions` | Возвращает точки маршрута по времени записи и идентификатору |

| Ошибка | Код gRPC |
|---|---|
| Некорректный запрос | `INVALID_ARGUMENT` |
| `ErrTripNotFound` | `NOT_FOUND` |
| `ErrTripCompleted` | `FAILED_PRECONDITION` |
| `ErrDriverBusy` | `ALREADY_EXISTS` |
| Остальные ошибки | `INTERNAL` |

Локальная проверка reflection и health:

```bash
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"service":"tripgo.trip.v1.TripService"}' \
  localhost:9091 grpc.health.v1.Health/Check
```

## Событие о завершении поездки

После успешного коммита завершения поездки сервис публикует JSON в
`trip.events.v1` с ключом `trip_id`. Заголовок `event_type` содержит
`trip.completed`, `content-type` — `application/json`. UUID в заголовке
`event_id` совпадает с UUID в теле события.

Если сервис остановится между коммитом и публикацией или брокер окажется
недоступен, событие может потеряться. При ошибке публикации сервис пишет лог
`Error` и увеличивает `tripgo.events.published{result="error"}`. Поездка
остаётся завершённой, HTTP возвращает `200`.

## Команды создания поездок

Consumer читает JSON из `trip.commands.v1` группой `trip-service`. При
публикации команды в Redpanda Console укажи `driver_id` в ключе сообщения
и добавь заголовок `content-type` со значением `application/json`.
Команды одной партиции обрабатываются последовательно. Разные партиции
обрабатываются параллельно в пределах `CONSUMER_WORKERS` и коммитят оффсеты
независимо друг от друга.

Вставка `command_id` в `processed_commands`, создание поездки и запись
истории статуса идут в одной транзакции. Повторный `command_id` получает
результат `duplicate`. Новый `command_id` для занятого водителя уходит в DLQ.

В `trip.commands.v1.dlq` попадает исходное сообщение с заголовками
`dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`,
`dlq.original_offset` и `dlq.occurred_at`. При ошибке обработки consumer
сразу отправляет команду в DLQ. Оффсет коммитится после создания поездки,
распознавания дубля или подтверждения записи в DLQ. Если Kafka не подтвердит
запись в DLQ или коммит оффсета, возможна повторная доставка.

При остановке consumer перестаёт брать новые команды и завершает начатую
обработку в пределах общего таймаута.

## Метрики gRPC и Kafka

| Метрика OpenTelemetry | Тип | Лейблы | Что показывает |
| --- | --- | --- | --- |
| `rpc.server.duration` | Гистограмма, секунды | `rpc.method`, `rpc.grpc.status_code` | Длительность входящих gRPC-запросов |
| `tripgo.grpc.requests` | Счётчик | `rpc.method`, `rpc.grpc.status_code` | Количество входящих gRPC-запросов |
| `rpc.client.duration` | Гистограмма, секунды | `rpc.method`, `rpc.grpc.status_code` | Длительность исходящих gRPC-вызовов Push Service |
| `messaging.publish.duration` | Гистограмма, секунды | `messaging.destination.name` | Время ожидания результата публикации в Kafka по топикам |
| `tripgo.events.published` | Счётчик | `event_type`, `result` | Результат публикации события. `ok` означает успех, `error` — ошибку публикации |
| `tripgo.commands.consumed` | Счётчик | `result` | Результат обработки команды. `ok` — поездка создана, `duplicate` — команда уже обработана, `dlq` — сообщение отправлено в DLQ |
| `tripgo.consumer.lag` | Gauge | — | Количество сообщений, оставшихся до конца топика по закоммиченным оффсетам группы |

gRPC передаёт W3C TraceContext через метаданные, а Kafka через заголовки
`traceparent` и `tracestate`. Если отправитель передал контекст в команде,
спан `consume` и запросы к PostgreSQL продолжают трейс отправителя.
Метрики и спаны содержат `service.version` из версии сборки или ревизии Git.
В JSON-логах `trace_id` и `span_id` заполняются из текущего спана, а для
фоновых записей вне трейса остаются пустыми.

## Опрос устаревших поездок

PostgreSQL → Сканер → Приоритетная очередь → Воркеры → Push Service

Сохранение координаты → PostgreSQL
После commit → Отмена задачи в очереди

Сканер выполняет один запрос на каждом тике `POSITION_CHECK_INTERVAL`.
Обходы выполняются последовательно. SQL выбирает активные поездки, у которых
`COALESCE(last_position_at, started_at)` старше `POSITION_STALE_AFTER`, и
сортирует их по этому времени по возрастанию. Под выборку создан частичный
индекс `trips_active_last_position_idx` для статуса `active`.

Выборка возвращает все подходящие поездки за один запрос. После рестарта
сканер снова находит их в PostgreSQL на ближайшем тике.

### Очередь и отправка

Очередь реализована на `container/heap` и вмещает до `POSITION_QUEUE_SIZE`
ожидающих задач. Первыми извлекаются поездки с самым старым временем
последней активности. `POSITION_WORKERS` воркеров создаются при старте и
обрабатывают задачи последовательно в каждой горутине.

При заполненной очереди постановка сразу возвращает результат. Если новая
задача относится к более старой поездке, она вытесняет самую свежую ожидающую
задачу. В остальных случаях новая задача получает `dropped`. Дропы и
вытеснения увеличивают `tripgo.stale_checks{result="dropped"}` и
сопровождаются логом уровня `Warn`.

Поездка учитывается в структуре дедупликации от постановки до завершения
обработки. Повторная постановка в этот период получает `duplicate`.
Доступ к состоянию очереди защищён mutex. Идентификатор отдельной задачи
позволяет отличить повторную постановку той же поездки от старой задачи.

После успешного commit сохранения координаты ожидающая задача удаляется из
очереди, а для уже выполняющейся отправки отменяется контекст. Отмены во время
SQL-выборки также учитываются при последующей постановке её результата.

Каждая задача вызывает `PushService/SendPush` по gRPC с таймаутом
`PUSH_REQUEST_TIMEOUT`. Гейтвей переиспользует одно соединение и передаёт
`PUSH_KIND_REQUEST_POSITION`, `recipient_id = driver_id` и `data.trip_id`.
Воркер логирует ошибки с gRPC-кодом. Метрика `rpc.client.duration` разбита
по методу и gRPC-коду, включая `UNAVAILABLE`, `DEADLINE_EXCEEDED` и
`RESOURCE_EXHAUSTED`.

Условием повторного опроса служит возраст координаты в БД. При отсутствии
ответа устройства обработанная поездка снова может попасть в очередь на
следующем тике. Частота повторных проверок задаётся `POSITION_CHECK_INTERVAL`.

### Метрики и трейсы

| Метрика OpenTelemetry | Имя в Prometheus | Назначение |
|---|---|---|
| `tripgo.stale_checks{result}` | `tripgo_stale_checks_total` | Результаты постановки `queued`, `duplicate`, `dropped`, `canceled`, `closed` и дропы вытесненных задач |
| `tripgo.position_requests.queue.size` | `tripgo_position_requests_queue_size` | Число ожидающих задач |
| `tripgo.position_requests.workers.active` | `tripgo_position_requests_workers_active` | Число воркеров, выполняющих отправку |
| `tripgo.position_requests{result}` | `tripgo_position_requests_total` | Результаты `success`, `error`, `timeout`, `canceled` |
| `tripgo.position_requests.duration` | `tripgo_position_requests_duration_seconds_bucket`, `_sum`, `_count` | Гистограмма длительности отправки в секундах |
| `tripgo.positions.saved` | `tripgo_positions_saved_total` | Число координат, сохранённых после commit |

Проверка сканера создаёт спан `positions.scan`. Обработка задачи создаёт
отдельный корневой спан `positions.process`, связанный со сканированием через
span link. Исходящий gRPC-вызов Push Service создаёт клиентский спан.

Для наблюдения в Grafana используются панели `Queue size`, `Active workers`,
`Position request rate by result`, `Stale check rate by result`,
`Position request duration p95` и `Positions saved per second`.
Для счётчиков скорость вычисляется через `rate(...[2m])`, для p95 используется
`histogram_quantile` по бакетам гистограммы.

При нагрузочной проверке можно создать 200 активных устаревших поездок и
добавить задержку заглушке Push Service через `POST /admin/behaviour` с телом
`{"latency_ms":500}`. Очередь должна оставаться в пределах заданной ёмкости,
число активных воркеров ограничено `POSITION_WORKERS`, а переполнение видно
по `dropped`. После проверки задержка сбрасывается телом `{"latency_ms":0}`,
тестовые поездки завершаются. Скриншот метрик пула под нагрузкой прикладывается
к описанию PR.

## Принятые решения

### Работа с БД

Подключение к PostgreSQL сделано через `pgxpool`. На старте сервис выполняет `Ping`; если БД недоступна, сервис не запускается.

SQL строится через `squirrel` с placeholders `$1`, `$2`.

Пул инструментирован через `otelpgx`: запросы, в том числе внутри транзакций,
создают дочерние спаны текущего HTTP-трейса. Histogram
`db.client.operation.duration` записывает длительность в секундах и работает
независимо от trace sampling. Атрибуты запросов включают `db.operation.name`,
`db.collection.name` для таблиц `trips` и `trip_status_history`, а при ошибке —
`error.type` (SQLSTATE для ошибок PostgreSQL). SQL-текст и параметры не
записываются в атрибуты спанов. Integration-тест пула использует временную
таблицу в отдельной сессии и не меняет данные приложения.

### Корректное завершение работы

Сервис обрабатывает `SIGINT` и `SIGTERM`. На остановку выделяется общий
контекст с таймаутом `SHUTDOWN_TIMEOUT`.

1. HTTP и gRPC параллельно прекращают принимать новые запросы и ждут завершения текущих.
   gRPC отмечает сервис как `NOT_SERVING` и вызывает `GracefulStop`.
   На ожидание gRPC выделяется до 5 секунд и максимум половина оставшегося времени.
   По истечении этого срока оставшиеся gRPC-соединения закрываются.
2. Сканер останавливается и закрывает очередь для новых задач.
3. Воркеры дорабатывают очередь в пределах оставшегося времени.
4. Закрываются простаивающие соединения HTTP-клиента Push Service, пул
   PostgreSQL и OpenTelemetry.

При исчерпании общего таймаута отменяются HTTP-запросы и отправки в Push
Service. После отмены отправок сервис переходит к освобождению
ресурсов, даже если воркеры ещё завершаются.
Активные поездки с устаревшими координатами снова попадут в выборку после
рестарта сервиса.

### Менеджер транзакций

Менеджер транзакций реализует интерфейс:

```go
type TxManager interface {
    Do(ctx context.Context, fn func(ctx context.Context) error) error
}
```

`Do` открывает транзакцию, кладёт `pgx.Tx` в `context` и вызывает callback с
новым context. Если callback возвращает ошибку или паникует, выполняется
`ROLLBACK`. Если callback завершился успешно, выполняется `COMMIT`.

Repository не принимает транзакцию аргументом. Он достаёт executor из context:
если транзакция есть, запрос выполняется через неё; если нет — через
`pgxpool.Pool`.

Вложенный `Do` переиспользует уже существующую транзакцию.

### Уровень изоляции

Для транзакций выбран `ReadCommitted`.

Этого достаточно для лабораторной, потому что конкурентные инварианты защищены
на уровне SQL-операций и ограничений БД:

- запрет двух активных поездок на одного водителя обеспечивается partial unique
  index;
- при завершении `SELECT ... FOR UPDATE` блокирует строку поездки до конца
  транзакции. Конкурентный запрос ждёт снятия блокировки и проверяет актуальный
  статус поездки.

### Запрет двух активных поездок

В БД создан partial unique index:

```sql
CREATE UNIQUE INDEX one_active_trip_per_driver
ON trips (driver_id)
WHERE status = 'active';
```

PostgreSQL гарантирует это ограничение при конкурентных запросах. Ошибка PostgreSQL `23505` преобразуется в доменную ошибку `driver_busy`, которая на HTTP слое возвращается как `409`.

### Создание поездки

Бизнес-счётчики `tripgo.trips.created` и `tripgo.trips.completed` увеличиваются
только после успешного commit соответствующей операции. Ошибки репозитория,
занятый водитель, повторное завершение и ошибки commit не увеличивают их.
Счётчики не имеют лейблов с идентификаторами поездок или пользователей.

`CreateTrip` генерирует `id` на стороне сервиса, выставляет статус `active`, `started_at = now()` и `finished_at = NULL`.

В одной транзакции выполняются `INSERT` в `trips` и `INSERT` в
`trip_status_history`.

### Завершение поездки

`FinishTrip` внутри транзакции читает поездку по `id` через `SELECT ... FOR UPDATE`.
Если поездки нет, API возвращает `404 trip_not_found`. Затем `Trip.Finish`
проверяет, что поездка активна. При повторном завершении API возвращает
`409 trip_completed`.

Для активной поездки репозиторий обновляет статус, `finished_at` и `updated_at`
через `UPDATE ... WHERE id = $1` и записывает переход в `trip_status_history`
в той же транзакции.

### Координаты и маршрут

POST координаты принимает объект `coordinates` с `latitude` и `longitude`,
а также `recorded_at`. Широта должна находиться в диапазоне от −90 до 90,
долгота от −180 до 180. Время разбирается в формате RFC 3339 и может опережать
серверное максимум на минуту. Ошибки валидации возвращают `400 invalid_request`,
отсутствующая поездка возвращает `404 trip_not_found`, завершённая поездка
возвращает `409 trip_completed`.

Сохранение выполняется через `TxManager`. Строка поездки читается с
`SELECT ... FOR UPDATE`, затем точка вставляется в `trip_positions`,
а `trips.last_position_at` обновляется выражением
`GREATEST(last_position_at, recorded_at)`. Так запоздалая координата добавляется
в маршрут, а отметка последней позиции сохраняет более свежее значение.
Блокировка строки согласует сохранение координаты с завершением поездки.

GET маршрута возвращает все точки в массиве `positions`, отсортированные по
`recorded_at`, затем по `id`. Для поездки без точек возвращается пустой массив,
для отсутствующей поездки возвращается `404 trip_not_found`.
Порядок выборки поддерживается индексом
`trip_positions_trip_recorded_idx (trip_id, recorded_at, id)`.
