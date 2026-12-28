# Сервис-прокси кеширования

Данный сервис-прокси позволяет обеспечить устойчивый микросекундный отклик при высоком потоке запросов, что в больших высоконагруженных системах с иерархическими или связанными данными предоставляет возможность значительно увеличить пропускную способность и уменьшить задержку между запросами до минимума, что всегда было и будет актуально.
В данном сервисе-прокси handler обрабатывает попадание в кэш за ~5 мкс (бенчмарк на Intel Core i7-10870H, без строки access-лога; лог добавляет ещё 2–5 мкс в зависимости от машины), а p95 по HTTP на локальном стенде — 1–2 мс (k6), что в больших высоконагруженных системах с иерархическими или связанными данными предоставляет возможность значительно увеличить пропускную способность и уменьшить задержку между запросами до минимума, что всегда было и будет актуально из-за большого количества пользователей, которые увлекаются чтением(книг, манги и т.п).

В дальнейшем данный прокси реализуется, как универсальный, для быстрой обработки данных в ваших проектах без каких либо задержек, зависаний сайтов, и долгой загрузки страниц, чтобы дать вам возможность максимально эффективно распоряжаться вашим временем, которое вы уделяете на свое любимое дело.

### План запуска и тестирования проекта:

---


## 🛠 Предварительные требования

- **Go**: версия 1.25 или выше.
- **Docker & Docker Compose & Docker daemon**: для контейнеризации и запуска полного стека.
- **k6**: (опционально) для проведения нагрузочных тестов.

  ## Установка зависимостей проекта:

  ```bash
  winget install GoLang.Go
  go mod download
  ```

  ## Установка k6:
  - **Windows**

  ```powershell
  winget install k6
  ```

  - **MacOS**

  ```bash
  brew install k6
  ```

  - **Linux**

  Универсальный(Snap)

  ```bash
  sudo snap install k6
  ```

  Debian / Ubuntu (APT)

  ```bash
  sudo gpg -k
  sudo gpg --no-default-keyring --keyring /usr/share/keyrings/k6-archive-keyring.gpg --keyserver hkp://keyserver.ubuntu.com:80 --recv-keys C5AD17C747E3415A3642D57D77C6C491D6AC1D69
  echo "deb [signed-by=/usr/share/keyrings/k6-archive-keyring.gpg] https://dl.k6.io/deb stable main" | sudo tee /etc/apt/sources.list.d/k6.list
  sudo apt-get update
  sudo apt-get install k6
  ```

# Windows (PowerShell):

## **1. Подготовка:**

- **1.1. Скачайте архив проекта.**

- **1.2. Запустите приложение Docker Desktop.**

## **2. Переход в директорию и запуск терминалов:**

- **2.1. Перейдите в папку проекта:**

```powershell
cd C:\(Путь до директории проекта)
```

- **2.2. Откройте 3 терминала PowerShell.**

- **2.3. (Опционально) Запустите контейнер RabbitMQ:**
  
```powershell
docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```
  
## **3. Запуск сервисов:**

- **3.1. Терминал 1 (Прокси-сервер):**

```powershell
$env:RABBITMQ_URL="amqp://guest:guest@localhost:5672/"  # без него используется in-memory брокер
$env:ADMIN_TOKEN="dev-admin-token"
$env:PROXY_REPLICA_ID="proxy-local"
$env:EVENT_VERSION_STATE_PATH="$PWD\data\events\state.json"
$env:EVENT_LOG_PATH="$PWD\data\events\events.log"
go run main.go
```

- **3.2. Терминал 2 (Upstream):**

```powershell
$env:DB_DSN="postgres://library_user:library_password@localhost:5432/library_db?sslmode=disable"
$env:LISTEN_ADDR=":8081"
go run .\cmd\upstream
```

Для локального запуска upstream без Docker PostgreSQL должен быть доступен на `localhost:5432`.
Проверяйте готовность отдельным endpoint, а не запросом к конкретной книге:

```powershell
curl.exe -i http://localhost:8081/health/live
curl.exe -i http://localhost:8081/health/ready
curl.exe -i http://localhost:8080/health/live
curl.exe -i http://localhost:8080/health/ready
```

## Политика кэширования

Политика задаётся через `proxy.CachePolicy` и передаётся в `NewHandlerWithPolicy`. По умолчанию кэшируются только успешные `GET`-ответы с TTL 5 минут. Запросы с `Authorization` или `Cookie`, а также ответы с `Set-Cookie`, `Cache-Control: private/no-store` и неподдерживаемым `Vary` обходят кэш и всегда идут в upstream. При явном разрешении персонализированного кэша значения `Authorization` и `Cookie` представлены в ключе только SHA-256 fingerprint, а не исходным секретом.

RabbitMQ опционален. Если `RABBITMQ_URL` не задан, прокси использует in-memory брокер: инвалидация работает только внутри текущей реплики. Если `RABBITMQ_URL` задан, но RabbitMQ недоступен в течение `RABBITMQ_CONNECT_TIMEOUT` (по умолчанию `60s`), прокси пишет предупреждение и тоже переходит на in-memory брокер; чтобы вместо этого завершаться с ошибкой, задайте `RABBITMQ_REQUIRED=true` (так настроен `docker-compose.yml`).

Endpoint `POST /internal/events/book.updated` защищён:

- `ADMIN_TOKEN` — требует заголовок `Authorization: Bearer <token>`;
- `ADMIN_LISTEN_ADDR` (например, `127.0.0.1:9091`) — endpoint обслуживается только на отдельном admin-порту, а на публичном порту отвечает `404`. Токен при этом тоже проверяется, если задан;
- если не задано ни то, ни другое, endpoint отключён (`404`).

```powershell
curl.exe -i -X POST http://localhost:8080/internal/events/book.updated -H "Authorization: Bearer dev-admin-token" -H "Content-Type: application/json" -d '{\"type\":\"book.updated\",\"book_id\":\"1\",\"version\":2}'
```

Для RabbitMQ каждая реплика использует собственную durable-очередь. Обязательная переменная `PROXY_REPLICA_ID` должна быть стабильной и уникальной для реплики; без неё RabbitMQ-брокер не запускается. Для сохранения deduplication-версий между перезапусками задайте `EVENT_VERSION_STATE_PATH` на постоянный том.

Publisher использует persistent messages и RabbitMQ publisher confirms. `EVENT_LOG_PATH` и `EVENT_VERSION_STATE_PATH` обязательны для RabbitMQ-брокера: событие перед публикацией добавляется в durable append-only event log, а обработанные `event_id` и версии сохраняются атомарно. Event log повторно проигрывается при старте consumer-а и покрывает события, опубликованные до создания очереди. Event log относится только к событиям, которые приходят в прокси через `/admin/purge` и `/internal/events/book.updated`; изменения из upstream публикуются через PostgreSQL outbox (см. ниже).

Publisher имеет отдельное AMQP-соединение и автоматически переподключает channel/connection после `NotifyClose` или ошибки подтверждения. Публикация сериализована, поэтому confirmation однозначно относится к текущему `event_id`; после переподключения событие повторяется с тем же идентификатором.

## **4. Проверка и тестирование (Терминал 3):**

- **4.1. Проверка работоспособности (Healthcheck):**

```powershell
curl.exe -i http://localhost:8080/books/1
```

- **4.2. Базовые unit-тесты и проверка на состояния гонки (Race Detector):**

```powershell
go test -v .\...
go test -count=1 ./...
```

```
$env:CGO_ENABLED="1"
go test -race ./...
```
Третья команда -race, может выдавать ошибки

- **4.3. Проверка покрытия кода (Code Coverage):**

```powershell
go test "-coverprofile=coverage.out" .\internal\...
go tool cover -html="coverage.out"
```

- **4.4. Тестирование отдельных пакетов:**

```powershell
go test -v .\internal\cache\...
go test -v .\internal\predictor\...
go test -v .\internal\proxy\...
```

- **4.5. Оценка производительности (Бенчмарки):**

```powershell
go test "-bench=." -benchmem .\...
```

- **4.6. Нагрузочное тестирование (k6):**

Скрипты берут адрес из `BASE_URL` (по умолчанию `http://localhost:8080`) и токен из `ADMIN_TOKEN` (по умолчанию `dev-admin-token`), поэтому запускаются без правок двумя способами:

```
# с хоста (прокси слушает localhost:8080)
k6 run k6\read-heavy.js
k6 run k6\burst.js
k6 run k6\invalidation-storm.js
k6 run k6\mixed.js

# внутри docker-сети (сервис k6 в профиле load, BASE_URL=http://proxy:8080)
docker compose --profile load run --rm k6 run /scripts/burst.js
```

| Скрипт | Что проверяет |
|---|---|
| `read-heavy.js` | чтение двух горячих ключей |
| `burst.js` | всплеск до 80 запросов/с |
| `invalidation-storm.js` | чтение на фоне `POST /admin/purge` |
| `mixed.js` | все эндпоинты upstream: карточки, списки, авторы, жанры, поиск, личные выдачи (`BYPASS`), `PUT /books/{id}` |

В каждом скрипте есть `thresholds` (`http_req_failed < 1%`, `p(95) < 50ms`, порог меняется через `P95_MS`), при деградации k6 завершается с ненулевым кодом. Длительность можно сократить флагами, например `k6 run --duration 10s --vus 10 k6\mixed.js`.

# Linux / macOS (Bash / Zsh):

## **1. Подготовка:**

- **1.1. Скачайте архив проекта.**

- **1.2. Запустите приложение Docker Daemon/Docker Deskstop:**

```bash
sudo systemctl start docker
```

## **2. Перейдите в папку проекта:**

```bash
cd /path/to/your/directory
```

- **3. (Опционально) Запустите контейнер RabbitMQ:**

```bash
docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```

- **3.1. Откройте 3 терминала (или вкладки / tmux).**

## **4. Запуск сервисов:**

- **4.1. Терминал 1 (Прокси-сервер):**

```bash
export RABBITMQ_URL="amqp://guest:guest@localhost:5672/"  # без него используется in-memory брокер
export ADMIN_TOKEN="dev-admin-token"
export PROXY_REPLICA_ID="proxy-local"
export EVENT_VERSION_STATE_PATH="$PWD/data/events/state.json"
export EVENT_LOG_PATH="$PWD/data/events/events.log"
go run main.go
```

- **4.2. Терминал 2 (Upstream):**

```bash
export DB_DSN="postgres://library_user:library_password@localhost:5432/library_db?sslmode=disable"
export LISTEN_ADDR=":8081"
go run ./cmd/upstream
```

Миграция `migrations/001_library_schema.sql` выполняется PostgreSQL только при
первом создании пустого volume. Изменение этого файла не применяет его к уже
существующему `pgdata`. Для чистого demo/reset запуска:

```powershell
docker compose down -v
docker compose up -d --build postgres
```

`migrations/reset_demo.sql` является разрушительным reset-скриптом и не
подключается обычным `docker compose` запуском.

Интеграционный тест PostgreSQL:

```powershell
$env:TEST_DATABASE_URL="postgres://library_user:library_password@localhost:5432/library_db?sslmode=disable"
go test .\cmd\upstream -run TestUpstreamAgainstPostgres -v
```

## **5. Проверка и тестирование (Терминал 3):**

- **5.1. Проверка работоспособности (Healthcheck):**

```bash
curl -i http://localhost:8080/books/1
```

- **5.2. Базовые unit-тесты и проверка на состояния гонки (Race Detector):**

```bash
go test -v ./...
go test -race ./...
```

- **5.3. Проверка покрытия кода (Code Coverage):**

```bash
go test -coverprofile=coverage.out ./internal/...
go tool cover -html=coverage.out
```

- **5.4. Тестирование отдельных пакетов:**

```bash
go test -v ./internal/cache/...
go test -v ./internal/predictor/...
go test -v ./internal/proxy/...
```

- **5.5. Оценка производительности (Бенчмарки):**

```bash
go test -bench=. -benchmem ./...
```

- **5.6. Нагрузочное тестирование (k6):**

Скрипты берут адрес из `BASE_URL` (по умолчанию `http://localhost:8080`) и токен из `ADMIN_TOKEN` (по умолчанию `dev-admin-token`), поэтому запускаются без правок двумя способами:

```
# с хоста (прокси слушает localhost:8080)
k6 run k6/read-heavy.js
k6 run k6/burst.js
k6 run k6/invalidation-storm.js
k6 run k6/mixed.js

# внутри docker-сети (сервис k6 в профиле load, BASE_URL=http://proxy:8080)
docker compose --profile load run --rm k6 run /scripts/burst.js
```

| Скрипт | Что проверяет |
|---|---|
| `read-heavy.js` | чтение двух горячих ключей |
| `burst.js` | всплеск до 80 запросов/с |
| `invalidation-storm.js` | чтение на фоне `POST /admin/purge` |
| `mixed.js` | все эндпоинты upstream: карточки, списки, авторы, жанры, поиск, личные выдачи (`BYPASS`), `PUT /books/{id}` |

В каждом скрипте есть `thresholds` (`http_req_failed < 1%`, `p(95) < 50ms`, порог меняется через `P95_MS`), при деградации k6 завершается с ненулевым кодом. Длительность можно сократить флагами, например `k6 run --duration 10s --vus 10 k6/mixed.js`.

# Результаты измерений

Только измеренные значения. Железо: Intel Core i7-10870H (16 потоков), Windows 10, Go 1.27.

**Внутри прокси** (`go test -run x -bench . -benchmem ./internal/...`):

| Бенчмарк | Результат |
|---|---|
| `BenchmarkServeHTTPHit/log=info` — HIT через весь handler, без access-лога | 4.8 мкс/оп, 39 аллокаций |
| `BenchmarkServeHTTPHit/log=debug` — то же с `cache_decision` | 6.2 мкс/оп |
| `BenchmarkServeHTTPMiss/log=info` — MISS с upstream на loopback | 119 мкс/оп |
| `BenchmarkLookupParallel` — `Lookup` из 16 горутин | 52 нс/оп |
| `BenchmarkAccessLog` (корневой пакет) — строка `request_finished` | +2.2 мкс к запросу (на другой машине — ~4.7 мкс) |

**Доля попаданий** (`go test -run TestTinyLFUBeatsLRU -v ./internal/cache`, кэш 1000 ключей):

| Нагрузка | LRU | TinyLFU |
|---|---|---|
| Zipf, 50 000 ключей, s=1.1 | 0.692 | 0.728 |
| 800 горячих ключей + 50% одноразовых (scan) | 0.260 | 0.457 |

HIT вместе с access-логом здесь — около 7 мкс; на другой машине получилось 12 мкс. Сравнивайте цифры только на одном железе.

Тест падает, если TinyLFU не обгоняет LRU (на 0.02 для Zipf и на 0.10 для scan).

**По HTTP** (k6 с хоста, 10 VU, 8 с, прокси и upstream-заглушка на той же машине, без PostgreSQL):

| Скрипт | median | p95 | ошибки |
|---|---|---|---|
| `read-heavy.js` | 0.52 мс | 1.63 мс | 0% |
| `mixed.js` | 0.58 мс | 2.29 мс | 0% |

**Docker-стенд с PostgreSQL** (Docker Desktop на том же ноутбуке, `k6/prefetch-chain.js`, 2000 книг, 40 цепочек/с, замер 2 минуты после 30 с прогрева, `CACHE_MAX_TTL=20s`).

Предзагрузка, `bench/prefetch-ab.ps1`, медиана по 3 прогонам на каждый режим.

> Таблицы ниже сняты прежней версией `k6/prefetch-chain.js`: hit ratio без STALE, запросы к upstream только клиентские и от предзагрузки, без фоновых обновлений (`kind="revalidate"`, на стенде около 11 rps). Новая версия скрипта печатает обе величины иначе, поэтому её числа с этими таблицами напрямую не сравнимы: для сравнения смотрите `hit_ratio_without_stale` и `upstream_client + upstream_prefetch` из JSON прогона.

| | `PREFETCH_ENABLED=false` | `true` |
|---|---|---|
| авторы p50 / p95 / p99 | 1.06 / 2.09 / 2.60 мс | 0.68 / 1.63 / 2.17 мс |
| карточка p95 | 2.40 мс | 2.52 мс |
| все запросы p95 | 2.27 мс | 2.29 мс |
| hit ratio (сервер) | 41.1% | 59.3% |
| запросы к upstream | 40.5 rps | 40.6 rps, из них 12.3 от предзагрузки |
| бесполезные предзагрузки | — | 0% |

Предзагрузка снижает p95 второго запроса цепочки на 22% (p50 на 36%) и не добавляет нагрузки на upstream: предзагруженные запросы заменяют клиентские промахи, а не добавляются к ним. Карточку и общий p95 она почти не меняет, как и ожидалось. В абсолютных числах выигрыш около 0.4 мс, потому что upstream и PostgreSQL на той же машине. С реальным upstream выигрыш будет примерно равен его задержке.

Одна и две реплики: со случайным выбором реплики и через балансировщик по ключу (перед каждым прогоном реплики пересоздаются):

| | 1 реплика | 2 реплики, случайно | 2 реплики через `balancer` |
|---|---|---|---|
| hit ratio (сервер) | 58.9% | 35.3% | 59.6% |
| запросы к upstream | 40.2 rps | 59.3 rps | 40.2 rps |
| бесполезные предзагрузки | 0% | 38.1% | 0% |
| авторы p50 / p95 | 0.89 / 1.67 мс | 1.04 / 1.64 мс | 1.06 / 2.09 мс |

На двух репликах hit ratio падает на 23.6 п.п., а RPS к upstream растёт на 47%. Оба значения выше порогов из раздела «Несколько реплик», поэтому для нескольких реплик нужна балансировка по ключу. Бесполезные предзагрузки появляются по той же причине: карточка и авторы попадают на разные реплики. Через балансировщик по ключу (`docker/nginx/nginx.conf`) две реплики дают те же hit ratio, нагрузку на upstream и долю бесполезных предзагрузок, что и одна. Цена — лишний сетевой hop через nginx: на Docker Desktop это около 0.2–0.4 мс к p95 и p50.

# Конфигурация прокси

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `UPSTREAM_URL`, `LISTEN_ADDR` | `http://localhost:8081`, `:8080` | адреса |
| `CACHE_CAPACITY`, `CACHE_MAX_BYTES` | `10000`, `268435456` | размер кэша |
| `CACHE_TTL` | `5m` | свежесть ответа без `max-age`/`Expires` |
| `CACHE_MAX_TTL` | без ограничения | потолок свежести, в том числе для `max-age` upstream |
| `CACHE_REFRESH_AHEAD` | `0` (выключено) | доля TTL от 0 до 0.5: при HIT в последней доле свежести горячая запись обновляется в фоне |
| `CACHE_REFRESH_MIN_HITS` | `3` | минимальная частота ключа по TinyLFU для refresh-ahead |
| `CACHE_REFRESH_RPS` | `10` | бюджет фоновых обновлений refresh-ahead к upstream, отдельный от `PREFETCH_RPS`; `0` — без ограничения |
| `CACHE_STALE_WHILE_REVALIDATE`, `CACHE_STALE_IF_ERROR` | `10s`, `5m` | окна отдачи устаревшей записи, если upstream не задал свои |
| `ROUTES_CONFIG` | — | YAML с тегами по маршрутам, пример в `routes.example.yaml` |
| `ADMIN_TOKEN`, `ADMIN_LISTEN_ADDR` | — | доступ к `/admin/purge` и `/internal/events/book.updated` |
| `PREFETCH_ENABLED` | `false` | включает prefetch по цепи Маркова |
| `PREFETCH_MODE` | пусто | явный режим `off`, `on` или экспериментальный `adaptive`. При пустом значении используется `PREFETCH_ENABLED` |
| `PREFETCH_METRICS` | `true` | при включённой предзагрузке учитывает первое клиентское чтение сохранённой версии |
| `PREFETCH_SHADOW` | `false` | записывает рекомендации регулятора по парам шаблонов при включённых предзагрузке и учёте A1 |
| `PREFETCH_RPS`, `PREFETCH_TIMEOUT`, `PREFETCH_WORKERS` | `20`, `1s`, `4` | бюджет prefetch-запросов к upstream |
| `LOG_LEVEL` | `info` | `debug` добавляет строку `cache_decision` с ключом |
| `LOG_HIT_SAMPLE` | `1` | логировать каждый N-й HIT |

Некорректное значение (например, `CACHE_CAPACITY=abc`) — ошибка запуска, а не молчаливое значение по умолчанию. Логи — JSON (`log/slog`), одна строка `request_finished` на запрос с полями `status`, `cache_status`, `reason`, `duration`.

## Инвалидация для любого API

Прокси ничего не знает о книгах. Теги ответа берутся из двух источников:

- маршруты из `ROUTES_CONFIG`: `{match: /orders/{id}, tags: ["order:{id}"]}`; `{query.name}` подставляет параметр запроса;
- заголовки upstream: `Surrogate-Key` (через пробел), `Cache-Tag` и `X-Cache-Depends-On` (через запятую).

Подходит любой префикс; тег — до 256 символов из букв, цифр и `:_-./@+=`, не больше 64 тегов на ответ.

Сброс по тегам или ключам кэша, с рассылкой по всем репликам через RabbitMQ:

```bash
curl -X POST http://localhost:8080/admin/purge -H "Authorization: Bearer dev-admin-token" \
  -d '{"tags": ["order:42", "list:orders"], "version": 2}'
```

Старый `POST /internal/events/book.updated` с `{"type":"book.updated","book_id":"1"}` работает как алиас и сбрасывает тег `book:1`.

## Prefetch

С `PREFETCH_ENABLED=true` прокси запоминает переходы между страницами (по `Referer` или `X-Prev-Route-Key`) и после запроса A заранее загружает вероятный следующий маршрут B. Prefetch идёт тем же путём, что обычный промах (singleflight, политика кэша, учёт инвалидаций), только для анонимных `GET` (без `Authorization` и `Cookie`), в рамках `PREFETCH_RPS` и приостанавливается на 5 с после ошибки upstream. Первый запрос к B после этого получает `X-Cache-Status: PREFETCH`.

Если задан `ROUTES_CONFIG`, переходы дополнительно обобщаются до шаблонов маршрутов: `/books/42 → /books/42/authors` запоминается и как `/books/{id} → /books/{id}/authors`. Тогда на запрос `/books/43` прокси предзагрузит `/books/43/authors`, даже если книгу 43 ещё никто не открывал. Обобщается только переход, у которого все плейсхолдеры следующего маршрута есть у предыдущего с теми же значениями: `/books/42 → /genres/3` остаётся конкретным. Конкретный предиктор важнее: шаблонный спрашивается, только если у конкретного нет кандидата с вероятностью от 0.7. Порог, тренд и `PREFETCH_RPS` действуют на шаблонные предзагрузки так же, как на конкретные.

Метрики: `proxy_prefetch_executed_total`, `proxy_prefetch_failed_total`, `proxy_cache_prefetch_hits_total` (первые попадания в предзагруженные записи, в `proxy_cache_hits_total` не входят) и `proxy_upstream_requests_total{kind="client|prefetch|revalidate"}`.

#### Польза предзагрузки (A1)

При `PREFETCH_ENABLED=true` и `PREFETCH_METRICS=true` каждая фактически сохранённая
предзагрузкой версия получает отдельный номер внутри кэша. Новая запись по тому же
ключу начинает собственную историю даже при одинаковом номере версии upstream.
Присоединение к клиентскому запросу через singleflight не создаёт наблюдения.
При purge во время загрузки отклонённая запись также не попадает в когорту.

| Метрика | Смысл |
|---|---|
| `proxy_prefetch_observations_total{route}` | Число сохранённых версий |
| `proxy_prefetch_pending{route}` | Сколько версий ещё ожидают первого чтения |
| `proxy_prefetch_outcomes_total{route,outcome}` | Единственный итог версии — `used`, `expired`, `evicted`, `invalidated` или `unknown` |
| `proxy_prefetch_attempts_total{route,reason}` | Отдельные события попыток — `error`, `canceled`, `skipped`, `not_stored`, `collapsed`, `queue_duplicate`, `queue_dropped`, `unknown` |

Только первое чтение свежей версии клиентом даёт `used`. Проверки наличия,
инвалидация и фоновые запросы не расходуют первое чтение. В момент окончания
свежести непрочитанная версия получает `expired`, даже если её ещё можно выдать
как STALE. Вытеснение по лимиту даёт `evicted`, удаление при purge — `invalidated`.
Замена непрочитанной версии, остановка, отсутствие данных о жизненном цикле
и превышение лимитов учёта дают `unknown`. Пределы на процесс — 4096 ожидающих
версий и пять минут на версию. В метку route попадает только шаблон из первых
64 правил ROUTES_CONFIG либо `other`. Значения параметров и заголовки не экспортируются.

Для фиксированной когорты после завершения операций число наблюдений равно сумме
всех исходов и ожидающих. События попыток считаются отдельно. В произвольном окне
исход может относиться к записи, созданной до начала окна. Прежние счётчики,
сигнал PREFETCH и обучение прогноза сохраняют прежний смысл. Для отката
установите `PREFETCH_METRICS=false` и перезапустите прокси.

#### Регулятор в режиме наблюдения (A2)

Для локального стенда с загруженными правилами `ROUTES_CONFIG` включите наблюдение
и пересоберите прокси. В PowerShell это можно сделать так

```powershell
$env:PREFETCH_ENABLED = "true"
$env:PREFETCH_METRICS = "true"
$env:PREFETCH_SHADOW = "true"
docker compose up -d --build --no-deps --wait proxy
```

Регулятор получает кандидатов действующего прогноза после проверки бюджета,
наличия записи и загрязнения кэша. Он не меняет очередь, лимиты или запросы
к upstream. Для оценки нужны оба настроенных шаблона, например
`/books/{id}` → `/books/{id}/authors`. Если хотя бы один шаблон неизвестен
или попал в группу `other` A1, действует прежняя политика без рекомендаций.

Для каждой пары хранятся последние 100 завершённых наблюдений A1.
Доля пользы равна `used / (used + expired + evicted)`. Исходы `invalidated`
и `unknown` занимают место в окне и видны отдельно, но не входят в знаменатель.
Ожидающие версии и попытки без сохранения в окно не входят.

- При знаменателе меньше 20 рекомендация `keep` оставляет текущее решение исполнителя.
- Ниже 30% регулятор предлагает сократить предзагрузку (`reduce`), выше 60%
  возвращается из сокращённого режима (`restore`). На границах и между ними
  сохраняется предыдущее состояние.
- После минуты без новых учитываемых исходов в сокращённом режиме допускается
  рекомендация `probe` максимум раз в минуту на пару. Она помечает уже разрешённого
  кандидата и не создаёт дополнительный запрос.

На процесс отведено 256 пар. Состояние забывается через 15 минут без завершённых
наблюдений, считая от первого кандидата, если исходов ещё не было. Проверка
выполняется при следующем событии пары и раз в минуту. При сбросе исчезают
и серии метрик этой пары. Фоновая обработка использует очередь на 1024 события.
При переполнении теряются данные наблюдения, клиентский запрос не ждёт.

| Метрика Prometheus | Значение |
|---|---|
| `proxy_prefetch_shadow_window{from,to,outcome}` | Число версий каждого исхода в текущем окне |
| `proxy_prefetch_shadow_use_ratio{from,to}` | Доля пользы от 0 до 1, отсутствует при нулевом знаменателе |
| `proxy_prefetch_shadow_recommendations_total{from,to,action}` | Число рекомендаций по типам с момента создания состояния |
| `proxy_prefetch_shadow_dropped_total{reason}` | Потери из-за заполнения очереди (`queue`) или лимита пар (`pairs`) |

Для отката установите `PREFETCH_SHADOW=false` и пересоздайте прокси.
Предзагрузка и учёт A1 сохранят свои настройки.

#### Управляемая предзагрузка (A3)

Если `PREFETCH_MODE` отсутствует или пуст, выбор остаётся за `PREFETCH_ENABLED`
(по умолчанию false в бинарном файле и true в Compose). Явный режим имеет приоритет
над корректным значением старого флага, в том числе `adaptive` включает предзагрузку
при `PREFETCH_ENABLED=false`. Для гарантированного отключения укажите `off`.
Неизвестный режим и некорректные булевы значения вызывают ошибку запуска.
Режим `on` сохраняет прежний алгоритм и допускает наблюдение A2.

Для `adaptive` обязательны `PREFETCH_METRICS=true` и `PREFETCH_SHADOW=false`.
При конфликте прокси останавливается на проверке конфигурации. Без известных шаблонов
или при недостатке данных применяется обычная политика `on`. На основе окна A2
регулятор перед очередью пропускает только каждого двадцатого подходящего кандидата
подавленной пары. Проверки анонимного GET, кэша, singleflight, паузы после ошибок,
лимит RPS и число воркеров сохраняются. Проба тоже может быть отклонена.
Когда доля пользы превышает 60% или состояние забыто, ограничение снимается.

На `/metrics` счётчик `proxy_prefetch_adaptive_total{action}` показывает
`reduce`, `probe` и `restore`. Пробы считаются до проверки бюджета.
`proxy_prefetch_refused_total{reason}` различает `low_use`, `policy`, `cached`,
`pollution`, `pause` и `budget`. Отказы очереди и результаты загрузки доступны
в метриках A1. Окно и доля пользы имеют те же имена, что в A2.

```powershell
$env:PREFETCH_MODE = "adaptive"
$env:PREFETCH_METRICS = "true"
$env:PREFETCH_SHADOW = "false"
docker compose up -d --build --no-deps --wait proxy

# Откат на прежнюю политику on
$env:PREFETCH_MODE = "on"
docker compose up -d --no-deps --wait proxy
```

Для сравнения в B2 задайте `MODES=off,on,adaptive`. Прежние оболочки A/B
явно устанавливают off и on для своих запусков. См. [результаты A3](bench/A3.md).

## Обновление горячих записей до истечения (refresh-ahead)

С `CACHE_REFRESH_AHEAD=0.1` прокси при HIT проверяет, сколько записи осталось жить. Если меньше 10% её TTL и частота ключа по TinyLFU не ниже `CACHE_REFRESH_MIN_HITS`, запись обновляется в фоне тем же путём, что и в окне stale-while-revalidate (singleflight, учёт инвалидаций). Клиент сразу получает HIT, а популярная запись не истекает. У фоновых обновлений свой бюджет `CACHE_REFRESH_RPS`, чтобы они не отнимали запросы у предзагрузки: на стенде она и так упирается в `PREFETCH_RPS`. После ошибки upstream обновления приостанавливаются вместе с предзагрузкой, поэтому массовое истечение не превращается в шторм запросов. При коротком TTL (как `CACHE_MAX_TTL=20s` на стенде) refresh-ahead почти ничего не даёт: популярные ключи и так покрывает окно stale-while-revalidate. Он нужен при длинном TTL, когда запись успевает выпасть из этого окна. Запросы к upstream идут как `proxy_upstream_requests_total{kind="revalidate"}`, число запущенных обновлений — `proxy_cache_refresh_ahead_total`. По умолчанию выключено.

## Несколько реплик

Каждая реплика держит свой кэш в памяти; после перезапуска он пуст. Согласованность не страдает (purge доходит до всех реплик), но при N репликах upstream получает до N промахов на ключ. Балансировка по ключу и общий кэш (Redis) — условные шаги, и критерий их включения выбран заранее.

**Замер.** Один и тот же `k6/prefetch-chain.js` с одинаковыми `RATE` и `BOOKS` на одной и на двух репликах (`proxy` на `8080`, `proxy-2` на `8082`). Запрос уходит на случайную реплику, то есть балансировщик без привязки к ключу:

```powershell
k6 run -e PROXY_URLS=http://localhost:8080 k6\prefetch-chain.js
k6 run -e PROXY_URLS=http://localhost:8080,http://localhost:8082 k6\prefetch-chain.js
```

Сравниваются `server hit ratio` и `upstream rps` из итогов k6 (сумма по всем репликам).

**Критерий.**

1. Если на N репликах RPS к upstream вырос на **30% и больше** или hit ratio упал на **10 п.п. и больше** относительно одной реплики, включаем балансировку по ключу на ingress. Тогда каждый ресурс живёт на одной реплике, и кэш снова работает как один.

2. Redis (общий L2) рассматриваем только если после балансировки по ключу остаётся одна из проблем: падение реплики уводит её долю ключей в upstream сильнее допустимого, или общий кэш нужен сервисам вне прокси. Redis добавляет сетевой hop на каждый HIT (сотни микросекунд против единиц микросекунд in-memory), поэтому без такой причины он ухудшает основной показатель прокси. Хранилище спрятано за интерфейсом `cache.Store` (`internal/cache/cache.go`), так что L2 добавляется без изменений в handler.
3. Если ни один порог не превышен, оставляем как есть.

**Результат замера** (см. «Результаты измерений»): на двух репликах hit ratio −23.6 п.п., RPS к upstream +47%. Оба порога превышены, поэтому балансировка по ключу добавлена в стенд. Через неё две реплики снова работают как одна: hit ratio 59.6% против 58.9% у одной реплики, RPS к upstream 40.2 против 40.2. Redis по пункту 2 не нужен.

### Балансировщик по ключу

Сервис `balancer` (nginx, порт `8090`, конфиг `docker/nginx/nginx.conf`) стоит перед `proxy` и `proxy-2` и выбирает реплику через `hash ... consistent`. Ключ — первые два сегмента пути: `/books/42` и `/books/42/authors` дают один ключ `/books/42`. Хэш по полному `$request_uri` здесь не подходит: карточка и авторы попали бы на разные реплики, и предзагрузка перестала бы работать, потому что переход «карточка → авторы» предиктор видел бы на одной реплике, а карточку обслуживала бы другая. При падении реплики nginx отправляет запрос на следующую по кольцу (`proxy_next_upstream`), и её ключи временно идут в upstream мимо кэша.

Замер через балансировщик. Запросы идут на `8090`, а метрики снимаются с каждой реплики напрямую (`METRICS_URLS`):

```powershell
docker compose up -d --force-recreate --no-deps --wait proxy proxy-2 balancer
k6 run -e PROXY_URLS=http://localhost:8090 -e METRICS_URLS=http://localhost:8080,http://localhost:8082 k6\prefetch-chain.js
```

## Обновление книг и инвалидация (transactional outbox)

`PUT /books/{id}` в upstream принимает частичное обновление (`title`, `isbn`, `publication_year`, `is_rare`, `has_ebook`, `genre_id`) и в одной транзакции:

1. обновляет строку в `books` и увеличивает `version`;
2. пишет в `invalidation_outbox` строку `(event_id, tags, version)`: тег `book:<id>` с новой версией, а если сменился жанр, ещё `list:books` без версии.

Фоновый relay в upstream читает outbox (`FOR UPDATE SKIP LOCKED`, по порядку `id`), публикует событие `invalidate` в RabbitMQ с publisher confirm и удаляет строку только после подтверждения. Если RabbitMQ недоступен или процесс упал между коммитом и отправкой, строка остаётся в таблице и уйдёт после восстановления: инвалидация задерживается, но не теряется. При ошибке у строки растут `attempts` и записывается `last_error`, relay останавливается на первой неудачной строке (порядок сохраняется) и повторяет попытку с экспоненциальной паузой до 30 с. Сразу после коммита relay будится напрямую; `OUTBOX_POLL_INTERVAL` (по умолчанию `1s`) нужен как запасной опрос, например для строк, записанных другой репликой upstream. Без `RABBITMQ_URL` upstream работает, но строки копятся в outbox.

Доставка at-least-once. Повтор после падения приходит с тем же `event_id`, и прокси его отбрасывает. GET-ответы карточки несут `X-Upstream-Book-Version`, прокси хранит версию вместе с записью кэша, поэтому:

- запоздавшее событие со старой версией не удаляет более новую запись;
- ответ, прочитанный до коммита и пришедший в прокси уже после события о новой версии, не кладётся в кэш (`X-Cache-Status: BYPASS`, `X-Cache-Reason: INVALIDATED`).

Схема лежит в `migrations/002_book_versions_outbox.sql`, upstream применяет её при старте. Если на volume `pgdata` осталась таблица `invalidation_outbox` из ранней версии (с колонкой `book_id`), пересоздайте базу: `docker compose down -v`.

```powershell
curl.exe -X PUT http://localhost:8080/books/1 -H "Content-Type: application/json" -d '{\"title\":\"Новое название\"}'
# outbox должен быть пустым, если RabbitMQ доступен
docker compose exec postgres psql -U library_user -d library_db -c "SELECT id, tags, version, attempts, last_error FROM invalidation_outbox"
```

## Согласованность кэша

Прокси даёт eventual consistency, строгой согласованности нет.

- **Обычное окно** — от коммита `PUT` до удаления записи на каждой реплике: публикация из outbox, доставка через RabbitMQ, обработка consumer-ом. На локальном стенде это миллисекунды. Если relay не получил сигнал после коммита, добавляется до `OUTBOX_POLL_INTERVAL`.
- **Худший случай** — пока RabbitMQ, relay или consumer реплики недоступны, запись живёт до конца своей свежести и окон устаревания: TTL (`Cache-Control: max-age` ответа или `CACHE_TTL`, не больше `CACHE_MAX_TTL`, если он задан) плюс `stale-while-revalidate` (`CACHE_STALE_WHILE_REVALIDATE`, по умолчанию 10 с), а при ошибках upstream — до `stale-if-error` (`CACHE_STALE_IF_ERROR`, по умолчанию 5 минут).
- **Read-your-writes не гарантируется.** Клиент, получивший `200` на `PUT`, следующим `GET` может прочитать старую версию: событие ещё в пути или запрос попал на другую реплику. Свежая версия есть в теле ответа `PUT`; можно также отправить `GET` с `Cache-Control: no-cache`.

Версии тегов, которые уже видела реплика, хранятся в `EVENT_VERSION_STATE_PATH` и переживают перезапуск. Поэтому сброс базы без сброса этого состояния ломает инвалидацию: версии книг начинаются заново, а прокси считает их старыми. То же случится, если вручную отправить событие с версией больше настоящей (например, `"version": 2` для книги 1 через `/internal/events/book.updated` или `/admin/purge`). Для ручных и нагрузочных purge не указывайте `version`: `k6/invalidation-storm.js` поэтому шлёт purge без версии. После сброса базы удаляйте и состояние событий: `docker compose down -v` или `data/events/` при локальном запуске.

## Замер предзагрузки (A/B)

Сценарий `k6/prefetch-chain.js`: карточка `GET /books/{id}`, пауза `THINK_MS`, затем авторы `GET /books/{id}/authors` с `Referer` на карточку. Переход предсказуем, и при `PREFETCH_ENABLED=true` прокси загружает авторов, пока клиент «думает». При `false` предиктор продолжает учиться, но ничего не загружает, так что режимы различаются только предзагрузкой.

Методика:

- одинаковая нагрузка в обоих режимах (`constant-arrival-rate`, цепочек в секунду);
- прогрев (`WARMUP`) в метрики не входит;
- перед каждым прогоном прокси пересоздаётся, порядок режимов чередуется;
- итог — медиана по нескольким прогонам.

Меряются p50/p95/p99 отдельно для карточки и для авторов, hit ratio, RPS к upstream (все запросы по `proxy_upstream_requests_total{kind}`: клиентские, от предзагрузки и фоновые обновления). Для совместимости k6 сохраняет прежнюю оценку `useless_prefetch_share` по `proxy_cache_prefetch_hits_total` и `proxy_prefetch_executed_total`. Она не различает ещё ожидающие и завершённые версии. Для анализа по версиям используйте метрики A1.

Hit ratio — доля ответов из памяти: `(HIT + PREFETCH + STALE) / (HIT + PREFETCH + STALE + MISS + BYPASS)`. STALE входит в попадания: в окне stale-while-revalidate клиент получает запись сразу, а обновление идёт в фоне. Клиентский hit ratio в k6 считается так же, по `X-Cache-Status`. Скрипт печатает долю STALE и hit ratio по старой формуле без STALE, чтобы было видно, сколько дал учёт, а сколько настоящие изменения.

Сценарий берёт книги 1001 и дальше, их добавляет `migrations/bench_seed.sql`. Upstream отдаёт карточки и авторов с `max-age=300`, поэтому скрипт ограничивает свежесть `CACHE_MAX_TTL=20s`, иначе за прогон записи не успевают истечь и предзагрузке нечего ускорять:

```powershell
docker compose up -d --build --wait postgres rabbitmq upstream proxy
Get-Content migrations\bench_seed.sql | docker compose exec -T postgres psql -U library_user -d library_db
.\bench\prefetch-ab.ps1 -Runs 3 -Duration 2m      # Linux/macOS: ./bench/prefetch-ab.sh
```

PowerShell печатает таблицу медиан, Bash показывает итог k6 каждого прогона. Оба сохраняют JSON в `bench/results/` под прежними именами `prefetch-false-run1.json` (off) и `prefetch-true-run1.json` (on). Повторный запуск перезаписывает одноимённые файлы. Смотрите в первую очередь на `authors p95`, то есть на второй запрос цепочки.

### Проверка регрессий (R1)

[Инструкция R1](bench/R1.md) описывает калибровку на двух сборках одного SHA
и локальное сравнение ревизий в одинаковом режиме. Перед сбором серий задайте
`BENCH_ENV` для идентификации стенда. Отчёты Markdown и JSON остаются локальными.

### Парный отчёт (B2)

На подготовленном стенде с загруженными книгами выполните `node bench/paired.mjs run`.
Команда сохраняет отдельный каталог серии, исходные JSON и локальный отчёт
с медианой и диапазоном изменений внутри пар. Подробности и повторная обработка
старых файлов описаны в [спецификации B2](bench/B2.md).

### Воспроизводимая нагрузка (B1)

По умолчанию оба скрипта выполняют по 3 прогона на режим, 2000 книг, `SKEW=2`, 40 цепочек/с, пауза 150 мс, прогрев 30 с, замер 2 мин, TTL 20 с. Каждая итерация отправляет два GET. Профиль и seed не меняют частоту или набор карточек.

- `predictable` (по умолчанию) запрашивает авторов той же книги.
- `random` независимо выбирает вторую книгу с тем же распределением. Совпадения допустимы.
- `switch` после предсказуемого прогрева делит плановые итерации замера на трети — предсказуемая, случайная, предсказуемая. Для равных частей выбирайте число цепочек, кратное трём. При пропусках границы по времени могут сместиться.

Seed — целое от 0 до 4294967295, по умолчанию 1. Пара ID и индексы реплик зависят от seed и номера итерации внутри фазы. Порядок прихода параллельных запросов может различаться. Обе оболочки настраивают задержку GET книг в демонстрационном upstream через `BENCH_DELAY_MS` (0 или 50 мс). При 50 мс они пересобирают upstream. Настройка действует до следующего пересоздания сервиса.

```powershell
# После подготовки стенда и книг из предыдущего примера
.\bench\prefetch-ab.ps1 -Runs 1 -Warmup 3s -Duration 9s -Profile switch -Seed 42 -DelayMs 50
# Эквивалент для Bash
# RUNS=1 WARMUP=3s DURATION=9s PROFILE=switch SEED=42 DELAY_MS=50 bash bench/prefetch-ab.sh

# Проверка без Docker на loopback с Node.js и k6
node --test bench/prefetch-chain.test.mjs
```

После прогрева k6 выделяет до `THINK_MS + 3000` мс на окончание цепочек, ждёт 3 с для обновления счётчиков, затем снимает начальные метрики в отдельном окне. После замера k6 завершает начатые цепочки и ждёт ещё 3 с перед итоговым снимком. Это ограниченное ожидание не гарантирует завершения всех фоновых задач.

В JSON `rate` задаёт цепочки/с, `requests` и `errors` считают HTTP-запросы и ошибки k6 только в замере, `actual_rps = requests / duration_s`. `dropped_iterations` относится к замеру, `warmup_dropped_iterations` к прогреву. Пропуски помечают прогон `incomplete: true`. `proxies` считает адреса метрик. При прямом запуске k6 укажите `RESULT_FILE` для записи JSON и передайте `SHA`, `MODE`, `DELAY_MS` для описания уже настроенного стенда. Без них локально используются `null`, `unknown`, 0. Оболочки записывают SHA HEAD без учёта незакоммиченных правок.

Тот же A/B-замер раз в неделю, при каждом релизе и по кнопке запускает  `.github/workflows/bench.yml`: один прогон на режим, прогрев 20 с, замер 1 минута. Итог дописывается в `history.json` в ветке `bench-data`, по нему сайт строит графики. Раннеры GitHub шумные, поэтому смотрите на тренд, а не на отдельный запуск, и не сравнивайте эти числа с таблицами выше.

# Покрытие и CI

GitHub Actions (`.github/workflows/ci.yml`) запускает `go vet`, `gofmt`, `go test -race` сначала без внешних сервисов, затем с RabbitMQ и PostgreSQL. Минимальное покрытие по пакетам задано в `.github/coverage-unit.txt` и `.github/coverage-integration.txt`; если покрытие падает ниже порога, CI падает. Отчёты (`coverage-*.out`, `.html`) публикуются как артефакт сборки и в репозитории не хранятся. Проверить локально:

```bash
go test -coverprofile=coverage.out ./...
sh scripts/check-coverage.sh coverage.out .github/coverage-unit.txt
```

Демо-каталог расширяется генератором: `go run ./cmd/gendata -books 1000` (первые 5 книг сохраняются).
