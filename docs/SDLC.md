# rusthook: адаптация задания и SDLC

Документ переводит исходное техзадание в рабочую форму — **исходные данные →
цель → логика → этапы исследования/реализации → анализ примерных решений →
проверка после внедрения (коррекция/замена) → доработка алгоритма** — и показывает,
как каждый этап SDLC виден в коде и его комментариях. Уровень исполнения — Middle:
самостоятельные архитектурные решения, проверка гипотез тестами и честный список
ограничений вместо «работает на моей машине».

---

## 1. Исходные данные (вход)

### 1.1 Продуктовые требования

| # | Фича | Приоритет |
|---|------|-----------|
| 1 | `POST /events` — принять событие (JSON) | MVP |
| 2 | `POST /endpoints` — зарегистрировать webhook URL + secret | MVP |
| 3 | Delivery worker: async отправка (`reqwest`) | MVP |
| 4 | Retry, exponential backoff: 5s → 5min → 30min → 2h → 5h → 10h | MVP |
| 5 | DLQ после исчерпания retry: таблица, `GET /dlq`, `POST /dlq/:id/replay` | MVP |
| 6 | HMAC-SHA256 подпись `X-Signature: v1=...`, `X-Timestamp` | MVP |
| 7 | Idempotency key — dedup по `event_id` | MVP |
| 8 | SSE `GET /events/:id/attempts` | v1.1 |
| 9 | Rate limiting на endpoint (per-URL) | v1.1 |
| 10 | Prometheus `/metrics` | v1.1 |
| 11 | Multi-tenant: API key → изоляция | v2 |
| 12 | gRPC API (streaming status) | v2 |

### 1.2 Нефункциональные ограничения

- Стек обязателен: `tokio` + `axum` + `sqlx` (Postgres) + `reqwest`, один бинарник.
- Очередь доставки — только Postgres (`FOR UPDATE SKIP LOCKED`), без брокера.
- Деплой: один Dockerfile, `docker compose up` (app + Postgres).
- Бюджет кода: ≤ 3000 строк Rust (без тестов), ≤ 200 строк SQL.
- Тесты: integration с реальным Postgres.

### 1.3 Условия среды (фактические входные ограничения)

- Рабочий каталог на старте был пустым, репозитория не было.
- Rust-тулчейн не установлен; корень ФС заполнен на 100% (~150–277 MB свободно).
  Следствие, принятое на этапе реализации: тулчейн, GCC и тестовый Postgres
  размещены в `/tmp` (tmpfs). Это ограничение **окружения**, а не проекта:
  Dockerfile использует стандартный `rust:1-bookworm`, перенос на обычную машину
  ничего в коде не меняет (см. дефект D6 в §6).

### 1.4 Открытые вопросы, которые ТЗ оставляет на исполнителя

Сколько workers и backpressure; фиксированный или per-endpoint retry schedule;
нужен ли jitter; семантика replay (новая attempt vs новый event) и TTL DLQ;
auth (Bearer или без); SSRF-защита; лимит payload; форма SSE и метрик.
Закрыты явными решениями в §3.4 — это и есть проектная работа этапа Design.

---

## 2. Цель и критерии приёмки

**Цель:** self-hosted webhook delivery service в одном Rust-бинарнике + Postgres,
который можно поднять одной командой, прочитать за один вечер (~2k строк) и
который не теряет события при сбоях приёмника: доставляет с retry, увозит
безнадёжные в DLQ и даёт replay.

| Критерий приёмки | Проверка | Статус |
|---|---|---|
| `docker compose up` поднимает app + Postgres | `docker compose config` валиден; образ собран и smoke-проверен после аудита | ⚠️ частично, см. §9 |
| Сценарий: endpoint → event → доставка с валидной HMAC-подписью | integration test + smoke с `examples/receiver.py` | ✅ |
| Идемпотентность: повторный ключ не доставляет второй раз | integration test | ✅ |
| Retry исчерпан → DLQ → replay → доставлено | integration test (ускоренный schedule) | ✅ |
| SSE отдаёт attempt и финальный done | smoke (curl -N) | ✅ |
| `/metrics` содержит счётчики доставок | integration test + smoke | ✅ |
| `cargo test` зелёный; clippy без предупреждений | локальный прогон | ✅ |
| Бюджет строк: Rust ≤ 3000, SQL ≤ 200 | `wc -l`: 2137 (с unit-тестами), 85 | ✅ |

---

## 3. Логика решения (концепция)

### 3.1 Модель данных

```
events ──1──< deliveries >──1── endpoints     (fan-out: событие × endpoint)
                    │
                    └──1──< attempts          (журнал каждой HTTP-попытки)
                    └──0..1─< dlq             (открытая запись: не replayed)
```

Ключевое решение: между событием и доставкой существует отдельная сущность
`delivery` со своим state machine. Без неё retry/DLQ/rate-limit приходится
прикручивать к `event`, а fan-out на несколько endpoint’ов становится кашей.

### 3.2 State machine доставки

```
pending → in_flight → delivered
                      ↘ failed → retry_scheduled → in_flight → …
                                            ↘ dlq → (replay) pending
               in_flight → cancelled   (endpoint отключён / DLQ purged)
```

Инварианты: `dlq` не терминален только через replay; на delivery — не более
одной *открытой* DLQ-записи (partial unique index `WHERE replayed_at IS NULL`);
`attempt_count` монотонно растёт внутри цикла и сбрасывается только replay’ем.

### 3.3 Алгоритм доставки (один проход worker’а)

```
claim (SKIP LOCKED, due ИЛИ зависший in_flight > 5 мин)
  → endpoint активен?        нет → cancelled
  → SSRF-проверка URL        нет → failed(permanent) → DLQ
  → rate limit окна 60с      нет → retry_scheduled +1с (попытка НЕ тратится)
  → POST payload + HMAC(ts.body), заголовки X-Event-Id/X-Delivery-Id/X-Attempt
  → 2xx                      → delivered
  → retryable + есть запас   → retry_scheduled (delay из schedule × jitter)
  → retryable без запаса ИЛИ permanent → dlq(reason)
```

Семантика — **at-least-once**: падение между «приёмник принял» и «мы записали
успех» даёт повторную доставку. Это осознанный выбор (как у всех аналогов):
приёмник дедуплицирует по стабильному `X-Event-Id`.

### 3.4 Семантические решения (закрытие открытых вопросов ТЗ)

| Вопрос из ТЗ | Решение | Обоснование |
|---|---|---|
| Schedule 6 интервалов = сколько попыток? | 7 попыток (1 + 6 retry), ~~17.6 ч | Интервалы задают переходы между попытками; 6 интервалов ⇒ 7 попыток |
| Max attempts: 8 (Svix) или 5? | 7, следует из schedule выше | Не выдумывать отдельную константу поверх schedule |
| Jitter? | ±20% вокруг delay | Без jitter все воркеры долбят упавший приёмник одновременно |
| Replay: новая attempt или новый event? | Новая attempt-серия того же delivery, бюджет сброшен, история сохранена | Новый event потерял бы связь с исходной попыткой и аудит |
| DLQ TTL / purge | Авто-TTL нет; есть явный purge (entry удаляется, delivery → cancelled) | MVP: оператор решает сам; авто-удаление молча теряет данные |
| Куда fan-out без `endpoint_ids`? | Во все активные endpoints на момент отправки | Ожидаемая семантика webhook-сервиса; пустой список = все |
| Retry на 4xx? | Permanent (кроме 408/429) сразу в DLQ | `400` за 18 часов не починится; это ошибка отправителя/конфига |
| Auth в MVP? | Опциональный `API_KEY` (Bearer/X-Api-Key); без него API открыт + warn в лог | Без ключаудобно локально; с ключом — хоть какая-то граница. Полноценный multi-tenant — v2 |
| SSRF? | Да: проверка при регистрации и каждой доставке; `ALLOW_PRIVATE_ENDPOINTS=1` только для локали | Тривиальная защита от `169.254.169.254`; остаточный риск — §9 |
| SSE чем пушить? | Polling Postgres раз в 500 мс из SSE-хендлера | `LISTEN/NOTIFY` + триггер — лишняя сложность ради MVP; polling честно задокументирован |
| Rate limit где? | In-memory fixed window per endpoint, в воркере | Один процесс — допустимо; мультипроцесс потребует Redis/PG (v2) |

---

## 4. Этапы исследования и реализации

Исходный план ТЗ — 3–4 недели по вечерам. Ниже — те же этапы SDLC, сопоставленные
с фактическим выполнением: реализация прошла все этапы за одну сессию
итерациями «написал → проверил → исправил», что не отменяет структуру этапов.

| Этап SDLC | Содержание | Артефакты | План ТЗ |
|---|---|---|---|
| 1. Requirements | Адаптация ТЗ: вход (§1), критерии приёмки (§2), закрытие открытых вопросов (§3.4) | этот документ | неделя 1, начало |
| 2. Research | Анализ аналогов (§5): что заимствовать, что отвергнуть под нишу «читаемый минимум» | §5, README | неделя 1 |
| 3. Design | Модель данных, state machine, алгоритм §3.3, схема HMAC, политика retry/DLQ, SSRF-модель | `migrations/`, `domain.rs`, `security.rs` | неделя 1 |
| 4. Implementation A | Scaffolding: config/state/error, endpoints+events API, worker без retry | `api.rs`, `worker.rs`, `db.rs` | неделя 1 |
| 5. Implementation B | Retry+jitter, DLQ+replay/purge, idempotency, HMAC | `worker.rs`, `db.rs`, `security.rs` | неделя 2 |
| 6. Implementation C | SSE, metrics, rate limit, Dockerfile/compose, integration test | `api.rs`, `metrics.rs`, `Dockerfile`, `tests/` | неделя 3 |
| 7. Verification | Unit → integration (реальный PG) → smoke E2E → clippy/fmt → release build | §6, приложение A | недели 3–4 |
| 8. Correction | Дефекты D1–D5: починка компонентов, замена локальных реализаций (§6) | коммиты, комментарии `[SDLC: Verification]` | неделя 4 |
| 9. Refinement / Release | Доработка алгоритмов (§7), README, git-история по этапам (§8) | §7, README | неделя 4 |

---

## 5. Анализ примерных решений (аналоги)

| Проект | Что берём | Что отвергаем и почему |
|---|---|---|
| **Svix** (Rust, MIT) | Схема подписи `v1=<hmac(ts.body)>` + `X-Timestamp` (привычна пользователям), идею щедрого окна retry (у Svix 8 попыток/27ч → у нас 7/~~17.6 ч из заданного schedule), стабильный event id для дедупа | Масштаб: multi-tenancy, 11 SDK, org/application иерархия — это 10k+ строк и месяцы. Наша ниша — противоположная: один оператор, один сервис |
| **Hook0** (Rust, SSPL) | Акцент на DLQ как первоклассной сущности, а не логе ошибок | Двухфазный backoff и SSPL-лицензия: нам нужен простой фиксированный schedule и MIT |
| **Spooled** (Rust, Apache 2.0) | Подход «очередь в Postgres без брокера» | gRPC как основной API: REST проще для MVP и для curl-диагностики; gRPC — v2 (пункт 12 ТЗ) |
| **Convoy** (Go, ELv2) | Идею per-endpoint настроек как направление развития | Configurable retry на endpoint в MVP: лишняя поверхность конфигурации. Один schedule в конфиге процесса читаемее и тестируемее |
| **Hookdeck Outpost** (Go, Apache 2.0) | Inventory фич как чек-лист полноты (retry, DLQ, dashboard) | Redis + MQ в стеке: цель ТЗ — «один бинарник + Postgres», деплой одной командой |

**Вывод исследования:** ниша проекта — не «ещё один Svix», а читаемый минимум с
сильным DLQ. Поэтому каждая фича TЗ проверялась вопросом «можно ли выкинуть
сложность, не теряя сценарий приёмки §2»: так появились polling-SSE вместо
NOTIFY, фиксированный schedule вместо per-endpoint конфига и ручной Prometheus
text вместо клиентской библиотеки.

---

## 6. Проверка после внедрения: коррекция или замена реализации

Метод: каждый слой проверялся фактическим запуском, а не чтением кода —
unit (чистая логика) → integration (реальный Postgres + mock receiver) →
smoke E2E (бинарник + curl + `examples/receiver.py`) → clippy/fmt → release.
Дефекты фиксировались по циклу «симптом → гипотеза → минимальная коррекция →
регрессионная проверка». Итог честно: **концепция в целом не заменялась**
(архитектура §3 выдержала проверку), заменены реализации отдельных компонентов.

| ID | Где поймано | Симптом | Причина | Коррекция / замена | Регрессия |
|---|---|---|---|---|---|
| D1 | Integration | Доставка вечно `pending`, воркер молчит | Claim-SQL: в `RETURNING` ссылался на `e`/`ep`, которых не было в `FROM` (`missing FROM-clause entry`) | **Исправлен компонент** `db::claim_deliveries`: `FROM claimed c, events e, endpoints ep`, claimed тянет FK-колонки | Integration: pending → delivered |
| D2 | Компиляция тестов | `Sse<ReceiverStream>` ≠ `Sse<KeepAliveStream<…>>` | axum 0.8: `.keep_alive()` меняет тип потока | **Исправлен тип** хендлера SSE (концепция polling не тронута) | Smoke: кадры attempt/done |
| D3 | Компиляция | Нет метода `port_or_known_port` | Дрейф API крейта `url` | Замена вызова на `port_or_known_default` | Clippy/test зелёные |
| D4 | Smoke E2E на старте | `ALLOW_PRIVATE_ENDPOINTS=1` → `invalid value … not true or false`, процесс умер | `bool::from_str` не знает `1` | **Заменён парсер**: `config::env_bool` принимает 1/true/yes/on и 0/false/no/off — совместимость с compose-стилем | Повторный smoke полностью зелёный |
| D5 | Clippy | `incompatible_msrv`: `is_unique_local` стабилен с 1.84, заявлено 1.82 | Заявленный MSRV ниже фактически используемого std API | Поднят `rust-version` до 1.84 (честный MSRV вместо полифилла) | Clippy чист |
| D6 | Verification окружения | Нет `cc`; линковка через `rust-lld` даёт сегфолтящий бинарник (нет `crtbegin.o`) | Окружение без gcc, системный диск заполнен | **Заменена стратегия сборки окружения**: GCC собран из пакетов вне репозитория (локальный тулчейн). Проект не затронут: в Dockerfile стандартный `rust`-образ | C и Rust hello, затем весь билд |

---

## 7. Доработка алгоритма и реализация

После базовой реализации (этапы 4–6) алгоритм доставки доработан по итогам
проверки и анализа отказов. Каждая доработка — с обоснованием, а не «на всякий случай»:

| Доработка | Было → стало | Зачем |
|---|---|---|
| Reclaim зависших доставок | `in_flight` навсегда → claim подхватывает `in_flight` старше 5 мин | Падение воркера посреди POST не должно хоронить доставку. 5 мин ≫ timeout запроса (10 с) — ложных reclaim’ов в норме нет |
| Ограниченное чтение ответа | `resp.text()` целиком → чанками до 8 KiB, в журнал ≤1024 символов | Сломанный/враждебный приёмник не должен OOM’ить воркер бесконечным телом |
| Redirect policy | Дефолт reqwest (≤10, куда угодно) → ≤3 и стоп на заблокированный хост | Дефолт — дыра в SSRF; `Policy::none` ломает легитимные http→https редиректы |
| Rate limit без сжигания попыток | (не было) → при лимите доставка уходит в `retry_scheduled` +1 с, `attempt_count` не растёт | Лимит — не ошибка доставки; бюджет попыток должен тратиться на реальные POST’ы |
| Уникальность открытой DLQ-записи | Обычный INSERT → `ON CONFLICT … WHERE replayed_at IS NULL DO NOTHING` + partial unique index | После replay доставка может снова упасть в DLQ; индекс гарантирует «одна открытая запись», не полагаясь на дисциплину кода |
| Метрики без зависимостей | Крейт prometheus → ручная текстовая экспозиция (счётчики + гистограмма с бакетами) | −1 тяжёлая зависимость, формат тот же; видно, что именно отдаётся |

---

## 8. SDLC в комментариях и коммитах

Трассировка «этап → артефакт» поддерживается двумя механизмами:

**Комментарии в коде** (правило Middle-уровня: комментарий объясняет *почему*, а не *что*).
Теги расставлены только там, где живёт решение или вывод проверки:

| Этап | Где в коде |
|---|---|
| Design | `src/domain.rs` — политика retry/DLQ и закрытые вопросы ТЗ; `src/security.rs` — SSRF-модель |
| Verification | `src/security.rs` — остаточный риск TOCTOU; `src/worker.rs` — at-least-once и reclaim; `src/db.rs::claim_deliveries` — дефект D1 |
| Карта модулей | `src/lib.rs` — crate-level SDLC map |

**Коммиты** (история читается как этапы, каждый коммит собирается и несёт свои тесты):
`a9cec76` idea → `627d903` skeleton → `003d63b` domain → `547926d` db/state/metrics →
`8d27275` api → `ea85d9b` worker+bin (smoke) → `1423302` integration tests →
`03ad937` deploy → финальный коммит с этим документом. SDLC-аннотации в комментариях
кода появились вместе с соответствующими модулями. Дальше правило: каждая фича —
отдельный коммит с указанием этапа и способа проверки в сообщении.

---

## 9. Риски, ограничения, дальнейший план

| Риск / ограничение | Влияние | Митигация / план |
|---|---|---|
| DNS-rebinding TOCTOU: проверка резолва ≠ резолв reqwest’а | Теоретический обход SSRF | Документирован; для строгой защиты — резолв с пинингом IP (v2) или egress-proxy |
| Секреты endpoints в plaintext в БД | Утечка БД = подделка подписей | Секреты не отдаются API; шифрование at-rest — уровень деплоя, не MVP |
| Rate limiter и метрики in-memory | При >1 процессе лимиты/счётчики приблизительны | Задокументировано «один бинарник на БД»; v2 — Redis или PG-счётчики |
| SSE polling 500 мс | Задержка статуса до ~0.5 с, нагрузка на PG | Приемлемо для MVP; v2 — `LISTEN/NOTIFY` |
| `docker compose up` не был прогнан на момент аудита | Риск сюрпризов в образе | Проверены: compose-конфиг, stub-слой Dockerfile, release-сборка теми же командами. Первый запуск у пользователя — контрольная точка |

**Дальше по ТЗ (v2):** multi-tenancy (`tenant_id` по API-ключу, начиная с
миграции схемы), gRPC streaming статуса доставки поверх тех же state-переходов,
testcontainers в CI вместо зависимости от внешнего `DATABASE_URL`.

---

## Приложение A. Воспроизведение проверки

```bash
# unit + integration (integration нужен реальный Postgres):
./scripts/test.sh                                   # поднимет PG в Docker
# или, при заданном DATABASE_URL, тесты используют его (таблицы truncate-ятся)

# smoke E2E вручную:
docker compose up --build
curl localhost:8080/health
curl -X POST localhost:8080/endpoints -H 'content-type: application/json' \
  -d '{"url":"https://example.com/hook","secret":"change-me-please-123"}'
curl -X POST localhost:8080/events -H 'content-type: application/json' \
  -d '{"type":"user.created","payload":{"id":42}}'
curl -N localhost:8080/events/<event-id>/attempts   # SSE: attempt → done
```

## Приложение B. Трассировка требований → тесты

| Требование (§1.1) | Unit | Integration | Smoke |
|---|---|---|---|
| 4 schedule/jitter | `domain::tests::{schedule_matches_spec,jitter_stays_in_bounds}` | косвенно (ускоренный schedule) | — |
| 5 DLQ/replay | классификация `domain::tests::classification` | полный цикл 500→DLQ→replay→delivered, двойной replay = 409 | wrong-secret → DLQ → replay → purge |
| 6 HMAC | `security::tests::hmac_test_vector` (вектор сверен с Python) | подпись входящего запроса совпала | `receiver.py`: `signature_ok=True` |
| 7 idempotency | — | дубль: тот же id, одна доставка | — |
| 8 SSE | — | — | кадры attempt + done |
| 9 rate limit | `state::tests::rate_limiter_enforces_window` | — | — |
| 10 metrics | `metrics::tests::render_prometheus_text` | счётчик по endpoint присутствует | `webhook_delivery_total{…}` |
| SSRF (из §1.4) | `security::tests::blocked_hosts` | loopback разрешён только с флагом | — |
