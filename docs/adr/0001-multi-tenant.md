# ADR 0001: Multi-Tenant Architecture (Мультиарендность)

**Статус:** Accepted  
**Дата:** 2026-12-16  
**Автор:** Research Spike (Day 9)

---

## 1. Контекст

На данный момент архитектура **single-tenant**:
- Один глобальный `API_KEY` в `config.rs` (или открытый API без ключа).
- Таблицы `endpoints`, `events`, `deliveries`, `attempts`, `dlq` не содержат `tenant_id`.
- Rate limiter (`state.rs::RateLimiter`) и метрики держат счётчики по `endpoint_id` — общие для всего процесса.
- DLQ общая, воркер `claim_deliveries` забирает доставки без учёта арендатора.

Это работает для одного оператора, но блокирует продакшн-использование множеством команд/клиентов.

---

## 2. Предлагаемая схема данных

| Изменение | Детали |
|---|---|
| `tenants` | `id UUID PK, api_key_hash TEXT NOT NULL, created_at TIMESTAMPTZ DEFAULT now()` |
| `endpoints` | `ADD COLUMN tenant_id UUID REFERENCES tenants(id)` (nullable) |
| `events` | `ADD COLUMN tenant_id UUID REFERENCES tenants(id)` (nullable) |
| Миграция | `UPDATE … SET tenant_id = '00000000-0000-0000-0000-000000000000' WHERE tenant_id IS NULL` — «default tenant» для обратной совместимости |
| Индексы | `(tenant_id, status)` на `deliveries` вместо текущего `deliveries_due_idx`; аналогично на `dlq` |
| API-ключ | Хранится как `argon2id` хэш в `tenants.api_key_hash`; middleware ищет tenant по хэшу, кладёт `tenant_id` в `extensions` запроса |

---

## 3. Проникновение в запросы

| Функция / эндпоинт | Изменение SQL |
|---|---|
| `claim_deliveries` | `WHERE (tenant_id = $1 OR tenant_id IS NOT DISTINCT FROM $1) AND …` + `tenant_id` в `RETURNING` |
| `list_endpoints` | `WHERE tenant_id = $1` |
| `list_events` | `WHERE tenant_id = $1` |
| `list_dlq` | `WHERE tenant_id = $1` (join через `deliveries`/`endpoints`) |
| `create_event_with_deliveries` | `tenant_id` берётся из контекста, валидируется принадлежность `endpoint_ids` |

Все чтения получают неявный фильтр по `tenant_id`; записи — проставляют его из авторизованного контекста.

---

## 4. Изоляция in-memory состояния

| Компонент | Сейчас | Нужно |
|---|---|---|
| `RateLimiter::hits` | `HashMap<EndpointId, VecDeque<Instant>>` | `HashMap<TenantId, HashMap<EndpointId, …>>` или составной ключ `(tenant_id, endpoint_id)` |
| `Metrics` | счётчики по `endpoint_id` | лейбл `tenant` у всех метрик; агрегация по тенанту в PromQL |
| Worker pool | общий | без изменений — изоляция на уровне SQL + in-memory ключей |

---

## 5. Оценка переноса на 6 реализаций

| Язык / стек | Оценка (ч) | Обоснование |
|---|---|---|
| **Rust (axum/sqlx)** | 16 | Чёткая модель: миграция + middleware + query-фильтры + RateLimiter key change; типы гарантируют отсутствие утечек |
| **Go (stdlib net/http + database/sql/pgx)** | 18 | Нет роутинг-фреймворка и ORM — фильтр `tenant_id` добавляется вручную в каждый SQL-запрос; отсутствие алгебраических типов требует больше ручных проверок в хендлерах |
| **Python (stdlib http.server + psycopg3)** | 22 | Тоже без фреймворка/ORM — ручной фильтр в каждом запросе; динамическая типизация увеличивает число тестов на изоляцию |
| **Node (stdlib node:http + pg)** | 20 | Без фреймворка — контекст tenant_id пробрасывается вручную через цепочку async-функций (нет middleware-хуков как в Express/Fastify, которых здесь нет) |
| **Java (Javalin + plain JDBC/HikariCP)** | 28 | Нет ORM (JPA/Hibernate не используется, как и Spring Boot) — фильтр `tenant_id` вручную в каждом SQL; авторизация через `ThreadLocal`/атрибут контекста запроса Javalin |
| **PHP (кастомный, без фреймворка, PDO)** | 32 | Нет Laravel/Eloquent — фильтр вручную в каждом запросе; главная сложность — rate-limiter в памяти процесса не переживает между php-fpm воркерами, нужен внешний стор (Redis/Postgres) — архитектурный сдвиг |

*Разница между Rust (16ч) и PHP/Java (28–32ч) обусловлена не фреймворками (ни одна из 6 реализаций не использует ORM или веб-фреймворк с авто-фильтрацией — все пишут SQL вручную), а моделью исполнения: PHP (php-fpm, пул процессов) и Java (поток на запрос) хуже подходят для in-memory rate-limiter/metrics без внешнего хранилища, тогда как Rust/Go/Node держат единый долгоживущий процесс.*

---

## 6. Решение

**Accepted.** Мультиарендность через `tenant_id` + per-tenant API keys — минимально инвазивный путь, сохраняющий обратную совместимость и не меняющий доменную логику доставки.

---

## 7. Что НЕ входит в этот спайк

- Никаких изменений кода, миграций, тестов.
- Никаких коммитов в git.
- Только этот ADR как артефакт решения для планирования v2.