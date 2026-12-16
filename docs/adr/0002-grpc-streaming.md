# ADR-0002: gRPC-сервис потоковой передачи статуса доставки

**Статус:** Deferred — отложено на v2  
**Дата:** 2026-12-16  
**Автор:** roadmap spike (день 10)  
**Связь:** пункт 12 ТЗ («gRPC API (streaming status) | v2»), SDLC §9.247

---

## 1. Контекст

Сегодня статус доставки стримится клиенту через SSE: `GET /events/:id/attempts`
(rust `src/api.rs`, хендлер `event_attempts_sse`; Go `api.go`, `eventAttemptsSSE`).
Ответ отдаёт `Content-Type: text/event-stream`, `Cache-Control: no-cache`,
keep-alive кадр `ping` каждые 15 с. Кадр `event: attempt` шлётся при появлении
новой попытки, финальный `event: done` — когда все поставки достигли
терминального статуса (`delivered` / `dlq` / `cancelled`, см. `domain::status`).

Проблема: обновления добываются polling’ом Postgres — хендлер делает
`attempts_for_event` + `deliveries_for_event` каждые `poll_interval` (по ТЗ/SDLC
— 500 мс; в коде жёсткий пол 50 мс). Это даёт задержку до ~0.5 с и лишнюю
нагрузку на БД при множестве открытых SSE-соединений (SDLC §9.243).
gRPC значится в ТЗ как пункт 12 (v2), но детали транспорта и контракта ещё не
утверждены, а SSE уже покрывает сценарий приёмки §2 SDLC.

## 2. Предлагаемое решение: один streaming RPC

Добавить один gRPC-сервис поверх существующей state machine (`domain.rs`):

```proto
syntax = "proto3";

package hookrelay.delivery.v1;

import "google/protobuf/timestamp.proto";

service DeliveryWatch {
  rpc WatchDeliveryAttempts(WatchRequest) returns (stream AttemptEvent);
}

message WatchRequest {
  string event_id = 1;      // UUID события, за которым следим
  string delivery_id = 2;   // опционально: одна поставка вместо всего события
}

enum DeliveryStatus {
  DELIVERY_STATUS_UNSPECIFIED = 0;
  PENDING = 1;
  IN_FLIGHT = 2;
  RETRY_SCHEDULED = 3;
  DELIVERED = 4;
  DLQ = 5;
  CANCELLED = 6;
}

message AttemptEvent {
  string delivery_id = 1;
  int32 attempt_number = 2;
  DeliveryStatus status = 3;
  int32 response_code = 4;
  int32 latency_ms = 5;
  google.protobuf.Timestamp attempted_at = 6;
}
```

`DeliveryStatus` зеркалит константы `src/domain.rs`: pending / in_flight /
retry_scheduled / delivered / dlq / cancelled. Поля `AttemptEvent` repeats
`AttemptResponse` из `api.rs` (без `response_excerpt`/`error`, чтобы кадр был
компактнее). Финал стрима — кадр с терминальным статусом всех поставок, как и
в SSE (`done`).

## 3. Варианты реализации и краткое сравнение

| Критерий | (а) Тот же polling, другой транспорт | (б) Postgres LISTEN/NOTIFY |
|---|---|---|
| Что меняется | Тонкий слой tonic/grpc-go над существующим polling-циклом; SSE-хендлер не трогать | Триггер на таблицах attempts/deliveries + NOTIFY; сервис держит PG-соединение на канал |
| Задержка статуса | до ~0.5 с (интервал polling) | почти мгновенная при коммите транзакции |
| Нагрузка на БД | O(открытых стримов × 2 Гц) | O(изменений) — ноль при тишине |
| Сложность | низкая — механически дублируем логику SSE под gRPC | средняя — триггеры, каналы, реконнект, вытеснение лишних уведомлений |
| Риски | два транспорта с одинаковой логикой; polling остаётся | TOCTOU между NOTIFY и чтением; поддержка listen в пуле соединений |

Вариант (а) — быстрый прототип; вариант (б) — отдельное улучшение, если задержка
0.5 с окажется проблемой в продакшене.

## 4. Оценка объёма работ (человеко-часы)

| Язык / библиотека | Вариант (а) polling | Вариант (б) LISTEN/NOTIFY |
|---|---|---|
| Rust (tonic) | 16–24 ч | 32–40 ч |
| Go (grpc-go) | 12–20 ч | 24–32 ч |
| Остальные 4 реализации | не оцениваются в этом спайке | не оцениваются в этом спайке |

В оценке Rust: добавление `tonic` + `tonic-build`, генерация кода из .proto,
адаптер над существующей логикой polling, подключение к серверу (отдельный порт
или слияние с существующим), базовые unit-тесты. В оценке Go:
`google.golang.org/grpc`, `protoc-gen-go-grpc`, адаптер над `api.go`,
регистрация сервиса. Оценки не включают переделку БД под LISTEN/NOTIFY
(вариант б) и не покрывают остальные 4 языковые реализации репозитория — их
стек и количество ещё не определены.

## 5. Решение

**Deferred (отложено).** SSE уже работает, покрывает сценарий приёмки §2 SDLC
и не блокирует релиз; gRPC запланирован на v2 (пункт 12 ТЗ), поэтому второе
транспортное API не оправдывает затрат в этом спайке.

## 6. Что НЕ входит в этот спайк

- Реализация gRPC в Rust (tonic) или Go (grpc-go) — только обоснование и оценка.
- Миграции, триггеры LISTEN/NOTIFY, любые изменения схемы Postgres.
- Клиентские SDK, генерация клиентского кода, финальная версия контракта `.proto`.
- Изменения в существующие SSE-хендлеры (`api.rs`, `api.go`) — остаются без правок.
- Оценка и реализация для остальных 4 языковых реализаций.

---

Решение зафиксировано как Deferred; вопрос возвращается на рассмотрение при
планировании v2.
