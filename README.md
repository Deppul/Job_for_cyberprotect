# Лабораторные работы: Transactional Outbox & Transactional Inbox

**Стек:** .NET 10 (C#), PostgreSQL 16, RabbitMQ 3.13, Dapper, RabbitMQ.Client 6.8.1  
**Архитектура:** Сквозная семантика доставки **effectively-once** на базе связки паттернов `Transactional Outbox` (Producer + Relay) и `Transactional Inbox` (Consumer + Deduplication).

---

## 1. Структура проекта

- `docker-compose.yml` — PostgreSQL 16 (`app/app`, БД `orders`) и RabbitMQ 3.13 Management (`rabbit/rabbit`).
- `OutboxLab/` — Producer + Relay:
  - `OrderGeneratorService` каждые 10 секунд создаёт заказ.
  - `OrderWriter` в одной транзакции записывает строку в `orders` и событие `order.created` в `outbox_messages`.
  - `OutboxRelay` раз в секунду выбирает батч до 50 неотправленных записей через `FOR UPDATE SKIP LOCKED`, публикует в очередь `orders.events` и проставляет `dispatched_at`.
- `InboxLab/` — Consumer с идемпотентной дедупликацией:
  - `DbInitializer` создаёт отдельную схему `inbox` с таблицами `inbox.inbox_messages` и `inbox.orders`.
  - `RabbitConsumer` читает очередь `orders.events` с `autoAck: false` и `BasicQos(prefetchCount: 10)`.
  - `InboxProcessor` в одной транзакции выполняет `INSERT INTO inbox.inbox_messages ... ON CONFLICT (message_id) DO NOTHING` и бизнес-запись в `inbox.orders`.
  - `BasicAck` отправляется только после успешного коммита транзакции.

---

## 2. Запуск

### 1. Инфраструктура
```bash
docker compose up -d
```
- RabbitMQ Management UI: [http://localhost:15672](http://localhost:15672) (`rabbit` / `rabbit`)
- PostgreSQL: `localhost:5432`, БД `orders` (`app` / `app`)

### 2. Запуск Producer (Outbox)
```bash
cd OutboxLab
dotnet run
```

### 3. Запуск Consumer (Inbox)
В отдельном терминале:
```bash
cd InboxLab
dotnet run
```

---

## 3. Проверка атомарности и дедупликации

```bash
# Сравнение количества заказов у producer и consumer
docker compose exec postgres psql -U app -d orders -c "select count(*) from orders"
docker compose exec postgres psql -U app -d orders -c "select count(*) from inbox.orders"
docker compose exec postgres psql -U app -d orders -c "select count(*) from inbox.inbox_messages"
```
Число записей в `inbox.orders` всегда строго равно числу уникальных `message_id` в `inbox.inbox_messages`.
