# ВышМаркет — КПО ДЗ №4 (C++20)

## Архитектура
- **API Gateway** (`:8080`) — маршрутизация HTTP-запросов в `orders-service` и `payments-service`.
- **Orders Service** (`:8081`) — создание заказа, список заказов, статус заказа; БД `orders_db`.
- **Payments Service** (`:8082`) — создание счёта, пополнение, баланс; БД `payments_db`.
- **RabbitMQ** (`:5672`, UI `:15672`) — брокер сообщений с `delivery_mode=2` (at-least-once) и ручным `basic_ack`.

## Сценарий оплаты и отказоустойчивость
1. `POST /api/orders` в одной транзакции PostgreSQL создаёт заказ (`NEW`) и запись в `outbox_events`.
2. Фоновый воркер Outbox вычитывает неопубликованные события (`FOR UPDATE SKIP LOCKED`), публикует в `vyshmarket.orders` (`order.created`) и помечает `published = TRUE`.
3. `Payments Service` в транзакции записывает `message_id` в `inbox_messages` (`ON CONFLICT DO NOTHING`) и фиксирует намерение списания по `order_id` в `order_debit_ledger` (`PRIMARY KEY (order_id)` — защита от двойного списания при дублях).
4. Условное атомарное обновление `UPDATE accounts SET balance = balance - $1, version = version + 1 WHERE user_id = $2 AND balance >= $1` исключает гонки и отрицательный баланс.
5. Результат (`FINISHED` / `CANCELLED`) пишется в `outbox_events` (`vyshmarket.payments`), публикуется в RabbitMQ и идемпотентно применяется в `Orders Service` через `processed_payment_events`.

## Запуск
```bash
docker compose up --build -d
```
