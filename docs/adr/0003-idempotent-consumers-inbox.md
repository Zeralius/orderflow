# 0003. Consumers are idempotent: an inbox table, plus idempotent business logic

- Status: accepted
- Date: 2026-11-23 (written down 2026-12-14)

## Context

Messages arrive at least once, never exactly once. Duplicates come from two places:

- The outbox relay sends a row again if it crashed between Kafka's acknowledgement and marking the row sent ([0002](0002-transactional-outbox-polling-relay.md)).
- Kafka redelivers a message if the consumer crashed after processing it but before committing its offset, or during a rebalance.

A duplicate `ProcessPayment` must not charge the customer twice. A duplicate `ReserveStock` must not take the stock twice.

## Decision

Two levels of protection.

**Level 1: an inbox table.** Every service has a `processed_messages` table keyed by message id. A listener calls `inbox.firstDelivery(record)` before doing anything:

```sql
INSERT INTO processed_messages (message_id, topic) VALUES (:messageId, :topic)
ON CONFLICT (message_id) DO NOTHING
```

One inserted row means "first time, process it". Zero rows means "seen before, skip it". The insert runs **in the same transaction** as the business change and the reply in the outbox. `Inbox.firstDelivery` is `@Transactional(propagation = MANDATORY)`, and an ArchUnit rule checks that every `@KafkaListener` is `@Transactional`. So there are only two outcomes:

- everything commits: the message is processed, recorded, and its reply is queued;
- nothing commits: Kafka redelivers, and the message is processed as if for the first time.

**Level 2: the business logic is idempotent on its own.**

- The saga only accepts a reply in the status that expects it. A second `StockReserved` for an order that is already `STOCK_RESERVED` is ignored, so it can't trigger a second payment ([0001](0001-orchestrated-saga.md)).
- Inventory stores one reservation per order id. A repeated `ReserveStock` gets the earlier answer back, without touching stock.
- Payment stores one payment per order id, with a unique constraint on the order id. A repeated `ProcessPayment` returns the earlier result. If two deliveries race, the second insert fails on the constraint, its transaction rolls back, and the retry finds the first payment.

## Why both levels

The inbox catches the common case cheaply: the same message, same id, delivered again. But it only knows message ids. It can't see the same *command* sent twice under two different ids, for example by a bug or by a manual replay from the dead-letter topic. The business-level checks catch those, because they key on the order, not the message.

Either level alone would leave a gap. Together, the [chaos demo](../../deploy/chaos-demo.sh) kills services and Kafka mid-order and then counts: 79 payments for 79 orders, none charged twice.

## Consequences

- One table per service, one insert per message. The clean-up job deletes entries older than 7 days. A duplicate arriving later than that would get past level 1, and level 2 would still stop it.
- A message without the id header can't be de-duplicated. The inbox logs a warning and processes it. Only OrderFlow's own outbox sends to these topics, and it always sets the header.
- Emails can't be part of a database transaction. If an email went out and the commit then failed, the retry sends it again. For order emails, a rare duplicate is better than a lost one.
- Duplicates are counted: `orderflow_inbox_duplicates_total` shows how often level 1 fired.

## In the code

- [`Inbox`](../../messaging/src/main/java/io/github/zeralius/orderflow/messaging/Inbox.java), [`Headers`](../../messaging/src/main/java/io/github/zeralius/orderflow/messaging/Headers.java)
- Listeners: [`InventoryCommandListener`](../../inventory-service/src/main/java/io/github/zeralius/orderflow/inventory/reservation/InventoryCommandListener.java), [`PaymentCommandListener`](../../payment-service/src/main/java/io/github/zeralius/orderflow/payment/PaymentCommandListener.java), [`SagaReplyListener`](../../order-service/src/main/java/io/github/zeralius/orderflow/order/saga/SagaReplyListener.java)
- Level 2: [`ReservationService`](../../inventory-service/src/main/java/io/github/zeralius/orderflow/inventory/reservation/ReservationService.java), [`PaymentService`](../../payment-service/src/main/java/io/github/zeralius/orderflow/payment/PaymentService.java)
- Tested in `InventoryMessagingTest` (a redelivered command is processed once), `ReservationServiceTest`, `PaymentServiceTest`, `OrderSagaIntegrationTest` (duplicate replies) and the notification tests (one email for a redelivered event)
