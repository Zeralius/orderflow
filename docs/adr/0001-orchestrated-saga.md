# 0001. One order runs as an orchestrated saga

- Status: accepted
- Date: 2026-11-23 (written down 2026-12-14)

## Context

Placing an order touches three services, each with its own database: order-service stores the order, inventory-service reserves stock, payment-service charges the customer. There is no transaction across the three databases, and there shouldn't be: a distributed transaction (two-phase commit) would lock rows in all three while waiting for the slowest one, and Kafka can't take part in it anyway.

So an order is a **saga**: a series of local transactions, each in one service, linked by messages. When a later step fails, the earlier ones are undone by a compensating step (payment declined → give the stock back).

There are two ways to run a saga:

- **Choreography.** Each service reacts to the others' events. Inventory hears "order placed" and reserves; payment hears "stock reserved" and charges; inventory hears "payment failed" and releases. Nobody owns the whole flow.
- **Orchestration.** One component tells the others what to do with commands and decides the next step from their replies.

## Decision

**Orchestration.** `OrderSaga` in order-service owns the flow:

1. Order placed → `ReserveStock` to inventory
2. `StockReserved` → `ProcessPayment`; `StockReservationFailed` → cancelled
3. `PaymentCompleted` → confirmed; `PaymentFailed` → `ReleaseStock` (the compensation)
4. `StockReleased` → cancelled

The saga's state is the order's status in PostgreSQL (`PENDING`, `STOCK_RESERVED`, `CANCELLING`, `CONFIRMED`, `CANCELLED`), not something in memory. The `Order` entity refuses any move the state machine doesn't allow.

Inventory and payment don't know the saga exists. They receive a command, do their local work, and reply on their own reply topic.

The messages are Java records under sealed interfaces in `common` (`InventoryCommand`, `InventoryReply`, `PaymentCommand`, `PaymentReply`, `OrderEvent`). The saga handles a reply with a pattern-matching `switch` whose cases carry the expected status:

```java
switch (reply) {
  case StockReserved reserved when order.getStatus() == PENDING -> { ... }
  case StockReservationFailed failed when order.getStatus() == PENDING -> { ... }
  case StockReleased released when order.getStatus() == CANCELLING -> { ... }
  default -> ignore(reply, order);
}
```

A reply that arrives in any other status is a duplicate or a late delivery and is ignored.

## Why

- **The business process can be read in one file.** "What happens when payment fails?" is answered in `OrderSaga`, not by tracing events through four code bases.
- **Compensation needs someone who knows what was done.** Only the orchestrator knows that stock was reserved for this order and must be released.
- **The order's state is always known.** A customer asks order-service, and order-service knows exactly where the order is. With choreography the state is spread over the services' databases.
- **Adding a step is a change in one place.** A shipping step would be one more command and one more case in the saga.

## Consequences

- order-service is coupled to inventory and payment: it knows their commands and replies. With three participants that is fine; with twenty it would be a bottleneck.
- The saga is a central point. It stays available because its state is in the database and its replies wait in Kafka: the [chaos demo](../../deploy/chaos-demo.sh) kills order-service with orders in flight, and they all finish once it's back.
- Every step must be safe to receive twice, because Kafka delivers at least once. The status guards in the `switch` give that at the saga level (see [0003](0003-idempotent-consumers-inbox.md)).
- No timeouts yet. An order whose reply never comes stays in `PENDING` or `STOCK_RESERVED`. In practice the outbox and Kafka make a lost reply very unlikely, but a production version would add a scheduled sweep that cancels orders stuck past a deadline.

## In the code

- [`OrderSaga`](../../order-service/src/main/java/io/github/zeralius/orderflow/order/saga/OrderSaga.java), [`SagaReplyListener`](../../order-service/src/main/java/io/github/zeralius/orderflow/order/saga/SagaReplyListener.java)
- [`OrderStatus`](../../order-service/src/main/java/io/github/zeralius/orderflow/order/domain/OrderStatus.java): the allowed moves
- [`common/.../messaging`](../../common/src/main/java/io/github/zeralius/orderflow/common/messaging): the message contracts
- Tested in `OrderSagaIntegrationTest` (real REST API, PostgreSQL and Kafka; the test plays inventory and payment) and `OrderTest`
