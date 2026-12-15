---
title: "Saga + outbox with Spring Boot 4"
subtitle: "How three services agree on an order without a distributed transaction, and why nothing gets lost when one of them dies"
status: draft
tags: [java, spring-boot, kafka, microservices, saga, outbox]
code: https://github.com/Zeralius/orderflow
---

# Saga + outbox with Spring Boot 4

> Draft. All code is from [OrderFlow](https://github.com/Zeralius/orderflow), shortened only where marked with `...`.

An online shop takes an order. Three things must happen: the order is saved, the stock is reserved, the customer is charged. In a monolith that is one database transaction. In OrderFlow it is three services with three databases: order-service, inventory-service and payment-service, talking over Kafka.

There is no transaction across three databases and a message broker. So two questions come up:

1. **How do the services agree?** If payment fails after the stock was reserved, someone has to give the stock back.
2. **How do we avoid losing a message?** Saving to the database and sending to Kafka are two separate steps. A crash between them breaks the order.

The answers are two patterns that work well together: the **saga** and the **transactional outbox**. This post shows both with Spring Boot 4.2 and Java 25, using the real code.

## Part 1: the saga

A saga splits one big transaction into local transactions, one per service, linked by messages. When a later step fails, the earlier steps are undone by *compensating* steps.

OrderFlow's saga has four steps:

```mermaid
sequenceDiagram
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service
    O->>I: ReserveStock
    I->>O: StockReserved(total)
    O->>P: ProcessPayment(total)
    alt payment ok
        P->>O: PaymentCompleted
        Note over O: CONFIRMED
    else payment declined
        P->>O: PaymentFailed
        O->>I: ReleaseStock (compensation)
        I->>O: StockReleased
        Note over O: CANCELLED
    end
```

### Orchestration or choreography?

There are two ways to run a saga. In a **choreography**, each service reacts to the others' events and nobody owns the whole flow. In an **orchestration**, one component sends commands and decides the next step from the replies.

OrderFlow uses orchestration. `OrderSaga` in order-service knows the whole flow. The main reason: when payment fails, *someone* has to know that stock was reserved for this order and must be released. With an orchestrator that someone is obvious, and "what happens when payment fails?" is answered in one file. The cost is coupling: order-service knows inventory's and payment's messages. With three services that is a good trade. (The full reasoning is in [ADR 0001](../adr/0001-orchestrated-saga.md).)

### The messages: sealed interfaces and records

Each service has its commands and replies as Java records under a sealed interface:

```java
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({ ... })
public sealed interface InventoryReply {

  UUID orderId();

  /** All lines reserved. Inventory owns the prices, so it also reports what the order costs. */
  record StockReserved(UUID orderId, BigDecimal total) implements InventoryReply {}

  /** Nothing was reserved. */
  record StockReservationFailed(UUID orderId, String reason) implements InventoryReply {}

  /** The reservation for this order was given back (or there was none). */
  record StockReleased(UUID orderId) implements InventoryReply {}
}
```

`sealed` matters here. The compiler knows every possible reply, so a `switch` over them is checked for completeness. Add a fourth reply and forget to handle it, and the build fails.

### The orchestrator: a switch with guards

The saga's state is the order's status in PostgreSQL. It is not kept in memory, so the saga survives a restart. Here is how it handles inventory's reply:

```java
@Transactional
public void on(InventoryReply reply) {
  Order order = find(reply.orderId());
  if (order == null) {
    return;
  }
  switch (reply) {
    case StockReserved reserved when order.getStatus() == PENDING -> {
      order.stockReserved(reserved.total());
      outbox.add(
          Topics.PAYMENT_COMMANDS,
          order.getId(),
          new ProcessPayment(order.getId(), order.getCustomerId(), reserved.total()));
    }
    case StockReservationFailed failed when order.getStatus() == PENDING -> {
      order.cancel(failed.reason());
      publishCancelled(order);
    }
    case StockReleased released when order.getStatus() == CANCELLING -> {
      order.cancel(null);
      publishCancelled(order);
    }
    default -> ignore(reply, order);
  }
}
```

Two things to notice.

**The `when` guards.** Each reply counts only in the status that expects it. A `StockReserved` for an order that is already `STOCK_RESERVED` falls through to `default` and is ignored. That makes every step safe to receive twice, which we will need, because Kafka delivers *at least* once.

**`outbox.add(...)`, not `kafkaTemplate.send(...)`.** That is part 2.

The `Order` entity also guards its own state machine. Every change goes through one method:

```java
private void moveTo(OrderStatus next) {
  if (!status.canMoveTo(next)) {
    throw new IllegalStateException(
        "Order %s cannot move from %s to %s".formatted(id, status, next));
  }
  status = next;
  updatedAt = Instant.now();
}
```

## Part 2: the transactional outbox

Look at the first saga step again: save the order, then tell inventory to reserve stock. The obvious code is:

```java
orders.save(order);
kafkaTemplate.send("inventory.commands", new ReserveStock(...)); // don't do this
```

This has a crash window. If the process dies after the commit and before the send, the order sits in `PENDING` forever. Swap the two lines and you get the opposite problem: a message about an order that was rolled back. Sending in an `AFTER_COMMIT` listener has the same window as the first version. Kafka transactions don't help either: they can't include a PostgreSQL commit.

The outbox removes the window. The service doesn't send the message. It **writes the message into its own database**, in the same transaction as the business change:

```java
/**
 * Queues a message for {@code topic}, keyed by its order id. Must be called inside a transaction:
 * a message without one could not be tied to any business change.
 */
@Transactional(propagation = Propagation.MANDATORY)
public void add(String topic, UUID orderId, Object message) {
  Map<String, String> traceContext = trace.capture();
  jdbc.sql(
          """
          INSERT INTO outbox_messages (message_id, topic, message_key, payload, trace_context)
          VALUES (:messageId, :topic, :key, :payload, :traceContext)
          """)
      .param("messageId", UUID.randomUUID())
      .param("topic", topic)
      .param("key", orderId.toString())
      .param("payload", codec.write(message))
      .param("traceContext", traceContext.isEmpty() ? null : codec.write(traceContext))
      .update();
}
```

Now the order and its message commit together or not at all. `Propagation.MANDATORY` turns a missing transaction into an exception instead of a silent bug.

So placing an order is just this:

```java
@Transactional
public Order placeOrder(String customerId, String customerEmail, List<OrderLine> lines) {
  Order order = orders.save(Order.place(customerId, customerEmail, lines));
  ...
  outbox.add(
      Topics.INVENTORY_COMMANDS, order.getId(), new ReserveStock(order.getId(), stockLines));
  return order;
}
```

### The relay

Something still has to get the rows to Kafka. In OrderFlow that is a scheduled relay, polling every 200 ms:

```java
private int sendBatch() {
  List<Pending> batch =
      jdbc.sql(
              """
              SELECT id, message_id, topic, message_key, payload, trace_context
              FROM outbox_messages
              WHERE sent_at IS NULL
              ORDER BY id
              LIMIT :limit
              FOR UPDATE SKIP LOCKED
              """)
          .param("limit", properties.outboxBatchSize())
          .query(...)
          .list();

  int sent = 0;
  for (Pending message : batch) {
    try {
      trace.continueWith(
          "outbox send " + message.topic(), traceContextOf(message), () -> send(message));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      break;
    } catch (Exception e) { // send failed or timed out
      log.warn("Outbox: could not send message {}, retrying next poll", message.id(), e);
      break; // keep the order: nothing after a failed message goes out first
    }
    jdbc.sql("UPDATE outbox_messages SET sent_at = now() WHERE id = :id")
        .param("id", message.id())
        .update();
    sent++;
  }
  return sent;
}
```

Three details carry most of the weight:

- **`ORDER BY id` and `break` on failure.** Messages go out in the order they were written. If one fails, the batch stops, so a later message never overtakes an earlier one.
- **`FOR UPDATE SKIP LOCKED`.** Several instances of a service can run the relay at once. Each locks a different batch, and none waits for another. OrderFlow runs two order-service replicas on Kubernetes for exactly this reason.
- **`send(...)` waits for Kafka's acknowledgement** (`kafka.send(record).get(timeout)`) before the row is marked sent.

Why poll instead of using change data capture (Debezium reading the write-ahead log)? Polling needs nothing but PostgreSQL, it is a page of code you can read and test, and 200 ms of delay doesn't matter for an order. Debezium is the upgrade path if the volume grows ([ADR 0002](../adr/0002-transactional-outbox-polling-relay.md)).

## Part 3: at least once means duplicates

The outbox has a price. Suppose the relay sends a message, Kafka acknowledges it, and the process dies before `sent_at` is committed. After the restart the row is still unsent, so it goes out again. The outbox guarantees **at least once**, not exactly once. Kafka itself also redelivers after crashes and rebalances.

So every consumer must cope with duplicates. OrderFlow does it on two levels ([ADR 0003](../adr/0003-idempotent-consumers-inbox.md)).

**Level 1: the inbox.** Each message carries its outbox id as a Kafka header. Each receiver keeps a `processed_messages` table:

```java
/** True the first time this message arrives; false for a redelivery. */
@Transactional(propagation = Propagation.MANDATORY)
public boolean firstDelivery(ConsumerRecord<?, ?> record) {
  ...
  int inserted =
      jdbc.sql(
              """
              INSERT INTO processed_messages (message_id, topic)
              VALUES (:messageId, :topic)
              ON CONFLICT (message_id) DO NOTHING
              """)
          .param("messageId", messageId.get())
          .param("topic", record.topic())
          .update();
  return inserted == 1;
}
```

The listener puts it all in one transaction: the inbox entry, the business change, and the reply in the outbox.

```java
@KafkaListener(topics = Topics.INVENTORY_COMMANDS)
@Transactional
public void on(ConsumerRecord<String, String> record) {
  if (!inbox.firstDelivery(record)) {
    return;
  }
  InventoryCommand command = codec.read(record.value(), InventoryCommand.class);
  InventoryReply reply =
      switch (command) {
        case ReserveStock reserve -> reservations.reserve(reserve);
        case ReleaseStock release -> reservations.release(release);
      };
  outbox.add(Topics.INVENTORY_REPLIES, command.orderId(), reply);
}
```

Either all three commit, or none do and Kafka redelivers. There is no state in between. This is the pattern repeated in every service: **inbox in, outbox out, one transaction.**

**Level 2: idempotent business logic.** The inbox only knows message ids. It can't catch the same *command* sent twice under two ids. So the services are idempotent on their own too: inventory stores one reservation per order and answers a repeat with the earlier result; payment has a unique constraint on the order id, so two parallel deliveries can never both charge; and the saga's `when` guards ignore replies in the wrong status.

## Part 4: when a message can't be processed

What if a message fails every time, say its JSON is broken? Kafka reads a partition in order, so a message that fails forever blocks everything behind it.

OrderFlow configures one error handler for every listener, in the shared `messaging` module ([ADR 0004](../adr/0004-retries-and-dead-letter-topics.md)):

```java
var deadLetters =
    new DeadLetterPublishingRecoverer(
        kafka,
        (record, error) ->
            new TopicPartition(DeadLetters.topicFor(record.topic()), record.partition()));
var backOff = new ExponentialBackOffWithMaxRetries(properties.retries());
backOff.setInitialInterval(properties.retryInitialIntervalMs());
backOff.setMultiplier(2.0);
var handler =
    new DefaultErrorHandler(
        (record, error) -> {
          ... // count it in orderflow.messages.dead_lettered
          deadLetters.accept(record, error);
        },
        backOff);
handler.addNotRetryableExceptions(JacksonException.class);
```

With the defaults (`retries` 3, first pause 500 ms): three retries (500 ms, 1 s, 2 s), then the message is parked on `<topic>.dlt` and the partition moves on. A message that can't be parsed skips the retries: retrying won't fix it. Note the import: `tools.jackson.core.JacksonException`. Spring Boot 4 ships Jackson 3, which moved to the `tools.jackson` package.

Why blocking retries and not Spring Kafka's non-blocking retry topics? Retry topics let later messages overtake the failed one. In a saga, a `ReleaseStock` must never overtake the `ReserveStock` for the same order.

## Does it actually hold?

Patterns on a whiteboard are easy. OrderFlow has a chaos script that kills parts of the running system with `SIGKILL` in the middle of orders:

| Killed | While it is down | After it is back |
|---|---|---|
| payment-service | Orders accepted, stop at `STOCK_RESERVED` | All `CONFIRMED` |
| Kafka | Orders accepted, stay `PENDING`, outbox backlog grows | All `CONFIRMED`, backlog back to 0 |
| order-service (the saga) | Inventory's replies wait in Kafka | All `CONFIRMED` |

At the end the script counts payments: 79 payments for 79 orders, none charged twice.

The Kafka case shows the outbox doing its job: orders were accepted while Kafka was dead, because placing an order only needs PostgreSQL. The order-service case shows why the saga's state belongs in the database: the process forgot everything, the database didn't.

## What I would add for production

- **Timeouts.** An order whose reply never arrives stays `PENDING`. A scheduled sweep should cancel orders stuck past a deadline.
- **Dead-letter tooling.** Parked messages are counted on a dashboard, but replaying one is a manual step in Kafka UI.
- **Change data capture** once the polling load or the delay starts to matter.

## Summary

- A **saga** replaces one distributed transaction with local transactions and compensations. An **orchestrator** keeps the flow readable in one place.
- The **outbox** makes "change the database and send a message" atomic by turning the send into a database write.
- The outbox delivers **at least once**, so consumers need an **inbox** and idempotent logic.
- **Inbox in, outbox out, one transaction** is the whole pattern in one line.
- Java 25's sealed interfaces and pattern-matching `switch` make the message handling short and compiler-checked.

The full code, tests (Testcontainers with real PostgreSQL and Kafka) and the chaos demo are on GitHub: [Zeralius/orderflow](https://github.com/Zeralius/orderflow).
