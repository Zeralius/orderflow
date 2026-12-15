# 0002. Messages leave through a transactional outbox, sent by a polling relay

- Status: accepted
- Date: 2026-11-23 (written down 2026-12-14)

## Context

Every saga step does two things: it changes its own database, and it sends a message to Kafka. These are two systems, and there is no transaction across them. Whatever order you do them in, a crash in between breaks something:

- **Save, then send.** The order is saved, the process dies before sending `ReserveStock`. The order hangs in `PENDING` forever.
- **Send, then save.** `ReserveStock` is sent, then the database transaction rolls back. Inventory reserves stock for an order that doesn't exist.
- **Send after commit** (`@TransactionalEventListener(AFTER_COMMIT)`). Same as the first case: a crash after the commit loses the message.

Kafka transactions don't help: they make several Kafka writes atomic, but they can't include a PostgreSQL commit.

## Decision

A **transactional outbox** in every service, with a **polling relay**:

- A service never sends to Kafka directly. It calls `outbox.add(topic, orderId, message)`, which inserts a row into its own `outbox_messages` table **in the same database transaction** as the business change. Either both commit or neither does. `Outbox.add` is `@Transactional(propagation = MANDATORY)`, so calling it outside a transaction is an error, not a silent bug.
- `OutboxRelay` polls every 200 ms. In one transaction it selects up to 100 unsent rows in insertion order with `FOR UPDATE SKIP LOCKED`, sends each to Kafka, waits for Kafka's acknowledgement, and sets `sent_at`.
- If a send fails, the relay stops the batch there. Nothing after a failed message goes out first, so messages for one order keep their order.
- Each row gets a unique `message_id`, sent as the `orderflow-message-id` Kafka header. Consumers use it to skip duplicates ([0003](0003-idempotent-consumers-inbox.md)).
- Sent rows are deleted after 7 days by a scheduled clean-up.
- The row also stores the W3C trace context of the transaction that wrote it. The relay continues that trace when it sends, so one order is one trace in Jaeger even though the send happens later on another thread.

An ArchUnit rule enforces the decision: nothing outside the messaging library may touch `KafkaTemplate` or a Kafka producer.

## Why polling, not change data capture

The other way to read an outbox is change data capture: Debezium reads PostgreSQL's write-ahead log and streams new outbox rows to Kafka. It has lower delay and no polling load.

For this project polling is the better trade:

- It needs nothing but PostgreSQL. No Kafka Connect cluster, no replication slot to watch (a stuck slot fills the database disk).
- It is about 150 lines of plain Java that can be read, debugged and tested with Testcontainers.
- 200 ms of extra delay doesn't matter for an order that takes about a second end to end.
- The polling query hits a partial index (`WHERE sent_at IS NULL`), so an idle poll is cheap.

If the message volume grew to thousands per second, or the delay mattered, Debezium would be the next step. The services wouldn't change: they would still only write outbox rows.

## Consequences

- **At least once, not exactly once.** If the relay crashes after Kafka acknowledged a message but before `sent_at` was committed, the row is sent again. Every consumer must handle duplicates; that is the job of [0003](0003-idempotent-consumers-inbox.md).
- **Several instances can share the outbox.** `SKIP LOCKED` makes each relay take rows the others haven't locked, so no row is sent by two relays at the same time. Strict ordering holds inside one relay's batch. Across instances it holds per order because the saga never has two unsent messages for the same order at once: the next command is only written after the reply to the previous one.
- **Kafka can be down without losing anything.** Orders are still accepted; their first command waits in the outbox. The chaos demo kills Kafka: the outbox backlog grows to 5, and once Kafka is back all 5 orders are confirmed and the backlog drops to 0.
- **The backlog is visible.** `orderflow_outbox_pending` is a gauge on the Grafana dashboard. Growing means Kafka is unreachable.
- One more table per service, and a poll every 200 ms per instance. The poll is kept out of tracing on purpose, so Jaeger isn't flooded with empty traces.

## In the code

- [`Outbox`](../../messaging/src/main/java/io/github/zeralius/orderflow/messaging/Outbox.java), [`OutboxRelay`](../../messaging/src/main/java/io/github/zeralius/orderflow/messaging/OutboxRelay.java), [`TraceContinuation`](../../messaging/src/main/java/io/github/zeralius/orderflow/messaging/TraceContinuation.java)
- The table: `V3__outbox_and_inbox.sql` in order-service (each service has its own copy in its own migrations)
- The ArchUnit rule: [`OrderFlowArchitecture`](../../architecture-rules/src/main/java/io/github/zeralius/orderflow/architecture/OrderFlowArchitecture.java)
- Tested in `ReliableMessagingTest`: a row is relayed with its message id and marked sent; a rolled-back transaction sends nothing; the outbox refuses to work outside a transaction
