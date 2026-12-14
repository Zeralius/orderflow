# 0004. Blocking retries, then a dead-letter topic per topic

- Status: accepted
- Date: 2026-11-23 (written down 2026-12-14)

## Context

A listener can fail for two kinds of reasons:

- **Temporary:** the database is restarting, a lock timed out, a network blip. Trying again a moment later works.
- **Permanent:** the message can't be read (broken JSON, an unknown type), or it hits a bug. Trying again gives the same error forever.

Kafka consumers read a partition in order. Spring Kafka's default reaction to a failing message is to retry it, and while it retries, the messages behind it on that partition wait. A message that fails forever would block its partition forever: a "poison pill".

## Decision

One error handler for every listener, set up once in the `messaging` auto-configuration:

- **Retry 3 times with growing pauses** (500 ms, 1 s, 2 s; both numbers are settings). The retries are *blocking*: the partition waits, so the messages behind it keep their order.
- **Then park the message on `<topic>.dlt`**, on the same partition number, with Spring Kafka's `DeadLetterPublishingRecoverer`. The original topic, partition, offset and the exception travel along as headers. The partition moves on.
- **Unreadable messages skip the retries.** A Jackson exception is marked not retryable, so a message that can't be parsed goes to the dead-letter topic at once.
- **Every parked message is counted** in `orderflow_messages_dead_lettered_total`, a tile on the Grafana dashboard. Any value above zero deserves a look.

Each service creates its dead-letter topics next to its normal topics (`KafkaTopicConfig`).

## Why blocking retries, not retry topics

Spring Kafka also offers non-blocking retries (`@RetryableTopic`): a failing message moves to a `-retry-1` topic, then `-retry-2`, while the main topic carries on. That keeps throughput up, but it **gives up ordering**: the messages behind the failed one overtake it.

In a saga, order matters. A `ReleaseStock` overtaking the `ReserveStock` for the same order would release nothing, and then the reservation would go through for a cancelled order. Blocking a partition for 3.5 seconds during a real fault is a much smaller price. Messages are keyed by order id, so only orders that share the partition wait, not the whole system.

## Consequences

- Nothing is lost and nothing blocks forever. A broken message costs one partition at most 3.5 seconds, then it is parked.
- **A parked message is not processed.** If it was a command, that order's saga stops at its current step. That is on purpose: a person should look at it. There is no replay tooling yet; today a message is replayed by hand (Kafka UI can copy it back to the original topic), and the inbox and the business checks make a replay safe ([0003](0003-idempotent-consumers-inbox.md)).
- No alerting rule is set up. The dashboard shows the count; a production setup would add an alert on any increase.
- The retry pauses hold the consumer thread. With three retries that is well under Kafka's `max.poll.interval.ms` (5 minutes), so the consumer is never kicked out of its group for being slow.

## In the code

- `kafkaErrorHandler` in [`MessagingAutoConfiguration`](../../messaging/src/main/java/io/github/zeralius/orderflow/messaging/MessagingAutoConfiguration.java)
- Settings in [`MessagingProperties`](../../messaging/src/main/java/io/github/zeralius/orderflow/messaging/MessagingProperties.java): `orderflow.messaging.retries`, `retry-initial-interval-ms`
- Topic naming in [`DeadLetters`](../../messaging/src/main/java/io/github/zeralius/orderflow/messaging/DeadLetters.java)
- Tested in `ReliableMessagingTest` (order-service) and `InventoryMessagingTest`: an unreadable message lands on the dead-letter topic
