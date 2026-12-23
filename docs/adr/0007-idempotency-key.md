# 0007. Placing an order can be repeated safely with an Idempotency-Key

- Status: accepted
- Date: 2026-12-23

## Context

Inside OrderFlow every message can arrive twice without harm ([0003](0003-idempotent-consumers-inbox.md)). The first step was missing: a client sends `POST /orders`, the order is saved, and the answer gets lost. The client can't know whether there is an order. If it asks again, the customer has two orders and pays twice, and every step after that works correctly on both.

## Decision

- A client may send an `Idempotency-Key` header with up to 100 characters. It picks a new key per order and repeats it with every retry.
- The key is stored in the order. The same customer with the same key gets the first order back: the same 202, the same `Location`, the order's current status. Nothing new is started.
- The same key with different lines is a mistake in the client and answers 422. The order of the lines doesn't matter.
- Attempts at the same moment wait for each other: `pg_advisory_xact_lock` on customer and key, held until the commit. The second one then finds the order of the first.
- A unique constraint on customer and key stands behind that, in case some code forgets the lock.

## Why

- **The key is optional** so that existing clients keep working. Without a key a retry can still order twice.
- **A lock rather than only the constraint.** With the constraint alone the second attempt fails at the commit, its transaction is gone, and the application needs a new one to look up the winner. Waiting is less code, and the client gets the order in place of an error.
- **In the order itself, not in a table of stored answers.** The answer is always the order, so there is nothing else to keep. It also means a key never expires while the order exists.

## Consequences

- Clients have to do their part: a new key for each attempt protects nothing.
- Two different keys can share a lock if their hashes collide. They wait for each other briefly; the result stays right.

## In the code

- [`OrderSaga.placeOrder`](../../order-service/src/main/java/io/github/zeralius/orderflow/order/saga/OrderSaga.java), [`OrderRepository.waitForTurn`](../../order-service/src/main/java/io/github/zeralius/orderflow/order/domain/OrderRepository.java)
- [`V6__idempotency_key.sql`](../../order-service/src/main/resources/db/migration/V6__idempotency_key.sql)
- Tested in [`IdempotentOrderTest`](../../order-service/src/test/java/io/github/zeralius/orderflow/order/api/IdempotentOrderTest.java), with 16 attempts at the same moment
