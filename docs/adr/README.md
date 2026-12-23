# Architecture decision records

Short records of the decisions that shape OrderFlow: what the problem was, what we chose, what we gave up. Each one points at the code that carries it out, so you can check the claim.

The decisions were made while building the project in November 2026 and written down in December 2026. The format is a light version of [Michael Nygard's ADR template](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions).

| # | Decision | Status |
|---|---|---|
| [0001](0001-orchestrated-saga.md) | One order runs as an orchestrated saga, not a choreography | Accepted |
| [0002](0002-transactional-outbox-polling-relay.md) | Messages leave through a transactional outbox, sent by a polling relay | Accepted |
| [0003](0003-idempotent-consumers-inbox.md) | Consumers are idempotent: an inbox table, plus idempotent business logic | Accepted |
| [0004](0004-retries-and-dead-letter-topics.md) | Blocking retries, then a dead-letter topic per topic | Accepted |
| [0005](0005-keycloak-and-token-checks.md) | Keycloak for login; the gateway and every service check the token | Accepted |
| [0006](0006-java-25-spring-boot-4.md) | Java 25 and Spring Boot 4.2 | Accepted |
| [0007](0007-idempotency-key.md) | Placing an order can be repeated safely with an `Idempotency-Key` | Accepted |

A new record gets the next number. A decision that changes is not edited away: the old record is marked "Superseded by 00xx" and the new one explains why.
