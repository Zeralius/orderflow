# 0006. Java 25 and Spring Boot 4.2

- Status: accepted
- Date: 2026-11-23 (written down 2026-12-14)

## Context

A new project in late 2026 can start on any Java version from 17 to 25, and on Spring Boot 3.5 or 4.x. Many companies still run Java 17 or 21 with Spring Boot 3, so an older stack would match more existing code bases. A newer one shows that you can work with what the ecosystem is moving to.

## Decision

- **Java 25**, the long-term-support release from September 2025.
- **Spring Boot 4.2** (Spring Framework 7, Spring Security 7, Jackson 3), with **Spring Cloud 2026.0** for the gateway.
- **Maven** with the wrapper, so `./mvnw verify` works without a local Maven.

## Why

- **Java 25 is an LTS release**, so it is supported for years. Starting a new project on it is the normal choice now; Java 21 would mean upgrading later for no gain.
- **The language features fit message-driven code.** The message contracts are records under sealed interfaces, and the saga handles replies with pattern-matching `switch` with guards (`case StockReserved r when status == PENDING`). Because the interfaces are sealed, the compiler checks that every message type is handled: adding a new reply without handling it is a compile error, not a runtime surprise.
- **Spring Boot 4 is where new Spring work happens.** Boot 3.5 is in its last support period. Boot 4 also splits its starters into smaller modules (`spring-boot-starter-webmvc`, `spring-boot-starter-kafka`, `spring-boot-starter-flyway`), which keeps each service's dependencies honest.
- **Maven over Gradle** because most Java job postings and enterprise code bases use it (67% in the JetBrains 2025 survey). A multi-module Maven build is easy to read for a reviewer.

## Consequences

- **Jackson 3 changed the package** from `com.fasterxml.jackson.databind` to `tools.jackson.databind`. The annotations stayed in `com.fasterxml.jackson.annotation`, which is why the message contracts in `common` still import from there while `MessageCodec` uses `tools.jackson`. Many blog posts and answers online still show Jackson 2 code.
- **Some libraries lagged behind.** springdoc 3.2 and Spring Cloud 2026.0 were needed for Boot 4.2; versions are pinned in the parent POM.
- **Fewer examples online.** Spring Boot 4 changed some package and property names (for example the OpenTelemetry export settings). Each such change was looked up rather than guessed, and the observability settings live in one shared file.
- **Docker images** use `eclipse-temurin:25-jre-alpine`. They run as a fixed non-root user and are available for both x86 and ARM, so the same images run on a laptop, in kind and on a small ARM server.
- Teams on Java 17 or 21 can still read every line: nothing here needs Java 25 except a few small language features, and the patterns (saga, outbox, inbox) are version-independent.

## In the code

- [`pom.xml`](../../pom.xml): Java version, Spring Boot parent, pinned library versions
- [`InventoryReply`](../../common/src/main/java/io/github/zeralius/orderflow/common/messaging/InventoryReply.java): a sealed interface with records
- [`OrderSaga`](../../order-service/src/main/java/io/github/zeralius/orderflow/order/saga/OrderSaga.java): pattern-matching `switch` with guards
- [`MessageCodec`](../../messaging/src/main/java/io/github/zeralius/orderflow/messaging/MessageCodec.java): Jackson 3
