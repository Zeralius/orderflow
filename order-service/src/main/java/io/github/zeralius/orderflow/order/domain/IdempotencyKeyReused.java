package io.github.zeralius.orderflow.order.domain;

/** The key belongs to an earlier order with other lines, so this is not a retry but a mistake. */
public class IdempotencyKeyReused extends RuntimeException {

  private static final long serialVersionUID = 1L;

  public IdempotencyKeyReused() {
    super("This Idempotency-Key was already used for an order with different lines");
  }
}
