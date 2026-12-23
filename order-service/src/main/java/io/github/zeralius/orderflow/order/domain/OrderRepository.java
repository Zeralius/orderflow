package io.github.zeralius.orderflow.order.domain;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

public interface OrderRepository extends JpaRepository<Order, UUID> {

  List<Order> findByCustomerIdOrderByCreatedAtDesc(String customerId);

  Optional<Order> findByCustomerIdAndIdempotencyKey(String customerId, String idempotencyKey);

  /**
   * Makes transactions with the same key wait for each other until the end of this one. The return
   * value means nothing; {@code pg_advisory_xact_lock} itself returns void, which JPA can't read.
   */
  @Query(
      value =
          "SELECT 1 FROM pg_advisory_xact_lock(hashtextextended(:customerId || ' ' || :idempotencyKey, 0))",
      nativeQuery = true)
  int waitForTurn(String customerId, String idempotencyKey);
}
