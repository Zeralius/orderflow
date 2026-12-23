package io.github.zeralius.orderflow.order.api;

import static io.github.zeralius.orderflow.order.TestSupport.customer;
import static org.assertj.core.api.Assertions.assertThat;

import com.jayway.jsonpath.JsonPath;
import io.github.zeralius.orderflow.order.TestSupport;
import io.github.zeralius.orderflow.order.domain.OrderRepository;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

/** The client didn't get an answer and asks again: that must not become a second order. */
@SpringBootTest
@AutoConfigureMockMvc
@Import(TestSupport.Containers.class)
class IdempotentOrderTest {

  private static final String MUG = "{\"sku\": \"MUG-COFFEE\", \"quantity\": 1}";
  private static final String BOOK = "{\"sku\": \"BOOK-JAVA25\", \"quantity\": 2}";

  @Autowired MockMvcTester mvc;
  @Autowired OrderRepository orders;
  @Autowired JdbcClient db;

  @Test
  void askingAgainWithTheSameKeyReturnsTheFirstOrder() throws Exception {
    String user = someone();
    String first = idOf(order(user, "retry-1", MUG + "," + BOOK));
    // A client may build the list anew, in another order
    String again = idOf(order(user, "retry-1", BOOK + "," + MUG));

    assertThat(again).isEqualTo(first);
    assertThat(orders.findByCustomerIdOrderByCreatedAtDesc(user)).hasSize(1);
    assertThat(commandsFor(first)).as("stock is reserved once").isEqualTo(1);
  }

  @Test
  void attemptsAtTheSameMomentBecomeOneOrder() throws Exception {
    String user = someone();
    Set<String> ids = new HashSet<>();
    try (var threads = Executors.newFixedThreadPool(8)) {
      Callable<String> attempt = () -> idOf(order(user, "impatient", MUG));
      for (var result : threads.invokeAll(Collections.nCopies(16, attempt))) {
        ids.add(result.get());
      }
    }
    assertThat(ids).hasSize(1);
    assertThat(orders.findByCustomerIdOrderByCreatedAtDesc(user)).hasSize(1);
    assertThat(commandsFor(ids.iterator().next())).isEqualTo(1);
  }

  @Test
  void aKeyBelongsToOneCustomer() throws Exception {
    assertThat(idOf(order(someone(), "order-1", MUG)))
        .isNotEqualTo(idOf(order(someone(), "order-1", MUG)));
  }

  @Test
  void aKeyUsedForSomethingElseIsRefused() throws Exception {
    String user = someone();
    order(user, "order-1", MUG);
    assertThat(order(user, "order-1", BOOK))
        .hasStatus(HttpStatus.UNPROCESSABLE_CONTENT)
        .bodyJson()
        .extractingPath("$.detail")
        .asString()
        .contains("already used");
    assertThat(orders.findByCustomerIdOrderByCreatedAtDesc(user)).hasSize(1);
  }

  @Test
  void withoutAKeyEveryRequestIsAnOrder() throws Exception {
    String user = someone();
    assertThat(idOf(order(user, null, MUG))).isNotEqualTo(idOf(order(user, null, MUG)));
  }

  @Test
  void aKeyThatIsTooLongIsRefused() {
    assertThat(order(someone(), "x".repeat(101), MUG)).hasStatus(HttpStatus.BAD_REQUEST);
  }

  private MvcTestResult order(String user, String key, String lines) {
    var request =
        mvc.post()
            .uri("/orders")
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"lines\": [" + lines + "]}")
            .with(customer(user));
    if (key != null) {
      request.header("Idempotency-Key", key);
    }
    return request.exchange();
  }

  private static String idOf(MvcTestResult result) throws Exception {
    assertThat(result).hasStatus(HttpStatus.ACCEPTED);
    String id = JsonPath.read(result.getResponse().getContentAsString(), "$.id");
    assertThat(result.getResponse().getHeader("Location")).endsWith("/orders/" + id);
    return id;
  }

  private int commandsFor(String orderId) {
    return db.sql("SELECT count(*) FROM outbox_messages WHERE message_key = ?")
        .param(orderId)
        .query(Integer.class)
        .single();
  }

  private static String someone() {
    return "user-" + UUID.randomUUID();
  }
}
