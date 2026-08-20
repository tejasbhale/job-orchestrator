package com.orchestrator.orderup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Map;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.fasterxml.jackson.databind.JsonNode;
import com.orchestrator.testsupport.TestRedis;

/**
 * The "Order Up!" layer is presentation only — these tests pin exactly that:
 * kitchen vocabulary on /orders, chef attribution once cooked, and the technical /jobs API
 * unchanged underneath (same ids, same raw states).
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "orchestrator.worker.enabled=true",
                "orchestrator.worker.count=1",
                "orchestrator.worker.pop-timeout=250ms"
        })
class OrderUpApiIntegrationTest {

    private static TestRedis redis;

    @Autowired
    private TestRestTemplate rest;

    @LocalServerPort
    private int serverPort;

    @BeforeAll
    static void startRedis() {
        redis = TestRedis.startOrSkip();
    }

    @AfterAll
    static void stopRedis() {
        if (redis != null) {
            redis.stop();
        }
    }

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.port", () -> redis.port());
    }

    @Test
    void ordersApiSpeaksKitchenWhileJobsApiStaysTechnical() {
        // Place an order through the kitchen API (POST /orders — same request shape as /jobs).
        // Deliberately NOT using /orders/demo here: its "normal" flavor routes through
        // orchestrator.downstream.default-url, which this test doesn't control the resolution
        // timing of under RANDOM_PORT. Pointing targetService straight at this test's own
        // @LocalServerPort is the same proven pattern every other integration test in this
        // suite already uses, and it's what /orders/demo itself is only a convenience over.
        String target = "http://localhost:" + serverPort + "/mock/downstream";
        Map<String, Object> body = Map.of(
                "type", "Pad Thai", "payload", Map.of("flavor", "normal"), "targetService", target);
        ResponseEntity<JsonNode> created = rest.postForEntity("/orders", body, JsonNode.class);
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        JsonNode order = created.getBody();
        assertThat(order.get("status").asText()).isEqualTo("Queued");   // kitchen label
        assertThat(order.get("state").asText()).isEqualTo("QUEUED");    // technical state alongside
        String id = order.get("orderId").asText();

        // The SAME job is visible on the technical API, with raw enum vocabulary. (No exact
        // state asserted: the worker may already have claimed it — that's a race we'd lose.)
        JsonNode job = rest.getForObject("/jobs/" + id, JsonNode.class);
        assertThat(job.get("id").asText()).isEqualTo(id);
        assertThat(job.get("state").asText())
                .isIn("QUEUED", "RUNNING", "RETRYING", "COMPLETED");    // raw names, not kitchen labels
        assertThat(job.has("status")).isFalse();                        // no kitchen fields leak into /jobs

        // Once cooked: Done, and the chef who cooked it is attributed.
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            JsonNode done = rest.getForObject("/orders/" + id, JsonNode.class);
            assertThat(done.get("status").asText()).isEqualTo("Done");
            assertThat(done.get("chef").asText()).isEqualTo("Chef 1"); // count=1, offset=0
            assertThat(done.get("attempts").asInt()).isEqualTo(1);
        });

        // And the listing endpoint (the kanban board's poll target) contains it.
        JsonNode list = rest.getForObject("/orders", JsonNode.class);
        boolean found = false;
        for (JsonNode o : list) {
            if (o.get("orderId").asText().equals(id)) {
                found = true;
                assertThat(o.get("status").asText()).isEqualTo("Done");
            }
        }
        assertThat(found).as("order %s in /orders listing", id).isTrue();
    }
}
