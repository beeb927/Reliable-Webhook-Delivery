package io.beeb927.webhooks;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

import static org.junit.jupiter.api.Assertions.*;

class RecoveryScenarioTest {
    private final HttpClient client = HttpClient.newHttpClient();
    private final ObjectMapper mapper = new ObjectMapper();

    @TempDir
    Path temp;

    @Test
    void concurrentSubmissionsAndReplayKeepOneDurableDelivery() throws Exception {
        var hits = new AtomicInteger();
        var validSignatures = new AtomicInteger();
        var receiverStatus = new AtomicInteger(503);
        var receiver = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        receiver.createContext("/", exchange -> {
            try (exchange) {
                hits.incrementAndGet();
                String id = exchange.getRequestHeaders().getFirst("X-Webhook-Id");
                String signature = exchange.getRequestHeaders().getFirst("X-Webhook-Signature");
                byte[] body = exchange.getRequestBody().readAllBytes();
                boolean valid = expectedSignature(id, body).equals(signature);
                if (valid) {
                    validSignatures.incrementAndGet();
                }
                exchange.sendResponseHeaders(valid ? receiverStatus.get() : 401, -1);
            }
        });
        receiver.start();

        var broker = new RecordingBroker();
        UUID id;
        try {
            try (var app = start(receiver)) {
                String api = api(app);
                try (var pool = Executors.newFixedThreadPool(16)) {
                    List<Future<HttpResponse<String>>> calls = new ArrayList<>();
                    for (int i = 0; i < 100; i++) {
                        calls.add(pool.submit(() -> request(api, "/events", "{\"order\":927}", "order-927")));
                    }
                    id = null;
                    for (var call : calls) {
                        var reply = call.get();
                        assertEquals(202, reply.statusCode());
                        UUID returned = UUID.fromString(json(reply).get("deliveryId").asText());
                        if (id == null) {
                            id = returned;
                        }
                        assertEquals(id, returned);
                    }
                }
                assertEquals(409, request(api, "/events", "{\"order\":928}", "order-927").statusCode());
                assertEquals(409, request(api, "/events/" + id + "/replay", "", null).statusCode());

                var store = app.getBean(DeliveryStore.class);
                var publisher = new PublicationWorker(store, broker);
                assertEquals(1, store.pending().size());
                publisher.publishPending();
                assertEquals(1, store.pending().size(), "A broker nack must not discard the outbox entry");
                broker.confirm = true;
                publisher.publishPending();
                assertEquals(0, store.pending().size());
                assertEquals(1, broker.messages.size());

                var worker = app.getBean(DeliveryWorker.class);
                worker.deliver(broker.messages.getFirst());
                worker.deliver(broker.messages.getFirst());
                assertHistory(api, id, "QUEUED", List.of(503));
                // A late confirm for attempt 1 must not erase the attempt 2 publication.
                store.published(new DeliveryStore.Publication(id, 1, 0));
                assertEquals(1, store.pending().size());

                publisher.publishPending();
                worker.deliver(broker.messages.getLast());
                assertHistory(api, id, "QUEUED", List.of(503, 503));

                publisher.publishPending();
                assertThrows(AmqpRejectAndDontRequeueException.class, () -> worker.deliver(broker.messages.getLast()));
                assertHistory(api, id, "FAILED", List.of(503, 503, 503));
                assertEquals(3, hits.get());
            }

            try (var restarted = start(receiver)) {
                String api = api(restarted);
                assertHistory(api, id, "FAILED", List.of(503, 503, 503));
                assertEquals(id.toString(), json(request(api, "/events", "{\"order\":927}", "order-927"))
                        .get("deliveryId").asText());
                receiverStatus.set(204);
                assertEquals(202, request(api, "/events/" + id + "/replay", "", null).statusCode());
                assertEquals(409, request(api, "/events/" + id + "/replay", "", null).statusCode());

                new PublicationWorker(restarted.getBean(DeliveryStore.class), broker).publishPending();
                var worker = restarted.getBean(DeliveryWorker.class);
                assertEquals(4, broker.messages.size());
                worker.deliver(broker.messages.getFirst());
                assertEquals(3, hits.get(), "A stale queue message must not run after replay");
                worker.deliver(broker.messages.getLast());
                worker.deliver(broker.messages.getLast());
                var attempts = assertHistory(api, id, "DELIVERED", List.of(503, 503, 503, 204));
                assertEquals(2, attempts.get(3).get("cycle").asInt());
                assertEquals(1, attempts.get(3).get("attempt").asInt());
                assertEquals(4, hits.get(), "Re-delivering a completed queue message must not send more HTTP requests");
                assertEquals(4, validSignatures.get());

                receiverStatus.set(400);
                var rejected = json(request(api, "/events", "{\"order\":930}", null));
                var rejectedId = UUID.fromString(rejected.get("deliveryId").asText());
                new PublicationWorker(restarted.getBean(DeliveryStore.class), broker).publishPending();
                assertThrows(AmqpRejectAndDontRequeueException.class, () -> worker.deliver(broker.messages.getLast()));
                assertHistory(api, rejectedId, "FAILED", List.of(400));
                assertEquals(5, hits.get());
            }
        } finally {
            receiver.stop(0);
        }
    }

    private ConfigurableApplicationContext start(HttpServer receiver) {
        return SpringApplication.run(WebhookApplication.class, "--server.port=0",
                "--server.address=127.0.0.1", "--spring.rabbitmq.listener.simple.auto-startup=false",
                "--webhook.publisher-enabled=false", "--webhook.initial-retry-delay=0ms",
                "--webhook.secret=scenario-secret", "--spring.datasource.url=jdbc:h2:file:" + temp.resolve("deliveries"),
                "--webhook.target-url=http://127.0.0.1:" + receiver.getAddress().getPort() + "/webhooks");
    }

    private String api(ConfigurableApplicationContext app) {
        return "http://127.0.0.1:" + app.getEnvironment().getProperty("local.server.port");
    }

    private JsonNode assertHistory(String api, UUID id, String state, List<Integer> expected) throws Exception {
        var body = json(request(api, "/events/" + id, null, null));
        assertEquals(state, body.get("status").asText());
        var attempts = body.get("attempts");
        var observed = new ArrayList<Integer>();
        attempts.forEach(attempt -> observed.add(attempt.get("httpStatus").asInt()));
        assertEquals(expected, observed);
        return attempts;
    }

    private JsonNode json(HttpResponse<String> response) throws Exception {
        return mapper.readTree(response.body());
    }

    private HttpResponse<String> request(String api, String path, String body, String key) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(api + path)).timeout(Duration.ofSeconds(10));
        if (body != null) {
            builder.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
        }
        if (key != null) {
            builder.header("Idempotency-Key", key);
        }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private String expectedSignature(String id, byte[] body) {
        try {
            var mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec("scenario-secret".getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            mac.update((id + ".").getBytes(StandardCharsets.UTF_8));
            return "sha256=" + HexFormat.of().formatHex(mac.doFinal(body));
        } catch (java.security.GeneralSecurityException exception) {
            throw new AssertionError(exception);
        }
    }

    private static final class RecordingBroker extends RabbitTemplate {
        private final List<Message> messages = new ArrayList<>();
        private boolean confirm;

        @Override
        public void send(String exchange, String routingKey, Message message, CorrelationData correlation) {
            assertEquals("", exchange);
            assertEquals(WebhookApplication.QUEUE, routingKey);
            if (confirm) {
                messages.add(message);
            }
            correlation.getFuture().complete(new CorrelationData.Confirm(confirm, null));
        }
    }
}
