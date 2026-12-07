package io.beeb927.webhooks;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.ImmediateRequeueAmqpException;
import org.springframework.dao.DataAccessException;
import org.springframework.transaction.support.TransactionTemplate;
import io.beeb927.webhooks.DeliveryStore.Status;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
class DeliveryWorker {
    private static final Logger log = LoggerFactory.getLogger(DeliveryWorker.class);
    private static final int MAX_ATTEMPTS = 3;
    private final HttpClient client;
    private final DeliveryStore store;
    private final TransactionTemplate transactions;
    private final URI target;
    private final byte[] secret;
    private final Duration initialDelay;

    DeliveryWorker(HttpClient client, DeliveryStore store, TransactionTemplate transactions, @Value("${webhook.target-url}") URI target,
                   @Value("${webhook.secret}") String secret,
                   @Value("${webhook.initial-retry-delay}") Duration initialDelay) {
        this.client = client;
        this.store = store;
        this.transactions = transactions;
        if (!("http".equals(target.getScheme()) || "https".equals(target.getScheme()))
                || target.getHost() == null || target.getUserInfo() != null) {
            throw new IllegalArgumentException("Configure an HTTP(S) receiver URL without user info");
        }
        if (secret.isBlank()) {
            throw new IllegalArgumentException("Configure a webhook signing secret");
        }
        this.target = target;
        this.secret = secret.getBytes(StandardCharsets.UTF_8);
        if (initialDelay.isNegative()) {
            throw new IllegalArgumentException("Retry delay must be nonnegative");
        }
        this.initialDelay = initialDelay;
    }

    @RabbitListener(queues = WebhookApplication.QUEUE)
    void deliver(Message message) {
        String messageId = message.getMessageProperties().getMessageId();
        Object cycle = message.getMessageProperties().getHeader(PublicationWorker.CYCLE_HEADER);
        if (messageId == null || !(cycle instanceof Integer generation)) {
            throw new AmqpRejectAndDontRequeueException("Missing delivery ID or cycle");
        }
        UUID id;
        try {
            id = UUID.fromString(messageId);
        } catch (IllegalArgumentException exception) {
            throw new AmqpRejectAndDontRequeueException("Invalid delivery ID", exception);
        }

        Object attemptHeader = message.getMessageProperties().getHeader(PublicationWorker.ATTEMPT_HEADER);
        if (attemptHeader != null && !(attemptHeader instanceof Integer)) {
            throw new AmqpRejectAndDontRequeueException("Invalid delivery attempt");
        }
        Integer completedAttempts = (Integer) attemptHeader;
        try {
            boolean failed = Boolean.TRUE.equals(transactions.execute(
                    transaction -> attemptDelivery(id, generation, completedAttempts)));
            if (failed) {
                throw new AmqpRejectAndDontRequeueException("Delivery failed: " + id);
            }
        } catch (DataAccessException exception) {
            throw new ImmediateRequeueAmqpException("Delivery state could not be recorded", exception);
        }
    }

    private boolean attemptDelivery(UUID id, int generation, Integer completedAttempts) {
        var delivery = store.byId(id, true);
        if (delivery == null || delivery.cycle() != generation) {
            return false;
        }
        if (delivery.status() == Status.FAILED) {
            // Reject a redelivered final attempt even if the previous worker committed before it could reject.
            return completedAttempts != null && delivery.attempts() == completedAttempts + 1;
        }
        if (delivery.status() != Status.QUEUED) {
            return false;
        }
        if (completedAttempts == null) {
            store.rescheduleLegacyDelivery(id);
            return false;
        }
        if (delivery.attempts() != completedAttempts) {
            return false;
        }

        byte[] body = delivery.payload().getBytes(StandardCharsets.UTF_8);
        HttpRequest request = HttpRequest.newBuilder(target)
                .header("Content-Type", "application/json")
                .header("X-Webhook-Id", id.toString())
                .header("X-Webhook-Signature", sign(id.toString(), body))
                .timeout(Duration.ofSeconds(5))
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();

        Integer status = null;
        String error = null;
        try {
            var response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            status = response.statusCode();
            response.body().close();
        } catch (IOException exception) {
            if (status == null) {
                error = exception.getClass().getSimpleName();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new ImmediateRequeueAmqpException("HTTP request interrupted", exception);
        }

        int attempt = delivery.attempts() + 1;
        Status result = Status.FAILED;
        OffsetDateTime next = null;
        if (status != null && status >= 200 && status < 300) {
            result = Status.DELIVERED;
        } else if (attempt < MAX_ATTEMPTS && (status == null || isRetryable(status))) {
            result = Status.QUEUED;
            next = OffsetDateTime.now().plus(initialDelay.multipliedBy(1L << (attempt - 1)));
        }
        store.record(delivery, status, error, result, next);
        log.info("delivery={} cycle={} attempt={} status={} error={}", id, generation, attempt, status, error);
        return result == Status.FAILED;
    }

    private boolean isRetryable(int status) {
        return status == 408 || status == 429 || status >= 500 && status < 600;
    }

    private String sign(String id, byte[] body) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            mac.update((id + ".").getBytes(StandardCharsets.UTF_8));
            return "sha256=" + HexFormat.of().formatHex(mac.doFinal(body));
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("Cannot sign webhook", ex);
        }
    }
}
