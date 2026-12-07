package io.beeb927.webhooks;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(
        name = "webhook.publisher-enabled", havingValue = "true", matchIfMissing = true)
@Component
class PublicationWorker {
    static final String CYCLE_HEADER = "delivery-cycle";
    static final String ATTEMPT_HEADER = "completed-attempts";
    private static final Logger log = LoggerFactory.getLogger(PublicationWorker.class);
    private final DeliveryStore store;
    private final RabbitTemplate broker;

    PublicationWorker(DeliveryStore store, RabbitTemplate broker) {
        this.store = store;
        this.broker = broker;
    }

    @Scheduled(fixedDelayString = "${webhook.publisher-delay:500}")
    void publishPending() {
        for (var item : store.pending()) {
            var properties = new MessageProperties();
            properties.setMessageId(item.id().toString());
            properties.setHeader(CYCLE_HEADER, item.cycle());
            properties.setHeader(ATTEMPT_HEADER, item.completedAttempts());
            properties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
            var correlation = new CorrelationData(UUID.randomUUID().toString());
            try {
                broker.send("", WebhookApplication.QUEUE, new Message(new byte[0], properties), correlation);
                if (!correlation.getFuture().get(3, TimeUnit.SECONDS).isAck()
                        || correlation.getReturned() != null) {
                    log.warn("Broker did not confirm publication for delivery {}", item.id());
                    return;
                }
                store.published(item);
            } catch (AmqpException | ExecutionException | TimeoutException exception) {
                log.warn("Publication remains pending for delivery {} ({})", item.id(),
                        exception.getClass().getSimpleName());
                return;
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
