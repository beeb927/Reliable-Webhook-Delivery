package io.beeb927.webhooks;

import java.net.http.HttpClient;
import java.time.Duration;

import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@org.springframework.scheduling.annotation.EnableScheduling
@SpringBootApplication
public class WebhookApplication {
    static final String QUEUE = "webhook.deliveries";
    static final String DEAD_QUEUE = "webhook.failed";

    public static void main(String[] args) {
        SpringApplication.run(WebhookApplication.class, args);
    }

    @Bean
    Declarables queues() {
        return new Declarables(
                QueueBuilder.durable(QUEUE).deadLetterExchange("")
                        .deadLetterRoutingKey(DEAD_QUEUE).build(),
                QueueBuilder.durable(DEAD_QUEUE).build());
    }

    @Bean
    HttpClient webhookHttpClient() {
        return HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }
}
