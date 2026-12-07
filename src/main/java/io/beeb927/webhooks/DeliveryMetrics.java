package io.beeb927.webhooks;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.util.Locale;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
class DeliveryMetrics implements MeterBinder {
    private final JdbcTemplate jdbc;

    DeliveryMetrics(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        for (var state : DeliveryStore.Status.values()) {
            Gauge.builder("webhook.deliveries", jdbc, db -> db.queryForObject(
                            "SELECT COUNT(*) FROM deliveries WHERE delivery_status = ?", Long.class, state.name()))
                    .description("Persisted delivery records by current status")
                    .tag("status", state.name().toLowerCase(Locale.ROOT))
                    .register(registry);
        }

        count(registry, "webhook.outbox.pending", "Delivery records awaiting broker confirmation", """
                SELECT COUNT(*) FROM deliveries WHERE publication_pending AND delivery_status = 'QUEUED'
                """);
        count(registry, "webhook.retries.waiting", "Scheduled retries whose eligible time is in the future", """
                SELECT COUNT(*) FROM deliveries WHERE delivery_status = 'QUEUED'
                    AND next_attempt_at > CURRENT_TIMESTAMP
                """);
        Gauge.builder("webhook.queue.oldest", jdbc, db -> db.queryForObject("""
                        SELECT COALESCE(DATEDIFF('MILLISECOND', MIN(created_at), CURRENT_TIMESTAMP), 0)
                        FROM deliveries WHERE delivery_status = 'QUEUED'
                        """, Long.class) / 1000.0)
                .description("Age of the oldest queued delivery since original submission")
                .baseUnit("seconds")
                .register(registry);

        Gauge.builder("webhook.attempts.recorded", jdbc, db -> db.queryForObject("""
                        SELECT COUNT(*) FROM delivery_attempts WHERE http_status BETWEEN 200 AND 299
                        """, Long.class))
                .description("Persisted HTTP attempts by outcome, including replay")
                .tag("outcome", "succeeded")
                .register(registry);
        Gauge.builder("webhook.attempts.recorded", jdbc, db -> db.queryForObject("""
                        SELECT COUNT(*) FROM delivery_attempts
                        WHERE http_status IS NULL OR http_status NOT BETWEEN 200 AND 299
                        """, Long.class))
                .description("Persisted HTTP attempts by outcome, including replay")
                .tag("outcome", "failed")
                .register(registry);
    }

    private void count(MeterRegistry registry, String name, String description, String query) {
        Gauge.builder(name, jdbc, db -> db.queryForObject(query, Long.class))
                .description(description)
                .register(registry);
    }
}
