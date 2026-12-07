package io.beeb927.webhooks;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
class DeliveryStore {
    private final JdbcTemplate jdbc;

    DeliveryStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    void insert(UUID id, String key, String payload) {
        jdbc.update("INSERT INTO deliveries (delivery_id, idempotency_key, payload) VALUES (?, ?, ?)",
                id, key, payload);
    }

    Delivery byKey(String key) {
        return jdbc.queryForObject("SELECT * FROM deliveries WHERE idempotency_key = ?", this::map, key);
    }

    Delivery byId(UUID id, boolean lock) {
        String sql = "SELECT * FROM deliveries WHERE delivery_id = ?" + (lock ? " FOR UPDATE" : "");
        return jdbc.query(sql, this::map, id).stream().findFirst().orElse(null);
    }

    List<Publication> pending() {
        return jdbc.query("""
                SELECT delivery_id, delivery_cycle, attempts_in_cycle FROM deliveries
                WHERE publication_pending AND delivery_status = 'QUEUED'
                  AND (next_attempt_at IS NULL OR next_attempt_at <= CURRENT_TIMESTAMP)
                ORDER BY COALESCE(next_attempt_at, created_at), delivery_id LIMIT 32
                """, (rs, i) -> new Publication(rs.getObject(1, UUID.class), rs.getInt(2), rs.getInt(3)));
    }

    void published(Publication publication) {
        jdbc.update("""
                UPDATE deliveries SET publication_pending = FALSE
                WHERE delivery_id = ? AND delivery_cycle = ? AND attempts_in_cycle = ?
                """, publication.id(), publication.cycle(), publication.completedAttempts());
    }

    void rescheduleLegacyDelivery(UUID id) {
        jdbc.update("UPDATE deliveries SET publication_pending = TRUE WHERE delivery_id = ?", id);
    }

    boolean replay(UUID id) {
        return jdbc.update("""
                UPDATE deliveries SET delivery_status = 'QUEUED', delivery_cycle = delivery_cycle + 1,
                    attempts_in_cycle = 0, next_attempt_at = NULL,
                    publication_pending = TRUE, updated_at = CURRENT_TIMESTAMP
                WHERE delivery_id = ? AND delivery_status = 'FAILED'
                """, id) == 1;
    }

    List<Attempt> history(UUID id) {
        return jdbc.query("""
                SELECT * FROM delivery_attempts WHERE delivery_id = ?
                ORDER BY delivery_cycle, attempt_number
                """, (rs, i) -> new Attempt(rs.getInt("delivery_cycle"), rs.getInt("attempt_number"),
                rs.getObject("http_status", Integer.class), rs.getString("transport_error"),
                rs.getObject("attempted_at", OffsetDateTime.class)), id);
    }

    void record(Delivery delivery, Integer httpStatus, String error, Status status, OffsetDateTime next) {
        int attempt = delivery.attempts() + 1;
        jdbc.update("""
                INSERT INTO delivery_attempts (delivery_id, delivery_cycle, attempt_number, http_status,
                    transport_error) VALUES (?, ?, ?, ?, ?)
                """, delivery.id(), delivery.cycle(), attempt, httpStatus, error);
        jdbc.update("""
                UPDATE deliveries SET delivery_status = ?, attempts_in_cycle = ?, next_attempt_at = ?,
                    publication_pending = ?, updated_at = CURRENT_TIMESTAMP WHERE delivery_id = ?
                """, status.name(), attempt, next, status == Status.QUEUED, delivery.id());
    }

    private Delivery map(ResultSet rs, int row) throws SQLException {
        return new Delivery(rs.getObject("delivery_id", UUID.class), rs.getString("payload"),
                Status.valueOf(rs.getString("delivery_status")), rs.getInt("delivery_cycle"),
                rs.getInt("attempts_in_cycle"), rs.getObject("next_attempt_at", OffsetDateTime.class));
    }

    enum Status { QUEUED, DELIVERED, FAILED }

    record Delivery(UUID id, String payload, Status status, int cycle, int attempts, OffsetDateTime nextAttempt) {}
    record Publication(UUID id, int cycle, int completedAttempts) {}
    record Attempt(int cycle, int attempt, Integer httpStatus, String transportError, OffsetDateTime attemptedAt) {}
}
