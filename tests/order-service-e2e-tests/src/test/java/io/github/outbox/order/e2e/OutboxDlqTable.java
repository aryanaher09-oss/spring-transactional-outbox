
package io.github.outbox.order.e2e;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

final class OutboxDlqTable {

    private final JdbcClient jdbc;

    OutboxDlqTable() {
        this.jdbc = JdbcClient.create(new DriverManagerDataSource(
                OrderEndToEndContainers.POSTGRES.getJdbcUrl(),
                OrderEndToEndContainers.POSTGRES.getUsername(),
                OrderEndToEndContainers.POSTGRES.getPassword()
        ));
    }

    void insert(UUID id, String eventType, String payloadType, String payload) {
        jdbc.sql("""
                INSERT INTO outbox_dlq_events (
                    id, status, dlq_status, event_type, payload_type,
                    payload, retry_count, next_retry_at,
                    created_at, updated_at, moved_at
                )
                VALUES (
                    :id, 'FAILED', 'MOVED', :eventType, :payloadType,
                    :payload, 0, clock_timestamp(),
                    clock_timestamp(), clock_timestamp(), clock_timestamp()
                )
                """)
                .param("id", id)
                .param("eventType", eventType)
                .param("payloadType", payloadType)
                .param("payload", payload)
                .update();
    }

    boolean exists(UUID id) {
        return jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM outbox_dlq_events WHERE id = :id
                )
                """)
                .param("id", id)
                .query(Boolean.class)
                .single();
    }
}
