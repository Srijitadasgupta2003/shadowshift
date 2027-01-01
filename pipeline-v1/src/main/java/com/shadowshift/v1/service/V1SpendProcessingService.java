package com.shadowshift.v1.service;

import com.shadowshift.common.event.OrderPlacedEvent;
import com.shadowshift.common.migration.PipelineVersion;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;

@Service
public class V1SpendProcessingService {

    private static final String INSERT_DEDUP_SQL = """
            INSERT INTO v1_processed_events (event_id)
            VALUES (:eventId)
            ON CONFLICT (event_id) DO NOTHING
            """;

    private static final String UPSERT_SERVING_SQL = """
            INSERT INTO user_spend_serving (
                user_id, total_spend, order_count, updated_by_version, last_event_ts, updated_at
            )
            VALUES (:userId, :amount, 1, :version, :eventTs, NOW())
            ON CONFLICT (user_id) DO UPDATE SET
                total_spend        = user_spend_serving.total_spend + EXCLUDED.total_spend,
                order_count        = user_spend_serving.order_count + 1,
                updated_by_version = EXCLUDED.updated_by_version,
                last_event_ts      = GREATEST(user_spend_serving.last_event_ts, EXCLUDED.last_event_ts),
                updated_at         = NOW()
            """;

    private final JdbcClient jdbcClient;

    public V1SpendProcessingService(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    /**
     * Atomically deduplicates and applies a single order event to PostgreSQL.
     *
     * @return true if the event was newly applied; false if it was a duplicate.
     */
    @Transactional
    public boolean processEvent(OrderPlacedEvent event) {
        int inserted = jdbcClient.sql(INSERT_DEDUP_SQL)
                .param("eventId", event.eventId())
                .update();

        if (inserted == 0) {
            return false;
        }

        OffsetDateTime eventTs = OffsetDateTime.ofInstant(event.eventTimestamp(), ZoneOffset.UTC);

        jdbcClient.sql(UPSERT_SERVING_SQL)
                .param("userId", event.userId())
                .param("amount", event.amount())
                .param("version", PipelineVersion.V1.name())
                .param("eventTs", eventTs)
                .update();

        return true;
    }
}