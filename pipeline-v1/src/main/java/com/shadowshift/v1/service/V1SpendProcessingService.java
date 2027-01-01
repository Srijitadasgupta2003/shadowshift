package com.shadowshift.v1.service;

import com.shadowshift.common.event.OrderPlacedEvent;
import com.shadowshift.common.migration.PipelineVersion;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

@Service
public class V1SpendProcessingService {

    private static final String INSERT_DEDUP_SQL = """
            INSERT INTO v1_processed_events (event_id)
            VALUES (:eventId)
            ON CONFLICT (event_id) DO NOTHING
            """;

    private static final String UPSERT_V1_SHADOW_SQL = """
            INSERT INTO v1_shadow_state (
                user_id, total_spend, order_count, updated_by_version, last_event_ts, updated_at
            )
            VALUES (:userId, :amount, 1, :version, :eventTs, NOW())
            ON CONFLICT (user_id) DO UPDATE SET
                total_spend        = v1_shadow_state.total_spend + EXCLUDED.total_spend,
                order_count        = v1_shadow_state.order_count + 1,
                updated_by_version = EXCLUDED.updated_by_version,
                last_event_ts      = GREATEST(v1_shadow_state.last_event_ts, EXCLUDED.last_event_ts),
                updated_at         = NOW()
            RETURNING total_spend, order_count, last_event_ts
            """;

    private static final String MIRROR_SERVING_SNAPSHOT_SQL = """
            INSERT INTO user_spend_serving (
                user_id, total_spend, order_count, updated_by_version, last_event_ts, updated_at
            )
            VALUES (:userId, :totalSpend, :orderCount, :version, :lastEventTs, NOW())
            ON CONFLICT (user_id) DO UPDATE SET
                total_spend        = EXCLUDED.total_spend,
                order_count        = EXCLUDED.order_count,
                updated_by_version = EXCLUDED.updated_by_version,
                last_event_ts      = EXCLUDED.last_event_ts,
                updated_at         = NOW()
            """;

    private final JdbcClient jdbcClient;
    private final V1ActiveWriterRouter writerRouter;

    public V1SpendProcessingService(JdbcClient jdbcClient, V1ActiveWriterRouter writerRouter) {
        this.jdbcClient = jdbcClient;
        this.writerRouter = writerRouter;
    }

    @Transactional
    public ProcessOutcome processEvent(OrderPlacedEvent event) {
        int inserted = jdbcClient.sql(INSERT_DEDUP_SQL)
                .param("eventId", event.eventId())
                .update();

        if (inserted == 0) {
            return ProcessOutcome.DUPLICATE;
        }

        OffsetDateTime eventTs = OffsetDateTime.ofInstant(event.eventTimestamp(), ZoneOffset.UTC);

        ShadowSnapshot snapshot = jdbcClient.sql(UPSERT_V1_SHADOW_SQL)
                .param("userId", event.userId())
                .param("amount", event.amount())
                .param("version", PipelineVersion.V1.name())
                .param("eventTs", eventTs)
                .query((rs, rowNum) -> new ShadowSnapshot(
                        rs.getBigDecimal("total_spend"),
                        rs.getLong("order_count"),
                        rs.getObject("last_event_ts", OffsetDateTime.class)
                ))
                .single();

        if (writerRouter.isV1ServingActive()) {
            jdbcClient.sql(MIRROR_SERVING_SNAPSHOT_SQL)
                    .param("userId", event.userId())
                    .param("totalSpend", snapshot.totalSpend())
                    .param("orderCount", snapshot.orderCount())
                    .param("version", PipelineVersion.V1.name())
                    .param("lastEventTs", snapshot.lastEventTs())
                    .update();
            return ProcessOutcome.APPLIED_AND_MIRRORED;
        }

        return ProcessOutcome.APPLIED_SHADOW_ONLY;
    }

    public enum ProcessOutcome {
        DUPLICATE,
        APPLIED_SHADOW_ONLY,
        APPLIED_AND_MIRRORED
    }

    private record ShadowSnapshot(BigDecimal totalSpend, long orderCount, OffsetDateTime lastEventTs) {}
}