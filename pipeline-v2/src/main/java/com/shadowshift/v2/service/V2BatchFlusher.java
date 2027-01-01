package com.shadowshift.v2.service;

import com.shadowshift.common.migration.PipelineVersion;
import com.shadowshift.v2.state.UserSpendSnapshot;
import com.shadowshift.v2.state.V2RedisStateStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.PreparedStatement;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class V2BatchFlusher {

    private static final Logger log = LoggerFactory.getLogger(V2BatchFlusher.class);
    private static final Set<String> ALLOWED_TARGET_TABLES = Set.of("v2_shadow_state", "user_spend_serving");

    private final V2RedisStateStore stateStore;
    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;
    private final String targetTable;
    private final String batchUpsertSql;
    private final int flushBatchSize;

    private final AtomicLong totalFlushes = new AtomicLong(0);
    private final AtomicLong totalRowsFlushed = new AtomicLong(0);
    private final AtomicLong totalFlushNanos = new AtomicLong(0);
    private final AtomicLong flushErrors = new AtomicLong(0);

    public V2BatchFlusher(
            V2RedisStateStore stateStore,
            JdbcTemplate jdbcTemplate,
            TransactionTemplate transactionTemplate,
            @Value("${shadowshift.v2.target-table:v2_shadow_state}") String targetTable,
            @Value("${shadowshift.v2.flush-batch-size:200}") int flushBatchSize
    ) {
        if (!ALLOWED_TARGET_TABLES.contains(targetTable)) {
            throw new IllegalArgumentException("Unsupported V2 target table: " + targetTable);
        }
        this.stateStore = stateStore;
        this.jdbcTemplate = jdbcTemplate;
        this.transactionTemplate = transactionTemplate;
        this.targetTable = targetTable;
        this.flushBatchSize = flushBatchSize;
        this.batchUpsertSql = """
                INSERT INTO %s (
                    user_id, total_spend, order_count, updated_by_version, last_event_ts, updated_at
                )
                VALUES (?, ?, ?, ?, ?, NOW())
                ON CONFLICT (user_id) DO UPDATE SET
                    total_spend        = EXCLUDED.total_spend,
                    order_count        = EXCLUDED.order_count,
                    updated_by_version = EXCLUDED.updated_by_version,
                    last_event_ts      = EXCLUDED.last_event_ts,
                    updated_at         = NOW()
                """.formatted(targetTable);

        log.info("V2BatchFlusher initialized (targetTable={}, flushBatchSize={})", targetTable, flushBatchSize);
    }

    @Scheduled(fixedDelayString = "${shadowshift.v2.flush-interval-ms:1000}")
    public void flushDirtyUsers() {
        List<String> dirtyUserIds = stateStore.popDirtyUsers(flushBatchSize);
        if (dirtyUserIds.isEmpty()) {
            return;
        }

        List<UserSpendSnapshot> snapshots = stateStore.fetchSnapshots(dirtyUserIds);
        if (snapshots.isEmpty()) {
            return;
        }

        long startNanos = System.nanoTime();
        try {
            transactionTemplate.executeWithoutResult(status ->
                    jdbcTemplate.batchUpdate(batchUpsertSql, snapshots, snapshots.size(),
                            (PreparedStatement ps, UserSpendSnapshot snap) -> {
                                ps.setString(1, snap.userId());
                                ps.setBigDecimal(2, snap.totalSpend());
                                ps.setLong(3, snap.orderCount());
                                ps.setString(4, PipelineVersion.V2.name());
                                ps.setObject(5, OffsetDateTime.ofInstant(snap.lastEventTs(), ZoneOffset.UTC));
                            })
            );

            long elapsedNanos = System.nanoTime() - startNanos;
            totalFlushes.incrementAndGet();
            totalRowsFlushed.addAndGet(snapshots.size());
            totalFlushNanos.addAndGet(elapsedNanos);

            log.info("[V2 Flush] table={} | batchRows={} | flushMs={} | totalFlushes={} | totalRowsFlushed={}",
                    targetTable,
                    snapshots.size(),
                    String.format("%.2f", elapsedNanos / 1_000_000.0),
                    totalFlushes.get(),
                    totalRowsFlushed.get());
        } catch (Exception ex) {
            flushErrors.incrementAndGet();
            stateStore.requeueDirtyUsers(dirtyUserIds);
            log.error("V2 batch flush failed for {} users; requeued to Redis: {}",
                    dirtyUserIds.size(), ex.getMessage(), ex);
        }
    }

    public String getTargetTable() {
        return targetTable;
    }

    public long getTotalFlushes() {
        return totalFlushes.get();
    }

    public long getTotalRowsFlushed() {
        return totalRowsFlushed.get();
    }

    public long getFlushErrors() {
        return flushErrors.get();
    }

    public double getAvgFlushMs() {
        long flushes = totalFlushes.get();
        if (flushes == 0) {
            return 0.0;
        }
        return (totalFlushNanos.get() / 1_000_000.0) / flushes;
    }
}