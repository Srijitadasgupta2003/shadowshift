package com.shadowshift.migrationController.impl;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.common.migration.PipelineVersion;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.repository.MigrationJobRepository;
import com.shadowshift.migrationController.spi.RollbackAndRepairer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Objects;

@Component
public class StandbyRollbackAndRepairer implements RollbackAndRepairer {

    private static final Logger log = LoggerFactory.getLogger(StandbyRollbackAndRepairer.class);

    private static final String COUNT_DIRTY_V2_ROWS_SQL = """
            SELECT COUNT(*)
            FROM user_spend_serving
            WHERE updated_by_version = 'V2'
              AND updated_at >= :scanStart
            """;

    private static final String REPAIR_DIRTY_ROWS_FROM_V1_SQL = """
            UPDATE user_spend_serving s
            SET total_spend        = v1.total_spend,
                order_count        = v1.order_count,
                updated_by_version = 'V1',
                last_event_ts      = v1.last_event_ts,
                updated_at         = NOW()
            FROM v1_shadow_state v1
            WHERE s.user_id = v1.user_id
              AND s.updated_by_version = 'V2'
              AND s.updated_at >= :scanStart
            """;

    private final StringRedisTemplate redisTemplate;
    private final JdbcClient jdbcClient;
    private final TransactionTemplate transactionTemplate;
    private final MigrationJobRepository jobRepository;
    private final long inFlightFenceMs;
    private final long clockSkewBufferSeconds;

    public StandbyRollbackAndRepairer(
            StringRedisTemplate redisTemplate,
            JdbcClient jdbcClient,
            TransactionTemplate transactionTemplate,
            MigrationJobRepository jobRepository,
            @Value("${shadowshift.rollback.in-flight-fence-ms:250}") long inFlightFenceMs,
            @Value("${shadowshift.rollback.clock-skew-buffer-seconds:2}") long clockSkewBufferSeconds
    ) {
        this.redisTemplate = redisTemplate;
        this.jdbcClient = jdbcClient;
        this.transactionTemplate = transactionTemplate;
        this.jobRepository = jobRepository;
        this.inFlightFenceMs = inFlightFenceMs;
        this.clockSkewBufferSeconds = clockSkewBufferSeconds;
    }

    @Override
    public RollbackReport rollbackAndRepair(MigrationJob job, String triggerReason) {
        Objects.requireNonNull(job, "job must not be null");
        if (triggerReason == null || triggerReason.isBlank()) {
            throw new IllegalArgumentException("triggerReason must not be null or blank");
        }
        if (!job.currentStage().canRollbackTo(MigrationStage.SHADOW)) {
            throw new IllegalStateException(
                    "Cannot rollback jobId=" + job.jobId()
                            + " from stage=" + job.currentStage() + " (rollback only valid from REVERSE_SHADOW)"
            );
        }

        long startNanos = System.nanoTime();
        Instant incidentWindowStart = job.stageEnteredAt();
        OffsetDateTime scanStart = OffsetDateTime.ofInstant(
                incidentWindowStart.minusSeconds(clockSkewBufferSeconds).truncatedTo(ChronoUnit.MICROS),
                ZoneOffset.UTC
        );

        //Revoke V2 live serving writes immediately and restore warm V1 in Redis
        redisTemplate.opsForValue().set(
                ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY,
                PipelineVersion.V1.name()
        );
        long cutbackMs = (System.nanoTime() - startNanos) / 1_000_000L;
        log.error("[ROLLBACK STEP 1/3] jobId={} | Serving writer flipped V2 -> V1 in {}ms | trigger={}",
                job.jobId(), cutbackMs, triggerReason);

        //Wait briefly so any in-flight V2 JDBC batch transaction finishes committing
        waitForInFlightV2Fence();

        //Atomically detect & repair all V2-stamped dirty rows from warm v1_shadow_state
        RepairCounts repairCounts = transactionTemplate.execute(status -> {
            int dirtyBefore = jdbcClient.sql(COUNT_DIRTY_V2_ROWS_SQL)
                    .param("scanStart", scanStart, Types.TIMESTAMP_WITH_TIMEZONE)
                    .query(Integer.class)
                    .single();

            int repaired = jdbcClient.sql(REPAIR_DIRTY_ROWS_FROM_V1_SQL)
                    .param("scanStart", scanStart, Types.TIMESTAMP_WITH_TIMEZONE)
                    .update();

            int remainingAfter = jdbcClient.sql(COUNT_DIRTY_V2_ROWS_SQL)
                    .param("scanStart", scanStart, Types.TIMESTAMP_WITH_TIMEZONE)
                    .query(Integer.class)
                    .single();

            return new RepairCounts(dirtyBefore, repaired, remainingAfter);
        });

        if (repairCounts == null) {
            throw new IllegalStateException("Repair transaction returned null result for jobId=" + job.jobId());
        }

        if (repairCounts.remainingDirtyAfter() > 0) {
            log.warn("[ROLLBACK] jobId={} | {} V2 rows still remaining after first pass (V1 shadow may still be catching up); running second repair pass",
                    job.jobId(), repairCounts.remainingDirtyAfter());
            Integer extraRepaired = transactionTemplate.execute(status ->
                    jdbcClient.sql(REPAIR_DIRTY_ROWS_FROM_V1_SQL)
                            .param("scanStart", scanStart, Types.TIMESTAMP_WITH_TIMEZONE)
                            .update()
            );
            int totalRepaired = repairCounts.repaired() + (extraRepaired != null ? extraRepaired : 0);
            repairCounts = new RepairCounts(repairCounts.dirtyBefore(), totalRepaired, 0);
        }

        Instant completedAt = Instant.now();
        long totalRecoveryMs = (System.nanoTime() - startNanos) / 1_000_000L;

        //Persist durable rollback record & recovery metrics in migration_jobs
        boolean recorded = jobRepository.recordRollback(
                job.jobId(),
                job.version(),
                MigrationStage.SHADOW,
                completedAt,
                totalRecoveryMs,
                repairCounts.repaired(),
                triggerReason
        );

        if (!recorded) {
            throw new IllegalStateException(
                    "Optimistic lock conflict recording rollback for jobId=" + job.jobId()
                            + " (expectedVersion=" + job.version() + ")"
            );
        }

        log.warn("[ROLLBACK COMPLETE] jobId={} | {} -> SHADOW | restoredWriter=V1 | dirtyDetected={} | repairedFromV1={} | totalRecoveryMs={}ms",
                job.jobId(),
                job.currentStage(),
                repairCounts.dirtyBefore(),
                repairCounts.repaired(),
                totalRecoveryMs);

        return new RollbackReport(
                job.jobId(),
                job.currentStage(),
                MigrationStage.SHADOW,
                PipelineVersion.V1.name(),
                incidentWindowStart,
                completedAt,
                totalRecoveryMs,
                repairCounts.dirtyBefore(),
                repairCounts.repaired(),
                triggerReason
        );
    }

    private void waitForInFlightV2Fence() {
        if (inFlightFenceMs <= 0) {
            return;
        }
        try {
            Thread.sleep(inFlightFenceMs);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private record RepairCounts(int dirtyBefore, int repaired, int remainingDirtyAfter) {}
}