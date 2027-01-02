package com.shadowshift.migrationController;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.common.migration.PipelineVersion;
import com.shadowshift.migrationController.lag.LagSnapshot;
import com.shadowshift.migrationController.lag.PipelineReadiness;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.model.MigrationJobStatus;
import com.shadowshift.migrationController.parity.ParityAuditRecord;
import com.shadowshift.migrationController.parity.ParityStatus;
import com.shadowshift.migrationController.reconciler.MigrationReconcilerService;
import com.shadowshift.migrationController.repository.MigrationJobRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@TestPropertySource(properties = {
        "shadowshift.scheduling.enabled=false"
})
class MigrationReconcilerIntegrationTest {

    private static final String TEST_JOB_ID = "it-reconciler-lifecycle";
    private static final String TEST_USER_ID = "it-rec-user-01";

    @Autowired
    private MigrationReconcilerService reconcilerService;

    @Autowired
    private MigrationJobRepository jobRepository;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private JdbcClient jdbcClient;

    private String originalActiveWriter;

    @BeforeEach
    void setUp() {
        originalActiveWriter = redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY);
        cleanup();
    }

    @AfterEach
    void tearDown() {
        cleanup();
        if (originalActiveWriter == null) {
            redisTemplate.delete(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY);
        } else {
            redisTemplate.opsForValue().set(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY, originalActiveWriter);
        }
    }

    @Test
    void reconcilesPromotionSelfHealsRedisAndAutoRollsBackOnLiveDrift() {
        Instant t0 = Instant.now().minusSeconds(20);
        MigrationJob job = jobRepository.createJob(TEST_JOB_ID, MigrationStage.CLEANUP, 10L, t0);

        redisTemplate.opsForValue().set(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY, PipelineVersion.V2.name());

        Instant t1 = t0.plusSeconds(2);
        reconcilerService.reconcileJob(job, caughtUp(t1), passParity(t1), t1);
        assertThat(redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY)).isEqualTo("V1");

        //Accumulate streak across ticks (surviving simulated restart by re-loading purely from Postgres)
        job = jobRepository.findById(TEST_JOB_ID).orElseThrow();
        Instant t2 = t1.plusSeconds(6);
        reconcilerService.reconcileJob(job, caughtUp(t2), passParity(t2), t2);

        job = jobRepository.findById(TEST_JOB_ID).orElseThrow();
        assertThat(job.healthyStreakSeconds()).isEqualTo(6L);
        assertThat(job.currentStage()).isEqualTo(MigrationStage.SHADOW);

        // Next tick reaches 11s >= 10s -> auto-promotes SHADOW -> REVERSE_SHADOW
        Instant t3 = t2.plusSeconds(5);
        reconcilerService.reconcileJob(job, caughtUp(t3), passParity(t3), t3);

        job = jobRepository.findById(TEST_JOB_ID).orElseThrow();
        assertThat(job.currentStage()).isEqualTo(MigrationStage.REVERSE_SHADOW);
        assertThat(redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY)).isEqualTo("V2");

        // Seed a corrupted V2 row and clean V1 oracle row, then feed a post-stage Parity FAIL
        OffsetDateTime nowOdt = OffsetDateTime.ofInstant(Instant.now(), ZoneOffset.UTC);
        jdbcClient.sql("""
                INSERT INTO v1_shadow_state (user_id, total_spend, order_count, updated_by_version, last_event_ts, updated_at)
                VALUES (:uid, 500.0000, 5, 'V1', :ts, NOW())
                """).param("uid", TEST_USER_ID).param("ts", nowOdt).update();
        jdbcClient.sql("""
                INSERT INTO user_spend_serving (user_id, total_spend, order_count, updated_by_version, last_event_ts, updated_at)
                VALUES (:uid, 1000.0000, 10, 'V2', :ts, NOW())
                """).param("uid", TEST_USER_ID).param("ts", nowOdt).update();

        Instant tFail = job.stageEnteredAt().plusSeconds(3);
        ParityAuditRecord failParity = new ParityAuditRecord(
                999L, tFail, ParityStatus.FAIL, PipelineReadiness.CAUGHT_UP,
                0, 0, 50, 10, 0.2, new BigDecimal("500.0000"), new BigDecimal("500.0000"),
                "Double-count detected in REVERSE_SHADOW"
        );
        reconcilerService.reconcileJob(job, caughtUp(tFail), failParity, tFail);

        // Verify automated rollback to SHADOW, V1 restored, and corrupted row repaired to $500.0000
        MigrationJob rolledBack = jobRepository.findById(TEST_JOB_ID).orElseThrow();
        assertThat(rolledBack.currentStage()).isEqualTo(MigrationStage.SHADOW);
        assertThat(rolledBack.status()).isEqualTo(MigrationJobStatus.ROLLED_BACK);
        assertThat(rolledBack.lastRepairedRows()).isGreaterThanOrEqualTo(1);
        assertThat(redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY)).isEqualTo("V1");

        BigDecimal healedSpend = jdbcClient.sql("SELECT total_spend FROM user_spend_serving WHERE user_id = :uid")
                .param("uid", TEST_USER_ID)
                .query(BigDecimal.class)
                .single();
        assertThat(healedSpend).isEqualByComparingTo("500.0000");
    }

    private void cleanup() {
        jobRepository.deleteById(TEST_JOB_ID);
        jdbcClient.sql("DELETE FROM user_spend_serving WHERE user_id = :uid").param("uid", TEST_USER_ID).update();
        jdbcClient.sql("DELETE FROM v1_shadow_state WHERE user_id = :uid").param("uid", TEST_USER_ID).update();
    }

    private LagSnapshot caughtUp(Instant at) {
        return new LagSnapshot(
                at, "order-events", PipelineReadiness.CAUGHT_UP, "ok",
                1000, 0, 0, 0, 0, 6, 6, List.of()
        );
    }

    private ParityAuditRecord passParity(Instant at) {
        return new ParityAuditRecord(
                10L, at, ParityStatus.PASS, PipelineReadiness.CAUGHT_UP,
                0, 0, 80, 0, 0.0, BigDecimal.ZERO, BigDecimal.ZERO, "Exact parity"
        );
    }
}