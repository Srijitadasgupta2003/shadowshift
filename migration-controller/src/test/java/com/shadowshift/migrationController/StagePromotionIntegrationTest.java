package com.shadowshift.migrationController;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.common.migration.PipelineVersion;
import com.shadowshift.migrationController.lag.LagSnapshot;
import com.shadowshift.migrationController.lag.PipelineReadiness;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.model.MigrationJobStatus;
import com.shadowshift.migrationController.repository.MigrationJobRepository;
import com.shadowshift.migrationController.spi.PromotionGate;
import com.shadowshift.migrationController.spi.PromotionGate.GateOutcome;
import com.shadowshift.migrationController.spi.PromotionGate.PromotionDecision;
import com.shadowshift.migrationController.spi.StageTransitioner;
import com.shadowshift.migrationController.spi.StageTransitioner.TransitionResult;
import com.shadowshift.migrationController.parity.ParityAuditRecord;
import com.shadowshift.migrationController.parity.ParityStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@TestPropertySource(properties = {
        "shadowshift.scheduling.enabled=false"
})
class StagePromotionIntegrationTest {

    private static final String TEST_JOB_ID = "it-shadow-to-reverse";

    @Autowired
    private MigrationJobRepository jobRepository;

    @Autowired
    private PromotionGate promotionGate;

    @Autowired
    private StageTransitioner stageTransitioner;

    @Autowired
    private StringRedisTemplate redisTemplate;

    private String originalActiveWriter;

    @BeforeEach
    void setUp() {
        originalActiveWriter = redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY);
        redisTemplate.opsForValue().set(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY, PipelineVersion.V1.name());
        jobRepository.deleteById(TEST_JOB_ID);
    }

    @AfterEach
    void tearDown() {
        jobRepository.deleteById(TEST_JOB_ID);
        if (originalActiveWriter == null) {
            redisTemplate.delete(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY);
        } else {
            redisTemplate.opsForValue().set(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY, originalActiveWriter);
        }
    }

    @Test
    void flipsServingWriterToV2OnlyAfterFullHealthyStreakElapses() {
        Instant t0 = Instant.now().minusSeconds(20);
        MigrationJob job = jobRepository.createJob(TEST_JOB_ID, MigrationStage.REVERSE_SHADOW, 10L, t0);

        // Tick 1 (t0 + 2s): first clean check anchors streak at 0s -> Redis MUST remain V1
        Instant t1 = t0.plusSeconds(2);
        PromotionDecision d1 = promotionGate.evaluate(job, caughtUp(t1), passParity(t1), t1);
        assertThat(d1.outcome()).isEqualTo(GateOutcome.HOLD_HEALTHY);
        assertThat(d1.updatedHealthyStreakSeconds()).isEqualTo(0L);
        assertThat(jobRepository.updateHealthyStreak(job.jobId(), job.version(), 0L, t1, d1.reason())).isTrue();
        assertThat(redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY)).isEqualTo("V1");

        // Tick 2 (t1 + 6s): streak = 6s (< 10s required) -> Redis MUST still remain V1
        job = jobRepository.findById(TEST_JOB_ID).orElseThrow();
        Instant t2 = t1.plusSeconds(6);
        PromotionDecision d2 = promotionGate.evaluate(job, caughtUp(t2), passParity(t2), t2);
        assertThat(d2.outcome()).isEqualTo(GateOutcome.HOLD_HEALTHY);
        assertThat(d2.updatedHealthyStreakSeconds()).isEqualTo(6L);
        assertThat(jobRepository.updateHealthyStreak(job.jobId(), job.version(), 6L, t2, d2.reason())).isTrue();
        assertThat(redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY)).isEqualTo("V1");

        // Tick 3 (t2 + 5s): streak = 11s (>= 10s required) -> READY_TO_PROMOTE!
        job = jobRepository.findById(TEST_JOB_ID).orElseThrow();
        Instant t3 = t2.plusSeconds(5);
        PromotionDecision d3 = promotionGate.evaluate(job, caughtUp(t3), passParity(t3), t3);
        assertThat(d3.outcome()).isEqualTo(GateOutcome.READY_TO_PROMOTE);
        assertThat(d3.updatedHealthyStreakSeconds()).isEqualTo(11L);

        // Execute StageTransitioner: SHADOW -> REVERSE_SHADOW
        TransitionResult result = stageTransitioner.transition(job, job.nextPromotionStage(), d3.reason());
        assertThat(result.fromStage()).isEqualTo(MigrationStage.SHADOW);
        assertThat(result.toStage()).isEqualTo(MigrationStage.REVERSE_SHADOW);
        assertThat(result.activeServingWriter()).isEqualTo("V2");
        assertThat(result.v1KeptWarm()).isTrue();

        // Confirm durable Postgres state AND live Redis routing key flipped cleanly
        MigrationJob promoted = jobRepository.findById(TEST_JOB_ID).orElseThrow();
        assertThat(promoted.currentStage()).isEqualTo(MigrationStage.REVERSE_SHADOW);
        assertThat(promoted.status()).isEqualTo(MigrationJobStatus.RUNNING);
        assertThat(promoted.healthyStreakSeconds()).isEqualTo(0L);
        assertThat(promoted.version()).isEqualTo(3L);
        assertThat(redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY)).isEqualTo("V2");
    }

    private LagSnapshot caughtUp(Instant at) {
        return new LagSnapshot(
                at, "order-events", PipelineReadiness.CAUGHT_UP, "ok",
                2500, 0, 0, 0, 0, 6, 6, List.of()
        );
    }

    private ParityAuditRecord passParity(Instant at) {
        return new ParityAuditRecord(
                100L, at, ParityStatus.PASS, PipelineReadiness.CAUGHT_UP,
                0, 0, 88, 0, 0.0, BigDecimal.ZERO, BigDecimal.ZERO, "Exact parity"
        );
    }
}