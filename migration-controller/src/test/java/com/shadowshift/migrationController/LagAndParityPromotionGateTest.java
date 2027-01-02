package com.shadowshift.migrationController;

import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.migrationController.lag.LagSnapshot;
import com.shadowshift.migrationController.lag.PipelineReadiness;
import com.shadowshift.migrationController.impl.LagAndParityPromotionGate;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.model.MigrationJobStatus;
import com.shadowshift.migrationController.spi.PromotionGate.GateOutcome;
import com.shadowshift.migrationController.spi.PromotionGate.PromotionDecision;
import com.shadowshift.migrationController.parity.ParityAuditRecord;
import com.shadowshift.migrationController.parity.ParityStatus;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class LagAndParityPromotionGateTest {

    private final LagAndParityPromotionGate gate = new LagAndParityPromotionGate(10, 15, 15);
    private final Instant t0 = Instant.parse("2027-01-02T06:00:00Z");

    @Test
    void promotesOnlyAfterContinuousHealthyStreakSatisfiesRequiredWindow() {
        // First clean observation anchors streak at 0s
        MigrationJob job0 = shadowJob(0L, 10L, t0, null);
        Instant t1 = t0.plusSeconds(3);
        PromotionDecision d1 = gate.evaluate(job0, caughtUpLag(t1), passParity(t1, 80), t1);
        assertThat(d1.outcome()).isEqualTo(GateOutcome.HOLD_HEALTHY);
        assertThat(d1.updatedHealthyStreakSeconds()).isEqualTo(0L);

        // 5s later -> streak accumulates to 5s (still < 10s required)
        MigrationJob job1 = shadowJob(d1.updatedHealthyStreakSeconds(), 10L, t0, t1);
        Instant t2 = t1.plusSeconds(5);
        PromotionDecision d2 = gate.evaluate(job1, caughtUpLag(t2), passParity(t2, 85), t2);
        assertThat(d2.outcome()).isEqualTo(GateOutcome.HOLD_HEALTHY);
        assertThat(d2.updatedHealthyStreakSeconds()).isEqualTo(5L);

        // 5s later -> streak hits 10s >= 10s required -> READY_TO_PROMOTE
        MigrationJob job2 = shadowJob(d2.updatedHealthyStreakSeconds(), 10L, t0, t2);
        Instant t3 = t2.plusSeconds(5);
        PromotionDecision d3 = gate.evaluate(job2, caughtUpLag(t3), passParity(t3, 90), t3);
        assertThat(d3.outcome()).isEqualTo(GateOutcome.READY_TO_PROMOTE);
        assertThat(d3.updatedHealthyStreakSeconds()).isEqualTo(10L);
    }

    @Test
    void resetsStreakWhenV2IsWarmingUpOrUnmonitoredGapOccurs() {
        MigrationJob job = shadowJob(8L, 10L, t0, t0.plusSeconds(8));

        // Warming up lag spike resets streak to 0
        Instant tLag = t0.plusSeconds(11);
        LagSnapshot warmingUp = new LagSnapshot(
                tLag, "order-events", PipelineReadiness.WARMING_UP, "V2 total lag 180 > 30",
                5000, 0, 180, 45, 180, 6, 6, List.of()
        );
        PromotionDecision dLag = gate.evaluate(job, warmingUp, passParity(tLag, 80), tLag);
        assertThat(dLag.outcome()).isEqualTo(GateOutcome.HOLD_UNHEALTHY);
        assertThat(dLag.updatedHealthyStreakSeconds()).isEqualTo(0L);

        // Unmonitored 30s outage gap restarts streak from 0
        Instant tAfterGap = t0.plusSeconds(38);
        PromotionDecision dGap = gate.evaluate(job, caughtUpLag(tAfterGap), passParity(tAfterGap, 80), tAfterGap);
        assertThat(dGap.outcome()).isEqualTo(GateOutcome.HOLD_HEALTHY);
        assertThat(dGap.updatedHealthyStreakSeconds()).isEqualTo(0L);
    }

    @Test
    void triggersRollbackRequiredOnParityFailDuringReverseShadowOnly() {
        Instant t1 = t0.plusSeconds(5);
        ParityAuditRecord failedParity = new ParityAuditRecord(
                42L, t1, ParityStatus.FAIL, PipelineReadiness.CAUGHT_UP,
                0, 0, 90, 25, 0.2778, new BigDecimal("412.5000"), new BigDecimal("3500.0000"),
                "25/90 users mismatched"
        );

        // In SHADOW, parity FAIL holds promotion
        MigrationJob shadow = shadowJob(5L, 10L, t0, t0.plusSeconds(3));
        PromotionDecision dShadow = gate.evaluate(shadow, caughtUpLag(t1), failedParity, t1);
        assertThat(dShadow.outcome()).isEqualTo(GateOutcome.HOLD_UNHEALTHY);
        assertThat(dShadow.updatedHealthyStreakSeconds()).isEqualTo(0L);

        // In REVERSE_SHADOW, parity FAIL demands immediate ROLLBACK_REQUIRED
        MigrationJob reverseShadow = new MigrationJob(
                "job-rs", MigrationStage.REVERSE_SHADOW, MigrationStage.CLEANUP,
                5L, 10L, MigrationJobStatus.RUNNING,
                t0, t0.plusSeconds(3), null, null, null, 1L, t0, t0
        );
        PromotionDecision dReverse = gate.evaluate(reverseShadow, caughtUpLag(t1), failedParity, t1);
        assertThat(dReverse.outcome()).isEqualTo(GateOutcome.ROLLBACK_REQUIRED);
        assertThat(dReverse.updatedHealthyStreakSeconds()).isEqualTo(0L);
    }

    @Test
    void rejectsPreStageOrStaleParityAudits() {
        MigrationJob job = shadowJob(5L, 10L, t0.plusSeconds(10), null);

        // Audit recorded BEFORE stageEnteredAt -> rejected
        ParityAuditRecord preStageAudit = passParity(t0.plusSeconds(5), 80);
        PromotionDecision dPre = gate.evaluate(job, caughtUpLag(t0.plusSeconds(12)), preStageAudit, t0.plusSeconds(12));
        assertThat(dPre.outcome()).isEqualTo(GateOutcome.HOLD_UNHEALTHY);

        // Audit older than maxParityAgeSeconds (15s) -> rejected
        ParityAuditRecord staleAudit = passParity(t0.plusSeconds(11), 80);
        PromotionDecision dStale = gate.evaluate(job, caughtUpLag(t0.plusSeconds(40)), staleAudit, t0.plusSeconds(40));
        assertThat(dStale.outcome()).isEqualTo(GateOutcome.HOLD_UNHEALTHY);
    }

    private MigrationJob shadowJob(long streak, long required, Instant enteredAt, Instant lastHealthy) {
        return new MigrationJob(
                "job-test", MigrationStage.SHADOW, MigrationStage.REVERSE_SHADOW,
                streak, required, MigrationJobStatus.RUNNING,
                enteredAt, lastHealthy, null, null, null, 0L, enteredAt, enteredAt
        );
    }

    private LagSnapshot caughtUpLag(Instant at) {
        return new LagSnapshot(
                at, "order-events", PipelineReadiness.CAUGHT_UP, "ok",
                1000, 0, 0, 0, 0, 6, 6, List.of()
        );
    }

    private ParityAuditRecord passParity(Instant at, int usersCompared) {
        return new ParityAuditRecord(
                1L, at, ParityStatus.PASS, PipelineReadiness.CAUGHT_UP,
                0, 0, usersCompared, 0, 0.0, BigDecimal.ZERO, BigDecimal.ZERO, "Exact match"
        );
    }
}
