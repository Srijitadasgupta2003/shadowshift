package com.shadowshift.migrationController;

import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.common.migration.PipelineVersion;
import com.shadowshift.migrationController.lag.LagSnapshot;
import com.shadowshift.migrationController.lag.PipelineReadiness;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.model.MigrationJobStatus;
import com.shadowshift.migrationController.spi.PromotionGate;
import com.shadowshift.migrationController.spi.PromotionGate.GateOutcome;
import com.shadowshift.migrationController.spi.PromotionGate.PromotionDecision;
import com.shadowshift.migrationController.spi.RollbackAndRepairer;
import com.shadowshift.migrationController.spi.RollbackAndRepairer.RollbackReport;
import com.shadowshift.migrationController.spi.StageTransitioner;
import com.shadowshift.migrationController.spi.StageTransitioner.TransitionResult;
import com.shadowshift.migrationController.parity.ParityAuditRecord;
import com.shadowshift.migrationController.parity.ParityStatus;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MigrationContractsTest {

    @Test
    void migrationJobComputesLinearPromotionPath() {
        Instant now = Instant.parse("2027-01-02T00:00:00Z");

        MigrationJob shadowToCleanup = new MigrationJob(
                "job-001", MigrationStage.SHADOW, MigrationStage.CLEANUP,
                0, 15, MigrationJobStatus.RUNNING,
                now, null, null, null, null, 0, now, now
        );
        assertThat(shadowToCleanup.needsPromotion()).isTrue();
        assertThat(shadowToCleanup.nextPromotionStage()).isEqualTo(MigrationStage.REVERSE_SHADOW);

        MigrationJob reverseToCleanup = new MigrationJob(
                "job-001", MigrationStage.REVERSE_SHADOW, MigrationStage.CLEANUP,
                0, 15, MigrationJobStatus.RUNNING,
                now, null, null, null, null, 1, now, now
        );
        assertThat(reverseToCleanup.needsPromotion()).isTrue();
        assertThat(reverseToCleanup.nextPromotionStage()).isEqualTo(MigrationStage.CLEANUP);

        MigrationJob alreadyAtTarget = new MigrationJob(
                "job-001", MigrationStage.REVERSE_SHADOW, MigrationStage.REVERSE_SHADOW,
                15, 15, MigrationJobStatus.RUNNING,
                now, now, null, null, null, 2, now, now
        );
        assertThat(alreadyAtTarget.needsPromotion()).isFalse();
        assertThat(alreadyAtTarget.nextPromotionStage()).isNull();
    }

    @Test
    void allThreePluggableInterfacesComposeCleanly() {
        Instant t0 = Instant.parse("2027-01-02T00:00:00Z");
        Instant t1 = t0.plusSeconds(20);

        MigrationJob job = new MigrationJob(
                "job-002", MigrationStage.SHADOW, MigrationStage.CLEANUP,
                0, 15, MigrationJobStatus.RUNNING,
                t0, null, null, null, null, 0, t0, t0
        );

        LagSnapshot caughtUpLag = new LagSnapshot(
                t1, "order-events", PipelineReadiness.CAUGHT_UP, "ok",
                1000, 0, 0, 0, 0, 6, 6, List.of()
        );
        ParityAuditRecord cleanParity = new ParityAuditRecord(
                1L, t1, ParityStatus.PASS, PipelineReadiness.CAUGHT_UP,
                0, 0, 100, 0, 0.0, BigDecimal.ZERO, BigDecimal.ZERO, "Exact match"
        );

        // 1. PromotionGate contract
        PromotionGate stubGate = (j, lag, parity, evaluatedAt) ->
                (lag.isV2CaughtUp() && parity.status() == ParityStatus.PASS)
                        ? new PromotionDecision(GateOutcome.READY_TO_PROMOTE, j.requiredStreakSeconds(), "Soak satisfied")
                        : new PromotionDecision(GateOutcome.HOLD_UNHEALTHY, 0, "Not healthy");

        PromotionDecision decision = stubGate.evaluate(job, caughtUpLag, cleanParity, t1);
        assertThat(decision.outcome()).isEqualTo(GateOutcome.READY_TO_PROMOTE);
        assertThat(decision.updatedHealthyStreakSeconds()).isEqualTo(15);

        // 2. StageTransitioner contract
        StageTransitioner stubTransitioner = (j, target, reason) -> {
            if (!j.currentStage().canPromoteTo(target)) {
                throw new IllegalStateException("Illegal transition " + j.currentStage() + " -> " + target);
            }
            return new TransitionResult(
                    j.jobId(), j.currentStage(), target,
                    PipelineVersion.V2.name(),
                    target == MigrationStage.REVERSE_SHADOW,
                    t1, reason
            );
        };

        TransitionResult transition = stubTransitioner.transition(job, MigrationStage.REVERSE_SHADOW, decision.reason());
        assertThat(transition.toStage()).isEqualTo(MigrationStage.REVERSE_SHADOW);
        assertThat(transition.activeServingWriter()).isEqualTo("V2");
        assertThat(transition.v1KeptWarm()).isTrue();

        // 3. RollbackAndRepairer contract
        MigrationJob liveV2Job = new MigrationJob(
                job.jobId(), MigrationStage.REVERSE_SHADOW, MigrationStage.CLEANUP,
                0, 15, MigrationJobStatus.RUNNING,
                t1, t1, "Promoted", null, null, 1, t0, t1
        );

        RollbackAndRepairer stubRollback = (j, triggerReason) -> new RollbackReport(
                j.jobId(), j.currentStage(), MigrationStage.SHADOW,
                PipelineVersion.V1.name(),
                j.stageEnteredAt(),
                t1.plusMillis(140),
                140L,
                42,
                42,
                triggerReason
        );

        RollbackReport report = stubRollback.rollbackAndRepair(liveV2Job, "Parity FAIL: double-count drift");
        assertThat(report.rolledBackTo()).isEqualTo(MigrationStage.SHADOW);
        assertThat(report.restoredServingWriter()).isEqualTo("V1");
        assertThat(report.rowsRepairedFromV1()).isEqualTo(42);
        assertThat(report.totalRecoveryTimeMs()).isEqualTo(140L);
    }

    @Test
    void rejectsInvalidJobAndDecisionArguments() {
        Instant now = Instant.now();

        assertThatThrownBy(() -> new MigrationJob(
                " ", MigrationStage.SHADOW, MigrationStage.CLEANUP,
                0, 15, MigrationJobStatus.RUNNING,
                now, null, null, null, null, 0, now, now
        )).isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> new PromotionDecision(GateOutcome.HOLD_HEALTHY, -1, "bad streak"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}