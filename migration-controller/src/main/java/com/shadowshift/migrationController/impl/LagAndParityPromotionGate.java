package com.shadowshift.migrationController.impl;

import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.migrationController.lag.LagSnapshot;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.model.MigrationJobStatus;
import com.shadowshift.migrationController.spi.PromotionGate;
import com.shadowshift.migrationController.parity.ParityAuditRecord;
import com.shadowshift.migrationController.parity.ParityStatus;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

@Component
public class LagAndParityPromotionGate implements PromotionGate {

    private final int minUsersCompared;
    private final long maxParityAgeSeconds;
    private final long maxCheckGapSeconds;

    public LagAndParityPromotionGate(
            @Value("${shadowshift.promotion.min-users-compared:10}") int minUsersCompared,
            @Value("${shadowshift.promotion.max-parity-age-seconds:15}") long maxParityAgeSeconds,
            @Value("${shadowshift.promotion.max-check-gap-seconds:15}") long maxCheckGapSeconds
    ) {
        this.minUsersCompared = minUsersCompared;
        this.maxParityAgeSeconds = maxParityAgeSeconds;
        this.maxCheckGapSeconds = maxCheckGapSeconds;
    }

    @Override
    public PromotionDecision evaluate(
            MigrationJob job,
            LagSnapshot lagSnapshot,
            ParityAuditRecord latestParity,
            Instant evaluatedAt
    ) {
        Objects.requireNonNull(job, "job must not be null");
        Objects.requireNonNull(evaluatedAt, "evaluatedAt must not be null");

        if (job.status() != MigrationJobStatus.RUNNING) {
            return new PromotionDecision(
                    GateOutcome.HOLD_UNHEALTHY,
                    0L,
                    "Job is not RUNNING (status=" + job.status() + ")"
            );
        }

        if (latestParity == null || latestParity.checkedAt() == null) {
            return new PromotionDecision(
                    GateOutcome.HOLD_UNHEALTHY,
                    0L,
                    "No parity audit record available yet"
            );
        }

        // Ignore parity checks recorded before entering the current stage
        if (latestParity.checkedAt().isBefore(job.stageEnteredAt())) {
            return new PromotionDecision(
                    GateOutcome.HOLD_UNHEALTHY,
                    0L,
                    "Waiting for fresh parity check after entering " + job.currentStage()
            );
        }

        // Refuse to trust stale parity results if the validator fell behind
        long parityAgeSeconds = Duration.between(latestParity.checkedAt(), evaluatedAt).getSeconds();
        if (parityAgeSeconds > maxParityAgeSeconds) {
            return new PromotionDecision(
                    GateOutcome.HOLD_UNHEALTHY,
                    0L,
                    "Latest parity audit is stale (" + parityAgeSeconds + "s old > max " + maxParityAgeSeconds + "s)"
            );
        }

        // Critical safety trigger: V2 is serving live users in REVERSE_SHADOW and parity failed
        if (job.currentStage() == MigrationStage.REVERSE_SHADOW
                && latestParity.status() == ParityStatus.FAIL) {
            return new PromotionDecision(
                    GateOutcome.ROLLBACK_REQUIRED,
                    0L,
                    "Live V2 parity FAIL during REVERSE_SHADOW (auditId=" + latestParity.auditId()
                            + ", maxDrift=$" + latestParity.maxDrift().toPlainString()
                            + "): " + latestParity.details()
            );
        }

        // Lag gate: V2 must be caught up on Kafka before streak can advance
        if (lagSnapshot == null || !lagSnapshot.isV2CaughtUp()) {
            String lagDetail = lagSnapshot == null
                    ? "missing lag snapshot"
                    : lagSnapshot.v2Readiness() + " (" + lagSnapshot.reason() + ")";
            return new PromotionDecision(
                    GateOutcome.HOLD_UNHEALTHY,
                    0L,
                    "V2 not CAUGHT_UP: " + lagDetail
            );
        }

        // Parity gate: must be PASS with sufficient aligned user coverage
        if (latestParity.status() != ParityStatus.PASS) {
            return new PromotionDecision(
                    GateOutcome.HOLD_UNHEALTHY,
                    0L,
                    "Parity is not PASS (" + latestParity.status() + "): " + latestParity.details()
            );
        }

        if (latestParity.usersCompared() < minUsersCompared) {
            return new PromotionDecision(
                    GateOutcome.HOLD_UNHEALTHY,
                    0L,
                    "Insufficient aligned users compared (" + latestParity.usersCompared()
                            + " < min " + minUsersCompared + ")"
            );
        }

        // Both lag and parity are clean -> advance continuous healthy streak
        long updatedStreak = computeUpdatedStreak(job, evaluatedAt);

        if (job.needsPromotion() && updatedStreak >= job.requiredStreakSeconds()) {
            return new PromotionDecision(
                    GateOutcome.READY_TO_PROMOTE,
                    updatedStreak,
                    String.format("Healthy streak %ds/%ds satisfied (parity PASS across %d users, v2Lag=%d); ready for %s",
                            updatedStreak,
                            job.requiredStreakSeconds(),
                            latestParity.usersCompared(),
                            lagSnapshot.v2TotalLag(),
                            job.nextPromotionStage())
            );
        }

        String holdingDetail = job.needsPromotion()
                ? String.format("Healthy streak %ds/%ds accumulating (parity PASS across %d users, v2Lag=%d)",
                updatedStreak, job.requiredStreakSeconds(), latestParity.usersCompared(), lagSnapshot.v2TotalLag())
                : String.format("Healthy at desired stage %s (streak=%ds, parity PASS across %d users)",
                job.currentStage(), updatedStreak, latestParity.usersCompared());

        return new PromotionDecision(GateOutcome.HOLD_HEALTHY, updatedStreak, holdingDetail);
    }

    private long computeUpdatedStreak(MigrationJob job, Instant evaluatedAt) {
        Instant lastHealthy = job.lastHealthyCheckAt();
        if (lastHealthy == null || lastHealthy.isBefore(job.stageEnteredAt())) {
            // Anchor the start of a fresh healthy streak
            return 0L;
        }

        long deltaSeconds = Duration.between(lastHealthy, evaluatedAt).getSeconds();
        if (deltaSeconds < 0) {
            return job.healthyStreakSeconds();
        }
        if (deltaSeconds > maxCheckGapSeconds) {
            // Unmonitored controller outage gap -> restart soak streak cleanly from 0
            return 0L;
        }
        return job.healthyStreakSeconds() + deltaSeconds;
    }
}