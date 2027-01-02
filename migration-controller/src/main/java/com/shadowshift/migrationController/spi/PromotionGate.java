package com.shadowshift.migrationController.spi;

import com.shadowshift.migrationController.lag.LagSnapshot;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.parity.ParityAuditRecord;

import java.time.Instant;
import java.util.Objects;

public interface PromotionGate {

    PromotionDecision evaluate(
            MigrationJob job,
            LagSnapshot lagSnapshot,
            ParityAuditRecord latestParity,
            Instant evaluatedAt
    );

    enum GateOutcome {
        READY_TO_PROMOTE,
        HOLD_HEALTHY,
        HOLD_UNHEALTHY,
        ROLLBACK_REQUIRED
    }

    record PromotionDecision(
            GateOutcome outcome,
            long updatedHealthyStreakSeconds,
            String reason
    ) {
        public PromotionDecision {
            Objects.requireNonNull(outcome, "outcome must not be null");
            if (updatedHealthyStreakSeconds < 0) {
                throw new IllegalArgumentException("updatedHealthyStreakSeconds must be >= 0");
            }
            if (reason == null || reason.isBlank()) {
                throw new IllegalArgumentException("reason must not be null or blank");
            }
        }
    }
}