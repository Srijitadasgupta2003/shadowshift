package com.shadowshift.migrationController.model;

import com.shadowshift.common.migration.MigrationStage;

import java.time.Instant;
import java.util.Objects;

public record MigrationJob(
        String jobId,
        MigrationStage currentStage,
        MigrationStage desiredStage,
        long healthyStreakSeconds,
        long requiredStreakSeconds,
        MigrationJobStatus status,
        Instant stageEnteredAt,
        Instant lastHealthyCheckAt,
        String lastTransitionReason,
        Long lastRollbackDurationMs,
        Integer lastRepairedRows,
        long version,
        Instant createdAt,
        Instant updatedAt
) {
    public MigrationJob {
        if (jobId == null || jobId.isBlank()) {
            throw new IllegalArgumentException("jobId must not be null or blank");
        }
        Objects.requireNonNull(currentStage, "currentStage must not be null");
        Objects.requireNonNull(desiredStage, "desiredStage must not be null");
        Objects.requireNonNull(status, "status must not be null");
        if (healthyStreakSeconds < 0) {
            throw new IllegalArgumentException("healthyStreakSeconds must be >= 0");
        }
        if (requiredStreakSeconds < 1) {
            throw new IllegalArgumentException("requiredStreakSeconds must be >= 1");
        }
        Objects.requireNonNull(stageEnteredAt, "stageEnteredAt must not be null");
    }

    public MigrationStage nextPromotionStage() {
        if (currentStage == MigrationStage.SHADOW
                && (desiredStage == MigrationStage.REVERSE_SHADOW || desiredStage == MigrationStage.CLEANUP)) {
            return MigrationStage.REVERSE_SHADOW;
        }
        if (currentStage == MigrationStage.REVERSE_SHADOW && desiredStage == MigrationStage.CLEANUP) {
            return MigrationStage.CLEANUP;
        }
        return null;
    }

    public boolean needsPromotion() {
        return status == MigrationJobStatus.RUNNING && nextPromotionStage() != null;
    }
}