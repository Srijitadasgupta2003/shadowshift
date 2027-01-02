package com.shadowshift.migrationController.spi;

import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.migrationController.model.MigrationJob;

import java.time.Instant;
import java.util.Objects;

public interface StageTransitioner {

    TransitionResult transition(MigrationJob job, MigrationStage targetStage, String reason);

    record TransitionResult(
            String jobId,
            MigrationStage fromStage,
            MigrationStage toStage,
            String activeServingWriter,
            boolean v1KeptWarm,
            Instant transitionedAt,
            String reason
    ) {
        public TransitionResult {
            if (jobId == null || jobId.isBlank()) {
                throw new IllegalArgumentException("jobId must not be null or blank");
            }
            Objects.requireNonNull(fromStage, "fromStage must not be null");
            Objects.requireNonNull(toStage, "toStage must not be null");
            if (activeServingWriter == null || activeServingWriter.isBlank()) {
                throw new IllegalArgumentException("activeServingWriter must not be null or blank");
            }
            Objects.requireNonNull(transitionedAt, "transitionedAt must not be null");
        }
    }
}