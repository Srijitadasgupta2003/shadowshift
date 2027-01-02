package com.shadowshift.migrationController.spi;

import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.migrationController.model.MigrationJob;

import java.time.Instant;
import java.util.Objects;

public interface RollbackAndRepairer {

    RollbackReport rollbackAndRepair(MigrationJob job, String triggerReason);

    record RollbackReport(
            String jobId,
            MigrationStage rolledBackFrom,
            MigrationStage rolledBackTo,
            String restoredServingWriter,
            Instant incidentWindowStart,
            Instant completedAt,
            long totalRecoveryTimeMs,
            int dirtyRowsDetected,
            int rowsRepairedFromV1,
            String triggerReason
    ) {
        public RollbackReport {
            if (jobId == null || jobId.isBlank()) {
                throw new IllegalArgumentException("jobId must not be null or blank");
            }
            Objects.requireNonNull(rolledBackFrom, "rolledBackFrom must not be null");
            Objects.requireNonNull(rolledBackTo, "rolledBackTo must not be null");
            if (restoredServingWriter == null || restoredServingWriter.isBlank()) {
                throw new IllegalArgumentException("restoredServingWriter must not be null or blank");
            }
            Objects.requireNonNull(incidentWindowStart, "incidentWindowStart must not be null");
            Objects.requireNonNull(completedAt, "completedAt must not be null");
            if (totalRecoveryTimeMs < 0) {
                throw new IllegalArgumentException("totalRecoveryTimeMs must be >= 0");
            }
            if (dirtyRowsDetected < 0 || rowsRepairedFromV1 < 0) {
                throw new IllegalArgumentException("row counts must be >= 0");
            }
        }
    }
}