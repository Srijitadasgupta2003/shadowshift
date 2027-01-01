package com.shadowshift.migrationController.parity;

import com.shadowshift.migrationController.lag.PipelineReadiness;

import java.math.BigDecimal;
import java.time.Instant;

public record ParityAuditRecord(
        Long auditId,
        Instant checkedAt,
        ParityStatus status,
        PipelineReadiness v2Readiness,
        long v1TotalLag,
        long v2TotalLag,
        int usersCompared,
        int mismatchedUsers,
        double mismatchRate,
        BigDecimal maxDrift,
        BigDecimal totalSpendDrift,
        String details
) {}