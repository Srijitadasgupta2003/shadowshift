package com.shadowshift.serving.model;

import java.math.BigDecimal;
import java.time.Instant;

public record UserSpendResponse(
        String userId,
        BigDecimal totalSpend,
        long orderCount,
        String updatedByVersion,
        Instant lastEventTs,
        Instant updatedAt
) {}