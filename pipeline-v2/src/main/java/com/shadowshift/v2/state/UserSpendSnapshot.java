package com.shadowshift.v2.state;

import java.math.BigDecimal;
import java.time.Instant;

public record UserSpendSnapshot(
        String userId,
        BigDecimal totalSpend,
        long orderCount,
        Instant lastEventTs
) {}