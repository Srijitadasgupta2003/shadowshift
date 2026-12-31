package com.shadowshift.serving.model;

import java.math.BigDecimal;
import java.util.Map;

public record ServingSummaryResponse(
        long totalUsers,
        BigDecimal aggregateSpend,
        long totalOrders,
        Map<String, Long> rowsByVersion
) {}