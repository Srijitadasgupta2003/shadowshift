package com.shadowshift.common.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

public record OrderPlacedEvent(
        String eventId,
        String userId,
        BigDecimal amount,
        Instant eventTimestamp
) {
    public OrderPlacedEvent {
        if (eventId == null || eventId.isBlank()) {
            throw new IllegalArgumentException("eventId must not be null or blank");
        }
        if (userId == null || userId.isBlank()) {
            throw new IllegalArgumentException("userId must not be null or blank");
        }
        Objects.requireNonNull(amount, "amount must not be null");
        if (amount.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("amount must be strictly positive");
        }
        Objects.requireNonNull(eventTimestamp, "eventTimestamp must not be null");
    }
}