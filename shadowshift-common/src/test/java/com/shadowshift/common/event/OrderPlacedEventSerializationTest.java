package com.shadowshift.common.event;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderPlacedEventSerializationTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void shouldRoundTripEventWithExactBigDecimalPrecisionAndIsoTimestamp() {
        BigDecimal highPrecisionAmount = new BigDecimal("123456789012345.6789");
        Instant timestamp = Instant.parse("2026-12-31T10:15:30.123456Z");
        OrderPlacedEvent original = new OrderPlacedEvent(
                "evt-001",
                "user-42",
                highPrecisionAmount,
                timestamp
        );

        String json = jsonMapper.writeValueAsString(original);
        OrderPlacedEvent restored = jsonMapper.readValue(json, OrderPlacedEvent.class);

        assertThat(json).contains("\"2026-12-31T10:15:30.123456Z\"");
        assertThat(restored).isEqualTo(original);
        assertThat(restored.amount()).isEqualByComparingTo(highPrecisionAmount);
        assertThat(restored.amount().toPlainString()).isEqualTo("123456789012345.6789");
        assertThat(restored.eventTimestamp()).isEqualTo(timestamp);
    }

    @Test
    void shouldRejectInvalidEventFields() {
        Instant now = Instant.now();

        assertThatThrownBy(() -> new OrderPlacedEvent(" ", "user-1", new BigDecimal("10.00"), now))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> new OrderPlacedEvent("evt-1", "user-1", BigDecimal.ZERO, now))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> new OrderPlacedEvent("evt-1", "user-1", new BigDecimal("-5.00"), now))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> new OrderPlacedEvent("evt-1", "user-1", new BigDecimal("10.00"), null))
                .isInstanceOf(NullPointerException.class);
    }
}