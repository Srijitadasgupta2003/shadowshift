package com.shadowshift.v2.chaos;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

//Thread-safe runtime fault-injection configuration and counters for Pipeline V2
@Component
public class ChaosConfig {

    private static final Logger log = LoggerFactory.getLogger(ChaosConfig.class);

    private volatile double dropEventsRate = 0.0;
    private volatile double doubleCountRate = 0.0;
    private volatile long artificialDelayMs = 0L;

    private final AtomicLong eventsDropped = new AtomicLong(0);
    private final AtomicLong eventsDoubleCounted = new AtomicLong(0);
    private final AtomicLong totalDelayMsInjected = new AtomicLong(0);

    public synchronized ChaosState update(Double dropRate, Double doubleRate, Long delayMs) {
        if (dropRate != null) {
            if (dropRate < 0.0 || dropRate > 1.0) {
                throw new IllegalArgumentException("dropEventsRate must be between 0.0 and 1.0");
            }
            this.dropEventsRate = dropRate;
        }
        if (doubleRate != null) {
            if (doubleRate < 0.0 || doubleRate > 1.0) {
                throw new IllegalArgumentException("doubleCountRate must be between 0.0 and 1.0");
            }
            this.doubleCountRate = doubleRate;
        }
        if (delayMs != null) {
            if (delayMs < 0 || delayMs > 5000) {
                throw new IllegalArgumentException("artificialDelayMs must be between 0 and 5000");
            }
            this.artificialDelayMs = delayMs;
        }

        log.warn("[V2 CHAOS UPDATED] dropEventsRate={} | doubleCountRate={} | artificialDelayMs={}",
                this.dropEventsRate, this.doubleCountRate, this.artificialDelayMs);
        return getState();
    }

    public synchronized ChaosState reset(boolean clearCounters) {
        this.dropEventsRate = 0.0;
        this.doubleCountRate = 0.0;
        this.artificialDelayMs = 0L;
        if (clearCounters) {
            eventsDropped.set(0);
            eventsDoubleCounted.set(0);
            totalDelayMsInjected.set(0);
        }
        log.info("[V2 CHAOS RESET] All chaos modes disabled (clearCounters={})", clearCounters);
        return getState();
    }

    public boolean shouldDropEvent() {
        double rate = this.dropEventsRate;
        if (rate <= 0.0) {
            return false;
        }
        if (rate >= 1.0 || ThreadLocalRandom.current().nextDouble() < rate) {
            eventsDropped.incrementAndGet();
            return true;
        }
        return false;
    }

    public boolean shouldDoubleCount() {
        double rate = this.doubleCountRate;
        if (rate <= 0.0) {
            return false;
        }
        if (rate >= 1.0 || ThreadLocalRandom.current().nextDouble() < rate) {
            eventsDoubleCounted.incrementAndGet();
            return true;
        }
        return false;
    }

    public long getArtificialDelayMs() {
        return this.artificialDelayMs;
    }

    public void recordInjectedDelay(long ms) {
        if (ms > 0) {
            totalDelayMsInjected.addAndGet(ms);
        }
    }

    public ChaosState getState() {
        return new ChaosState(
                dropEventsRate,
                doubleCountRate,
                artificialDelayMs,
                eventsDropped.get(),
                eventsDoubleCounted.get(),
                totalDelayMsInjected.get()
        );
    }

    public record ChaosState(
            double dropEventsRate,
            double doubleCountRate,
            long artificialDelayMs,
            long eventsDropped,
            long eventsDoubleCounted,
            long totalDelayMsInjected
    ) {}
}