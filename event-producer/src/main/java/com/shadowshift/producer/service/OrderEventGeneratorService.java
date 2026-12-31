package com.shadowshift.producer.service;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.event.OrderPlacedEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class OrderEventGeneratorService {

    private static final Logger log = LoggerFactory.getLogger(OrderEventGeneratorService.class);
    private static final int TICKS_PER_SECOND = 10;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final int userPoolSize;

    private final AtomicBoolean enabled;
    private final AtomicInteger ratePerSecond;
    private final AtomicLong totalSent = new AtomicLong(0);
    private final AtomicLong totalFailed = new AtomicLong(0);
    private final AtomicLong sentSinceLastLog = new AtomicLong(0);

    private double fractionalCarry = 0.0;
    private ScheduledExecutorService scheduler;

    public OrderEventGeneratorService(
            KafkaTemplate<String, String> kafkaTemplate,
            JsonMapper jsonMapper,
            @Value("${shadowshift.producer.enabled:true}") boolean initialEnabled,
            @Value("${shadowshift.producer.rate-per-second:50}") int initialRate,
            @Value("${shadowshift.producer.user-pool-size:100}") int userPoolSize
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.jsonMapper = jsonMapper;
        this.enabled = new AtomicBoolean(initialEnabled);
        this.ratePerSecond = new AtomicInteger(initialRate);
        this.userPoolSize = userPoolSize;
    }

    @PostConstruct
    public void start() {
        this.scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "order-event-generator");
            t.setDaemon(true);
            return t;
        });

        scheduler.scheduleAtFixedRate(this::emitTick, 500, 1000 / TICKS_PER_SECOND, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(this::logMetrics, 5, 5, TimeUnit.SECONDS);

        log.info("OrderEventGenerator started (enabled={}, rate={} evt/s, userPool={})",
                enabled.get(), ratePerSecond.get(), userPoolSize);
    }

    @PreDestroy
    public void stop() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        log.info("OrderEventGenerator stopped (totalSent={}, totalFailed={})",
                totalSent.get(), totalFailed.get());
    }

    private void emitTick() {
        if (!enabled.get()) {
            return;
        }

        double rawCount = (ratePerSecond.get() / (double) TICKS_PER_SECOND) + fractionalCarry;
        int eventsThisTick = (int) rawCount;
        fractionalCarry = rawCount - eventsThisTick;

        for (int i = 0; i < eventsThisTick; i++) {
            OrderPlacedEvent event = generateRandomEvent();
            try {
                String payload = jsonMapper.writeValueAsString(event);
                kafkaTemplate.send(ShadowShiftConstants.TOPIC_ORDER_EVENTS, event.userId(), payload)
                        .whenComplete((result, ex) -> {
                            if (ex != null) {
                                totalFailed.incrementAndGet();
                                log.warn("Failed to publish eventId={}: {}", event.eventId(), ex.getMessage());
                            } else {
                                totalSent.incrementAndGet();
                                sentSinceLastLog.incrementAndGet();
                            }
                        });
            } catch (Exception ex) {
                totalFailed.incrementAndGet();
                log.error("Serialization/send error for eventId={}", event.eventId(), ex);
            }
        }
    }

    private OrderPlacedEvent generateRandomEvent() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int userNum = random.nextInt(1, userPoolSize + 1);
        String userId = String.format("user-%03d", userNum);

        // Random amount between $5.00 and $250.00 (exact 2 decimal places)
        BigDecimal amount = BigDecimal.valueOf(random.nextInt(500, 25001), 2);

        return new OrderPlacedEvent(
                UUID.randomUUID().toString(),
                userId,
                amount,
                Instant.now()
        );
    }

    private void logMetrics() {
        long windowCount = sentSinceLastLog.getAndSet(0);
        double actualRate = windowCount / 5.0;
        log.info("[Producer Metrics] enabled={} | target={} evt/s | actual={} evt/s | totalSent={} | totalFailed={}",
                enabled.get(), ratePerSecond.get(), String.format("%.1f", actualRate),
                totalSent.get(), totalFailed.get());
    }

    public void setRate(int newRate) {
        if (newRate < 1 || newRate > 1000) {
            throw new IllegalArgumentException("rate must be between 1 and 1000 events/sec");
        }
        int previous = ratePerSecond.getAndSet(newRate);
        log.info("Producer rate updated: {} -> {} evt/s", previous, newRate);
    }

    public void pause() {
        enabled.set(false);
        log.info("Producer PAUSED (totalSent={})", totalSent.get());
    }

    public void resume() {
        enabled.set(true);
        log.info("Producer RESUMED at {} evt/s", ratePerSecond.get());
    }

    public ProducerStatus getStatus() {
        return new ProducerStatus(
                enabled.get(),
                ratePerSecond.get(),
                userPoolSize,
                totalSent.get(),
                totalFailed.get()
        );
    }

    public record ProducerStatus(
            boolean enabled,
            int ratePerSecond,
            int userPoolSize,
            long totalSent,
            long totalFailed
    ) {}
}