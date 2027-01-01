package com.shadowshift.v1.consumer;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.event.OrderPlacedEvent;
import com.shadowshift.v1.service.V1SpendProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.concurrent.atomic.AtomicLong;

@Component
public class V1OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(V1OrderEventConsumer.class);

    private final JsonMapper jsonMapper;
    private final V1SpendProcessingService processingService;

    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong duplicateCount = new AtomicLong(0);
    private final AtomicLong errorCount = new AtomicLong(0);
    private final AtomicLong totalDbWriteNanos = new AtomicLong(0);
    private final AtomicLong processedSinceLastLog = new AtomicLong(0);

    public V1OrderEventConsumer(JsonMapper jsonMapper, V1SpendProcessingService processingService) {
        this.jsonMapper = jsonMapper;
        this.processingService = processingService;
    }

    @KafkaListener(
            topics = ShadowShiftConstants.TOPIC_ORDER_EVENTS,
            groupId = ShadowShiftConstants.GROUP_V1
    )
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            OrderPlacedEvent event = jsonMapper.readValue(record.value(), OrderPlacedEvent.class);

            long startNanos = System.nanoTime();
            boolean applied = processingService.processEvent(event);
            long elapsedNanos = System.nanoTime() - startNanos;

            // Commit Kafka offset only AFTER the Postgres transaction commits
            ack.acknowledge();

            if (applied) {
                processedCount.incrementAndGet();
                processedSinceLastLog.incrementAndGet();
                totalDbWriteNanos.addAndGet(elapsedNanos);
            } else {
                duplicateCount.incrementAndGet();
            }
        } catch (Exception ex) {
            errorCount.incrementAndGet();
            log.error("V1 failed processing partition={} offset={}: {}",
                    record.partition(), record.offset(), ex.getMessage(), ex);
            throw ex;
        }
    }

    @Scheduled(fixedRate = 5000)
    public void logMetrics() {
        long windowCount = processedSinceLastLog.getAndSet(0);
        if (windowCount == 0 && processedCount.get() == 0) {
            return;
        }
        double rate = windowCount / 5.0;
        log.info("[V1 Metrics] rate={} evt/s | processed={} | duplicates={} | errors={} | avgDbWriteMs={}",
                String.format("%.1f", rate),
                processedCount.get(),
                duplicateCount.get(),
                errorCount.get(),
                String.format("%.2f", getAvgDbWriteMs()));
    }

    public double getAvgDbWriteMs() {
        long count = processedCount.get();
        if (count == 0) {
            return 0.0;
        }
        return (totalDbWriteNanos.get() / 1_000_000.0) / count;
    }

    public V1Status getStatus() {
        return new V1Status(
                processedCount.get(),
                duplicateCount.get(),
                errorCount.get(),
                Math.round(getAvgDbWriteMs() * 100.0) / 100.0
        );
    }

    public record V1Status(
            long eventsProcessed,
            long duplicatesSkipped,
            long errors,
            double avgDbWriteMs
    ) {}
}