package com.shadowshift.v1.consumer;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.event.OrderPlacedEvent;
import com.shadowshift.common.migration.PipelineVersion;
import com.shadowshift.v1.service.V1ActiveWriterRouter;
import com.shadowshift.v1.service.V1SpendProcessingService;
import com.shadowshift.v1.service.V1SpendProcessingService.ProcessOutcome;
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
    private final V1ActiveWriterRouter writerRouter;

    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong servingMirroredCount = new AtomicLong(0);
    private final AtomicLong duplicateCount = new AtomicLong(0);
    private final AtomicLong errorCount = new AtomicLong(0);
    private final AtomicLong totalDbWriteNanos = new AtomicLong(0);
    private final AtomicLong processedSinceLastLog = new AtomicLong(0);

    public V1OrderEventConsumer(
            JsonMapper jsonMapper,
            V1SpendProcessingService processingService,
            V1ActiveWriterRouter writerRouter
    ) {
        this.jsonMapper = jsonMapper;
        this.processingService = processingService;
        this.writerRouter = writerRouter;
    }

    @KafkaListener(
            topics = ShadowShiftConstants.TOPIC_ORDER_EVENTS,
            groupId = ShadowShiftConstants.GROUP_V1
    )
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            OrderPlacedEvent event = jsonMapper.readValue(record.value(), OrderPlacedEvent.class);

            long startNanos = System.nanoTime();
            ProcessOutcome outcome = processingService.processEvent(event);
            long elapsedNanos = System.nanoTime() - startNanos;

            ack.acknowledge();

            if (outcome == ProcessOutcome.DUPLICATE) {
                duplicateCount.incrementAndGet();
            } else {
                processedCount.incrementAndGet();
                processedSinceLastLog.incrementAndGet();
                totalDbWriteNanos.addAndGet(elapsedNanos);
                if (outcome == ProcessOutcome.APPLIED_AND_MIRRORED) {
                    servingMirroredCount.incrementAndGet();
                }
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
        String activeWriter = writerRouter.getActiveWriter();
        log.info("[V1 Metrics] activeWriter={} | rate={} evt/s | shadowWrites={} | servingMirrors={} | duplicates={} | avgDbWriteMs={}",
                activeWriter,
                String.format("%.1f", rate),
                processedCount.get(),
                servingMirroredCount.get(),
                duplicateCount.get(),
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
        String activeWriter = writerRouter.getActiveWriter();
        return new V1Status(
                activeWriter,
                PipelineVersion.V1.name().equals(activeWriter),
                processedCount.get(),
                servingMirroredCount.get(),
                duplicateCount.get(),
                errorCount.get(),
                Math.round(getAvgDbWriteMs() * 100.0) / 100.0
        );
    }

    public record V1Status(
            String activeServingWriter,
            boolean mirroringToServing,
            long eventsProcessed,
            long servingMirrorsWritten,
            long duplicatesSkipped,
            long errors,
            double avgDbWriteMs
    ) {}
}