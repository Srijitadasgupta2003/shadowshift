package com.shadowshift.v2.consumer;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.event.OrderPlacedEvent;
import com.shadowshift.v2.chaos.ChaosConfig;
import com.shadowshift.v2.service.V2BatchFlusherService;
import com.shadowshift.v2.state.V2RedisStateStore;
import com.shadowshift.v2.service.V2StateBootstrapService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class V2OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(V2OrderEventConsumer.class);
    private static final long MAX_BATCH_SLEEP_MS = 20_000L;

    private final JsonMapper jsonMapper;
    private final V2RedisStateStore stateStore;
    private final V2BatchFlusherService batchFlusherService;
    private final ChaosConfig chaosConfig;
    private final V2StateBootstrapService bootstrapService;

    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong duplicateCount = new AtomicLong(0);
    private final AtomicLong errorCount = new AtomicLong(0);
    private final AtomicLong processedSinceLastLog = new AtomicLong(0);

    public V2OrderEventConsumer(
            JsonMapper jsonMapper,
            V2RedisStateStore stateStore,
            V2BatchFlusherService batchFlusherService,
            ChaosConfig chaosConfig,
            V2StateBootstrapService bootstrapService
    ) {
        this.jsonMapper = jsonMapper;
        this.stateStore = stateStore;
        this.batchFlusherService = batchFlusherService;
        this.chaosConfig = chaosConfig;
        this.bootstrapService = bootstrapService;
    }

    @KafkaListener(
            topics = ShadowShiftConstants.TOPIC_ORDER_EVENTS,
            groupId = ShadowShiftConstants.GROUP_V2
    )
    public void onBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        long batchSleepMs = 0L;
        try {
            for (ConsumerRecord<String, String> record : records) {
                long delayMs = chaosConfig.getArtificialDelayMs();
                if (delayMs > 0 && batchSleepMs < MAX_BATCH_SLEEP_MS) {
                    long sleepNow = Math.min(delayMs, MAX_BATCH_SLEEP_MS - batchSleepMs);
                    sleepQuietly(sleepNow);
                    batchSleepMs += sleepNow;
                    chaosConfig.recordInjectedDelay(sleepNow);
                }

                if (chaosConfig.shouldDropEvent()) {
                    continue;
                }

                OrderPlacedEvent event = jsonMapper.readValue(record.value(), OrderPlacedEvent.class);
                int multiplier = chaosConfig.shouldDoubleCount() ? 2 : 1;

                boolean applied = stateStore.applyEvent(event, multiplier);
                if (applied) {
                    processedCount.incrementAndGet();
                    processedSinceLastLog.incrementAndGet();
                } else {
                    duplicateCount.incrementAndGet();
                }
            }

            ack.acknowledge();
        } catch (Exception ex) {
            errorCount.incrementAndGet();
            log.error("V2 failed processing batch of {} records: {}", records.size(), ex.getMessage(), ex);
            throw ex;
        }
    }

    private void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    @Scheduled(fixedRate = 5000)
    public void logMetrics() {
        long windowCount = processedSinceLastLog.getAndSet(0);
        if (windowCount == 0 && processedCount.get() == 0) {
            return;
        }
        double rate = windowCount / 5.0;
        ChaosConfig.ChaosState chaos = chaosConfig.getState();
        log.info("[V2 Metrics] activeWriter={} | mirroring={} | rate={} evt/s | processed={} | dbFlushes={} | chaos[dropped={}, doubled={}, delayMs={}]",
                batchFlusherService.getActiveServingWriter(),
                batchFlusherService.isMirroringToServing(),
                String.format("%.1f", rate),
                processedCount.get(),
                batchFlusherService.getTotalFlushes(),
                chaos.eventsDropped(),
                chaos.eventsDoubleCounted(),
                chaos.artificialDelayMs());
    }

    public V2Status getStatus() {
        long events = processedCount.get();
        long dbRows = batchFlusherService.getTotalRowsFlushed();
        double reductionPct = events > 0
                ? Math.round((1.0 - (dbRows / (double) events)) * 10000.0) / 100.0
                : 0.0;

        return new V2Status(
                batchFlusherService.getTargetTable(),
                batchFlusherService.getActiveServingWriter(),
                batchFlusherService.isMirroringToServing(),
                bootstrapService.getRehydratedUsersOnBoot(),
                events,
                duplicateCount.get(),
                errorCount.get(),
                batchFlusherService.getTotalFlushes(),
                dbRows,
                batchFlusherService.getServingMirroredRows(),
                Math.round(batchFlusherService.getAvgFlushMs() * 100.0) / 100.0,
                stateStore.getPendingDirtyUserCount(),
                reductionPct
        );
    }

    public record V2Status(
            String targetTable,
            String activeServingWriter,
            boolean mirroringToServing,
            long rehydratedUsersOnBoot,
            long eventsProcessed,
            long duplicatesSkipped,
            long errors,
            long dbFlushes,
            long dbRowsFlushed,
            long servingMirroredRows,
            double avgDbFlushMs,
            long pendingDirtyUsers,
            double dbWriteReductionPercent
    ) {}
}