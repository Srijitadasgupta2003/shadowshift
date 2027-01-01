package com.shadowshift.migrationController.lag;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.migrationController.lag.LagSnapshot.PartitionLag;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class KafkaLagMonitorService {

    private static final Logger log = LoggerFactory.getLogger(KafkaLagMonitorService.class);

    private final AdminClient adminClient;
    private final long totalLagThreshold;
    private final long maxPartitionLagThreshold;
    private final long adminTimeoutSeconds;

    private final AtomicReference<LagSnapshot> latestSnapshot = new AtomicReference<>(
            LagSnapshot.unknown(ShadowShiftConstants.TOPIC_ORDER_EVENTS, "Not polled yet")
    );
    private final AtomicReference<PipelineReadiness> previousReadiness =
            new AtomicReference<>(PipelineReadiness.UNKNOWN);

    public KafkaLagMonitorService(
            AdminClient adminClient,
            @Value("${shadowshift.lag.caught-up-total-threshold:30}") long totalLagThreshold,
            @Value("${shadowshift.lag.caught-up-max-partition-threshold:15}") long maxPartitionLagThreshold,
            @Value("${shadowshift.lag.admin-timeout-seconds:5}") long adminTimeoutSeconds
    ) {
        this.adminClient = adminClient;
        this.totalLagThreshold = totalLagThreshold;
        this.maxPartitionLagThreshold = maxPartitionLagThreshold;
        this.adminTimeoutSeconds = adminTimeoutSeconds;
    }

    @PostConstruct
    public void initialPoll() {
        pollLag();
    }

    @Scheduled(fixedDelayString = "${shadowshift.lag.poll-interval-ms:2000}")
    public void pollLag() {
        String topic = ShadowShiftConstants.TOPIC_ORDER_EVENTS;
        try {
            TopicDescription description = adminClient
                    .describeTopics(List.of(topic))
                    .topicNameValues()
                    .get(topic)
                    .get(adminTimeoutSeconds, TimeUnit.SECONDS);

            List<TopicPartition> topicPartitions = description.partitions().stream()
                    .sorted(Comparator.comparingInt(TopicPartitionInfo::partition))
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();

            if (topicPartitions.isEmpty()) {
                publishSnapshot(LagSnapshot.unknown(topic, "Topic has 0 partitions"));
                return;
            }

            Map<TopicPartition, OffsetSpec> latestSpec = new HashMap<>();
            for (TopicPartition tp : topicPartitions) {
                latestSpec.put(tp, OffsetSpec.latest());
            }

            Map<TopicPartition, ListOffsetsResultInfo> endOffsets = adminClient
                    .listOffsets(latestSpec)
                    .all()
                    .get(adminTimeoutSeconds, TimeUnit.SECONDS);

            Map<TopicPartition, OffsetAndMetadata> v1Offsets = fetchGroupOffsets(ShadowShiftConstants.GROUP_V1);
            Map<TopicPartition, OffsetAndMetadata> v2Offsets = fetchGroupOffsets(ShadowShiftConstants.GROUP_V2);

            long topicTotalEndOffset = 0L;
            long v1TotalLag = 0L;
            long v2TotalLag = 0L;
            long v2MaxPartitionLag = 0L;
            int v2CommittedPartitions = 0;
            boolean v2MissingNonEmptyPartition = false;

            List<PartitionLag> partitionLags = new ArrayList<>(topicPartitions.size());

            for (TopicPartition tp : topicPartitions) {
                long leo = endOffsets.containsKey(tp) ? endOffsets.get(tp).offset() : 0L;
                topicTotalEndOffset += leo;

                OffsetAndMetadata v1Meta = v1Offsets.get(tp);
                Long v1Committed = v1Meta != null ? v1Meta.offset() : null;
                long v1Lag = v1Committed != null ? Math.max(0L, leo - v1Committed) : leo;
                v1TotalLag += v1Lag;

                OffsetAndMetadata v2Meta = v2Offsets.get(tp);
                Long v2Committed = v2Meta != null ? v2Meta.offset() : null;
                long v2Lag;
                if (v2Committed != null) {
                    v2CommittedPartitions++;
                    v2Lag = Math.max(0L, leo - v2Committed);
                } else {
                    v2Lag = leo;
                    if (leo > 0) {
                        v2MissingNonEmptyPartition = true;
                    }
                }
                v2TotalLag += v2Lag;
                v2MaxPartitionLag = Math.max(v2MaxPartitionLag, v2Lag);

                partitionLags.add(new PartitionLag(
                        tp.partition(),
                        leo,
                        v1Committed,
                        v1Lag,
                        v2Committed,
                        v2Lag
                ));
            }

            long relativeLag = v2TotalLag - v1TotalLag;
            PipelineReadiness readiness;
            String reason;

            if (topicTotalEndOffset == 0L) {
                readiness = PipelineReadiness.WARMING_UP;
                reason = "No events observed on topic yet";
            } else if (v2MissingNonEmptyPartition) {
                readiness = PipelineReadiness.WARMING_UP;
                reason = "V2 has uncommitted offsets on non-empty partitions (" + v2CommittedPartitions + "/" + topicPartitions.size() + ")";
            } else if (v2TotalLag > totalLagThreshold) {
                readiness = PipelineReadiness.WARMING_UP;
                reason = "V2 total lag (" + v2TotalLag + ") exceeds threshold (" + totalLagThreshold + ")";
            } else if (v2MaxPartitionLag > maxPartitionLagThreshold) {
                readiness = PipelineReadiness.WARMING_UP;
                reason = "V2 max partition lag (" + v2MaxPartitionLag + ") exceeds threshold (" + maxPartitionLagThreshold + ")";
            } else {
                readiness = PipelineReadiness.CAUGHT_UP;
                reason = "V2 lag within bounds (totalLag=" + v2TotalLag + ", maxPartitionLag=" + v2MaxPartitionLag + ")";
            }

            LagSnapshot snapshot = new LagSnapshot(
                    Instant.now(),
                    topic,
                    readiness,
                    reason,
                    topicTotalEndOffset,
                    v1TotalLag,
                    v2TotalLag,
                    v2MaxPartitionLag,
                    relativeLag,
                    v2CommittedPartitions,
                    topicPartitions.size(),
                    List.copyOf(partitionLags)
            );
            publishSnapshot(snapshot);
        } catch (Exception ex) {
            log.warn("[Lag Monitor] Failed to poll Kafka consumer lag: {}", ex.getMessage());
            publishSnapshot(LagSnapshot.unknown(topic, "Kafka AdminClient error: " + ex.getMessage()));
        }
    }

    private Map<TopicPartition, OffsetAndMetadata> fetchGroupOffsets(String groupId) throws Exception {
        return adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get(adminTimeoutSeconds, TimeUnit.SECONDS);
    }

    private void publishSnapshot(LagSnapshot snapshot) {
        latestSnapshot.set(snapshot);
        PipelineReadiness prev = previousReadiness.getAndSet(snapshot.v2Readiness());
        if (prev != snapshot.v2Readiness()) {
            log.warn("[Lag Monitor] V2 readiness changed: {} -> {} | v1Lag={} | v2Lag={} | maxPartLag={} | reason={}",
                    prev,
                    snapshot.v2Readiness(),
                    snapshot.v1TotalLag(),
                    snapshot.v2TotalLag(),
                    snapshot.v2MaxPartitionLag(),
                    snapshot.reason());
        } else {
            log.debug("[Lag Monitor] status={} | v1Lag={} | v2Lag={} | maxPartLag={}",
                    snapshot.v2Readiness(),
                    snapshot.v1TotalLag(),
                    snapshot.v2TotalLag(),
                    snapshot.v2MaxPartitionLag());
        }
    }

    public LagSnapshot getLatestSnapshot() {
        return latestSnapshot.get();
    }
}
