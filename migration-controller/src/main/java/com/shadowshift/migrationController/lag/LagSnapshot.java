package com.shadowshift.migrationController.lag;

import java.time.Instant;
import java.util.List;

public record LagSnapshot(
        Instant measuredAt,
        String topic,
        PipelineReadiness v2Readiness,
        String reason,
        long topicTotalEndOffset,
        long v1TotalLag,
        long v2TotalLag,
        long v2MaxPartitionLag,
        long v2LagRelativeToV1,
        int v2CommittedPartitions,
        int totalPartitions,
        List<PartitionLag> partitions
) {
    public record PartitionLag(
            int partition,
            long logEndOffset,
            Long v1CommittedOffset,
            long v1Lag,
            Long v2CommittedOffset,
            long v2Lag
    ) {}

    public boolean isV2CaughtUp() {
        return v2Readiness == PipelineReadiness.CAUGHT_UP;
    }

    public static LagSnapshot unknown(String topic, String reason) {
        return new LagSnapshot(
                Instant.now(),
                topic,
                PipelineReadiness.UNKNOWN,
                reason,
                0L, 0L, 0L, 0L, 0L, 0, 0,
                List.of()
        );
    }
}