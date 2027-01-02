package com.shadowshift.migrationController.impl;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.common.migration.PipelineVersion;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.model.MigrationJobStatus;
import com.shadowshift.migrationController.repository.MigrationJobRepository;
import com.shadowshift.migrationController.spi.StageTransitioner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Objects;

@Component
public class RedisStageTransitioner implements StageTransitioner{

    private static final Logger log = LoggerFactory.getLogger(RedisStageTransitioner.class);

    private final MigrationJobRepository jobRepository;
    private final StringRedisTemplate redisTemplate;

    public RedisStageTransitioner(
            MigrationJobRepository jobRepository,
            StringRedisTemplate redisTemplate
    ) {
        this.jobRepository = jobRepository;
        this.redisTemplate = redisTemplate;
    }

    @Override
    @Transactional
    public TransitionResult transition(MigrationJob job, MigrationStage targetStage, String reason) {
        Objects.requireNonNull(job, "job must not be null");
        Objects.requireNonNull(targetStage, "targetStage must not be null");

        if (!job.currentStage().canPromoteTo(targetStage)) {
            throw new IllegalStateException(
                    "Illegal promotion transition for jobId=" + job.jobId()
                            + ": " + job.currentStage() + " -> " + targetStage
            );
        }

        Instant transitionedAt = Instant.now();
        String activeServingWriter = PipelineVersion.V2.name();
        boolean v1KeptWarm = (targetStage == MigrationStage.REVERSE_SHADOW);
        MigrationJobStatus nextStatus = (targetStage == MigrationStage.CLEANUP)
                ? MigrationJobStatus.COMPLETED
                : MigrationJobStatus.RUNNING;

        //Persist state transition first with optimistic lock so concurrent controllers cannot race
        boolean updated = jobRepository.advanceStage(
                job.jobId(),
                job.version(),
                targetStage,
                nextStatus,
                transitionedAt,
                reason
        );

        if (!updated) {
            throw new IllegalStateException(
                    "Optimistic lock conflict transitioning jobId=" + job.jobId()
                            + " (expectedVersion=" + job.version() + ")"
            );
        }

        //Flip shared Redis active-serving-writer key
        redisTemplate.opsForValue().set(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY, activeServingWriter);

        log.warn("[Stage Transition] jobId={} | {} -> {} | status={} | activeServingWriter={} | v1KeptWarm={} | reason={}",
                job.jobId(),
                job.currentStage(),
                targetStage,
                nextStatus,
                activeServingWriter,
                v1KeptWarm,
                reason);

        return new TransitionResult(
                job.jobId(),
                job.currentStage(),
                targetStage,
                activeServingWriter,
                v1KeptWarm,
                transitionedAt,
                reason
        );
    }
}
