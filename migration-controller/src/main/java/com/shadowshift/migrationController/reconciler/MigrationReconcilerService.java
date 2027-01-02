package com.shadowshift.migrationController.reconciler;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.common.migration.PipelineVersion;
import com.shadowshift.migrationController.lag.KafkaLagMonitorService;
import com.shadowshift.migrationController.lag.LagSnapshot;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.model.MigrationJobStatus;
import com.shadowshift.migrationController.parity.ParityAuditRecord;
import com.shadowshift.migrationController.parity.RollingParityValidatorService;
import com.shadowshift.migrationController.repository.MigrationJobRepository;
import com.shadowshift.migrationController.spi.PromotionGate;
import com.shadowshift.migrationController.spi.PromotionGate.PromotionDecision;
import com.shadowshift.migrationController.spi.RollbackAndRepairer;
import com.shadowshift.migrationController.spi.RollbackAndRepairer.RollbackReport;
import com.shadowshift.migrationController.spi.StageTransitioner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Service
public class MigrationReconcilerService {

    private static final Logger log = LoggerFactory.getLogger(MigrationReconcilerService.class);
    private static final String RECONCILER_LOCK_NAME = "shadowshift:reconciler:main";

    private final PostgresAdvisoryLeaderLock leaderLock;
    private final MigrationJobRepository jobRepository;
    private final KafkaLagMonitorService lagMonitorService;
    private final RollingParityValidatorService parityValidatorService;
    private final PromotionGate promotionGate;
    private final StageTransitioner stageTransitioner;
    private final RollbackAndRepairer rollbackAndRepairer;
    private final StringRedisTemplate redisTemplate;

    public MigrationReconcilerService(
            PostgresAdvisoryLeaderLock leaderLock,
            MigrationJobRepository jobRepository,
            KafkaLagMonitorService lagMonitorService,
            RollingParityValidatorService parityValidatorService,
            PromotionGate promotionGate,
            StageTransitioner stageTransitioner,
            RollbackAndRepairer rollbackAndRepairer,
            StringRedisTemplate redisTemplate
    ) {
        this.leaderLock = leaderLock;
        this.jobRepository = jobRepository;
        this.lagMonitorService = lagMonitorService;
        this.parityValidatorService = parityValidatorService;
        this.promotionGate = promotionGate;
        this.stageTransitioner = stageTransitioner;
        this.rollbackAndRepairer = rollbackAndRepairer;
        this.redisTemplate = redisTemplate;
    }

    @Scheduled(fixedDelayString = "${shadowshift.reconciler.interval-ms:2000}", initialDelay = 4000)
    public void scheduledReconcile() {
        reconcileOnce();
    }

    public boolean reconcileOnce() {
        return leaderLock.executeWithLock(RECONCILER_LOCK_NAME, () -> {
            List<MigrationJob> runningJobs = jobRepository.findRunningJobs();
            if (runningJobs.isEmpty()) {
                return;
            }

            LagSnapshot lagSnapshot = lagMonitorService.getLatestSnapshot();
            ParityAuditRecord latestParity = parityValidatorService.getLatestRecord().orElse(null);
            Instant now = Instant.now();

            for (MigrationJob job : runningJobs) {
                try {
                    reconcileJob(job, lagSnapshot, latestParity, now);
                } catch (Exception ex) {
                    // Crash-safe isolation: log and retry idempotently on the next tick
                    log.error("[Reconciler] Transient error reconciling jobId={}: {}",
                            job.jobId(), ex.getMessage(), ex);
                }
            }
        });
    }

    public void reconcileJob(
            MigrationJob job,
            LagSnapshot lagSnapshot,
            ParityAuditRecord latestParity,
            Instant evaluatedAt
    ) {
        if (job.status() != MigrationJobStatus.RUNNING) {
            return;
        }

        //Idempotent crash-recovery self-heal: guarantee Redis matches durable Postgres stage
        ensureRedisRoutingMatchesStage(job);

        //Idempotent completion guard if controller crashed right after reaching CLEANUP
        if (job.currentStage() == MigrationStage.CLEANUP) {
            jobRepository.updateStatus(
                    job.jobId(),
                    job.version(),
                    MigrationJobStatus.COMPLETED,
                    "Completed idempotently in CLEANUP stage"
            );
            return;
        }

        //Evaluate pluggable PromotionGate policy
        PromotionDecision decision = promotionGate.evaluate(job, lagSnapshot, latestParity, evaluatedAt);

        switch (decision.outcome()) {
            case READY_TO_PROMOTE -> {
                MigrationStage nextStage = job.nextPromotionStage();
                if (nextStage != null) {
                    stageTransitioner.transition(job, nextStage, decision.reason());
                }
            }
            case ROLLBACK_REQUIRED -> {
                log.error("[Reconciler] Triggering automated rollback for jobId={}: {}",
                        job.jobId(), decision.reason());
                rollbackAndRepairer.rollbackAndRepair(job, decision.reason());
            }
            case HOLD_HEALTHY -> {
                boolean updated = jobRepository.updateHealthyStreak(
                        job.jobId(),
                        job.version(),
                        decision.updatedHealthyStreakSeconds(),
                        evaluatedAt,
                        decision.reason()
                );
                if (updated) {
                    log.info("[Reconciler HOLD_HEALTHY] jobId={} | stage={} -> {} | streak={}s/{}s | {}",
                            job.jobId(),
                            job.currentStage(),
                            job.desiredStage(),
                            decision.updatedHealthyStreakSeconds(),
                            job.requiredStreakSeconds(),
                            decision.reason());
                }
            }
            case HOLD_UNHEALTHY -> {
                boolean stateChanged = job.healthyStreakSeconds() > 0
                        || job.lastHealthyCheckAt() != null
                        || !Objects.equals(job.lastTransitionReason(), decision.reason());
                if (stateChanged) {
                    jobRepository.updateHealthyStreak(
                            job.jobId(),
                            job.version(),
                            0L,
                            null,
                            decision.reason()
                    );
                }
                log.warn("[Reconciler HOLD_UNHEALTHY] jobId={} | stage={} | streak reset to 0s | {}",
                        job.jobId(), job.currentStage(), decision.reason());
            }
        }
    }

    private void ensureRedisRoutingMatchesStage(MigrationJob job) {
        String expectedWriter = (job.currentStage() == MigrationStage.SHADOW)
                ? PipelineVersion.V1.name()
                : PipelineVersion.V2.name();

        String currentWriter = redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY);
        if (!expectedWriter.equalsIgnoreCase(currentWriter)) {
            redisTemplate.opsForValue().set(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY, expectedWriter);
            log.warn("[Reconciler Self-Heal] jobId={} in stage={} had Redis activeWriter='{}'; restored to '{}'",
                    job.jobId(), job.currentStage(), currentWriter, expectedWriter);
        }
    }

    public MigrationJob createJob(String requestedJobId, MigrationStage desiredStage, long requiredStreakSeconds) {
        if (jobRepository.hasRunningJob()) {
            throw new IllegalStateException(
                    "Another migration job is already RUNNING. Pause, complete, or rollback it before starting a new one."
            );
        }

        String jobId = (requestedJobId == null || requestedJobId.isBlank())
                ? "mig-" + UUID.randomUUID().toString().substring(0, 8)
                : requestedJobId.trim();

        if (jobRepository.findById(jobId).isPresent()) {
            throw new IllegalStateException("Migration job already exists with jobId=" + jobId);
        }

        MigrationStage target = (desiredStage != null) ? desiredStage : MigrationStage.CLEANUP;
        long streak = requiredStreakSeconds > 0 ? requiredStreakSeconds : 15L;

        // Guarantee V1 owns live serving traffic at SHADOW start
        redisTemplate.opsForValue().set(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY, PipelineVersion.V1.name());

        MigrationJob created = jobRepository.createJob(jobId, target, streak, Instant.now());
        log.info("[Reconciler] Created migration jobId={} (SHADOW -> {}, requiredStreak={}s)",
                created.jobId(), created.desiredStage(), created.requiredStreakSeconds());
        return created;
    }

    public MigrationJob updateDesiredStage(String jobId, MigrationStage newDesiredStage) {
        Objects.requireNonNull(newDesiredStage, "desiredStage must not be null");
        MigrationJob job = requireJob(jobId);

        if (job.status() != MigrationJobStatus.RUNNING && job.status() != MigrationJobStatus.PAUSED) {
            throw new IllegalStateException(
                    "Cannot change desiredStage for jobId=" + jobId + " in terminal status=" + job.status()
            );
        }

        boolean updated = jobRepository.updateDesiredStage(
                job.jobId(),
                job.version(),
                newDesiredStage,
                "Operator updated desired_stage to " + newDesiredStage
        );
        if (!updated) {
            throw new IllegalStateException("Concurrent modification updating desiredStage for jobId=" + jobId);
        }
        return requireJob(jobId);
    }

    public MigrationJob pauseJob(String jobId) {
        MigrationJob job = requireJob(jobId);
        if (job.status() != MigrationJobStatus.RUNNING) {
            throw new IllegalStateException("Only RUNNING jobs can be paused (current status=" + job.status() + ")");
        }
        boolean updated = jobRepository.updateStatus(
                job.jobId(), job.version(), MigrationJobStatus.PAUSED, "Paused by operator"
        );
        if (!updated) {
            throw new IllegalStateException("Concurrent modification pausing jobId=" + jobId);
        }
        return requireJob(jobId);
    }

    public MigrationJob resumeJob(String jobId) {
        MigrationJob job = requireJob(jobId);
        if (job.status() != MigrationJobStatus.PAUSED) {
            throw new IllegalStateException("Only PAUSED jobs can be resumed (current status=" + job.status() + ")");
        }
        if (jobRepository.hasRunningJob()) {
            throw new IllegalStateException("Cannot resume jobId=" + jobId + " while another job is RUNNING");
        }
        boolean updated = jobRepository.updateStatus(
                job.jobId(), job.version(), MigrationJobStatus.RUNNING, "Resumed by operator"
        );
        if (!updated) {
            throw new IllegalStateException("Concurrent modification resuming jobId=" + jobId);
        }
        return requireJob(jobId);
    }

    public RollbackReport triggerManualRollback(String jobId, String reason) {
        MigrationJob job = requireJob(jobId);
        String effectiveReason = (reason == null || reason.isBlank())
                ? "Manual operator rollback requested"
                : reason.trim();
        return rollbackAndRepairer.rollbackAndRepair(job, effectiveReason);
    }

    public List<MigrationJob> listJobs() {
        return jobRepository.findAll();
    }

    public MigrationJob getJob(String jobId) {
        return requireJob(jobId);
    }

    private MigrationJob requireJob(String jobId) {
        return jobRepository.findById(jobId)
                .orElseThrow(() -> new JobNotFoundException("No migration job found for jobId=" + jobId));
    }

    public static class JobNotFoundException extends RuntimeException {
        public JobNotFoundException(String message) {
            super(message);
        }
    }
}