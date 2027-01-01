package com.shadowshift.migrationController.parity;

import com.shadowshift.migrationController.lag.KafkaLagMonitorService;
import com.shadowshift.migrationController.lag.LagSnapshot;
import com.shadowshift.migrationController.lag.PipelineReadiness;
import com.shadowshift.migrationController.parity.ParityAuditRepository.UserParityDiff;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class RollingParityValidatorService {

    private static final Logger log = LoggerFactory.getLogger(RollingParityValidatorService.class);

    private final KafkaLagMonitorService lagMonitorService;
    private final ParityAuditRepository auditRepository;
    private final double maxAllowedMismatchRate;
    private final BigDecimal maxAllowedDrift;
    private final int settledGraceSeconds;
    private final int staleV2ThresholdSeconds;

    private final AtomicReference<ParityAuditRecord> latestRecord = new AtomicReference<>();

    public RollingParityValidatorService(
            KafkaLagMonitorService lagMonitorService,
            ParityAuditRepository auditRepository,
            @Value("${shadowshift.parity.max-allowed-mismatch-rate:0.0}") double maxAllowedMismatchRate,
            @Value("${shadowshift.parity.max-allowed-drift:0.0000}") BigDecimal maxAllowedDrift,
            @Value("${shadowshift.parity.settled-grace-seconds:3}") int settledGraceSeconds,
            @Value("${shadowshift.parity.stale-v2-threshold-seconds:4}") int staleV2ThresholdSeconds
    ) {
        this.lagMonitorService = lagMonitorService;
        this.auditRepository = auditRepository;
        this.maxAllowedMismatchRate = maxAllowedMismatchRate;
        this.maxAllowedDrift = maxAllowedDrift;
        this.settledGraceSeconds = settledGraceSeconds;
        this.staleV2ThresholdSeconds = staleV2ThresholdSeconds;
    }

    @Scheduled(fixedDelayString = "${shadowshift.parity.check-interval-ms:3000}", initialDelay = 3000)
    public void scheduledCheck() {
        runParityCheck();
    }

    /**
     * Executes one lag-aware parity check and persists the result to parity_audit_log.
     */
    public ParityAuditRecord runParityCheck() {
        LagSnapshot lag = lagMonitorService.getLatestSnapshot();

        // Gate 1: Never fire false-positive parity alerts while V2 is warming up or lag is unknown
        if (lag.v2Readiness() == PipelineReadiness.WARMING_UP) {
            return persistAndLog(new ParityAuditRecord(
                    null, null,
                    ParityStatus.SKIPPED_WARMING_UP,
                    lag.v2Readiness(),
                    lag.v1TotalLag(),
                    lag.v2TotalLag(),
                    0, 0, 0.0,
                    BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP),
                    BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP),
                    "Suppressed parity alert while V2 is WARMING_UP: " + lag.reason()
            ));
        }

        if (lag.v2Readiness() == PipelineReadiness.UNKNOWN) {
            return persistAndLog(new ParityAuditRecord(
                    null, null,
                    ParityStatus.SKIPPED_UNKNOWN_LAG,
                    lag.v2Readiness(),
                    lag.v1TotalLag(),
                    lag.v2TotalLag(),
                    0, 0, 0.0,
                    BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP),
                    BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP),
                    "Skipped parity check due to unknown Kafka lag: " + lag.reason()
            ));
        }

        // Gate 2: Check stale-shadow fallback (catches 100% silent drop where V2 stops flushing)
        boolean v2ShadowStale = auditRepository.isV2ShadowStale(settledGraceSeconds, staleV2ThresholdSeconds);
        List<UserParityDiff> compared = v2ShadowStale
                ? auditRepository.compareAllUsers()
                : auditRepository.compareAlignedUsers(settledGraceSeconds);

        if (compared.isEmpty()) {
            return persistAndLog(new ParityAuditRecord(
                    null, null,
                    ParityStatus.SKIPPED_NO_DATA,
                    lag.v2Readiness(),
                    lag.v1TotalLag(),
                    lag.v2TotalLag(),
                    0, 0, 0.0,
                    BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP),
                    BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP),
                    "No aligned user windows ready to compare yet"
            ));
        }

        int usersCompared = compared.size();
        int mismatchedUsers = 0;
        BigDecimal maxDrift = BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP);
        BigDecimal totalSpendDrift = BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP);
        UserParityDiff worstDiff = null;

        for (UserParityDiff diff : compared) {
            if (diff.isMismatched()) {
                mismatchedUsers++;
                totalSpendDrift = totalSpendDrift.add(diff.spendDrift());
                if (worstDiff == null
                        || diff.spendDrift().compareTo(worstDiff.spendDrift()) > 0
                        || (diff.spendDrift().compareTo(worstDiff.spendDrift()) == 0
                        && diff.orderDrift() > worstDiff.orderDrift())) {
                    worstDiff = diff;
                }
                if (diff.spendDrift().compareTo(maxDrift) > 0) {
                    maxDrift = diff.spendDrift();
                }
            }
        }

        double mismatchRate = Math.round((mismatchedUsers / (double) usersCompared) * 10000.0) / 10000.0;
        boolean passed = mismatchRate <= maxAllowedMismatchRate
                && maxDrift.compareTo(maxAllowedDrift) <= 0
                && !v2ShadowStale;

        ParityStatus status = passed ? ParityStatus.PASS : ParityStatus.FAIL;
        String details = buildDetails(passed, v2ShadowStale, usersCompared, mismatchedUsers, worstDiff);

        return persistAndLog(new ParityAuditRecord(
                null, null,
                status,
                lag.v2Readiness(),
                lag.v1TotalLag(),
                lag.v2TotalLag(),
                usersCompared,
                mismatchedUsers,
                mismatchRate,
                maxDrift.setScale(4, RoundingMode.HALF_UP),
                totalSpendDrift.setScale(4, RoundingMode.HALF_UP),
                details
        ));
    }

    private String buildDetails(
            boolean passed,
            boolean v2ShadowStale,
            int usersCompared,
            int mismatchedUsers,
            UserParityDiff worstDiff
    ) {
        if (passed) {
            return "Exact parity across " + usersCompared + " aligned users";
        }
        String prefix = v2ShadowStale
                ? "[STALE V2 SHADOW DETECTED] "
                : "";
        if (worstDiff == null) {
            return prefix + "V2 shadow table stalled while V1 continued advancing";
        }
        return String.format("%s%d/%d users mismatched | worst=%s (v1=$%s/%d orders vs v2=$%s/%d orders, drift=$%s)",
                prefix,
                mismatchedUsers,
                usersCompared,
                worstDiff.userId(),
                worstDiff.v1Spend().toPlainString(),
                worstDiff.v1Orders(),
                worstDiff.v2Spend().toPlainString(),
                worstDiff.v2Orders(),
                worstDiff.spendDrift().toPlainString());
    }

    private ParityAuditRecord persistAndLog(ParityAuditRecord candidate) {
        ParityAuditRecord saved = auditRepository.save(candidate);
        latestRecord.set(saved);

        switch (saved.status()) {
            case PASS -> log.info("[Parity PASS] auditId={} | compared={} | mismatchRate={} | maxDrift=${} | v2Lag={}",
                    saved.auditId(), saved.usersCompared(), saved.mismatchRate(),
                    saved.maxDrift().toPlainString(), saved.v2TotalLag());
            case FAIL -> log.error("[Parity FAIL] auditId={} | mismatched={}/{} (rate={}) | maxDrift=${} | totalDrift=${} | {}",
                    saved.auditId(), saved.mismatchedUsers(), saved.usersCompared(),
                    saved.mismatchRate(), saved.maxDrift().toPlainString(),
                    saved.totalSpendDrift().toPlainString(), saved.details());
            default -> log.warn("[Parity {}] auditId={} | v2Readiness={} | v2Lag={} | {}",
                    saved.status(), saved.auditId(), saved.v2Readiness(),
                    saved.v2TotalLag(), saved.details());
        }
        return saved;
    }

    public Optional<ParityAuditRecord> getLatestRecord() {
        ParityAuditRecord cached = latestRecord.get();
        return cached != null ? Optional.of(cached) : auditRepository.findLatest();
    }

    public List<ParityAuditRecord> getHistory(int limit) {
        return auditRepository.findRecent(limit);
    }
}
