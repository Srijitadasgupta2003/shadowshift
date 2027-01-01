package com.shadowshift.migrationController.parity;

import com.shadowshift.migrationController.lag.PipelineReadiness;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public class ParityAuditRepository {

    private static final String IS_V2_SHADOW_STALE_SQL = """
            SELECT (
                (SELECT MAX(updated_at) FROM v1_shadow_state) > NOW() - make_interval(secs => :graceSeconds)
                AND (
                    (SELECT MAX(updated_at) FROM v2_shadow_state) IS NULL
                    OR (SELECT MAX(updated_at) FROM v2_shadow_state) < NOW() - make_interval(secs => :staleSeconds)
                )
            ) AS is_stale
            """;

    /**
     * Compares users whose event watermarks are aligned between V1 and V2 (accounting for
     * V1 microsecond vs. V2 millisecond timestamp storage), plus any user settled past
     * V2's flush grace window. Prevents false positives from V2's 1-second batching.
     */
    private static final String COMPARE_ALIGNED_USERS_SQL = """
            SELECT
                COALESCE(v1.user_id, v2.user_id) AS user_id,
                COALESCE(v1.total_spend, 0)      AS v1_spend,
                COALESCE(v2.total_spend, 0)      AS v2_spend,
                COALESCE(v1.order_count, 0)      AS v1_orders,
                COALESCE(v2.order_count, 0)      AS v2_orders,
                ABS(COALESCE(v1.total_spend, 0) - COALESCE(v2.total_spend, 0)) AS spend_drift,
                ABS(COALESCE(v1.order_count, 0) - COALESCE(v2.order_count, 0)) AS order_drift
            FROM v1_shadow_state v1
            FULL OUTER JOIN v2_shadow_state v2 ON v1.user_id = v2.user_id
            WHERE
                (
                    v1.user_id IS NOT NULL AND v2.user_id IS NOT NULL
                    AND ABS(EXTRACT(EPOCH FROM (v1.last_event_ts - v2.last_event_ts))) < 0.002
                    AND v1.updated_at < NOW() - INTERVAL '250 milliseconds'
                )
                OR (
                    v1.user_id IS NOT NULL AND v2.user_id IS NULL
                    AND v1.updated_at < NOW() - make_interval(secs => :graceSeconds)
                )
                OR (
                    v2.user_id IS NOT NULL AND v1.user_id IS NULL
                    AND v2.updated_at < NOW() - make_interval(secs => :graceSeconds)
                )
                OR (
                    v1.user_id IS NOT NULL AND v2.user_id IS NOT NULL
                    AND v1.updated_at < NOW() - make_interval(secs => :graceSeconds)
                    AND v2.updated_at < NOW() - make_interval(secs => :graceSeconds)
                )
            """;

    private static final String COMPARE_ALL_USERS_SQL = """
            SELECT
                COALESCE(v1.user_id, v2.user_id) AS user_id,
                COALESCE(v1.total_spend, 0)      AS v1_spend,
                COALESCE(v2.total_spend, 0)      AS v2_spend,
                COALESCE(v1.order_count, 0)      AS v1_orders,
                COALESCE(v2.order_count, 0)      AS v2_orders,
                ABS(COALESCE(v1.total_spend, 0) - COALESCE(v2.total_spend, 0)) AS spend_drift,
                ABS(COALESCE(v1.order_count, 0) - COALESCE(v2.order_count, 0)) AS order_drift
            FROM v1_shadow_state v1
            FULL OUTER JOIN v2_shadow_state v2 ON v1.user_id = v2.user_id
            """;

    private static final String INSERT_AUDIT_SQL = """
            INSERT INTO parity_audit_log (
                status, v2_readiness, v1_total_lag, v2_total_lag,
                users_compared, mismatched_users, mismatch_rate,
                max_drift, total_spend_drift, details
            )
            VALUES (
                :status, :v2Readiness, :v1TotalLag, :v2TotalLag,
                :usersCompared, :mismatchedUsers, :mismatchRate,
                :maxDrift, :totalSpendDrift, :details
            )
            RETURNING audit_id, checked_at
            """;

    private static final String SELECT_RECENT_SQL = """
            SELECT audit_id, checked_at, status, v2_readiness, v1_total_lag, v2_total_lag,
                   users_compared, mismatched_users, mismatch_rate,
                   max_drift, total_spend_drift, details
            FROM parity_audit_log
            ORDER BY checked_at DESC, audit_id DESC
            LIMIT :limit
            """;

    private final JdbcClient jdbcClient;

    public ParityAuditRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public boolean isV2ShadowStale(int graceSeconds, int staleThresholdSeconds) {
        Boolean stale = jdbcClient.sql(IS_V2_SHADOW_STALE_SQL)
                .param("graceSeconds", graceSeconds)
                .param("staleSeconds", staleThresholdSeconds)
                .query(Boolean.class)
                .optional()
                .orElse(Boolean.FALSE);
        return Boolean.TRUE.equals(stale);
    }

    public List<UserParityDiff> compareAlignedUsers(int graceSeconds) {
        return jdbcClient.sql(COMPARE_ALIGNED_USERS_SQL)
                .param("graceSeconds", graceSeconds)
                .query((rs, rowNum) -> mapDiff(rs))
                .list();
    }

    public List<UserParityDiff> compareAllUsers() {
        return jdbcClient.sql(COMPARE_ALL_USERS_SQL)
                .query((rs, rowNum) -> mapDiff(rs))
                .list();
    }

    public ParityAuditRecord save(ParityAuditRecord record) {
        InsertedMeta meta = jdbcClient.sql(INSERT_AUDIT_SQL)
                .param("status", record.status().name())
                .param("v2Readiness", record.v2Readiness().name())
                .param("v1TotalLag", record.v1TotalLag())
                .param("v2TotalLag", record.v2TotalLag())
                .param("usersCompared", record.usersCompared())
                .param("mismatchedUsers", record.mismatchedUsers())
                .param("mismatchRate", record.mismatchRate())
                .param("maxDrift", record.maxDrift())
                .param("totalSpendDrift", record.totalSpendDrift())
                .param("details", record.details())
                .query((rs, rowNum) -> new InsertedMeta(
                        rs.getLong("audit_id"),
                        rs.getObject("checked_at", OffsetDateTime.class).toInstant()
                ))
                .single();

        return new ParityAuditRecord(
                meta.auditId(),
                meta.checkedAt(),
                record.status(),
                record.v2Readiness(),
                record.v1TotalLag(),
                record.v2TotalLag(),
                record.usersCompared(),
                record.mismatchedUsers(),
                record.mismatchRate(),
                record.maxDrift(),
                record.totalSpendDrift(),
                record.details()
        );
    }

    public List<ParityAuditRecord> findRecent(int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 200));
        return jdbcClient.sql(SELECT_RECENT_SQL)
                .param("limit", safeLimit)
                .query((rs, rowNum) -> new ParityAuditRecord(
                        rs.getLong("audit_id"),
                        rs.getObject("checked_at", OffsetDateTime.class).toInstant(),
                        ParityStatus.valueOf(rs.getString("status")),
                        PipelineReadiness.valueOf(rs.getString("v2_readiness")),
                        rs.getLong("v1_total_lag"),
                        rs.getLong("v2_total_lag"),
                        rs.getInt("users_compared"),
                        rs.getInt("mismatched_users"),
                        rs.getDouble("mismatch_rate"),
                        rs.getBigDecimal("max_drift"),
                        rs.getBigDecimal("total_spend_drift"),
                        rs.getString("details")
                ))
                .list();
    }

    public Optional<ParityAuditRecord> findLatest() {
        return findRecent(1).stream().findFirst();
    }

    private UserParityDiff mapDiff(java.sql.ResultSet rs) throws java.sql.SQLException {
        return new UserParityDiff(
                rs.getString("user_id"),
                rs.getBigDecimal("v1_spend"),
                rs.getBigDecimal("v2_spend"),
                rs.getLong("v1_orders"),
                rs.getLong("v2_orders"),
                rs.getBigDecimal("spend_drift"),
                rs.getLong("order_drift")
        );
    }

    public record UserParityDiff(
            String userId,
            BigDecimal v1Spend,
            BigDecimal v2Spend,
            long v1Orders,
            long v2Orders,
            BigDecimal spendDrift,
            long orderDrift
    ) {
        public boolean isMismatched() {
            return spendDrift.compareTo(BigDecimal.ZERO) > 0 || orderDrift > 0;
        }
    }

    private record InsertedMeta(Long auditId, java.time.Instant checkedAt) {}
}
