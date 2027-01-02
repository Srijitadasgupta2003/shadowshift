package com.shadowshift.migrationController.repository;

import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.model.MigrationJobStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import java.time.temporal.ChronoUnit;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

@Repository
public class MigrationJobRepository {

    private static final String SELECT_COLUMNS = """
            SELECT job_id, current_stage, desired_stage, healthy_streak_seconds,
                   required_streak_seconds, status, stage_entered_at, last_healthy_check_at,
                   last_transition_reason, last_rollback_duration_ms, last_repaired_rows,
                   version, created_at, updated_at
            FROM migration_jobs
            """;

    private static final String INSERT_JOB_SQL = """
            INSERT INTO migration_jobs (
                job_id, current_stage, desired_stage, healthy_streak_seconds,
                required_streak_seconds, status, stage_entered_at, last_transition_reason
            )
            VALUES (
                :jobId, :currentStage, :desiredStage, 0,
                :requiredStreakSeconds, :status, :stageEnteredAt, :reason
            )
            """;

    private static final String UPDATE_STREAK_SQL = """
            UPDATE migration_jobs
            SET healthy_streak_seconds = :streakSeconds,
                last_healthy_check_at  = :lastHealthyCheckAt,
                last_transition_reason = :reason,
                version                = version + 1,
                updated_at             = NOW()
            WHERE job_id = :jobId
              AND version = :expectedVersion
            """;

    private static final String ADVANCE_STAGE_SQL = """
            UPDATE migration_jobs
            SET current_stage          = :newStage,
                status                 = :newStatus,
                healthy_streak_seconds = 0,
                stage_entered_at       = :transitionedAt,
                last_healthy_check_at  = NULL,
                last_transition_reason = :reason,
                version                = version + 1,
                updated_at             = NOW()
            WHERE job_id = :jobId
              AND version = :expectedVersion
            """;

    private static final String RECORD_ROLLBACK_SQL = """
            UPDATE migration_jobs
            SET current_stage             = :rolledBackTo,
                status                    = :newStatus,
                healthy_streak_seconds    = 0,
                stage_entered_at          = :completedAt,
                last_healthy_check_at     = NULL,
                last_transition_reason    = :reason,
                last_rollback_duration_ms = :recoveryDurationMs,
                last_repaired_rows        = :repairedRows,
                version                   = version + 1,
                updated_at                = NOW()
            WHERE job_id = :jobId
              AND version = :expectedVersion
            """;

    private static final String COUNT_RUNNING_JOBS_SQL = """
            SELECT COUNT(*) FROM migration_jobs WHERE status = 'RUNNING'
            """;

    private static final String UPDATE_DESIRED_STAGE_SQL = """
            UPDATE migration_jobs
            SET desired_stage          = :desiredStage,
                last_transition_reason = :reason,
                version                = version + 1,
                updated_at             = NOW()
            WHERE job_id = :jobId
              AND version = :expectedVersion
            """;

    private static final String UPDATE_STATUS_SQL = """
            UPDATE migration_jobs
            SET status                 = :status,
                healthy_streak_seconds = 0,
                last_healthy_check_at  = NULL,
                last_transition_reason = :reason,
                version                = version + 1,
                updated_at             = NOW()
            WHERE job_id = :jobId
              AND version = :expectedVersion
            """;

    private final JdbcClient jdbcClient;

    public MigrationJobRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public MigrationJob createJob(
            String jobId,
            MigrationStage desiredStage,
            long requiredStreakSeconds,
            Instant startedAt
    ) {
        jdbcClient.sql(INSERT_JOB_SQL)
                .param("jobId", jobId)
                .param("currentStage", MigrationStage.SHADOW.name())
                .param("desiredStage", desiredStage.name())
                .param("requiredStreakSeconds", requiredStreakSeconds)
                .param("status", MigrationJobStatus.RUNNING.name())
                .param("stageEnteredAt", toOffsetDateTime(startedAt), Types.TIMESTAMP_WITH_TIMEZONE)
                .param("reason", "Job initialized in SHADOW stage targeting " + desiredStage)
                .update();

        return findById(jobId)
                .orElseThrow(() -> new IllegalStateException("Failed to load newly created jobId=" + jobId));
    }

    public Optional<MigrationJob> findById(String jobId) {
        return jdbcClient.sql(SELECT_COLUMNS + " WHERE job_id = :jobId")
                .param("jobId", jobId)
                .query(this::mapRow)
                .optional();
    }

    public List<MigrationJob> findRunningJobs() {
        return jdbcClient.sql(SELECT_COLUMNS + " WHERE status = 'RUNNING' ORDER BY created_at ASC")
                .query(this::mapRow)
                .list();
    }

    public List<MigrationJob> findAll() {
        return jdbcClient.sql(SELECT_COLUMNS + " ORDER BY created_at DESC")
                .query(this::mapRow)
                .list();
    }

    public boolean updateHealthyStreak(
            String jobId,
            long expectedVersion,
            long newStreakSeconds,
            Instant lastHealthyCheckAt,
            String reason
    ) {
        int updated = jdbcClient.sql(UPDATE_STREAK_SQL)
                .param("jobId", jobId)
                .param("expectedVersion", expectedVersion)
                .param("streakSeconds", newStreakSeconds)
                .param("lastHealthyCheckAt", toOffsetDateTime(lastHealthyCheckAt), Types.TIMESTAMP_WITH_TIMEZONE)
                .param("reason", reason)
                .update();
        return updated == 1;
    }

    public boolean advanceStage(
            String jobId,
            long expectedVersion,
            MigrationStage newStage,
            MigrationJobStatus newStatus,
            Instant transitionedAt,
            String reason
    ) {
        int updated = jdbcClient.sql(ADVANCE_STAGE_SQL)
                .param("jobId", jobId)
                .param("expectedVersion", expectedVersion)
                .param("newStage", newStage.name())
                .param("newStatus", newStatus.name())
                .param("transitionedAt", toOffsetDateTime(transitionedAt), Types.TIMESTAMP_WITH_TIMEZONE)
                .param("reason", reason)
                .update();
        return updated == 1;
    }

    public boolean recordRollback(
            String jobId,
            long expectedVersion,
            MigrationStage rolledBackTo,
            Instant completedAt,
            long recoveryDurationMs,
            int repairedRows,
            String reason
    ) {
        int updated = jdbcClient.sql(RECORD_ROLLBACK_SQL)
                .param("jobId", jobId)
                .param("expectedVersion", expectedVersion)
                .param("rolledBackTo", rolledBackTo.name())
                .param("newStatus", MigrationJobStatus.ROLLED_BACK.name())
                .param("completedAt", toOffsetDateTime(completedAt), Types.TIMESTAMP_WITH_TIMEZONE)
                .param("reason", reason)
                .param("recoveryDurationMs", recoveryDurationMs)
                .param("repairedRows", repairedRows)
                .update();
        return updated == 1;
    }

    public boolean hasRunningJob() {
        Integer count = jdbcClient.sql(COUNT_RUNNING_JOBS_SQL)
                .query(Integer.class)
                .single();
        return count != null && count > 0;
    }

    public boolean updateDesiredStage(
            String jobId,
            long expectedVersion,
            MigrationStage newDesiredStage,
            String reason
    ) {
        int updated = jdbcClient.sql(UPDATE_DESIRED_STAGE_SQL)
                .param("jobId", jobId)
                .param("expectedVersion", expectedVersion)
                .param("desiredStage", newDesiredStage.name())
                .param("reason", reason)
                .update();
        return updated == 1;
    }

    public boolean updateStatus(
            String jobId,
            long expectedVersion,
            MigrationJobStatus newStatus,
            String reason
    ) {
        int updated = jdbcClient.sql(UPDATE_STATUS_SQL)
                .param("jobId", jobId)
                .param("expectedVersion", expectedVersion)
                .param("status", newStatus.name())
                .param("reason", reason)
                .update();
        return updated == 1;
    }

    public void deleteById(String jobId) {
        jdbcClient.sql("DELETE FROM migration_jobs WHERE job_id = :jobId")
                .param("jobId", jobId)
                .update();
    }

    private MigrationJob mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime lastHealthyOdt = rs.getObject("last_healthy_check_at", OffsetDateTime.class);
        return new MigrationJob(
                rs.getString("job_id"),
                MigrationStage.valueOf(rs.getString("current_stage")),
                MigrationStage.valueOf(rs.getString("desired_stage")),
                rs.getLong("healthy_streak_seconds"),
                rs.getLong("required_streak_seconds"),
                MigrationJobStatus.valueOf(rs.getString("status")),
                rs.getObject("stage_entered_at", OffsetDateTime.class).toInstant(),
                lastHealthyOdt != null ? lastHealthyOdt.toInstant() : null,
                rs.getString("last_transition_reason"),
                rs.getObject("last_rollback_duration_ms", Long.class),
                rs.getObject("last_repaired_rows", Integer.class),
                rs.getLong("version"),
                rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                rs.getObject("updated_at", OffsetDateTime.class).toInstant()
        );
    }

    private OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant != null
                ? OffsetDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC)
                : null;
    }
}