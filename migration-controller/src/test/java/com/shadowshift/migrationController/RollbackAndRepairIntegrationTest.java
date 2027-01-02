package com.shadowshift.migrationController;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.common.migration.PipelineVersion;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.model.MigrationJobStatus;
import com.shadowshift.migrationController.repository.MigrationJobRepository;
import com.shadowshift.migrationController.spi.RollbackAndRepairer;
import com.shadowshift.migrationController.spi.RollbackAndRepairer.RollbackReport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@TestPropertySource(properties = {
        "shadowshift.scheduling.enabled=false"
})
class RollbackAndRepairIntegrationTest {

    private static final String TEST_JOB_ID = "it-rollback-repair-job";
    private static final String TEST_USER_PREFIX = "it-rb-user-";

    @Autowired
    private RollbackAndRepairer rollbackAndRepairer;

    @Autowired
    private MigrationJobRepository jobRepository;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private StringRedisTemplate redisTemplate;

    private String originalActiveWriter;

    @BeforeEach
    void setUp() {
        originalActiveWriter = redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY);
        cleanupTestData();
    }

    @AfterEach
    void tearDown() {
        cleanupTestData();
        if (originalActiveWriter == null) {
            redisTemplate.delete(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY);
        } else {
            redisTemplate.opsForValue().set(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY, originalActiveWriter);
        }
    }

    @Test
    void flipsBackToWarmV1AndRepairsAllCorruptedV2RowsWithZeroRemainingDrift() {
        Instant incidentStart = Instant.now().minusSeconds(5);
        OffsetDateTime eventTs = OffsetDateTime.ofInstant(Instant.now(), ZoneOffset.UTC);

        for (int i = 1; i <= 20; i++) {
            String userId = TEST_USER_PREFIX + String.format("%02d", i);
            BigDecimal cleanSpend = BigDecimal.valueOf(100L * i, 0).setScale(4);

            jdbcClient.sql("""
                    INSERT INTO v1_shadow_state (user_id, total_spend, order_count, updated_by_version, last_event_ts, updated_at)
                    VALUES (:userId, :spend, 2, 'V1', :eventTs, NOW())
                    """)
                    .param("userId", userId)
                    .param("spend", cleanSpend)
                    .param("eventTs", eventTs)
                    .update();

            boolean corruptedByV2 = i <= 15;
            BigDecimal servingSpend = corruptedByV2 ? cleanSpend.multiply(BigDecimal.TWO) : cleanSpend;
            long servingOrders = corruptedByV2 ? 4L : 2L;
            String version = corruptedByV2 ? "V2" : "V1";

            jdbcClient.sql("""
                    INSERT INTO user_spend_serving (user_id, total_spend, order_count, updated_by_version, last_event_ts, updated_at)
                    VALUES (:userId, :spend, :orders, :version, :eventTs, NOW())
                    """)
                    .param("userId", userId)
                    .param("spend", servingSpend)
                    .param("orders", servingOrders)
                    .param("version", version)
                    .param("eventTs", eventTs)
                    .update();
        }

        MigrationJob created = jobRepository.createJob(TEST_JOB_ID, MigrationStage.CLEANUP, 15L, incidentStart.minusSeconds(30));
        assertThat(jobRepository.advanceStage(
                created.jobId(),
                created.version(),
                MigrationStage.REVERSE_SHADOW,
                MigrationJobStatus.RUNNING,
                incidentStart,
                "Entered REVERSE_SHADOW for live test"
        )).isTrue();
        redisTemplate.opsForValue().set(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY, PipelineVersion.V2.name());

        MigrationJob liveJob = jobRepository.findById(TEST_JOB_ID).orElseThrow();

        RollbackReport report = rollbackAndRepairer.rollbackAndRepair(
                liveJob,
                "Parity FAIL during REVERSE_SHADOW: 15/20 users double-counted by V2"
        );

        assertThat(redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY)).isEqualTo("V1");
        assertThat(report.rolledBackFrom()).isEqualTo(MigrationStage.REVERSE_SHADOW);
        assertThat(report.rolledBackTo()).isEqualTo(MigrationStage.SHADOW);
        assertThat(report.restoredServingWriter()).isEqualTo("V1");
        assertThat(report.dirtyRowsDetected()).isGreaterThanOrEqualTo(15);
        assertThat(report.rowsRepairedFromV1()).isGreaterThanOrEqualTo(15);
        assertThat(report.totalRecoveryTimeMs()).isGreaterThanOrEqualTo(0L);

        Integer remainingTestV2Rows = jdbcClient.sql("""
                SELECT COUNT(*) FROM user_spend_serving
                WHERE user_id LIKE :prefix AND updated_by_version = 'V2'
                """)
                .param("prefix", TEST_USER_PREFIX + "%")
                .query(Integer.class)
                .single();
        assertThat(remainingTestV2Rows).isZero();

        Integer driftedTestRows = jdbcClient.sql("""
                SELECT COUNT(*)
                FROM user_spend_serving s
                JOIN v1_shadow_state v1 ON s.user_id = v1.user_id
                WHERE s.user_id LIKE :prefix
                  AND (s.total_spend <> v1.total_spend OR s.order_count <> v1.order_count)
                """)
                .param("prefix", TEST_USER_PREFIX + "%")
                .query(Integer.class)
                .single();
        assertThat(driftedTestRows).isZero();

        MigrationJob persisted = jobRepository.findById(TEST_JOB_ID).orElseThrow();
        assertThat(persisted.currentStage()).isEqualTo(MigrationStage.SHADOW);
        assertThat(persisted.status()).isEqualTo(MigrationJobStatus.ROLLED_BACK);
        assertThat(persisted.lastRepairedRows()).isEqualTo(report.rowsRepairedFromV1());
        assertThat(persisted.lastRollbackDurationMs()).isEqualTo(report.totalRecoveryTimeMs());
    }

    private void cleanupTestData() {
        jobRepository.deleteById(TEST_JOB_ID);
        jdbcClient.sql("DELETE FROM user_spend_serving WHERE user_id LIKE :prefix")
                .param("prefix", TEST_USER_PREFIX + "%")
                .update();
        jdbcClient.sql("DELETE FROM v1_shadow_state WHERE user_id LIKE :prefix")
                .param("prefix", TEST_USER_PREFIX + "%")
                .update();
    }
}