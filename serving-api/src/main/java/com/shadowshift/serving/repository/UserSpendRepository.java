package com.shadowshift.serving.repository;

import com.shadowshift.serving.model.ServingSummaryResponse;
import com.shadowshift.serving.model.UserSpendResponse;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

@Repository
public class UserSpendRepository {

    private final JdbcClient jdbcClient;

    public UserSpendRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public Optional<UserSpendResponse> findByUserId(String userId) {
        String sql = """
                SELECT user_id, total_spend, order_count, updated_by_version, last_event_ts, updated_at
                FROM user_spend_serving
                WHERE user_id = :userId
                """;

        return jdbcClient.sql(sql)
                .param("userId", userId)
                .query((rs, rowNum) -> new UserSpendResponse(
                        rs.getString("user_id"),
                        rs.getBigDecimal("total_spend"),
                        rs.getLong("order_count"),
                        rs.getString("updated_by_version"),
                        rs.getObject("last_event_ts", OffsetDateTime.class).toInstant(),
                        rs.getObject("updated_at", OffsetDateTime.class).toInstant()
                ))
                .optional();
    }

    public ServingSummaryResponse getSummary() {
        String totalsSql = """
                SELECT COUNT(*) AS total_users,
                       COALESCE(SUM(total_spend), 0) AS aggregate_spend,
                       COALESCE(SUM(order_count), 0) AS total_orders
                FROM user_spend_serving
                """;

        String versionSql = """
                SELECT updated_by_version, COUNT(*) AS row_count
                FROM user_spend_serving
                GROUP BY updated_by_version
                ORDER BY updated_by_version
                """;

        Map<String, Long> rowsByVersion = new LinkedHashMap<>();
        jdbcClient.sql(versionSql).query(rs -> {
            rowsByVersion.put(rs.getString("updated_by_version"), rs.getLong("row_count"));
        });

        return jdbcClient.sql(totalsSql)
                .query((rs, rowNum) -> new ServingSummaryResponse(
                        rs.getLong("total_users"),
                        rs.getBigDecimal("aggregate_spend") != null
                                ? rs.getBigDecimal("aggregate_spend")
                                : BigDecimal.ZERO,
                        rs.getLong("total_orders"),
                        rowsByVersion
                ))
                .single();
    }
}