package com.shadowshift.v2.service;

import com.shadowshift.v2.state.UserSpendSnapshot;
import com.shadowshift.v2.state.V2RedisStateStore;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class V2StateBootstrapService {

    private static final Logger log = LoggerFactory.getLogger(V2StateBootstrapService.class);

    private static final String LOAD_SHADOW_SNAPSHOTS_SQL = """
            SELECT user_id, total_spend, order_count, last_event_ts
            FROM v2_shadow_state
            """;

    private final V2RedisStateStore stateStore;
    private final JdbcClient jdbcClient;
    private final AtomicLong rehydratedUsersOnBoot = new AtomicLong(0);

    public V2StateBootstrapService(V2RedisStateStore stateStore, JdbcClient jdbcClient) {
        this.stateStore = stateStore;
        this.jdbcClient = jdbcClient;
    }

    @PostConstruct
    public void ensureStateAlignedBeforeConsume() {
        if (stateStore.hasAnyUserState()) {
            log.info("[V2 Bootstrap] Warm Redis state detected; skipping shadow rehydration.");
            return;
        }

        List<UserSpendSnapshot> persisted = jdbcClient.sql(LOAD_SHADOW_SNAPSHOTS_SQL)
                .query((rs, rowNum) -> new UserSpendSnapshot(
                        rs.getString("user_id"),
                        rs.getBigDecimal("total_spend"),
                        rs.getLong("order_count"),
                        rs.getObject("last_event_ts", OffsetDateTime.class).toInstant()
                ))
                .list();

        if (persisted.isEmpty()) {
            log.info("[V2 Bootstrap] Clean cold start (Redis and v2_shadow_state empty); will warm up from Kafka.");
            return;
        }

        for (UserSpendSnapshot snapshot : persisted) {
            stateStore.rehydrateSnapshot(snapshot);
        }
        rehydratedUsersOnBoot.set(persisted.size());
        log.warn("[V2 Bootstrap] Cold Redis detected with existing Postgres state! Rehydrated {} users from v2_shadow_state before Kafka polling.",
                persisted.size());
    }

    public long getRehydratedUsersOnBoot() {
        return rehydratedUsersOnBoot.get();
    }
}