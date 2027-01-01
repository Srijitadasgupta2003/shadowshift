package com.shadowshift.v2.state;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.event.OrderPlacedEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Component
public class V2RedisStateStore {

    private static final String REDIS_DEDUP_PREFIX = "shadowshift:v2:dedup:";
    private static final String REDIS_DIRTY_USERS_KEY = "shadowshift:v2:dirty_users";
    private static final int MONEY_SCALE = 4;

    /**
     * Atomically deduplicates eventId, increments exact 64-bit scaled spend and order_count,
     * advances last_event_epoch_ms, and marks userId dirty for the next Postgres batch flush
     *
     * ARGV[1]= userId
     * ARGV[2]= scaledAmountDelta (already multiplied if double-count chaos is active)
     * ARGV[3]= eventTimestampEpochMs
     * ARGV[4]= dedupTtlSeconds
     * ARGV[5]= orderCountDelta (1 normally, 2 under double-count chaos)
     */
    private static final String APPLY_EVENT_LUA = """
            local inserted = redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[4])
            if not inserted then
                return 0
            end
            redis.call('HINCRBY', KEYS[2], 'total_spend_scaled', ARGV[2])
            redis.call('HINCRBY', KEYS[2], 'order_count', ARGV[5])
            local currentTs = tonumber(redis.call('HGET', KEYS[2], 'last_event_epoch_ms') or '0')
            local newTs = tonumber(ARGV[3])
            if newTs > currentTs then
                redis.call('HSET', KEYS[2], 'last_event_epoch_ms', ARGV[3])
            end
            redis.call('SADD', KEYS[3], ARGV[1])
            return 1
            """;

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<Long> applyEventScript;
    private final long dedupTtlSeconds;

    public V2RedisStateStore(
            StringRedisTemplate redisTemplate,
            @Value("${shadowshift.v2.dedup-ttl-seconds:86400}") long dedupTtlSeconds
    ) {
        this.redisTemplate = redisTemplate;
        this.dedupTtlSeconds = dedupTtlSeconds;
        this.applyEventScript = new DefaultRedisScript<>(APPLY_EVENT_LUA, Long.class);
    }

    public boolean applyEvent(OrderPlacedEvent event) {
        return applyEvent(event, 1);
    }

    public boolean applyEvent(OrderPlacedEvent event, int countMultiplier) {
        if (countMultiplier < 1) {
            throw new IllegalArgumentException("countMultiplier must be >= 1");
        }

        long baseScaledAmount = event.amount()
                .setScale(MONEY_SCALE, RoundingMode.UNNECESSARY)
                .movePointRight(MONEY_SCALE)
                .longValueExact();
        long scaledAmountDelta = Math.multiplyExact(baseScaledAmount, (long) countMultiplier);

        String dedupKey = REDIS_DEDUP_PREFIX + event.eventId();
        String userKey = ShadowShiftConstants.REDIS_V2_USER_STATE_PREFIX + event.userId();

        Long result = redisTemplate.execute(
                applyEventScript,
                List.of(dedupKey, userKey, REDIS_DIRTY_USERS_KEY),
                event.userId(),
                String.valueOf(scaledAmountDelta),
                String.valueOf(event.eventTimestamp().toEpochMilli()),
                String.valueOf(dedupTtlSeconds),
                String.valueOf(countMultiplier)
        );

        return result != null && result == 1L;
    }

    public List<String> popDirtyUsers(int maxCount) {
        List<String> popped = redisTemplate.opsForSet().pop(REDIS_DIRTY_USERS_KEY, maxCount);
        return popped != null ? popped : List.of();
    }

    public void requeueDirtyUsers(List<String> userIds) {
        if (!userIds.isEmpty()) {
            redisTemplate.opsForSet().add(REDIS_DIRTY_USERS_KEY, userIds.toArray(String[]::new));
        }
    }

    public List<UserSpendSnapshot> fetchSnapshots(List<String> userIds) {
        List<UserSpendSnapshot> snapshots = new ArrayList<>(userIds.size());
        for (String userId : userIds) {
            fetchSnapshot(userId).ifPresent(snapshots::add);
        }
        return snapshots;
    }

    public Optional<UserSpendSnapshot> fetchSnapshot(String userId) {
        String userKey = ShadowShiftConstants.REDIS_V2_USER_STATE_PREFIX + userId;
        Map<Object, Object> entries = redisTemplate.opsForHash().entries(userKey);
        if (entries.isEmpty()) {
            return Optional.empty();
        }

        long scaledSpend = Long.parseLong(String.valueOf(entries.getOrDefault("total_spend_scaled", "0")));
        long orderCount = Long.parseLong(String.valueOf(entries.getOrDefault("order_count", "0")));
        long lastEpochMs = Long.parseLong(String.valueOf(entries.getOrDefault("last_event_epoch_ms", "0")));

        BigDecimal totalSpend = BigDecimal.valueOf(scaledSpend, MONEY_SCALE);
        return Optional.of(new UserSpendSnapshot(userId, totalSpend, orderCount, Instant.ofEpochMilli(lastEpochMs)));
    }

    public long getPendingDirtyUserCount() {
        Long size = redisTemplate.opsForSet().size(REDIS_DIRTY_USERS_KEY);
        return size != null ? size : 0L;
    }

    public boolean hasAnyUserState() {
        ScanOptions options = ScanOptions.scanOptions()
                .match(ShadowShiftConstants.REDIS_V2_USER_STATE_PREFIX + "*")
                .count(25)
                .build();
        try (Cursor<String> cursor = redisTemplate.scan(options)) {
            return cursor.hasNext();
        }
    }

    public void rehydrateSnapshot(UserSpendSnapshot snapshot) {
        long scaledSpend = snapshot.totalSpend()
                .setScale(MONEY_SCALE, RoundingMode.UNNECESSARY)
                .movePointRight(MONEY_SCALE)
                .longValueExact();

        String userKey = ShadowShiftConstants.REDIS_V2_USER_STATE_PREFIX + snapshot.userId();
        redisTemplate.opsForHash().putAll(userKey, Map.of(
                "total_spend_scaled", String.valueOf(scaledSpend),
                "order_count", String.valueOf(snapshot.orderCount()),
                "last_event_epoch_ms", String.valueOf(snapshot.lastEventTs().toEpochMilli())
        ));
    }
}