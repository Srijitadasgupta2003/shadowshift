package com.shadowshift.v2.service;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.migration.PipelineVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicReference;

@Component
public class V2ActiveWriterRouterService {
    private static final Logger log = LoggerFactory.getLogger(V2ActiveWriterRouterService.class);

    private final StringRedisTemplate redisTemplate;
    private final AtomicReference<String> lastObservedWriter = new AtomicReference<>(PipelineVersion.V1.name());

    public V2ActiveWriterRouterService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public String getActiveWriter() {
        String raw = redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY);
        String resolved = (raw == null || raw.isBlank())
                ? PipelineVersion.V1.name()
                : raw.trim().toUpperCase();

        String previous = lastObservedWriter.getAndSet(resolved);
        if (!resolved.equals(previous)) {
            log.warn("[V2 Routing Change] active-serving-writer switched: {} -> {} (V2 mirroring={})",
                    previous, resolved, PipelineVersion.V2.name().equals(resolved));
        }
        return resolved;
    }

    public boolean isV2ServingActive() {
        return PipelineVersion.V2.name().equals(getActiveWriter());
    }
}
