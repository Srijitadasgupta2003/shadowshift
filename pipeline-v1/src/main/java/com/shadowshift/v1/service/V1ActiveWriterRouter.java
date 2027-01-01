package com.shadowshift.v1.service;

import com.shadowshift.common.constants.ShadowShiftConstants;
import com.shadowshift.common.migration.PipelineVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicReference;

@Component
public class V1ActiveWriterRouter {

    private static final Logger log = LoggerFactory.getLogger(V1ActiveWriterRouter.class);

    private final StringRedisTemplate redisTemplate;
    private final AtomicReference<String> lastObservedWriter = new AtomicReference<>(PipelineVersion.V1.name());

    public V1ActiveWriterRouter(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public String getActiveWriter() {
        String raw = redisTemplate.opsForValue().get(ShadowShiftConstants.REDIS_ACTIVE_WRITER_KEY);
        String resolved = (raw == null || raw.isBlank())
                ? PipelineVersion.V1.name()
                : raw.trim().toUpperCase();

        String previous = lastObservedWriter.getAndSet(resolved);
        if (!resolved.equals(previous)) {
            log.warn("[V1 Routing Change] active-serving-writer switched: {} -> {} (V1 mirroring={})",
                    previous, resolved, PipelineVersion.V1.name().equals(resolved));
        }
        return resolved;
    }

    public boolean isV1ServingActive() {
        return PipelineVersion.V1.name().equals(getActiveWriter());
    }
}