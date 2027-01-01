package com.shadowshift.common.constants;

public final class ShadowShiftConstants {

    private ShadowShiftConstants() {}

    // Kafka topics & consumer groups
    public static final String TOPIC_ORDER_EVENTS = "order-events";
    public static final String GROUP_V1 = "group-v1";
    public static final String GROUP_V2 = "group-v2";

    // Redis keys shared between pipelines and migration-migrationController
    public static final String REDIS_ACTIVE_WRITER_KEY = "shadowshift:active-serving-writer";
    public static final String REDIS_V2_USER_STATE_PREFIX = "shadowshift:v2:user:";
}