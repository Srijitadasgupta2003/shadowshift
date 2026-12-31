package com.shadowshift.producer.config;

import com.shadowshift.common.constants.ShadowShiftConstants;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name(ShadowShiftConstants.TOPIC_ORDER_EVENTS)
                .partitions(6)
                .replicas(1)
                .build();
    }
}