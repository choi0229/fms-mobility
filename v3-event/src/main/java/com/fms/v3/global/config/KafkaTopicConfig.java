package com.fms.v3.global.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.util.Map;

@Configuration
@EnableConfigurationProperties({V3Properties.class, DlqProperties.class})
public class KafkaTopicConfig {

    // Boot가 만든 KafkaAdmin이 가동 시 이 토픽이 없으면 만든다
    @Bean
    public NewTopic telemetryTopic(V3Properties properties) {
        return TopicBuilder.name(properties.topic())
                .partitions(properties.partitions())
                .replicas(1)
                .configs(Map.of(
                        "cleanup.policy", "delete", "retention.ms", "86400000"
                ))
                .build();
    }

    @Bean
    public NewTopic deadLetterTopic(V3Properties properties, DlqProperties dlq) {
        return TopicBuilder.name(dlq.topic())
                .partitions(properties.partitions())
                .replicas(1)
                .configs(Map.of(
                        "cleanup.policy", "delete", "retention.ms", "604800000"   // 7일: 사람이 보고 다시 넣을 시간
                ))
                .build();
    }
}
