package com.fms.v3.global.config;

import com.fms.v3.domain.detection.offset.OffsetRebalanceListener;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * 오프셋 커밋을 컨테이너가 아니라 OffsetCommitter가 한다.
 * 리스너가 리턴해도 청크가 버퍼에서 기다릴 수 있기 때문이다(v3-B).
 */
@Configuration
@EnableConfigurationProperties(OffsetProperties.class)
public class KafkaConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            OffsetRebalanceListener rebalanceListener,
            OrderingProperties orderingProperties
    ) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.getContainerProperties().setConsumerRebalanceListener(rebalanceListener);
        if (orderingProperties.partitionIdle()) {
            // 옆 파티션에 레코드가 계속 와도, 이 파티션이 쉬면 이벤트를 받는다
            factory.getContainerProperties().setIdlePartitionEventInterval(orderingProperties.idleTimeout().toMillis());
        }
        // 리스너까지 올라오는 예외는 인프라 장애와 좀비 충돌뿐이다 (묶음 탓 실패는 ChunkHandler가 DLQ로 보낸다).
        // 기본 핸들러는 10번 뒤 레코드를 건너뛰는데, 그러면 OffsetTracker에서 미완료로 남아 커밋이 멈춘다 → 횟수 없이 재시도
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS)));
        return factory;
    }
}
