package com.fms.v3.global.config;

import com.fms.v3.domain.detection.offset.OffsetTracker;
import com.fms.v3.domain.detection.ordering.NoReorderStrategy;
import com.fms.v3.domain.detection.ordering.OrderingStrategy;
import com.fms.v3.domain.detection.service.ChunkHandler;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * v3.ordering.mode
 *   partition (기본): v3-A, 도착 순서대로 즉시 처리
 *   watermark       : v3-B, 이벤트 시간 재정렬 (3단계에서 추가)
 */
@Configuration
public class OrderingConfig {

    @Bean
    @ConditionalOnProperty(prefix = "v3.ordering", name = "mode", havingValue = "partition", matchIfMissing = true)
    public OrderingStrategy noReorderStrategy(ChunkHandler handler, OffsetTracker offsetTracker) {
        return new NoReorderStrategy(handler, offsetTracker);
    }
}
