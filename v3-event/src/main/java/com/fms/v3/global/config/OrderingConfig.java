package com.fms.v3.global.config;

import com.fms.v3.domain.detection.offset.OffsetTracker;
import com.fms.v3.domain.detection.ordering.NoReorderStrategy;
import com.fms.v3.domain.detection.ordering.OrderingStrategy;
import com.fms.v3.domain.detection.ordering.SequenceReorderBuffer;
import com.fms.v3.domain.detection.ordering.WatermarkReorderBuffer;
import com.fms.v3.domain.detection.service.ChunkHandler;
import com.fms.v3.domain.detection.service.VehicleSequenceReader;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * v3.ordering.mode
 *   partition (기본): v3-A, 도착 순서대로 즉시 처리
 *   watermark       : v3-B, 이벤트 시간 재정렬
 *   sequence        : v3-B 비교군, 차량별 묶음 번호 순서 (빈 번호는 gap-timeout 뒤 포기)
 *   hybrid          : sequence + 워터마크가 기다리는 묶음을 지나가면 빈 번호를 포기
 */
@Configuration
@EnableConfigurationProperties(OrderingProperties.class)
public class OrderingConfig {

    @Bean
    @ConditionalOnProperty(prefix = "v3.ordering", name = "mode", havingValue = "partition", matchIfMissing = true)
    public OrderingStrategy noReorderStrategy(ChunkHandler handler, OffsetTracker offsetTracker) {
        return new NoReorderStrategy(handler, offsetTracker);
    }

    @Bean
    @ConditionalOnProperty(prefix = "v3.ordering", name = "mode", havingValue = "watermark")
    public OrderingStrategy watermarkReorderBuffer(ChunkHandler handler, OffsetTracker offsetTracker, OrderingProperties properties) {
        return new WatermarkReorderBuffer(handler, offsetTracker, properties);
    }

    @Bean
    @ConditionalOnProperty(prefix = "v3.ordering", name = "mode", havingValue = "sequence")
    public OrderingStrategy sequenceReorderBuffer(ChunkHandler handler, OffsetTracker offsetTracker,
                                                  VehicleSequenceReader sequenceReader, OrderingProperties properties) {
        return new SequenceReorderBuffer(handler, offsetTracker, sequenceReader, properties, false);
    }

    @Bean
    @ConditionalOnProperty(prefix = "v3.ordering", name = "mode", havingValue = "hybrid")
    public OrderingStrategy hybridReorderBuffer(ChunkHandler handler, OffsetTracker offsetTracker,
                                                VehicleSequenceReader sequenceReader, OrderingProperties properties) {
        return new SequenceReorderBuffer(handler, offsetTracker, sequenceReader, properties, true);
    }
}
