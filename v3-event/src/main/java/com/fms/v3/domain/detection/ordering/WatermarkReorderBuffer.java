package com.fms.v3.domain.detection.ordering;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.domain.detection.offset.OffsetTracker;
import com.fms.v3.domain.detection.service.ChunkHandler;
import com.fms.v3.domain.detection.service.LatePolicy;
import com.fms.v3.global.config.OrderingProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.TopicPartition;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * v3-B: 이벤트 시간 재정렬.
 * 파티션 워터마크(본 데이터 중 가장 늦은 발생 시각 − 허용 지연)를 넘긴 묶음만 발생 시각 순서대로 처리한다.
 * 버퍼에 있는 묶음은 OffsetTracker에서 미완료라 커밋 위치를 붙잡고 있으므로, 죽어도 다시 읽힌다.
 */
@Slf4j
@RequiredArgsConstructor
public class WatermarkReorderBuffer implements OrderingStrategy{

    private final ChunkHandler handler;
    private final OffsetTracker offsetTracker;
    private final OrderingProperties properties;
    private final Map<Integer, PartitionBuffer> buffers = new ConcurrentHashMap<>();

    @Override
    public void onChunk(TelemetryChunk chunk, ChunkMeta meta) {
        PartitionBuffer buffer = buffers.computeIfAbsent(meta.partition(), p -> new PartitionBuffer());
        buffer.add(new Pending(chunk, meta), System.currentTimeMillis());
        if (buffer.size() == properties.maxBuffer() + 1) {
            log.warn("[reorder] partition={} buffer exceeded {}", meta.partition(), properties.maxBuffer());
        }
        Instant watermark = buffer.maxLastRecordedAt().minus(properties.allowedLateness());
        release(buffer, buffer.pollReady(watermark));
    }

    @Override
    public void onIdle(Collection<TopicPartition> assigned) {
        long now = System.currentTimeMillis();
        long idleTimeoutMs = properties.idleTimeout().toMillis();
        for (TopicPartition tp : assigned) {
            PartitionBuffer buffer = buffers.get(tp.partition());
            if (buffer == null || buffer.isEmpty() || buffer.idleMs(now) < idleTimeoutMs) {
                continue;
            }
            List<Pending> all = buffer.pollAll();
            log.info("[reorder] idle flush partition={} chunks={}", tp.partition(), all.size());
            release(buffer, all);
        }
    }

    @Override
    public void onPartitionsReset(Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            PartitionBuffer removed = buffers.remove(tp.partition());
            if (removed != null && !removed.isEmpty()) {
                log.info("[reorder] drop buffer partition={} chunks={} (re-read from committed offset)",
                        tp.partition(), removed.size());
            }
        }
    }

    @Override
    public int buffered() {
        // 관찰용. 다른 스레드에서 읽으므로 순간값이 조금 어긋날 수 있다
        return buffers.values().stream().mapToInt(PartitionBuffer::size).sum();
    }

    private void release(PartitionBuffer buffer, List<Pending> ready) {
        for (int i = 0; i < ready.size(); i++) {
            Pending pending = ready.get(i);
            try {
                handler.handle(pending.chunk(), pending.meta(), LatePolicy.DROP);
            } catch (RuntimeException e) {
                // 처리하지 못한 묶음은 버퍼로 되돌린다. 재시도 때 같은 레코드가 다시 들어오면 DUPLICATE로 걸러진다
                buffer.addAll(ready.subList(i, ready.size()));
                throw e;
            }
            offsetTracker.completed(pending.meta().partition(), pending.meta().offset());
        }
    }

}
