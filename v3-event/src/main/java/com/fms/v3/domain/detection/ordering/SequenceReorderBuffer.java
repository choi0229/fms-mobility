package com.fms.v3.domain.detection.ordering;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.domain.detection.offset.OffsetTracker;
import com.fms.v3.domain.detection.service.ChunkHandler;
import com.fms.v3.domain.detection.service.LatePolicy;
import com.fms.v3.domain.detection.service.VehicleSequenceReader;
import com.fms.v3.global.config.OrderingProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.TopicPartition;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * v3-B 비교군: 차량별 묶음 번호(chunkSeq) 순서로 처리한다.
 * 다음 번호가 오면 바로 처리하고, 앞 번호가 빠진 차량의 뒤 묶음만 기다리게 한다.
 * 빈 번호를 gap-timeout(벽시계) 동안 기다려도 오지 않으면 건너뛴다. 건너뛴 번호가 나중에 오면 LATE로 기록된다.
 * 기다리는 묶음은 OffsetTracker에서 미완료라 커밋 위치를 붙잡는다 (watermark와 같다).
 */
@Slf4j
@RequiredArgsConstructor
public class SequenceReorderBuffer implements OrderingStrategy{

    private final ChunkHandler handler;
    private final OffsetTracker offsetTracker;
    private final VehicleSequenceReader sequenceReader;
    private final OrderingProperties properties;
    // 파티션 → 차량 → 대기열. 파티션 하나는 한 스레드만 다룬다
    private final Map<Integer, Map<String, VehicleQueue>> queuesByPartition = new ConcurrentHashMap<>();

    @Override
    public void onChunk(TelemetryChunk chunk, ChunkMeta meta) {
        long now = System.currentTimeMillis();
        Map<String, VehicleQueue> queues = queuesByPartition.computeIfAbsent(meta.partition(), p -> new HashMap<>());
        VehicleQueue queue = queues.computeIfAbsent(chunk.vehicleId(),
                id -> new VehicleQueue(id, sequenceReader.nextSeq(id)));

        if (chunk.chunkSeq() < queue.nextSeq()) {
            // 이미 처리한 번호(재전달 → DUPLICATE)이거나 건너뛴 뒤 늦게 온 번호(→ LATE)
            handleNow(chunk, meta);
        } else {
            queue.add(new Pending(chunk, meta));
            release(queue, queue.pollReady(now));
        }
        expireGaps(queues, now);
    }

    @Override
    public void onIdle(Collection<TopicPartition> assigned) {
        long now = System.currentTimeMillis();
        for (TopicPartition tp : assigned) {
            Map<String, VehicleQueue> queues = queuesByPartition.get(tp.partition());
            if (queues != null) {
                expireGaps(queues, now);
            }
        }
    }

    @Override
    public void onPartitionsReset(Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            Map<String, VehicleQueue> removed = queuesByPartition.remove(tp.partition());
            if (removed != null) {
                int waiting = removed.values().stream().mapToInt(VehicleQueue::size).sum();
                if (waiting > 0) {
                    log.info("[reorder] drop queues partition={} chunks={} (re-read from committed offset)",
                            tp.partition(), waiting);
                }
            }
        }
    }

    @Override
    public int buffered() {
        // 관찰용. 다른 스레드에서 읽으므로 순간값이 조금 어긋날 수 있다
        return queuesByPartition.values().stream()
                .flatMap(queues -> queues.values().stream())
                .mapToInt(VehicleQueue::size)
                .sum();
    }

    private void expireGaps(Map<String, VehicleQueue> queues, long now) {
        long timeoutMs = properties.gapTimeout().toMillis();
        for (VehicleQueue queue : queues.values()) {
            if (!queue.gapExpired(now, timeoutMs)) {
                continue;
            }
            log.info("[reorder] gap timeout {} skip #{}~#{}",
                    queue.vehicleId(), queue.nextSeq(), queue.firstWaitingSeq() - 1);
            release(queue, queue.skipGap(now));
        }
    }

    private void handleNow(TelemetryChunk chunk, ChunkMeta meta) {
        handler.handle(chunk, meta, LatePolicy.DROP);
        offsetTracker.completed(meta.partition(), meta.offset());
    }

    private void release(VehicleQueue queue, List<Pending> ready) {
        for (int i = 0; i < ready.size(); i++) {
            Pending pending = ready.get(i);
            try {
                handler.handle(pending.chunk(), pending.meta(), LatePolicy.DROP);
            } catch (RuntimeException e) {
                // 처리하지 못한 묶음은 대기열로 되돌린다. 재시도 때 같은 레코드가 다시 들어오면 DUPLICATE로 걸러진다
                queue.restore(ready.subList(i, ready.size()));
                throw e;
            }
            offsetTracker.completed(pending.meta().partition(), pending.meta().offset());
        }
    }
}
