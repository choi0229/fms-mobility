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

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * v3-B 비교군: 차량별 묶음 번호(chunkSeq) 순서로 처리한다.
 * 다음 번호가 오면 바로 처리하고, 앞 번호가 빠진 차량의 뒤 묶음만 기다리게 한다.
 * 빈 번호를 gap-timeout(벽시계) 동안 기다려도 오지 않으면 건너뛴다. 건너뛴 번호가 나중에 오면 LATE로 기록된다.
 * 기다리는 묶음은 OffsetTracker에서 미완료라 커밋 위치를 붙잡는다 (watermark와 같다).
 * skipByWatermark(mode=hybrid)면 빈 번호를 포기하는 조건이 하나 더 있다: 파티션에서 본 가장 늦은 발생 시각 − allowed-lateness가
 * 기다리는 첫 묶음의 last를 넘으면 포기한다 (watermark 방식이었다면 이미 처리했을 묶음은 더 붙잡지 않는다)
 * gap-timeout은 컨슈머가 Kafka를 읽을 수 있던 시간만 센다. 파티션을 stall-threshold보다 오래 다루지 않았으면
 * (DB 정지, 에러 핸들러 백오프 등) 그 시간만큼 기다림의 시작을 뒤로 민다. 정상이면 레코드나 파티션 유휴 이벤트가 idle-timeout마다 온다..
 * hybrid의 gap-timeout은 워터마크가 멈췄을 때(데이터 끝·조용한 파티션)의 예비 장치다. 워터마크가 마지막으로 전진한 뒤부터 센다.
 */
@Slf4j
@RequiredArgsConstructor
public class SequenceReorderBuffer implements OrderingStrategy{

    private final ChunkHandler handler;
    private final OffsetTracker offsetTracker;
    private final VehicleSequenceReader sequenceReader;
    private final OrderingProperties properties;
    private final boolean skipByWatermark;
    // 파티션 → 차량 → 대기열. 파티션 하나는 한 스레드만 다룬다
    private final Map<Integer, Map<String, VehicleQueue>> queuesByPartition = new ConcurrentHashMap<>();
    // 파티션에서 본 가장 늦은 발생 시각 (skipByWatermark일 때만 쓴다)
    private final Map<Integer, Instant> maxLastByPartition = new ConcurrentHashMap<>();
    // 파티션을 마지막으로 다룬 시각 (벽시계). 정지 감지용
    private final Map<Integer, Long> lastTickByPartition = new ConcurrentHashMap<>();
    // 파티션의 maxLast가 마지막으로 늘어난 시각 (벽시계). hybrid에서 gap-timeout은 이때부터 센다
    private final Map<Integer, Long> lastAdvanceMsByPartition = new ConcurrentHashMap<>();

    @Override
    public void onChunk(TelemetryChunk chunk, ChunkMeta meta) {
        long now = System.currentTimeMillis();
        // 안쪽 맵도 ConcurrentHashMap: buffered()가 HTTP 스레드에서 순회한다
        Map<String, VehicleQueue> queues = queuesByPartition.computeIfAbsent(meta.partition(), p -> new ConcurrentHashMap<>());
        // 보정을 먼저: 멈추기 전의 시각들만 민다. 이 묶음으로 전진한 워터마크 시각(now)은 밀지 않는다
        compensateStall(meta.partition(), queues, now);
        advanceWatermark(meta.partition(), meta.lastRecordedAt(), now);
        VehicleQueue queue = queues.computeIfAbsent(chunk.vehicleId(),
                id -> new VehicleQueue(id, sequenceReader.nextSeq(id)));

        if (chunk.chunkSeq() < queue.nextSeq()) {
            // 이미 처리한 번호(재전달 → DUPLICATE)이거나 건너뛴 뒤 늦게 온 번호(→ LATE)
            handleNow(chunk, meta);
        } else {
            queue.add(new Pending(chunk, meta));
            release(queue, queue.pollReady(now));
        }
        expireGaps(meta.partition(), queues, now);
    }

    @Override
    public void onIdle(Collection<TopicPartition> assigned) {
        long now = System.currentTimeMillis();
        for (TopicPartition tp : assigned) {
            Map<String, VehicleQueue> queues = queuesByPartition.get(tp.partition());
            compensateStall(tp.partition(), queues, now);
            if (queues != null) {
                expireGaps(tp.partition(), queues, now);
            }
        }
    }

    @Override
    public void onPartitionsReset(Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            lastAdvanceMsByPartition.remove(tp.partition());
            lastTickByPartition.remove(tp.partition());
            maxLastByPartition.remove(tp.partition());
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

    private void expireGaps(int partition, Map<String, VehicleQueue> queues, long now) {
        long timeoutMs = properties.gapTimeout().toMillis();
        Instant watermark = watermarkOf(partition);
        long notBefore = timeoutNotBefore(partition);
        for (VehicleQueue queue : queues.values()) {
            // 건너뛴 뒤에도 빈 번호가 남을 수 있다(연속 유실). 조건이 안 맞을 때까지 되풀이한다.
            // timeout은 skipGap이 기다림을 새로 세므로 한 번만 걸리고, 이어서 건너뛰는 건 워터마크 조건뿐이다
            // 처리 실패로 되돌린 묶음(restore)은 빈 번호 없이 대기열 맨 앞에 있다. 재전달을 기다리지 않고 여기서 꺼낸다
            release(queue, queue.pollReady(now));
            String reason;
            while ((reason = skipReason(queue, now, timeoutMs, notBefore, watermark)) != null) {
                log.info("[reorder] gap {} {} skip #{}~#{}",
                        reason, queue.vehicleId(), queue.nextSeq(), queue.firstWaitingSeq() - 1);
                release(queue, queue.skipGap(now));
            }
        }
    }

    // 빈 번호를 포기할 이유. 없으면 null
    private String skipReason(VehicleQueue queue, long now, long timeoutMs, long notBefore, Instant watermark) {
        if (queue.size() == 0) {
            return null;
        }
        if (queue.gapExpired(now, timeoutMs, notBefore)) {
            return "timeout";
        }
        if (watermark != null && !queue.firstWaitingLastRecordedAt().isAfter(watermark)) {
            return "watermark";
        }
        return null;
    }
    // skipByWatermark가 아니거나 아직 본 데이터가 없으면 null
    private Instant watermarkOf(int partition) {
        if (!skipByWatermark) {
            return null;
        }
        Instant maxLast = maxLastByPartition.get(partition);
        return maxLast == null ? null : maxLast.minus(properties.allowedLateness());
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

    private void compensateStall(int partition, Map<String, VehicleQueue> queues, long now) {
        Long last = lastTickByPartition.put(partition, now);
        if (last == null) {
            return;
        }
        long stalled = now - last;
        if (stalled < properties.stallThreshold().toMillis()) {
            return;
        }
        shiftTimers(partition, queues, stalled, "stall");
    }

    private void advanceWatermark(int partition, Instant last, long now) {
        Instant prev = maxLastByPartition.get(partition);
        if (prev == null || last.isAfter(prev)) {
            maxLastByPartition.put(partition, last);
            lastAdvanceMsByPartition.put(partition, now);
        }
    }

    // hybrid: 워터마크가 전진하는 동안에는 워터마크가 포기를 정한다. gap-timeout은 워터마크가 멈춘 뒤에만 센다
    //   (밀린 데이터를 비우는 중에는 벽시계 3초 안에 빈 번호의 묶음이 아직 읽히지 않은 구간에 있을 수 있다)
    // sequence: 이벤트 시간이 없으므로 기다리기 시작한 때부터 센다
    private long timeoutNotBefore(int partition) {
        if (!skipByWatermark) {
            return Long.MIN_VALUE;
        }
        return lastAdvanceMsByPartition.getOrDefault(partition, Long.MIN_VALUE);
    }

    // 리밸런스는 기준(stall-threshold)과 상관없이 멈춘 시간을 모두 뺀다. 리밸런스 직후 첫 호출이 유휴 이벤트일 수 있어서다
    @Override
    public void onRebalanceCompleted(Collection<TopicPartition> retained) {
        long now = System.currentTimeMillis();
        for (TopicPartition tp : retained) {
            Long last = lastTickByPartition.get(tp.partition());
            if (last == null) {
                continue;   // 아직 다룬 적 없는 파티션: 밀 시각이 없다
            }
            lastTickByPartition.put(tp.partition(), now);
            shiftTimers(tp.partition(), queuesByPartition.get(tp.partition()), now - last, "rebalance");
        }
    }

    // 멈춘 시간을 기다린 시간에서 뺀다: 빈 번호를 기다리기 시작한 시각과 워터마크가 마지막으로 전진한 시각을 함께 민다
    // (hybrid timeout은 둘 중 늦은 쪽부터 세므로 하나만 밀면 보정이 안 된다)
    private void shiftTimers(int partition, Map<String, VehicleQueue> queues, long ms, String reason) {
        int shifted = 0;
        if (queues != null) {
            for (VehicleQueue queue : queues.values()) {
                if (queue.shiftGap(ms)) {
                    shifted++;
                }
            }
        }
        lastAdvanceMsByPartition.computeIfPresent(partition, (p, t) -> t + ms);
        log.info("[reorder] {} partition={} {}ms, gap timers shifted vehicles={}", reason, partition, ms, shifted);
    }
}
