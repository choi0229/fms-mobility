package com.fms.v3.domain.detection.ordering;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

/**
 * 차량 하나의 번호순 대기열. 그 차량의 파티션을 맡은 컨슈머 스레드만 접근한다.
 * nextSeq부터 빈틈없이 이어지는 묶음만 꺼낸다. 앞 번호가 비면 뒤 묶음은 기다린다.
 */
public class VehicleQueue {

    private static final long NOT_WAITING = -1;

    private final String vehicleId;
    private final TreeMap<Long, Pending> waiting = new TreeMap<>();
    private long nextSeq;
    private long gapSinceMs = NOT_WAITING; // 지금 빈 번호를 기다리기 시작한 시각 (벽시계)

    VehicleQueue(String vehicleId, long nextSeq) {
        this.vehicleId = vehicleId;
        this.nextSeq = nextSeq;
    }

    String vehicleId() {
        return vehicleId;
    }

    long nextSeq() {
        return nextSeq;
    }

    long firstWaitingSeq() {
        return waiting.firstKey();
    }

    int size() {
        return waiting.size();
    }

    void add(Pending pending) {
        waiting.put(pending.chunk().chunkSeq(), pending);
    }

    // nextSeq부터 이어지는 묶음을 번호순으로 꺼낸다. 꺼낸 게 있으면 남은 빈 번호의 기다림을 새로 센다
    List<Pending> pollReady(long nowMs) {
        List<Pending> ready = new ArrayList<>();
        while (!waiting.isEmpty() && waiting.firstKey() == nextSeq) {
            ready.add(waiting.pollFirstEntry().getValue());
            nextSeq++;
        }
        if (waiting.isEmpty() || !ready.isEmpty()) {
            gapSinceMs = NOT_WAITING;
        }
        if (!waiting.isEmpty() && gapSinceMs == NOT_WAITING) {
            gapSinceMs = nowMs;
        }
        return ready;
    }

    boolean gapExpired(long nowMs, long timeoutMs) {
        return gapSinceMs != NOT_WAITING && nowMs - gapSinceMs >= timeoutMs;
    }

    // notBefore보다 앞선 기다림은 세지 않는다 (hybrid: 워터마크가 마지막으로 전진한 시각)
    boolean gapExpired(long nowMs, long timeoutMs, long notBefore) {
        return gapSinceMs != NOT_WAITING && nowMs - Math.max(gapSinceMs, notBefore) >= timeoutMs;
    }

    // 빈 번호를 포기하고 기다리던 첫 번호부터 이어 간다. 건너뛴 번호가 나중에 오면 LATE가 된다
    List<Pending> skipGap(long nowMs) {
        nextSeq = waiting.firstKey();
        gapSinceMs = NOT_WAITING;
        return pollReady(nowMs);
    }

    // 처리 실패: 꺼냈던 묶음을 되돌리고 그 첫 번호부터 다시 기다린다
    void restore(List<Pending> unprocessed){
        unprocessed.forEach(this::add);
        nextSeq = unprocessed.get(0).chunk().chunkSeq();
    }

    // 기다리는 첫 묶음의 마지막 발생 시각 (혼합 모드의 워터마크 비교용)
    Instant firstWaitingLastRecordedAt() {
        return waiting.firstEntry().getValue().meta().lastRecordedAt();
    }

    // 컨슈머가 멈춰 있던 시간만큼 빈 번호 기다림의 시작을 뒤로 민다. 기다리는 중이 아니면 아무것도 하지 않는다
    boolean shiftGap(long ms) {
        if (gapSinceMs == NOT_WAITING) {
            return false;
        }
        gapSinceMs += ms;
        return true;
    }
}
