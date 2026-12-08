package com.fms.v3.domain.detection.ordering;

import java.time.Instant;
import java.util.*;

/**
 * 파티션 하나의 재정렬 버퍼. 그 파티션을 맡은 컨슈머 스레드만 접근한다.
 * 마지막 발생 시각 순으로 쌓아 두고, 워터마크 이하가 된 것을 첫 발생 시각 순으로 꺼낸다 (v2 조회 조건과 같다).
 */
public class PartitionBuffer {

    static final Comparator<Pending> BY_FIRST = Comparator
            .comparing((Pending p) -> p.meta().firstRecordedAt())
            .thenComparingLong(p -> p.chunk().chunkSeq());

    private final PriorityQueue<Pending> byLast = new PriorityQueue<>(Comparator.comparing(p -> p.meta().lastRecordedAt()));
    private Instant maxLastRecordedAt;
    private long lastArrivalMs;

    void add(Pending pending, long nowMs) {
        byLast.add(pending);
        Instant last = pending.meta().lastRecordedAt();
        if (maxLastRecordedAt == null || last.isAfter(maxLastRecordedAt)) {
            maxLastRecordedAt = last;
        }
        lastArrivalMs = nowMs;
    }

    void addAll(Collection<Pending> pendings) {
        byLast.addAll(pendings);
    }

    Instant maxLastRecordedAt() {
        return maxLastRecordedAt;
    }

    List<Pending> pollReady(Instant watermark) {
        List<Pending> ready = new ArrayList<>();
        while(!byLast.isEmpty() && !byLast.peek().meta().lastRecordedAt().isAfter(watermark)) {
            ready.add(byLast.poll());
        }
        ready.sort(BY_FIRST);
        return ready;
    }

    List<Pending> pollAll() {
        List<Pending> all = new ArrayList<>(byLast);
        byLast.clear();
        all.sort(BY_FIRST);
        return all;
    }

    long idleMs(long nowMs) {
        return nowMs - lastArrivalMs;
    }

    boolean isEmpty() {
        return byLast.isEmpty();
    }

    int size() {
        return byLast.size();
    }
}
