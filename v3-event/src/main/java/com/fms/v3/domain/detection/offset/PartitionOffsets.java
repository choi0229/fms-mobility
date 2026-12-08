package com.fms.v3.domain.detection.offset;

import java.util.NavigableSet;
import java.util.TreeSet;

/**
 * 파티션 하나의 오프셋 상태. 이 파티션을 맡은 컨슈머 스레드만 접근한다.
 *
 * 안전 위치 = 미완료 오프셋 중 가장 작은 값 (없으면 마지막으로 받은 오프셋 + 1).
 * 이 위치까지 커밋하면, 재시작 후 미완료였던 레코드부터 다시 읽는다.
 */
public class PartitionOffsets {

    private final NavigableSet<Long> inFlight = new TreeSet<>();
    private long nextToRoad = -1;
    private long committed = -1;
    private long lastCommitAtMs = 0;

    void received(long offset) {
        inFlight.add(offset);
        nextToRoad = Math.max(nextToRoad, offset + 1);
    }

    void completed(long offset) {
        inFlight.remove(offset);
    }

    long safePosition() {
        return inFlight.isEmpty() ? nextToRoad : inFlight.first();
    }

    boolean hasProgress() {
        long position = safePosition();
        return position >= 0 && position > committed;
    }

    boolean due(long nowMs, long intervalMs) {
        return nowMs - lastCommitAtMs >= intervalMs;
    }

    void markCommitted(long position, long nowMs) {
        committed = position;
        lastCommitAtMs = nowMs;
    }

    int inFlightCount() {
        return inFlight.size();
    }
}
