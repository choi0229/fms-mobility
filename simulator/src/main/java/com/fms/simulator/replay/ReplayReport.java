package com.fms.simulator.replay;

// @param failed Emitter가 예외를 던진 묶은 수 (HTTP 오류 등)
public record ReplayReport(
        int sent,
        int failed,
        long elapsedMillis
) {
}
