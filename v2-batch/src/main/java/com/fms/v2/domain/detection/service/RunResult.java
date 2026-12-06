package com.fms.v2.domain.detection.service;

/**
 * @param vehicles  이번 배치에서 처리 대상으로 조회된 차량 수
 * @param processed 처리한 묶음 수
 * @param late      LATE로 버린 묶음 수
 * @param skipped   락을 못 잡아 건너뛴 차량 수
 * @param failed    예외로 롤백된 차량 수
 */
public record RunResult(int vehicles, int processed, int late, int skipped, int failed) {
}
