package com.fms.v3.global.enums;

public enum ChunkStatus {
    PROCESSED,  // 탐지 완료
    LATE,       // 허용 지연을 넘겨 도착해 탐지하지 않음 (v2와 같은 규칙)
    FAILED,     // 재시도 후에도 처리 실패 → 차량 보류 시작, DLQ로 보냄
    HELD        // 보류 중인 차량의 묶음 → 탐지하지 않고 DLQ로 보냄
}
