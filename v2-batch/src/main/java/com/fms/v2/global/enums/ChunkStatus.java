package com.fms.v2.global.enums;

public enum ChunkStatus {
    PENDING,     // 수신, 아직 처리 전
    PROCESSED,   // 배치가 탐지 완료
    LATE         // 이미 처리한 시각보다 오래된 묶음이라 탐지하지 않음
}
