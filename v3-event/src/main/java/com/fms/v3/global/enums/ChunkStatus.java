package com.fms.v3.global.enums;

public enum ChunkStatus {
    PROCESSED,  // 탐지 완료
    LATE        // 허용 지연을 넘겨 도착해 탐지하지 않음 (v2와 같은 규칙)
}
