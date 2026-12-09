package com.fms.v3.domain.detection.dlq;

public enum DeadLetterReason {
    FAILED,      // 재시도 후에도 처리 실패 (보류 시작)
    HELD,        // 보류 중인 차량의 묶음
    UNREADABLE   // 역직렬화 실패
}
