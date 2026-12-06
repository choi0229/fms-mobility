package com.fms.v2.domain.detection.service;

public record BatchResult(int processed, int late) {

    public static BatchResult empty() {
        return new BatchResult(0, 0);
    }

    public BatchResult plus(BatchResult other) {
        return new BatchResult(processed + other.processed, late + other.late);
    }
}
