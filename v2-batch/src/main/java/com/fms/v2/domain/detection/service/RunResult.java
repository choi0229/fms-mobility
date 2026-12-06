package com.fms.v2.domain.detection.service;

public record RunResult(int processed, int late, int skipped, int failed) {
}
