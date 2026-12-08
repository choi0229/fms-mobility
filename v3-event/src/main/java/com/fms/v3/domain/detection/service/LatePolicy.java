package com.fms.v3.domain.detection.service;

/**
 * 처리한 마지막 시각보다 이른 데이터가 든 묶음을 어떻게 다룰지.
 *   PROCESS: v3-A. 도착한 대로 탐지한다 (상태가 과거로 돌아가 유령 이벤트가 생길 수 있다)
 *   DROP   : v2·v3-B. 탐지하지 않고 LATE로 기록한다
 */
public enum LatePolicy {
    PROCESS,
    DROP
}
