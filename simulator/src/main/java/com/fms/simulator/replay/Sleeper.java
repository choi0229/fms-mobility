package com.fms.simulator.replay;

// 기다리는 방법. 테스트에서는 NONE으로 바꿔 즉시 진행한다.
@FunctionalInterface
public interface Sleeper {

    void sleepMillis(long millis) throws InterruptedException;

    Sleeper REAL = Thread::sleep;
    Sleeper NONE = millis -> { };
}
