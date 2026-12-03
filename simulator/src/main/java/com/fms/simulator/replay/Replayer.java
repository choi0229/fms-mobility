package com.fms.simulator.replay;

import com.fms.simulator.chaos.ChaosPlan;
import com.fms.simulator.chaos.Delivery;
import com.fms.simulator.emitter.Emitter;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * ChaosPlan을 도착 시각 순서대로 Emitter에 넘긴다.
 *
 * @see #replay(ChaosPlan, double, int)
 *   speed       : 배속. 10이면 시나리오 10초를 실제 1초에 보낸다. Double.POSITIVE_INFINITY면 기다리지 않는다.
 *   concurrency : 전송 스레드 수. 1이면 계획 순서 그대로, 2 이상이면 같은 차량 묶음도 동시에 나갈 수 있다.
 */
public class Replayer {

    private final Emitter emitter;
    private final Sleeper sleeper;

    public Replayer(Emitter emitter, Sleeper sleeper) {
        this.emitter = emitter;
        this.sleeper = sleeper;
    }

    public ReplayReport replay(ChaosPlan plan, double speed, int concurrency) throws InterruptedException {
        if (speed <= 0) {
            throw new IllegalArgumentException("speed는 0보다 커야 한다: " + speed);
        }
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency는 1 이상: " + concurrency);
        }
        if (plan.deliveries().isEmpty()) {
            return new ReplayReport(0, 0, 0);
        }

        AtomicInteger sent = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        Instant firstDeliverAt = plan.deliveries().get(0).deliverAt();
        long startNanos = System.nanoTime();

        ExecutorService executor = Executors.newFixedThreadPool(concurrency);
        try{
            for (Delivery delivery : plan.deliveries()) {
                waitUntilDue(delivery, firstDeliverAt, speed, startNanos);
                executor.submit(() -> {
                    try {
                        emitter.emit(delivery.chunk());
                        sent.incrementAndGet();
                    } catch (RuntimeException e) {
                        failed.incrementAndGet();
                    }
                });
            }
        } finally {
            executor.shutdown();
            executor.awaitTermination(1, TimeUnit.HOURS);
        }

        long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;
        return new ReplayReport(sent.get(), failed.get(), elapsedMillis);
    }

    // 첫 도착 시각 기준으로 이 묶음이 나가야 할 실제 시각까지 기다린다
    private void waitUntilDue(Delivery delivery, Instant firstDeliverAt, double speed, long startNanos) throws InterruptedException{
        if(Double.isInfinite(speed)) {
            return;
        }

        long scenarioMillis = Duration.between(firstDeliverAt, delivery.deliverAt()).toMillis();
        long dueMillis = (long) (scenarioMillis / speed);
        long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;
        long waitMillis = dueMillis -elapsedMillis;
        if (waitMillis > 0) {
            sleeper.sleepMillis(waitMillis);
        }
    }
}
