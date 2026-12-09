package com.fms.simulator.chaos;

import com.fms.common.telemetry.TelemetryChunk;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;

/**
 * 묶음마다 도착 시각을 정하고 도착 순으로 정렬한다. 같은 데이터 + 같은 옵션이면 항상 같은 계획이 나온다.
 *
 * 무작위 값을 꺼내는 순서를 고정하려고, 먼저 정상 순서(sentAt → 차량 → 번호)로 정렬한 뒤 지연을 매긴다.
 */
public class ChaosPlanner {

    // 유실은 지연과 다른 난수열로 정한다. dropRatio를 바꿔도 남은 묶음의 지연은 그대로다
    private static final long DROP_SALT = 0x5DEECE66DL;

    private static final Comparator<TelemetryChunk> NOMAL_ORDER = Comparator
            .comparing(TelemetryChunk::sentAt)
            .thenComparing(TelemetryChunk::vehicleId)
            .thenComparingLong(TelemetryChunk::chunkSeq);

    public ChaosPlan plan(List<TelemetryChunk> chunks, ChaosOptions options) {
        Random random = new Random(options.seed());
        Random dropRandom = new Random(options.seed() ^ DROP_SALT);
        List<TelemetryChunk> ordered = chunks.stream().sorted(NOMAL_ORDER).toList();

        List<Delivery> deliveries = new ArrayList<>();
        List<TelemetryChunk> dropped = new ArrayList<>();
        for (TelemetryChunk chunk : ordered) {
            long delay = randomBetween(random, 0, options.baseJitterMillis());
            if (random.nextDouble() < options.delayedRatio()) {
                delay += randomBetween(random, options.minExtraDelayMillis(), options.maxExtraDelayMillis());
            }
            if (dropRandom.nextDouble() < options.dropRatio()) {
                dropped.add(chunk);
                continue;
            }
            deliveries.add(new Delivery(chunk, chunk.sentAt().plusMillis(delay)));
        }

        deliveries.sort(Comparator.comparing((Delivery::deliverAt)));
        return new ChaosPlan(deliveries, dropped);
    }

    private static long randomBetween(Random random, long min, long max) {
        if (max <= min) {
            return min;
        }
        return min + (long)(random.nextDouble() * (max - min));
    }
}
