package com.fms.v3.global.util;

import com.fms.v3.global.config.FaultProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Component
public class FaultInjector {

    private final FaultProperties properties;
    private final AtomicLong passed = new AtomicLong();
    private final Map<String, AtomicInteger> failuresLeft;

    public FaultInjector(FaultProperties properties) {
        this.properties = properties;
        this.failuresLeft = parse(properties.failChunks());
    }

    // 트랜잭션 안에서 부른다. 던지면 그 시도는 롤백된다
    public void failIfTarget(String vehicleId, long chunkSeq) {
        AtomicInteger left = failuresLeft.get(vehicleId + "#" + chunkSeq);
        if (left == null || left.getAndDecrement() <= 0) {
            return;
        }
        throw new IllegalStateException("[fault] injected failure " + vehicleId + "#" + chunkSeq);
    }

    private static Map<String, AtomicInteger> parse(List<String> specs) {
        Map<String, AtomicInteger> map = new ConcurrentHashMap<>();
        if (specs == null) {
            return map;
        }
        for (String spec : specs) {
            String[] parts = spec.split(":");
            int times = parts.length > 1 ? Integer.parseInt(parts[1]) : Integer.MAX_VALUE;
            map.put(parts[0], new AtomicInteger(times));
        }
        return map;
    }


    public void pauseIfTarget(String vehicleId, long chunkSeq) {
        if (properties.pauseAtCount() <= 0) {
            return;
        }
        if (passed.incrementAndGet() != properties.pauseAtCount()) {
            return;
        }
        log.warn("[fault] pause {}#{} for {}", vehicleId, chunkSeq, properties.pauseDuration());
        try {
            Thread.sleep(properties.pauseDuration().toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.warn("[fault] resume {}#{}", vehicleId, chunkSeq);
    }
}
