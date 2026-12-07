package com.fms.v3.global.util;

import com.fms.v3.global.config.FaultProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Component
@RequiredArgsConstructor
public class FaultInjector {

    private final FaultProperties properties;
    private final AtomicLong passed = new AtomicLong();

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
