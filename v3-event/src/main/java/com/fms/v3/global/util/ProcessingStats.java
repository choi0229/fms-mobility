package com.fms.v3.global.util;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

@Component
public class ProcessingStats {

    private final AtomicLong duplicatesSkipped = new AtomicLong();

    public void duplicateSkipped() {
        duplicatesSkipped.incrementAndGet();
    }

    public long duplicatesSkipped() {
        return duplicatesSkipped.get();
    }

    public void reset() {
        duplicatesSkipped.set(0);
    }
}
