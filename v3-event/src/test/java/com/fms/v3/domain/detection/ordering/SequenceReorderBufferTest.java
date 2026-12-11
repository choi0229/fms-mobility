package com.fms.v3.domain.detection.ordering;

import com.fms.common.telemetry.Protocol;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.domain.detection.offset.OffsetTracker;
import com.fms.v3.domain.detection.service.ChunkHandler;
import com.fms.v3.domain.detection.service.LatePolicy;
import com.fms.v3.domain.detection.service.ProcessOutcome;
import com.fms.v3.domain.detection.service.VehicleSequenceReader;
import com.fms.v3.global.config.OrderingProperties;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.CannotCreateTransactionException;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SequenceReorderBufferTest {

    private static final int PARTITION = 0;
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final Duration LATENESS = Duration.ofSeconds(20);

    private final FakeHandler handler = new FakeHandler();
    private final FakeOffsetTracker offsetTracker = new FakeOffsetTracker();
    private final FakeSequenceReader sequenceReader = new FakeSequenceReader();
    private long nextOffset = 0;

    // a. sequence: gap-timeout 전에는 기다리고, 지나면 건너뛴다
    @Test
    void sequence_빈_번호는_gap_timeout까지_기다린_뒤_건너뛴다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(false, Duration.ofMillis(200));

        buffer.onChunk(chunk("car-1", 0), meta(T0));
        buffer.onChunk(chunk("car-1", 2), meta(T0.plusSeconds(20)));
        // 워터마크 조건이었다면 넘었을 만큼 새로운 묶음이 와도 sequence는 건너뛰지 않는다
        buffer.onChunk(chunk("car-2", 0), meta(T0.plusSeconds(100)));
        buffer.onIdle(assigned());
        assertThat(handler.handled).containsExactly("car-1#0", "car-2#0");
        assertThat(buffer.buffered()).isEqualTo(1);

        Thread.sleep(250);
        buffer.onIdle(assigned());
        assertThat(handler.handled).containsExactly("car-1#0", "car-2#0", "car-1#2");
        assertThat(buffer.buffered()).isZero();
    }

    // b. hybrid: 기다리는 첫 묶음의 last보다 allowed-lateness 이상 새로운 묶음이 오면 gap-timeout 전이라도 건너뛴다
    @Test
    void hybrid_워터마크가_기다리는_묶음을_지나면_timeout_전에_건너뛴다() {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofHours(1));

        buffer.onChunk(chunk("car-1", 0), meta(T0));
        buffer.onChunk(chunk("car-1", 2), meta(T0.plusSeconds(10)));
        assertThat(handler.handled).containsExactly("car-1#0");

        // 같은 파티션의 다른 차량: last = #2의 last + allowed-lateness (경계값, 같으면 포기)
        buffer.onChunk(chunk("car-2", 0), meta(T0.plusSeconds(10).plus(LATENESS)));
        assertThat(handler.handled).containsExactly("car-1#0", "car-2#0", "car-1#2");
        assertThat(buffer.buffered()).isZero();
    }

    // c. hybrid: 덜 새로운 묶음만 오면 건너뛰지 않는다
    @Test
    void hybrid_워터마크가_기다리는_묶음에_못_미치면_건너뛰지_않는다() {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofHours(1));

        buffer.onChunk(chunk("car-1", 0), meta(T0));
        buffer.onChunk(chunk("car-1", 2), meta(T0.plusSeconds(10)));
        buffer.onChunk(chunk("car-2", 0), meta(T0.plusSeconds(10).plus(LATENESS).minusMillis(1)));
        buffer.onIdle(assigned());

        assertThat(handler.handled).containsExactly("car-1#0", "car-2#0");
        assertThat(buffer.buffered()).isEqualTo(1);
        assertThat(offsetTracker.completed).hasSize(2);
    }

    // d. hybrid: 연속 빈 번호(#1·#3 없음, #2·#4 대기)를 워터마크가 둘 다 지나면 한 번에 #4까지 처리된다
    @Test
    void hybrid_연속_빈_번호를_워터마크가_모두_지나면_한_번에_끝까지_처리한다() {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofHours(1));

        buffer.onChunk(chunk("car-1", 0), meta(T0));
        buffer.onChunk(chunk("car-1", 2), meta(T0.plusSeconds(10)));
        buffer.onChunk(chunk("car-1", 4), meta(T0.plusSeconds(20)));
        assertThat(handler.handled).containsExactly("car-1#0");

        buffer.onChunk(chunk("car-2", 0), meta(T0.plusSeconds(20).plus(LATENESS)));

        assertThat(handler.handled).containsExactly("car-1#0", "car-2#0", "car-1#2", "car-1#4");
        assertThat(buffer.buffered()).isZero();
    }

    // f. sequence: 연속 빈 번호(#1·#3 없음, #2·#4 대기)는 timeout 한 번에 #2까지만. #4는 다시 gap-timeout이 지나야 처리된다
    @Test
    void sequence_연속_빈_번호는_gap_timeout마다_하나씩_건너뛴다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(false, Duration.ofMillis(200));

        buffer.onChunk(chunk("car-1", 0), meta(T0));
        buffer.onChunk(chunk("car-1", 2), meta(T0.plusSeconds(10)));
        buffer.onChunk(chunk("car-1", 4), meta(T0.plusSeconds(20)));
        assertThat(handler.handled).containsExactly("car-1#0");

        Thread.sleep(250);
        buffer.onIdle(assigned());
        assertThat(handler.handled).containsExactly("car-1#0", "car-1#2");
        assertThat(buffer.buffered()).isEqualTo(1);

        buffer.onIdle(assigned());   // 곧바로 다시 불러도 #3의 기다림은 방금 시작했다
        assertThat(handler.handled).containsExactly("car-1#0", "car-1#2");

        Thread.sleep(250);
        buffer.onIdle(assigned());
        assertThat(handler.handled).containsExactly("car-1#0", "car-1#2", "car-1#4");
        assertThat(buffer.buffered()).isZero();
    }

    // e. 건너뛴 뒤 그 번호가 오면 handler로 바로 넘어간다 (LATE 판정은 ChunkProcessor 몫)
    @Test
    void 건너뛴_번호가_나중에_오면_바로_handler로_넘긴다() {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofHours(1));

        buffer.onChunk(chunk("car-1", 0), meta(T0));
        buffer.onChunk(chunk("car-1", 2), meta(T0.plusSeconds(10)));
        buffer.onChunk(chunk("car-2", 0), meta(T0.plusSeconds(10).plus(LATENESS)));
        assertThat(handler.handled).containsExactly("car-1#0", "car-2#0", "car-1#2");

        ChunkMeta lateMeta = meta(T0.plusSeconds(5));
        buffer.onChunk(chunk("car-1", 1), lateMeta);

        assertThat(handler.handled).containsExactly("car-1#0", "car-2#0", "car-1#2", "car-1#1");
        assertThat(handler.policies).containsOnly(LatePolicy.DROP);
        assertThat(offsetTracker.completed).contains(lateMeta.offset());
        assertThat(buffer.buffered()).isZero();
    }

    // g. sequence: 처리 중 인프라 예외로 되돌린 묶음은 같은 레코드가 다시 오지 않아도 다음 onIdle에서 처리된다
    @Test
    void sequence_처리_실패로_되돌린_묶음은_재전달_없이_onIdle에서_처리된다() {
        되돌린_묶음은_재전달_없이_onIdle에서_처리된다(buffer(false, Duration.ofHours(1)));
    }

    // h. hybrid: g와 같은 시나리오
    @Test
    void hybrid_처리_실패로_되돌린_묶음은_재전달_없이_onIdle에서_처리된다() {
        되돌린_묶음은_재전달_없이_onIdle에서_처리된다(buffer(true, Duration.ofHours(1)));
    }

    private void 되돌린_묶음은_재전달_없이_onIdle에서_처리된다(SequenceReorderBuffer buffer) {
        buffer.onChunk(chunk("car-1", 0), meta(T0));
        handler.failOnce("car-1#1", () -> new CannotCreateTransactionException("db down"));

        ChunkMeta meta1 = meta(T0.plusSeconds(1));
        assertThatThrownBy(() -> buffer.onChunk(chunk("car-1", 1), meta1))
                .isInstanceOf(CannotCreateTransactionException.class);
        assertThat(handler.handled).containsExactly("car-1#0");
        assertThat(offsetTracker.completed).doesNotContain(meta1.offset());
        assertThat(buffer.buffered()).isEqualTo(1);

        // 같은 레코드를 다시 넣지 않고 onIdle만 부른다
        buffer.onIdle(assigned());
        assertThat(handler.handled).containsExactly("car-1#0", "car-1#1");
        assertThat(offsetTracker.completed).contains(meta1.offset());
        assertThat(buffer.buffered()).isZero();

        ChunkMeta meta2 = meta(T0.plusSeconds(2));
        buffer.onChunk(chunk("car-1", 2), meta2);
        assertThat(handler.handled).containsExactly("car-1#0", "car-1#1", "car-1#2");
        assertThat(offsetTracker.completed).contains(meta2.offset());
        assertThat(buffer.buffered()).isZero();
        assertThat(handler.attempts).containsExactly("car-1#0", "car-1#1", "car-1#1", "car-1#2");
    }

    @Test
    void sequence_정지한_시간은_gap_timeout에서_뺀다() throws InterruptedException {
        정지한_시간은_gap_timeout에서_뺀다(false);
    }

    @Test
    void sequence_조용한_파티션은_보정_없이_gap_timeout에_포기한다() throws InterruptedException {
        조용한_파티션은_보정_없이_gap_timeout에_포기한다(false);
    }

    @Test
    void sequence_보정이_꺼지면_정지_뒤_첫_onIdle에서_포기한다() throws InterruptedException {
        보정이_꺼지면_정지_뒤_첫_onIdle에서_포기한다(false);
    }

    @Test
    void hybrid_정지한_시간은_gap_timeout에서_뺀다() throws InterruptedException {
        정지한_시간은_gap_timeout에서_뺀다(true);
    }

    @Test
    void hybrid_조용한_파티션은_보정_없이_gap_timeout에_포기한다() throws InterruptedException {
        조용한_파티션은_보정_없이_gap_timeout에_포기한다(true);
    }

    @Test
    void hybrid_보정이_꺼지면_정지_뒤_첫_onIdle에서_포기한다() throws InterruptedException {
        보정이_꺼지면_정지_뒤_첫_onIdle에서_포기한다(true);
    }

    // l. hybrid: 같은 파티션에서 워터마크가 전진하는 동안(워터마크 포기 조건엔 못 미침)은 gap-timeout을 세지 않는다
    @Test
    void hybrid_워터마크가_전진하는_동안은_gap_timeout으로_포기하지_않는다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofMillis(200));
        long waitStart = waitOnSeq2(buffer);

        long lastAdvance = advanceWatermarkEvery100ms(buffer, 6);
        assertThat(lastAdvance - waitStart).isGreaterThanOrEqualTo(500);
        assertThat(handler.handled).doesNotContain("car-1#2");
        assertThat(buffer.buffered()).isEqualTo(1);
    }

    // m. hybrid: 워터마크 전진이 멈추면 마지막 전진 뒤 gap-timeout이 지나 timeout으로 포기한다
    @Test
    void hybrid_워터마크_전진이_멈추면_마지막_전진_뒤_gap_timeout에_포기한다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofMillis(200));
        waitOnSeq2(buffer);
        long lastAdvance = advanceWatermarkEvery100ms(buffer, 6);
        assertThat(handler.handled).doesNotContain("car-1#2");

        long skippedAfter = -1;
        for (int i = 0; i < 6 && skippedAfter < 0; i++) {
            Thread.sleep(100);
            buffer.onIdle(assigned());
            if (handler.handled.contains("car-1#2")) {
                skippedAfter = System.currentTimeMillis();
            }
        }
        assertThat(skippedAfter).as("onIdle 6번 안에 #2를 포기").isPositive();
        assertThat(skippedAfter - lastAdvance).isGreaterThanOrEqualTo(200);
        assertThat(buffer.buffered()).isZero();
    }

    // n. sequence: l과 같은 상황에서도 기다리기 시작한 때부터 gap-timeout을 센다 (이전 동작)
    @Test
    void sequence_다른_차량_묶음이_계속_와도_gap_timeout에_포기한다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(false, Duration.ofMillis(200));
        long waitStart = waitOnSeq2(buffer);

        long skippedAfter = -1;
        for (int i = 0; i < 6 && skippedAfter < 0; i++) {
            Thread.sleep(100);
            buffer.onChunk(chunk("car-2", i), meta(T0.plusSeconds(2 + i)));
            if (handler.handled.contains("car-1#2")) {
                skippedAfter = System.currentTimeMillis();
            }
        }
        assertThat(skippedAfter).as("6번 안에 #2를 포기").isPositive();
        assertThat(skippedAfter - waitStart).isGreaterThanOrEqualTo(200).isLessThan(500);
    }

    // p. hybrid 리밸런스: 워터마크 전진(gap 대기 시작보다 gap-timeout 이상 뒤까지) → 350ms 호출 없음(< stall-threshold 600ms)
    //    → onRebalanceCompleted → 바로 onIdle: 포기하지 않는다. 그 뒤 onIdle만 오면 리밸런스 완료 뒤 gap-timeout(200ms)이 지나 포기한다
    @Test
    void hybrid_리밸런스로_멈춘_시간은_기준_미만이어도_gap_timeout에서_뺀다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofMillis(200), Duration.ofMillis(600));
        waitOnSeq2(buffer);
        advanceWatermarkEvery100ms(buffer, 3);

        Thread.sleep(350);
        long resumed = System.currentTimeMillis();
        buffer.onRebalanceCompleted(assigned());
        buffer.onIdle(assigned());
        assertThat(handler.handled).doesNotContain("car-1#2");
        assertThat(buffer.buffered()).isEqualTo(1);

        long skipped = onIdleEvery100msUntilSkipped(buffer, 6);
        assertThat(skipped - resumed).isGreaterThanOrEqualTo(200);
        assertThat(buffer.buffered()).isZero();
    }

    // q. p의 대조군: onRebalanceCompleted 없이 onIdle이면 (350ms < stall-threshold라 보정 없이) 첫 onIdle에서 timeout으로 포기한다
    @Test
    void hybrid_리밸런스_보정이_없으면_기준_미만_정지_뒤_첫_onIdle에서_포기한다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofMillis(200), Duration.ofMillis(600));
        waitOnSeq2(buffer);
        advanceWatermarkEvery100ms(buffer, 3);

        Thread.sleep(350);
        buffer.onIdle(assigned());
        assertThat(handler.handled).contains("car-1#2");
        assertThat(buffer.buffered()).isZero();
    }

    // r. hybrid stall: 워터마크가 gap 대기 시작보다 gap-timeout 이상 뒤까지 전진한 뒤 500ms 정지(≥ stall-threshold 300ms).
    //    정지 뒤 첫 호출이 onIdle이어도 포기하지 않는다 (gapSince만 밀면 lastAdvance 기준으로 timeout이 난다)
    @Test
    void hybrid_정지_보정은_워터마크_전진_시각도_민다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofMillis(200), Duration.ofMillis(300));
        waitOnSeq2(buffer);
        advanceWatermarkEvery100ms(buffer, 3);

        Thread.sleep(500);
        long resumed = System.currentTimeMillis();
        buffer.onIdle(assigned());
        assertThat(handler.handled).doesNotContain("car-1#2");
        assertThat(buffer.buffered()).isEqualTo(1);

        long skipped = onIdleEvery100msUntilSkipped(buffer, 6);
        assertThat(skipped - resumed).isGreaterThanOrEqualTo(200);
    }

    // t. hybrid stall: 500ms 정지(≥ stall-threshold 300ms) 뒤 첫 호출이 워터마크를 전진시키는 onChunk면,
    //    timeout은 그 재개 시각 + gap-timeout(200ms)에 난다 (보정이 방금 전진한 시각을 미래로 밀지 않는다)
    @Test
    void hybrid_정지_뒤_첫_호출이_워터마크를_전진시키면_재개_시각부터_gap_timeout을_센다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofMillis(200), Duration.ofMillis(300));
        waitOnSeq2(buffer);
        advanceWatermarkEvery100ms(buffer, 3);

        Thread.sleep(500);
        long resumed = System.currentTimeMillis();
        buffer.onChunk(chunk("car-2", 3), meta(T0.plusSeconds(5)));   // 워터마크 전진 (car-2 #0~#2의 last는 T0+2~4초)
        assertThat(handler.handled).contains("car-2#3").doesNotContain("car-1#2");

        long skipped = -1;
        for (int i = 0; i < 10 && skipped < 0; i++) {
            Thread.sleep(100);
            long called = System.currentTimeMillis();
            buffer.onIdle(assigned());
            if (handler.handled.contains("car-1#2")) {
                skipped = called;
            }
        }
        assertThat(skipped).as("onIdle 10번(1초) 안에 #2를 포기").isPositive();
        assertThat(skipped - resumed).isGreaterThanOrEqualTo(200).isLessThan(500);
        assertThat(buffer.buffered()).isZero();
    }

    // s. onRebalanceCompleted는 한 번도 다루지 않은(lastTick 없는) 파티션에는 아무 일도 하지 않는다:
    //    그 뒤 그 파티션은 처음 보는 파티션과 똑같이 동작한다 (stall-threshold 300ms보다 오래 지난 뒤 첫 묶음에서도 보정 없음 →
    //    빈 번호는 기다리기 시작한 뒤 gap-timeout 200ms에 포기). 다른 파티션의 대기도 그대로다
    @Test
    void 리밸런스_완료는_모르는_파티션에_아무_일도_하지_않는다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofMillis(200), Duration.ofMillis(300));
        waitOnSeq2(buffer);
        int other = PARTITION + 1;
        List<TopicPartition> otherAssigned = List.of(new TopicPartition("telemetry", other));

        buffer.onRebalanceCompleted(otherAssigned);
        assertThat(handler.handled).containsExactly("car-1#0");
        assertThat(buffer.buffered()).isEqualTo(1);

        Thread.sleep(500);
        // #2의 last를 #0보다 이르게 둬서 두 번째 묶음은 워터마크를 전진시키지 않는다 (첫 묶음 때의 기준 시각이 그대로 남는다)
        buffer.onChunk(chunk("car-9", 0), meta(other, T0.plusSeconds(1)));
        long waitStart = System.currentTimeMillis();
        buffer.onChunk(chunk("car-9", 2), meta(other, T0));
        assertThat(handler.handled).contains("car-9#0").doesNotContain("car-9#2");

        long skipped = -1;
        for (int i = 0; i < 6 && skipped < 0; i++) {
            Thread.sleep(100);
            long called = System.currentTimeMillis();
            buffer.onIdle(otherAssigned);
            if (handler.handled.contains("car-9#2")) {
                skipped = called;
            }
        }
        assertThat(skipped).as("onIdle 6번(600ms) 안에 car-9#2를 포기").isPositive();
        assertThat(skipped - waitStart).isGreaterThanOrEqualTo(200).isLessThan(500);
    }

    // o. 컨슈머 역할 스레드가 새 차량을 계속 추가하는 동안 다른 스레드가 buffered()를 불러도 예외가 없다
    @Test
    void 새_차량이_추가되는_동안_다른_스레드의_buffered는_예외가_없다() throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(true, Duration.ofHours(1));
        AtomicBoolean done = new AtomicBoolean();
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        AtomicInteger reads = new AtomicInteger();
        AtomicInteger added = new AtomicInteger();

        Thread consumer = new Thread(() -> {
            try {
                long end = System.currentTimeMillis() + 1_500;
                for (int i = 0; System.currentTimeMillis() < end; i++) {
                    // #0 없이 #1만: 차량마다 대기열에 남는다
                    buffer.onChunk(chunk("car-" + i, 1), meta(T0.plusMillis(i)));
                    added.incrementAndGet();
                }
            } catch (Throwable t) {
                errors.add(t);
            } finally {
                done.set(true);
            }
        });
        Thread reader = new Thread(() -> {
            while (!done.get()) {
                try {
                    buffer.buffered();
                    reads.incrementAndGet();
                } catch (Throwable t) {
                    errors.add(t);
                }
            }
        });
        consumer.start();
        reader.start();
        consumer.join(5_000);
        reader.join(5_000);

        assertThat(errors).isEmpty();
        assertThat(added.get()).isGreaterThan(1_000);
        assertThat(reads.get()).isGreaterThan(100);
        assertThat(buffer.buffered()).isEqualTo(added.get());
    }

    // 같은 파티션에 car-2 묶음을 100ms마다 n개 넣는다. last가 1초씩 늘어 워터마크는 전진하지만 #2(last = T0 + 1초)에는 못 미친다.
    // 반환값: 마지막 묶음을 넣은 직후 시각
    private long advanceWatermarkEvery100ms(SequenceReorderBuffer buffer, int n) throws InterruptedException {
        long after = 0;
        for (int i = 0; i < n; i++) {
            Thread.sleep(100);
            buffer.onChunk(chunk("car-2", i), meta(T0.plusSeconds(2 + i)));
            after = System.currentTimeMillis();
            assertThat(handler.handled).as("%d번째 묶음 뒤", i).doesNotContain("car-1#2");
        }
        return after;
    }

    // 정지 보정이 끼어들지 않게 stall-threshold를 1시간으로 둔다 (보정 전과 같은 동작)
    private SequenceReorderBuffer buffer(boolean skipByWatermark, Duration gapTimeout) {
        return buffer(skipByWatermark, gapTimeout, Duration.ofHours(1));
    }

    private SequenceReorderBuffer buffer(boolean skipByWatermark, Duration gapTimeout, Duration stallThreshold) {
        OrderingProperties properties = new OrderingProperties(
                skipByWatermark ? "hybrid" : "sequence", LATENESS, Duration.ofMillis(1500), true, gapTimeout, 10_000, stallThreshold);
        return new SequenceReorderBuffer(handler, offsetTracker, sequenceReader, properties, skipByWatermark);
    }

    // #0 처리, #1 없이 #2 대기. #2의 last는 #0보다 1초 늦을 뿐이라 hybrid에서도 워터마크로 포기되지 않는다.
    // 반환값: #2를 넣기 직전 시각 (기다림 시작은 이 시각 이후)
    private long waitOnSeq2(SequenceReorderBuffer buffer) {
        buffer.onChunk(chunk("car-1", 0), meta(T0));
        long before = System.currentTimeMillis();
        buffer.onChunk(chunk("car-1", 2), meta(T0.plusSeconds(1)));
        assertThat(handler.handled).containsExactly("car-1#0");
        assertThat(buffer.buffered()).isEqualTo(1);
        return before;
    }

    // 100ms마다 onIdle을 부르다 #2가 처리된 onIdle의 호출 직전 시각을 돌려준다. maxCalls번 안에 안 되면 실패
    private long onIdleEvery100msUntilSkipped(SequenceReorderBuffer buffer, int maxCalls) throws InterruptedException {
        for (int i = 0; i < maxCalls; i++) {
            Thread.sleep(100);
            long called = System.currentTimeMillis();
            buffer.onIdle(assigned());
            if (handler.handled.contains("car-1#2")) {
                return called;
            }
        }
        throw new AssertionError("onIdle " + maxCalls + "번 안에 #2를 포기하지 않았다");
    }

    // i. 정지: 호출이 끊긴 500ms(≥ stall-threshold 300ms)는 기다림으로 세지 않는다. 정지 뒤 onIdle부터 다시 200ms를 센다
    private void 정지한_시간은_gap_timeout에서_뺀다(boolean skipByWatermark) throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(skipByWatermark, Duration.ofMillis(200), Duration.ofMillis(300));
        long waitStart = waitOnSeq2(buffer);

        Thread.sleep(500);
        long resumed = System.currentTimeMillis();
        buffer.onIdle(assigned());
        assertThat(handler.handled).containsExactly("car-1#0");
        assertThat(buffer.buffered()).isEqualTo(1);

        long skipped = onIdleEvery100msUntilSkipped(buffer, 6);
        assertThat(skipped - resumed).isGreaterThanOrEqualTo(200);
        assertThat(skipped - waitStart).isGreaterThanOrEqualTo(700);
        assertThat(handler.handled).containsExactly("car-1#0", "car-1#2");
        assertThat(buffer.buffered()).isZero();
    }

    // j. 조용한 파티션: onIdle이 100ms(< stall-threshold)마다 오면 보정 없이 200ms가 지나면 포기한다
    private void 조용한_파티션은_보정_없이_gap_timeout에_포기한다(boolean skipByWatermark) throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(skipByWatermark, Duration.ofMillis(200), Duration.ofMillis(300));
        long waitStart = waitOnSeq2(buffer);

        long skipped = onIdleEvery100msUntilSkipped(buffer, 6);
        assertThat(skipped - waitStart).isGreaterThanOrEqualTo(200).isLessThan(500);
        assertThat(handler.handled).containsExactly("car-1#0", "car-1#2");
    }

    // k. stall-threshold 1시간(보정 꺼짐): 500ms 정지 뒤 첫 onIdle에서 바로 포기한다 (보정 전 동작)
    private void 보정이_꺼지면_정지_뒤_첫_onIdle에서_포기한다(boolean skipByWatermark) throws InterruptedException {
        SequenceReorderBuffer buffer = buffer(skipByWatermark, Duration.ofMillis(200), Duration.ofHours(1));
        waitOnSeq2(buffer);

        Thread.sleep(500);
        buffer.onIdle(assigned());
        assertThat(handler.handled).containsExactly("car-1#0", "car-1#2");
        assertThat(buffer.buffered()).isZero();
    }

    private static TelemetryChunk chunk(String vehicleId, long seq) {
        return new TelemetryChunk(vehicleId, seq, Protocol.PROTOCOL_B, List.of(), List.of(), Instant.EPOCH);
    }

    // 묶음 안 데이터가 한 시각뿐인 것으로 둔다 (first = last)
    private ChunkMeta meta(Instant recordedAt) {
        return meta(PARTITION, recordedAt);
    }

    private ChunkMeta meta(int partition, Instant recordedAt) {
        return new ChunkMeta(partition, nextOffset++, Instant.EPOCH, recordedAt, recordedAt);
    }

    private static List<TopicPartition> assigned() {
        return List.of(new TopicPartition("telemetry", PARTITION));
    }

    // 처리 순서만 기록한다. failOnce로 지정한 묶음은 처음 한 번 예외를 던진다 (handled에는 성공한 것만)
    private static class FakeHandler extends ChunkHandler {
        final List<String> handled = new ArrayList<>();
        final List<String> attempts = new ArrayList<>();
        final List<LatePolicy> policies = new ArrayList<>();
        final Map<String, Supplier<RuntimeException>> failOnce = new HashMap<>();

        void failOnce(String key, Supplier<RuntimeException> e) {
            failOnce.put(key, e);
        }

        FakeHandler() {
            super(null, null, null, null, null);
        }

        @Override
        public ProcessOutcome handle(TelemetryChunk chunk, ChunkMeta meta, LatePolicy latePolicy) {
            String key = chunk.vehicleId() + "#" + chunk.chunkSeq();
            attempts.add(key);
            Supplier<RuntimeException> failure = failOnce.remove(key);
            if (failure != null) {
                throw failure.get();
            }
            handled.add(key);
            policies.add(latePolicy);
            return ProcessOutcome.PROCESSED;
        }
    }

    private static class FakeOffsetTracker extends OffsetTracker {
        final List<Long> completed = new ArrayList<>();

        FakeOffsetTracker() {
            super(null);
        }

        @Override
        public void completed(int partition, long offset) {
            completed.add(offset);
        }
    }

    // DB에 상태가 없는 차량: 0번부터
    private static class FakeSequenceReader extends VehicleSequenceReader {
        FakeSequenceReader() {
            super(null, null);
        }

        @Override
        public long nextSeq(String vehicleId) {
            return FIRST_SEQ;
        }
    }
}
