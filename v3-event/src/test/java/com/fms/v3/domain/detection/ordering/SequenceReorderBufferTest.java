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

    private SequenceReorderBuffer buffer(boolean skipByWatermark, Duration gapTimeout) {
        OrderingProperties properties = new OrderingProperties(
                skipByWatermark ? "hybrid" : "sequence", LATENESS, Duration.ofMillis(1500), true, gapTimeout, 10_000);
        return new SequenceReorderBuffer(handler, offsetTracker, sequenceReader, properties, skipByWatermark);
    }

    private static TelemetryChunk chunk(String vehicleId, long seq) {
        return new TelemetryChunk(vehicleId, seq, Protocol.PROTOCOL_B, List.of(), List.of(), Instant.EPOCH);
    }

    // 묶음 안 데이터가 한 시각뿐인 것으로 둔다 (first = last)
    private ChunkMeta meta(Instant recordedAt) {
        return new ChunkMeta(PARTITION, nextOffset++, Instant.EPOCH, recordedAt, recordedAt);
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
