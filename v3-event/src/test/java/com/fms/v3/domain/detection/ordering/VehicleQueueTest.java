package com.fms.v3.domain.detection.ordering;

import com.fms.common.telemetry.Protocol;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class VehicleQueueTest {

    @Test
    void 다음_번호가_오면_바로_꺼낸다() {
        VehicleQueue queue = new VehicleQueue("car-1", 0);
        queue.add(pending(0));
        assertThat(seqs(queue.pollReady(0))).containsExactly(0L);
        assertThat(queue.nextSeq()).isEqualTo(1);
    }

    @Test
    void 앞_번호가_빠지면_기다렸다가_채워지면_번호순으로_꺼낸다() {
        VehicleQueue queue = new VehicleQueue("car-1", 0);
        queue.add(pending(1));
        queue.add(pending(2));
        assertThat(queue.pollReady(0)).isEmpty();

        queue.add(pending(0));
        assertThat(seqs(queue.pollReady(100))).containsExactly(0L, 1L, 2L);
        assertThat(queue.gapExpired(10_000, 1_000)).isFalse();
    }

    @Test
    void 빈_번호를_타임아웃까지_기다린_뒤_건너뛴다() {
        VehicleQueue queue = new VehicleQueue("car-1", 0);
        queue.add(pending(2));
        queue.add(pending(3));
        queue.pollReady(1_000);

        assertThat(queue.gapExpired(1_999, 1_000)).isFalse();
        assertThat(queue.gapExpired(2_000, 1_000)).isTrue();

        assertThat(seqs(queue.skipGap(2_000))).containsExactly(2L, 3L);
        assertThat(queue.nextSeq()).isEqualTo(4);
    }

    @Test
    void 일부를_꺼내면_남은_빈_번호의_기다림을_새로_센다() {
        VehicleQueue queue = new VehicleQueue("car-1", 0);
        queue.add(pending(1));
        queue.pollReady(0);                  // #0을 0ms부터 기다림

        queue.add(pending(3));
        queue.add(pending(0));
        assertThat(seqs(queue.pollReady(900))).containsExactly(0L, 1L);   // #2를 900ms부터 기다림
        assertThat(queue.gapExpired(1_500, 1_000)).isFalse();
        assertThat(queue.gapExpired(1_900, 1_000)).isTrue();
    }

    @Test
    void 기다리는_중이면_shiftGap이_기다림_시작을_밀어_gapExpired가_늦어진다() {
        VehicleQueue queue = new VehicleQueue("car-1", 0);
        queue.add(pending(2));
        queue.pollReady(1_000);                          // #0을 1,000ms부터 기다림

        assertThat(queue.shiftGap(500)).isTrue();        // 1,500ms부터로 밀림
        assertThat(queue.gapExpired(2_000, 1_000)).isFalse();   // 밀기 전이면 만료였다
        assertThat(queue.gapExpired(2_499, 1_000)).isFalse();
        assertThat(queue.gapExpired(2_500, 1_000)).isTrue();
    }

    @Test
    void 기다리는_중이_아니면_shiftGap은_false이고_아무것도_바꾸지_않는다() {
        VehicleQueue empty = new VehicleQueue("car-1", 0);
        assertThat(empty.shiftGap(500)).isFalse();

        VehicleQueue drained = new VehicleQueue("car-1", 0);
        drained.add(pending(0));
        drained.pollReady(1_000);                        // 다 꺼내 빈 번호가 없다
        assertThat(drained.shiftGap(500)).isFalse();
        assertThat(drained.gapExpired(1_000_000, 1)).isFalse();
    }

    @Test
    void notBefore가_기다림_시작보다_늦으면_그때부터_센다() {
        VehicleQueue queue = new VehicleQueue("car-1", 0);
        queue.add(pending(2));
        queue.pollReady(1_000);                          // #0을 1,000ms부터 기다림

        // notBefore 1,500ms: 1,500ms부터 센다
        assertThat(queue.gapExpired(2_000, 1_000, 1_500)).isFalse();   // notBefore가 없었다면 만료
        assertThat(queue.gapExpired(2_499, 1_000, 1_500)).isFalse();
        assertThat(queue.gapExpired(2_500, 1_000, 1_500)).isTrue();

        // notBefore가 기다림 시작보다 이르면 기다림 시작부터 센다
        assertThat(queue.gapExpired(1_999, 1_000, 500)).isFalse();
        assertThat(queue.gapExpired(2_000, 1_000, 500)).isTrue();
        assertThat(queue.gapExpired(2_000, 1_000, Long.MIN_VALUE)).isTrue();
    }

    @Test
    void 기다리는_중이_아니면_notBefore와_상관없이_만료가_아니다() {
        VehicleQueue queue = new VehicleQueue("car-1", 0);
        assertThat(queue.gapExpired(1_000_000, 1, 0)).isFalse();
    }

    private static Pending pending(long seq) {
        TelemetryChunk chunk = new TelemetryChunk("car-1", seq, Protocol.PROTOCOL_B, List.of(), List.of(), Instant.EPOCH);
        return new Pending(chunk, new ChunkMeta(0, seq, Instant.EPOCH, Instant.EPOCH, Instant.EPOCH));
    }

    private static List<Long> seqs(List<Pending> pendings) {
        return pendings.stream().map(p -> p.chunk().chunkSeq()).toList();
    }
}