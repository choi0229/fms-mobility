package com.fms.v3.domain.detection.service;

import com.fms.common.telemetry.Protocol;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.dlq.DeadLetterService;
import com.fms.v3.domain.detection.dlq.VehicleHoldRegistry;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.global.config.DlqProperties;
import com.fms.v3.global.util.ProcessingStats;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.orm.jpa.JpaSystemException;
import org.springframework.transaction.CannotCreateTransactionException;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ChunkHandlerTest {

    private final FakeProcessor processor = new FakeProcessor();
    private final FakeHoldRegistry holdRegistry = new FakeHoldRegistry();
    private final FakeDeadLetterService deadLetterService = new FakeDeadLetterService();
    private final ChunkHandler handler = new ChunkHandler(processor, new ProcessingStats(), holdRegistry,
            deadLetterService, new DlqProperties("telemetry.dlq", 3));

    // a. 묶음 탓 예외: max-attempts(3)번 시도 → failed 1번 → 이후 같은 차량은 held 경로
    @Test
    void 묶음_탓_실패는_max_attempts번_시도한_뒤_DLQ로_보내고_차량을_보류한다() {
        processor.failAlways("car-1", 3, () -> new IllegalStateException("bad chunk"));

        ProcessOutcome outcome = handler.handle(chunk("car-1", 3), meta(), LatePolicy.DROP);

        assertThat(outcome).isEqualTo(ProcessOutcome.DEAD_LETTERED);
        assertThat(processor.calls).containsExactly("car-1#3", "car-1#3", "car-1#3");
        assertThat(deadLetterService.failed).containsExactly("car-1#3");
        assertThat(deadLetterService.failedCauses).singleElement().isInstanceOf(IllegalStateException.class);
        assertThat(holdRegistry.held).containsExactly("car-1");

        assertThat(handler.handle(chunk("car-1", 4), meta(), LatePolicy.DROP)).isEqualTo(ProcessOutcome.DEAD_LETTERED);
        assertThat(handler.handle(chunk("car-2", 0), meta(), LatePolicy.DROP)).isEqualTo(ProcessOutcome.PROCESSED);
        assertThat(processor.calls).containsExactly("car-1#3", "car-1#3", "car-1#3", "car-2#0");
        assertThat(deadLetterService.held).containsExactly("car-1#4");
        assertThat(deadLetterService.failed).hasSize(1);
    }

    // b. 2번째 시도에 성공하면 PROCESSED, DLQ 없음
    @Test
    void 재시도_중_성공하면_PROCESSED이고_DLQ로_보내지_않는다() {
        processor.failTimes("car-1", 3, 1, () -> new IllegalStateException("flaky"));

        ProcessOutcome outcome = handler.handle(chunk("car-1", 3), meta(), LatePolicy.DROP);

        assertThat(outcome).isEqualTo(ProcessOutcome.PROCESSED);
        assertThat(processor.calls).containsExactly("car-1#3", "car-1#3");
        assertThat(deadLetterService.failed).isEmpty();
        assertThat(deadLetterService.held).isEmpty();
        assertThat(holdRegistry.held).isEmpty();
    }

    // c. 인프라 예외: 1번 만에 그대로 던지고 DLQ 없음
    @Test
    void 인프라_예외는_재시도하지_않고_그대로_던진다() {
        List<Supplier<RuntimeException>> infra = List.of(
                () -> new CannotCreateTransactionException("db down"),
                () -> new DataAccessResourceFailureException("connection refused"));
        long seq = 0;
        for (Supplier<RuntimeException> e : infra) {
            processor.calls.clear();
            processor.failAlways("car-1", seq, e);
            RuntimeException expected = e.get();

            long s = seq;
            assertThatThrownBy(() -> handler.handle(chunk("car-1", s), meta(), LatePolicy.DROP))
                    .isInstanceOf(expected.getClass());
            assertThat(processor.calls).containsExactly("car-1#" + seq);
            seq++;
        }
        assertThat(deadLetterService.failed).isEmpty();
        assertThat(holdRegistry.held).isEmpty();
    }

    // d. 충돌 예외: 그대로 던지고 DLQ 없음
    @Test
    void 충돌_예외는_그대로_던진다() {
        List<Supplier<RuntimeException>> conflicts = List.of(
                () -> new DataIntegrityViolationException("duplicate key"),
                () -> new ObjectOptimisticLockingFailureException("stale version", null));
        long seq = 0;
        for (Supplier<RuntimeException> e : conflicts) {
            processor.calls.clear();
            processor.failAlways("car-1", seq, e);
            RuntimeException expected = e.get();

            long s = seq;
            assertThatThrownBy(() -> handler.handle(chunk("car-1", s), meta(), LatePolicy.DROP))
                    .isInstanceOf(expected.getClass());
            assertThat(processor.calls).containsExactly("car-1#" + seq);
            seq++;
        }
        assertThat(deadLetterService.failed).isEmpty();
        assertThat(holdRegistry.held).isEmpty();
    }

    // f. 원인 체인 안에 연결 종료(SQLState 57P01)가 있는 JpaSystemException: 인프라로 보고 1번 만에 그대로 던진다
    @Test
    void 원인_체인이_연결_종료인_JpaSystemException은_재시도하지_않고_그대로_던진다() {
        processor.failAlways("car-1", 0,
                () -> new JpaSystemException(new RuntimeException(new SQLException("terminating connection", "57P01"))));

        assertThatThrownBy(() -> handler.handle(chunk("car-1", 0), meta(), LatePolicy.DROP))
                .isInstanceOf(JpaSystemException.class);
        assertThat(processor.calls).containsExactly("car-1#0");
        assertThat(deadLetterService.failed).isEmpty();
        assertThat(deadLetterService.held).isEmpty();
        assertThat(holdRegistry.held).isEmpty();
    }

    // g. 롤백 실패(Hibernate TransactionException, SQLState 없음)를 감싼 JpaSystemException: 인프라로 보고 1번 만에 그대로 던진다
    @Test
    void 롤백_실패를_감싼_JpaSystemException은_재시도하지_않고_그대로_던진다() {
        processor.failAlways("car-1", 0,
                () -> new JpaSystemException(new org.hibernate.TransactionException("Unable to rollback", new SQLException("closed", (String) null))));

        assertThatThrownBy(() -> handler.handle(chunk("car-1", 0), meta(), LatePolicy.DROP))
                .isInstanceOf(JpaSystemException.class);
        assertThat(processor.calls).containsExactly("car-1#0");
        assertThat(deadLetterService.failed).isEmpty();
        assertThat(deadLetterService.held).isEmpty();
        assertThat(holdRegistry.held).isEmpty();
    }

    // e. 보류 중인 차량: processor를 부르지 않고 held 경로
    @Test
    void 보류_중인_차량은_처리하지_않고_held로_보낸다() {
        holdRegistry.markHeld("car-1");

        ProcessOutcome outcome = handler.handle(chunk("car-1", 5), meta(), LatePolicy.DROP);

        assertThat(outcome).isEqualTo(ProcessOutcome.DEAD_LETTERED);
        assertThat(processor.calls).isEmpty();
        assertThat(deadLetterService.held).containsExactly("car-1#5");
        assertThat(deadLetterService.failed).isEmpty();
    }

    private static TelemetryChunk chunk(String vehicleId, long seq) {
        return new TelemetryChunk(vehicleId, seq, Protocol.PROTOCOL_B, List.of(), List.of(), Instant.EPOCH);
    }

    private static ChunkMeta meta() {
        return new ChunkMeta(0, 0, Instant.EPOCH, Instant.EPOCH, Instant.EPOCH);
    }

    private static String key(TelemetryChunk chunk) {
        return chunk.vehicleId() + "#" + chunk.chunkSeq();
    }

    // 지정한 묶음만 정해진 횟수(또는 매번) 예외를 던지고, 나머지는 PROCESSED
    private static class FakeProcessor extends ChunkProcessor {
        final List<String> calls = new ArrayList<>();
        private String target;
        private final Deque<Supplier<RuntimeException>> failures = new ArrayDeque<>();
        private Supplier<RuntimeException> always;

        FakeProcessor() {
            super(null, null, null, null, null, null, null);
        }

        void failAlways(String vehicleId, long seq, Supplier<RuntimeException> e) {
            target = vehicleId + "#" + seq;
            failures.clear();
            always = e;
        }

        void failTimes(String vehicleId, long seq, int times, Supplier<RuntimeException> e) {
            target = vehicleId + "#" + seq;
            always = null;
            failures.clear();
            for (int i = 0; i < times; i++) {
                failures.add(e);
            }
        }

        @Override
        public ProcessOutcome process(TelemetryChunk chunk, ChunkMeta meta, LatePolicy latePolicy) {
            calls.add(key(chunk));
            if (key(chunk).equals(target)) {
                if (always != null) {
                    throw always.get();
                }
                if (!failures.isEmpty()) {
                    throw failures.poll().get();
                }
            }
            return ProcessOutcome.PROCESSED;
        }
    }

    private static class FakeHoldRegistry extends VehicleHoldRegistry {
        final Set<String> held = new HashSet<>();

        FakeHoldRegistry() {
            super(null);
        }

        @Override
        public boolean isHeld(String vehicleId) {
            return held.contains(vehicleId);
        }

        @Override
        public void markHeld(String vehicleId) {
            held.add(vehicleId);
        }
    }

    private static class FakeDeadLetterService extends DeadLetterService {
        final List<String> failed = new ArrayList<>();
        final List<RuntimeException> failedCauses = new ArrayList<>();
        final List<String> held = new ArrayList<>();

        FakeDeadLetterService() {
            super(null, null, null, null, null);
        }

        @Override
        public ProcessOutcome failed(TelemetryChunk chunk, ChunkMeta meta, RuntimeException cause) {
            failed.add(key(chunk));
            failedCauses.add(cause);
            return ProcessOutcome.DEAD_LETTERED;
        }

        @Override
        public ProcessOutcome held(TelemetryChunk chunk, ChunkMeta meta) {
            held.add(key(chunk));
            return ProcessOutcome.DEAD_LETTERED;
        }
    }
}
