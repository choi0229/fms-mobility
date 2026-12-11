package com.fms.v3.domain.detection.offset;

import com.fms.v3.global.config.OffsetProperties;
import com.fms.v3.global.config.V3Properties;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class OffsetCommitterTest {

    private static final String TOPIC = "telemetry";
    private static final long INTERVAL_MS = 300;

    /** commitSync 호출을 기록하고, rejecting이면 RebalanceInProgressException을 던지는 가짜 컨슈머 */
    static class FakeConsumer extends MockConsumer<String, byte[]> {
        final List<Map<TopicPartition, OffsetAndMetadata>> calls = new ArrayList<>();
        boolean rejecting;

        FakeConsumer(int... partitions) {
            super(OffsetResetStrategy.EARLIEST);
            List<TopicPartition> tps = new ArrayList<>();
            for (int p : partitions) {
                tps.add(new TopicPartition(TOPIC, p));
            }
            assign(tps);
        }

        @Override
        public synchronized void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
            calls.add(Map.copyOf(offsets));
            if (rejecting) {
                throw new RebalanceInProgressException("test");
            }
        }
    }

    private final OffsetTracker tracker = new OffsetTracker(new V3Properties("test", TOPIC, 6));
    private final OffsetCommitter committer = new OffsetCommitter(tracker, new OffsetProperties(Duration.ofMillis(INTERVAL_MS)));

    private void process(int partition, long offset) {
        tracker.received(partition, offset);
        tracker.completed(partition, offset);
    }

    private static TopicPartition tp(int partition) {
        return new TopicPartition(TOPIC, partition);
    }

    @Test
    void a_리밸런스_거절_뒤_커밋_간격_안에서는_같은_컨슈머의_주기_커밋이_commitSync를_부르지_않는다() {
        FakeConsumer consumer = new FakeConsumer(0);
        consumer.rejecting = true;
        process(0, 10);

        committer.maybeCommit(consumer);
        assertThat(consumer.calls).hasSize(1);

        // 같은 간격 안에서 레코드를 더 처리하며 여러 번 불러도 다시 시도하지 않는다
        for (long o = 11; o < 20; o++) {
            process(0, o);
            committer.maybeCommit(consumer);
        }
        assertThat(consumer.calls).hasSize(1);
    }

    @Test
    void b_간격이_지나면_다시_부르고_성공하면_markCommitted된다() throws InterruptedException {
        FakeConsumer consumer = new FakeConsumer(0);
        consumer.rejecting = true;
        process(0, 10);
        committer.maybeCommit(consumer);
        assertThat(consumer.calls).hasSize(1);

        // 거절된 위치는 tracker에 커밋 안 된 채 남아 있다
        assertThat(tracker.committable(List.of(tp(0)), System.currentTimeMillis(), 0))
                .containsEntry(tp(0), new OffsetAndMetadata(11));

        consumer.rejecting = false;
        Thread.sleep(INTERVAL_MS + 50);
        committer.maybeCommit(consumer);

        assertThat(consumer.calls).hasSize(2);
        assertThat(consumer.calls.get(1)).containsEntry(tp(0), new OffsetAndMetadata(11));
        // markCommitted: 같은 위치는 더 커밋할 것이 없다
        assertThat(tracker.committable(List.of(tp(0)), System.currentTimeMillis(), 0)).isEmpty();

        // 성공 뒤에는 미루지 않는다: 새 진전은 간격(이번 커밋 기준)이 지나면 바로 커밋
        process(0, 11);
        Thread.sleep(INTERVAL_MS + 50);
        committer.maybeCommit(consumer);
        assertThat(consumer.calls).hasSize(3);
        assertThat(consumer.calls.get(2)).containsEntry(tp(0), new OffsetAndMetadata(12));
    }

    @Test
    void c_commitNow는_미루는_중에도_부른다() {
        FakeConsumer consumer = new FakeConsumer(0, 1);
        consumer.rejecting = true;
        process(0, 10);
        process(1, 20);
        committer.maybeCommit(consumer);
        assertThat(consumer.calls).hasSize(1);

        consumer.rejecting = false;
        committer.commitNow(consumer, Set.of(tp(1)));

        assertThat(consumer.calls).hasSize(2);
        assertThat(consumer.calls.get(1)).isEqualTo(Map.of(tp(1), new OffsetAndMetadata(21)));
        assertThat(tracker.committable(List.of(tp(1)), System.currentTimeMillis(), 0)).isEmpty();
        // commitNow가 성공하면 그 컨슈머의 미룸도 풀린다 (retryAfterMs.remove): 다음 주기 커밋은 간격을 기다리지 않는다
        committer.maybeCommit(consumer);
        assertThat(consumer.calls).hasSize(3);
        assertThat(consumer.calls.get(2)).isEqualTo(Map.of(tp(0), new OffsetAndMetadata(11)));
    }

    @Test
    void c2_commitNow도_거절되면_미룸만_다시_걸리고_즉시_커밋은_계속_시도한다() {
        FakeConsumer consumer = new FakeConsumer(0, 1);
        consumer.rejecting = true;
        process(0, 10);
        process(1, 20);
        committer.maybeCommit(consumer);
        committer.commitNow(consumer, Set.of(tp(1)));
        committer.commitNow(consumer, Set.of(tp(1)));
        assertThat(consumer.calls).hasSize(3);

        committer.maybeCommit(consumer);
        assertThat(consumer.calls).hasSize(3);
    }

    @Test
    void d_다른_컨슈머는_영향이_없다() {
        FakeConsumer rejected = new FakeConsumer(0);
        FakeConsumer other = new FakeConsumer(1);
        rejected.rejecting = true;
        process(0, 10);
        process(1, 20);

        committer.maybeCommit(rejected);
        assertThat(rejected.calls).hasSize(1);

        committer.maybeCommit(other);
        assertThat(other.calls).hasSize(1);
        assertThat(other.calls.get(0)).isEqualTo(Map.of(tp(1), new OffsetAndMetadata(21)));
        assertThat(tracker.committable(List.of(tp(1)), System.currentTimeMillis(), 0)).isEmpty();
    }
}
