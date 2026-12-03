package com.fms.simulator.replay;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.simulator.chaos.ChaosOptions;
import com.fms.simulator.chaos.ChaosPlan;
import com.fms.simulator.chaos.ChaosPlanner;
import com.fms.simulator.chaos.Delivery;
import com.fms.simulator.scenario.GoldenDataset;
import com.fms.simulator.scenario.ScenarioConfig;
import com.fms.simulator.scenario.ScenarioGenerator;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ReplayerTest {

    private final GoldenDataset dataset = new ScenarioGenerator().generate(ScenarioConfig.of(10, 42));
    private final ChaosPlan reordered = new ChaosPlanner().plan(dataset.chunks(), ChaosOptions.reordered(1));

    @Test
    void 스레드가_하나면_계획_순서_그대로_보낸다() throws Exception {
        List<TelemetryChunk> received = Collections.synchronizedList(new ArrayList<>());

        ReplayReport report = new Replayer(received::add, Sleeper.NONE)
                .replay(reordered, Double.POSITIVE_INFINITY, 1);

        assertThat(report.sent()).isEqualTo(reordered.deliveries().size());
        assertThat(received).containsExactlyElementsOf(
                reordered.deliveries().stream().map(Delivery::chunk).toList());
    }

    @Test
    void 여러_스레드로_보내도_빠짐없이_보낸다() throws Exception {
        List<TelemetryChunk> received = Collections.synchronizedList(new ArrayList<>());

        ReplayReport report = new Replayer(received::add, Sleeper.NONE)
                .replay(reordered, Double.POSITIVE_INFINITY, 4);

        assertThat(report.sent()).isEqualTo(reordered.deliveries().size());
        assertThat(received).containsExactlyInAnyOrderElementsOf(dataset.chunks());
    }

    @Test
    void 전송_실패는_세고_나머지는_계속_보낸다() throws Exception {
        ChaosPlan off = new ChaosPlanner().plan(dataset.chunks(), ChaosOptions.off());

        ReplayReport report = new Replayer(chunk -> {
            if (chunk.chunkSeq() == 0) {
                throw new IllegalStateException("전송 실패");
            }
        }, Sleeper.NONE).replay(off, Double.POSITIVE_INFINITY, 1);

        assertThat(report.failed()).isEqualTo(10);
        assertThat(report.sent()).isEqualTo(off.deliveries().size() - 10);
    }

    @Test
    void 배속이_유한하면_도착_시각에_맞춰_기다린다() throws Exception {
        List<Long> waits = new ArrayList<>();
        ChaosPlan off = new ChaosPlanner().plan(dataset.chunks(), ChaosOptions.off());

        new Replayer(chunk -> { }, waits::add).replay(off, 1000, 1);

        assertThat(waits).isNotEmpty();
    }
}