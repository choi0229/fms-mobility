package com.fms.simulator.chaos;

import com.fms.simulator.scenario.GoldenDataset;
import com.fms.simulator.scenario.ScenarioConfig;
import com.fms.simulator.scenario.ScenarioGenerator;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ChaosPlannerTest {

    private final GoldenDataset dataset = new ScenarioGenerator().generate(ScenarioConfig.of(10, 42));
    private final ChaosPlanner planner = new ChaosPlanner();

    @Test
    void chaos를_끄면_전송_시각에_순서대로_도착한다() {
        ChaosPlan plan = planner.plan(dataset.chunks(), ChaosOptions.off());

        assertThat(plan.reorderedCount()).isZero();
        assertThat(plan.deliveries()).allSatisfy(d -> assertThat(d.deliverAt()).isEqualTo(d.chunk().sentAt()));
    }

    @Test
    void 지연을_켜면_차량별_순서가_뒤집힌_묶음이_생긴다() {
        ChaosPlan plan = planner.plan(dataset.chunks(), ChaosOptions.reordered(1));

        assertThat(plan.reorderedCount()).isPositive();
    }

    @Test
    void 같은_옵션이면_같은_계획이_나온다() {
        assertThat(planner.plan(dataset.chunks(), ChaosOptions.reordered(1)))
                .isEqualTo(planner.plan(dataset.chunks(), ChaosOptions.reordered(1)));
    }

    @Test
    void 지연은_설정_범위_안이고_묶음은_빠짐없이_한_번씩_나간다() {
        ChaosPlan plan = planner.plan(dataset.chunks(), ChaosOptions.reordered(1));

        assertThat(plan.deliveries()).extracting(Delivery::chunk)
                .containsExactlyInAnyOrderElementsOf(dataset.chunks());
        assertThat(plan.deliveries()).allSatisfy(d -> assertThat(
                Duration.between(d.chunk().sentAt(), d.deliverAt()).toMillis()).isBetween(0L, 30_200L));
    }

    @Test
    void 지연_비율은_0과_1_사이여야_한다() {
        assertThatThrownBy(() -> new ChaosOptions(0, 0, 1.5, 0, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void 유실_비율이_0이면_기존_계획과_같다() {
        assertThat(planner.plan(dataset.chunks(), ChaosOptions.reordered(1).withDropRatio(0)))
                .isEqualTo(planner.plan(dataset.chunks(), ChaosOptions.reordered(1)));
    }

    @Test
    void 유실된_묶음은_보내지_않고_남은_묶음의_도착_시각은_그대로다() {
        ChaosPlan full = planner.plan(dataset.chunks(), ChaosOptions.reordered(1));
        ChaosPlan lossy = planner.plan(dataset.chunks(), ChaosOptions.reordered(1).withDropRatio(0.1));

        assertThat(lossy.dropped()).isNotEmpty();
        assertThat(lossy.deliveries().size() + lossy.dropped().size()).isEqualTo(dataset.chunks().size());
        assertThat(full.deliveries()).containsAll(lossy.deliveries());
        assertThat(lossy.deliveries()).extracting(Delivery::chunk).doesNotContainAnyElementsOf(lossy.dropped());
    }

    @Test
    void 유실_비율이_범위를_벗어나면_거부한다() {
        assertThatThrownBy(() -> ChaosOptions.reordered(1).withDropRatio(1.5))
                .isInstanceOf(IllegalArgumentException.class);
    }
}