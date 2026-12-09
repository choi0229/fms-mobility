package com.fms.v3.global.util;

import com.fms.v3.global.config.FaultProperties;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FaultInjectorTest {

    @Test
    void 횟수_없이_지정하면_매번_실패한다() {
        FaultInjector injector = injector(List.of("car-1#3"));

        for (int i = 0; i < 5; i++) {
            assertThatThrownBy(() -> injector.failIfTarget("car-1", 3))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("car-1#3");
        }
        assertThatCode(() -> injector.failIfTarget("car-1", 4)).doesNotThrowAnyException();
        assertThatCode(() -> injector.failIfTarget("car-2", 3)).doesNotThrowAnyException();
    }

    @Test
    void 횟수를_지정하면_그만큼만_실패한다() {
        FaultInjector injector = injector(List.of("car-1#3:2"));

        assertThatThrownBy(() -> injector.failIfTarget("car-1", 3)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> injector.failIfTarget("car-1", 3)).isInstanceOf(IllegalStateException.class);
        assertThatCode(() -> injector.failIfTarget("car-1", 3)).doesNotThrowAnyException();
        assertThatCode(() -> injector.failIfTarget("car-1", 3)).doesNotThrowAnyException();
    }

    @Test
    void 비어_있거나_null이면_실패하지_않는다() {
        for (List<String> specs : java.util.Arrays.asList(List.<String>of(), null)) {
            FaultInjector injector = injector(specs);
            assertThatCode(() -> injector.failIfTarget("car-1", 3)).doesNotThrowAnyException();
        }
    }

    private static FaultInjector injector(List<String> failChunks) {
        return new FaultInjector(new FaultProperties(0, Duration.ZERO, failChunks));
    }
}
