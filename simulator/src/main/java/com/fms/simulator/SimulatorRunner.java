package com.fms.simulator;

import com.fms.common.trip.TripEvent;
import com.fms.common.verify.SequenceVerifier;
import com.fms.common.verify.VerificationResult;
import com.fms.simulator.chaos.ChaosOptions;
import com.fms.simulator.chaos.ChaosPlan;
import com.fms.simulator.chaos.ChaosPlanner;
import com.fms.simulator.emitter.HttpEmitter;
import com.fms.simulator.replay.ReplayReport;
import com.fms.simulator.replay.Replayer;
import com.fms.simulator.replay.Sleeper;
import com.fms.simulator.scenario.GoldenDataset;
import com.fms.simulator.scenario.GoldenDatasetFiles;
import com.fms.simulator.scenario.ScenarioConfig;
import com.fms.simulator.scenario.ScenarioGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.nio.file.Path;
import java.util.List;

/**
 * 실행 예
 *   생성: ./gradlew :simulator:bootRun --args='--mode=generate --vehicles=10 --seed=42 --out=data/golden/seed42'
 *   재생: ./gradlew :simulator:bootRun --args='--mode=replay --in=data/golden/seed42 --target=v1
 *                                             --chaos=reordered --chaos-seed=1 --concurrency=1 --speed=10'
 */
@Component
public class SimulatorRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(SimulatorRunner.class);

    private final Environment environment;
    private final RestClient restClient;
    private final GoldenDatasetFiles files = new GoldenDatasetFiles();

    public SimulatorRunner(Environment environment, RestClient.Builder restClientBuilder) {
        this.environment = environment;
        this.restClient = restClientBuilder.build();
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        String mode = option(args, "mode", "");
        switch (mode) {
            case "generate" -> generate(args);
            case "replay" -> replay(args);
            case "experiment" -> experiment(args);
            default -> log.info("--mode=generate 또는 --mode=replay 를 지정하세요");
        }
    }

    private void generate(ApplicationArguments args) {
        int vehicles = Integer.parseInt(option(args, "vehicles", "10"));
        long seed = Long.parseLong(option(args, "seed", "42"));
        Path out = Path.of(option(args, "out", "data/golden/seed" + seed));

        GoldenDataset dataset = new ScenarioGenerator().generate(ScenarioConfig.of(vehicles, seed));
        files.write(out, dataset);
        log.info("[generate] vehicles={}, chunks={}, groundTruth={}, out={}",
                vehicles, dataset.chunks().size(), dataset.groundTruth().size(), out);
    }

    private void replay(ApplicationArguments args) throws InterruptedException {
        GoldenDataset dataset = files.read(Path.of(option(args, "in", "data/golden/seed42")));
        String target = option(args, "target", "v1");
        String url = environment.getRequiredProperty("simulator.targets." + target);
        double speed = Double.parseDouble(option(args, "speed", "10"));
        int concurrency = Integer.parseInt(option(args, "concurrency", "1"));
        long chaosSeed = Long.parseLong(option(args, "chaos-seed", "1"));
        ChaosOptions chaos = "reordered".equals(option(args, "chaos", "off"))
                ? ChaosOptions.reordered(chaosSeed)
                : ChaosOptions.off();

        ChaosPlan plan = new ChaosPlanner().plan(dataset.chunks(), chaos);
        Replayer replayer = new Replayer(new HttpEmitter(restClient, url), Sleeper.REAL);
        ReplayReport report = replayer.replay(plan, speed, concurrency);

        log.info("[replay] target={}, chaos={}, concurrency={}, speed={}, reordered={}/{}, sent={}, failed={}, elapsed={}ms",
                target, chaos, concurrency, speed, plan.reorderedCount(), plan.deliveries().size(),
                report.sent(), report.failed(), report.elapsedMillis());
    }

    private String option(ApplicationArguments args, String name, String defaultValue) {
        return args.containsOption(name) ? args.getOptionValues(name).get(0) : defaultValue;
    }

    /**
     * 초기화 → 재생 → 결과 수집 → 채점. 결과표 한 줄(마크다운)을 출력한다.
     * 예: --mode=experiment --in=data/golden/seed42 --target=v1 --chaos=reordered --concurrency=8 --speed=100
     */
    private void experiment(ApplicationArguments args) throws InterruptedException {
        GoldenDataset dataset = files.read(Path.of(option(args, "in", "data/golden/seed42")));
        String target = option(args, "target", "v1");
        String url = environment.getRequiredProperty("simulator.targets." + target);
        String admin = environment.getRequiredProperty("simulator.admin." + target);
        double speed = Double.parseDouble(option(args, "speed",  "100"));
        int concurrency = Integer.parseInt(option(args, "concurrency", "1"));
        String chaosName = option(args, "chaos", "off");
        long chaosSeed = Long.parseLong(option(args, "chaos-seed", "1"));
        ChaosOptions chaos = "reordered".equals(chaosName) ? ChaosOptions.reordered(chaosSeed) : ChaosOptions.off();

        restClient.delete().uri(admin + "/reset").retrieve().toBodilessEntity();

        ChaosPlan plan = new ChaosPlanner().plan(dataset.chunks(), chaos);
        ReplayReport report = new Replayer(new HttpEmitter(restClient, url), Sleeper.REAL)
                .replay(plan, speed, concurrency);

        if (environment.getProperty("simulator.flush." + target, Boolean.class, false)) {
            restClient.post().uri(admin + "/flush").retrieve().toBodilessEntity();
            String stats = restClient.get().uri(admin + "/stats").retrieve().body(String.class);
            log.info("[{}] chunk status: {}", target, stats);
        }

        EventsResponse response = restClient.get().uri(admin + "/events").retrieve().body(EventsResponse.class);
        List<TripEvent> actual = response == null || response.data() == null ? List.of() : response.data();
        VerificationResult result = new SequenceVerifier().verify(dataset.groundTruth(), actual);

        log.info("| 조건 | 역순 도착 | 전송 실패 | 누락률 | 중복률 | 순서 오류율 | 오탐 | Precision | Recall | 트립 완전 일치율 |");
        log.info("| {} + c{} (x{}) | {}/{} | {} | {} | {} | {} | {} | {} | {} | {} |",
                chaosName, concurrency, speed,
                plan.reorderedCount(), plan.deliveries().size(), report.failed(),
                percent(result.missingRate()), percent(result.duplicateRate()), percent(result.outOfOrderRate()),
                result.unexpected(), percent(result.precision()), percent(result.recall()),
                percent(result.tripExactMatchRate()));
    }

    private static String percent(double ratio) {
        return String.format("%.1f%%", ratio * 100);
    }

    // v1의 ApiResponse<List<TripEvent>> 중 data만 읽는다
    record EventsResponse(List<TripEvent> data) {
    }
}