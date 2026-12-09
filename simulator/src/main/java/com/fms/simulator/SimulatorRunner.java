package com.fms.simulator;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fms.common.trip.TripEvent;
import com.fms.common.verify.SequenceVerifier;
import com.fms.common.verify.VerificationResult;
import com.fms.simulator.chaos.ChaosOptions;
import com.fms.simulator.chaos.ChaosPlan;
import com.fms.simulator.chaos.ChaosPlanner;
import com.fms.simulator.emitter.Emitter;
import com.fms.simulator.emitter.HttpEmitter;
import com.fms.simulator.emitter.KafkaEmitter;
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
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.nio.file.Path;
import java.util.List;

/**
 * 실행 예
 *   생성: ./gradlew :simulator:bootRun --args='--mode=generate --vehicles=10 --seed=42 --out=data/golden/seed42'
 *   재생: ./gradlew :simulator:bootRun --args='--mode=replay --in=data/golden/seed42 --target=v1
 *                                             --chaos=reordered --chaos-seed=1 --concurrency=1 --speed=10'
 *   유실: 위 명령에 --drop-ratio=0.01 (묶음의 1%를 보내지 않음, 기본 0)
 */
@Component
public class SimulatorRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(SimulatorRunner.class);
    private static final String KAFKA_PREFIX = "kafka:";
    private static final long AWAIT_TIMEOUT_MILLIS = 120_000;
    private static final long AWAIT_POLL_MILLIS = 200;

    private final Environment environment;
    private final RestClient restClient;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final GoldenDatasetFiles files = new GoldenDatasetFiles();

    public SimulatorRunner(Environment environment, RestClient.Builder restClientBuilder, KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.environment = environment;
        this.restClient = restClientBuilder.build();
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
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
        double speed = Double.parseDouble(option(args, "speed", "10"));
        int concurrency = Integer.parseInt(option(args, "concurrency", "1"));
        long chaosSeed = Long.parseLong(option(args, "chaos-seed", "1"));
        double dropRatio = Double.parseDouble(option(args, "drop-ratio", "0"));
        ChaosOptions chaos = ("reordered".equals(option(args, "chaos", "off"))
                ? ChaosOptions.reordered(chaosSeed)
                : ChaosOptions.off())
                .withDropRatio(dropRatio);

        ChaosPlan plan = new ChaosPlanner().plan(dataset.chunks(), chaos);
        Replayer replayer = new Replayer(emitterFor(target), Sleeper.REAL);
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
        String admin = environment.getRequiredProperty("simulator.admin." + target);
        double speed = Double.parseDouble(option(args, "speed",  "100"));
        int concurrency = Integer.parseInt(option(args, "concurrency", "1"));
        String chaosName = option(args, "chaos", "off");
        long chaosSeed = Long.parseLong(option(args, "chaos-seed", "1"));
        double dropRatio = Double.parseDouble(option(args, "drop-ratio", "0"));
        ChaosOptions chaos = ("reordered".equals(chaosName) ? ChaosOptions.reordered(chaosSeed) : ChaosOptions.off())
                .withDropRatio(dropRatio);

        restClient.delete().uri(admin + "/reset").retrieve().toBodilessEntity();

        ChaosPlan plan = new ChaosPlanner().plan(dataset.chunks(), chaos);
        if (!plan.dropped().isEmpty()) {
            log.info("[chaos] dropped {}/{} chunks", plan.dropped().size(), dataset.chunks().size());
        }
        ReplayReport report = new Replayer(emitterFor(target), Sleeper.REAL)
                .replay(plan, speed, concurrency);
        if (environment.getProperty("simulator.await." + target, Boolean.class, false)) {
            awaitProcessed(target, admin, report.sent());
            String stats = restClient.get().uri(admin + "/stats").retrieve().body(String.class);
            log.info("[{}] stats: {}", target, stats);
        }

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

    // simulator.targets.{target}이 kafka:{토픽}이면 Kafka로, 아니면 HTTP로 보낸다
    private Emitter emitterFor(String target) {
        String address = environment.getRequiredProperty("simulator.targets." + target);
        if(address.startsWith(KAFKA_PREFIX)) {
            return new KafkaEmitter(kafkaTemplate, objectMapper, address.substring(KAFKA_PREFIX.length()));
        }
        return new HttpEmitter(restClient, address);
    }

    // 비동기 처리: stats의 processed가 보낸 수에 도달할 때까지 기다린다
    private void awaitProcessed(String target, String admin, int expected) throws InterruptedException {
        long start = System.currentTimeMillis();
        long processed = -1;
        while(System.currentTimeMillis() - start < AWAIT_TIMEOUT_MILLIS) {
            String body = restClient.get().uri(admin + "/stats").retrieve().body(String.class);
            processed = readProcessed(body);
            if (processed >= expected) {
                log.info("[{}] processed {}/{} in {}ms after replay", target, processed, expected,
                        System.currentTimeMillis() - start);
                return;
            }
            Thread.sleep(AWAIT_POLL_MILLIS);
        }
        log.warn("[{}] await timeout: processed {}/{}", target, processed, expected);
    }

    private long readProcessed(String statsBody) {
        try {
            return objectMapper.readTree(statsBody).path("data").path("processed").asLong(-1);
        } catch (JsonProcessingException e) {
            return -1;
        }
    }
}