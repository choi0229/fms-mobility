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
 *   채점만: --mode=verify --in=data/golden/seed42-v5000 --target=v3 --await-timeout=600 (미리 쌓아 둔 묶음을 앱이 다 처리할 때까지 기다림)
 *   --await-poll=5000 (stats 확인 간격 ms, 기본 200)
 */
@Component
public class SimulatorRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(SimulatorRunner.class);
    private static final String KAFKA_PREFIX = "kafka:";
    private static final long AWAIT_POLL_MILLIS = 200;
    private static final long DEFAULT_AWAIT_TIMEOUT_SECONDS = 120;
    private static final long DEFAULT_AWAIT_POLL_MILLIS = 200;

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
            case "verify" -> verify(args);
            default -> log.info("--mode=generate | replay | experiment | verify 중 하나를 지정하세요");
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
            awaitProcessed(target, admin, report.sent(), awaitTimeoutMillis(args), awaitPollMillis(args));
            String stats = restClient.get().uri(admin + "/stats").retrieve().body(String.class);
            log.info("[{}] stats: {}", target, stats);
        }

        if (environment.getProperty("simulator.flush." + target, Boolean.class, false)) {
            restClient.post().uri(admin + "/flush").retrieve().toBodilessEntity();
            String stats = restClient.get().uri(admin + "/stats").retrieve().body(String.class);
            log.info("[{}] chunk status: {}", target, stats);
        }

        printResult(dataset, admin, chaosName + " + c" + concurrency + " (x" + speed + ")",
                plan.reorderedCount() + "/" + plan.deliveries().size(), report.failed());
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

    private long awaitTimeoutMillis(ApplicationArguments args) {
        return Long.parseLong(option(args, "await-timeout", String.valueOf(DEFAULT_AWAIT_TIMEOUT_SECONDS))) * 1000;
    }

    // 비동기 처리: stats의 processed가 보낸 수에 도달할 때까지 기다린다
    private void awaitProcessed(String target, String admin, int expected, long timeoutMillis, long pollMillis) throws InterruptedException {
        long start = System.currentTimeMillis();
        long processed = -1;
        while(System.currentTimeMillis() - start < timeoutMillis) {
            String body = restClient.get().uri(admin + "/stats").retrieve().body(String.class);
            processed = readProcessed(body);
            if (processed >= expected) {
                log.info("[{}] processed {}/{} in {}ms after replay", target, processed, expected,
                        System.currentTimeMillis() - start);
                return;
            }
            Thread.sleep(pollMillis);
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

    /**
     * 재생 없이 채점만 한다. 토픽에 미리 넣어 둔 묶음(--mode=replay)을 앱이 다 처리할 때까지 기다린 뒤 결과표 한 줄을 출력한다.
     * 포화 처리량 측정용: 앱을 끈 채 묶음을 쌓아 두고, 앱을 켜서 비우는 속도를 잰다. reset은 하지 않는다.
     * 예: --mode=verify --in=data/golden/seed42-v5000 --target=v3 --await-timeout=600 --label=drain
     *     --expected 생략 시 데이터 묶음 수 (유실 없이 쌓았을 때)
     */
    private void verify(ApplicationArguments args) throws InterruptedException {
        GoldenDataset dataset = files.read(Path.of(option(args, "in", "data/golden/seed42")));
        String target = option(args, "target", "v3");
        String admin = environment.getRequiredProperty("simulator.admin." + target);
        int expected = Integer.parseInt(option(args, "expected", String.valueOf(dataset.chunks().size())));

        awaitProcessed(target, admin, expected, awaitTimeoutMillis(args), awaitPollMillis(args));
        String stats = restClient.get().uri(admin + "/stats").retrieve().body(String.class);
        log.info("[{}] stats: {}", target, stats);
        printResult(dataset, admin, option(args, "label", "verify"), "-", 0);
    }

    // 결과표 한 줄. 열 순서는 기존과 같다 (bench 스크립트가 이 순서로 읽는다)
    private void printResult(GoldenDataset dataset, String admin, String label, String reordered, int failed) {
        EventsResponse response = restClient.get().uri(admin + "/events").retrieve().body(EventsResponse.class);
        List<TripEvent> actual = response == null || response.data() == null ? List.of() : response.data();
        VerificationResult result = new SequenceVerifier().verify(dataset.groundTruth(), actual);

        log.info("| 조건 | 역순 도착 | 전송 실패 | 누락률 | 중복률 | 순서 오류율 | 오탐 | Precision | Recall | 트립 완전 일치율 |");
        log.info("| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                label, reordered, failed,
                percent(result.missingRate()), percent(result.duplicateRate()), percent(result.outOfOrderRate()),
                result.unexpected(), percent(result.precision()), percent(result.recall()),
                percent(result.tripExactMatchRate()));
    }

    private long awaitPollMillis(ApplicationArguments args) {
        return Long.parseLong(option(args, "await-poll", String.valueOf(DEFAULT_AWAIT_POLL_MILLIS)));
    }
}