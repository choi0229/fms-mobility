package com.fms.simulator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 골든 데이터셋 생성 + 재생기. 웹 서버는 띄우지 않는다(application.yml).
 *
 * TODO: 실행 인자로 모드를 나눈다.
 *   --mode=generate --vehicles=10 --seed=42 --out=data/golden
 *   --mode=replay   --in=data/golden --target=v1 --speed=10 --chaos=off
 */
@SpringBootApplication
public class SimulatorApplication {

    public static void main(String[] args) {
        SpringApplication.run(SimulatorApplication.class, args);
    }
}
