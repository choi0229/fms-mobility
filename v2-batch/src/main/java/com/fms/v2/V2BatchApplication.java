package com.fms.v2;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** v2: RDB 적재 + 스케줄러 배치 + 차량별 분산락 (아직 비어 있음) */
@SpringBootApplication
public class V2BatchApplication {

    public static void main(String[] args) {
        SpringApplication.run(V2BatchApplication.class, args);
    }
}
