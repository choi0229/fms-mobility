package com.fms.v3;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

// v3: Kafka(key = vehicleId) 이벤트 처리. v3-A는 파티션 순서대로 즉시 처리한다.
@SpringBootApplication(scanBasePackages = "com.fms")
public class V3EventApplication {

    public static void main(String[] args) {
        SpringApplication.run(V3EventApplication.class, args);
    }
}
