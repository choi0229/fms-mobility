package com.fms.v3;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** v3: Kafka(key = vehicleId) + MongoDB TTL + Check-In/Check-Out (아직 비어 있음) */
@SpringBootApplication
public class V3EventApplication {

    public static void main(String[] args) {
        SpringApplication.run(V3EventApplication.class, args);
    }
}
