package com.fms.v1;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** v1: 수신하는 즉시 탐지하고 발행한다. 순서 제어가 없다는 것이 이 버전의 요점이다. */
@SpringBootApplication(scanBasePackages = "com.fms")
public class V1NaiveApplication {

    public static void main(String[] args) {
        SpringApplication.run(V1NaiveApplication.class, args);
    }
}
