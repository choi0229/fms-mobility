package com.fms.v2;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

// v2: 수신한 묶음을 RDB에 쌓고, 스케줄러가 발생 시각 순서대로 처리한다.
@SpringBootApplication(scanBasePackages = "com.fms")
public class V2BatchApplication {

    public static void main(String[] args) {
        SpringApplication.run(V2BatchApplication.class, args);
    }
}
