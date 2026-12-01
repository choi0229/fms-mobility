package com.fms.viewer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** viewer: 프론트엔드용 SSE + 최신 위치 스냅샷 + 트립 비교 API (아직 비어 있음) */
@SpringBootApplication
public class ViewerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ViewerApplication.class, args);
    }
}
