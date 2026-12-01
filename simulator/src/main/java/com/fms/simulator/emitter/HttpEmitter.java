package com.fms.simulator.emitter;

import com.fms.common.telemetry.TelemetryChunk;
import org.springframework.web.client.RestClient;

public class HttpEmitter implements Emitter {

    private final RestClient restClient;
    private final String targetUrl;

    public HttpEmitter(RestClient restClient, String targetUrl) {
        this.restClient = restClient;
        this.targetUrl = targetUrl;
    }

    @Override
    public void emit(TelemetryChunk chunk) {
        restClient.post()
                .uri(targetUrl)
                .body(chunk)
                .retrieve()
                .toBodilessEntity();
    }
}
