package com.fms.v1.domain.telemetry.repository;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fms.common.trip.TripEvent;
import com.fms.support.global.exception.DomainException;
import com.fms.support.global.exception.DomainExceptionCode;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Set;

// 탐지된 이벤트 목록. 키: v1:events (발행 순서대로 오른쪽에 추가)
@Repository
@RequiredArgsConstructor
public class TripEventRepository {

    static final String EVENTS_KEY = "v1:events";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public void appendAll(List<TripEvent> events) {
        if (events.isEmpty()) {
            return;
        }
        List<String> jsons = events.stream().map(this::write).toList();
        redisTemplate.opsForList().rightPushAll(EVENTS_KEY, jsons);
    }

    public List<TripEvent> findAll() {
        List<String> jsons = redisTemplate.opsForList().range(EVENTS_KEY, 0, -1);
        if (jsons == null) {
            return List.of();
        }
        return jsons.stream().map(this::read).toList();
    }

    // 실험 사이 초기화용. KEYS는 Redis를 막으므로 운영 환경에서는 SCAN을 써야 한다.
    public void deleteAllV1Keys() {
        Set<String> keys = redisTemplate.keys("v1:*");
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }
    }

    private String write(TripEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new DomainException(DomainExceptionCode.JSON_PROCESSING_ERROR);
        }
    }

    private TripEvent read(String json) {
        try {
            return objectMapper.readValue(json, TripEvent.class);
        } catch (JsonProcessingException e) {
            throw new DomainException(DomainExceptionCode.JSON_PROCESSING_ERROR);
        }
    }
}
