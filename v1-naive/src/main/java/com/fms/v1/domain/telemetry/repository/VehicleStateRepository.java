package com.fms.v1.domain.telemetry.repository;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fms.common.detect.VehicleSnapshot;
import com.fms.support.global.exception.DomainException;
import com.fms.support.global.exception.DomainExceptionCode;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.Set;

// 차량별 직전 상태. 키: v1:state:{vehicleId}, 값: VehicleSnapshot JSON
@Repository
@RequiredArgsConstructor
public class VehicleStateRepository {

    static final String KEY_PREFIX = "v1:state:";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public Optional<VehicleSnapshot> find(String vehicleId) {
        String json = redisTemplate.opsForValue().get(KEY_PREFIX + vehicleId);
        if (json == null) {
            return Optional.empty();
        }
        try{
            return Optional.of(objectMapper.readValue(json, VehicleSnapshot.class));
        } catch (JsonProcessingException e) {
            throw new DomainException(DomainExceptionCode.JSON_PROCESSING_ERROR);
        }
    }

    public void save(VehicleSnapshot snapshot) {
        try{
            redisTemplate.opsForValue().set(KEY_PREFIX + snapshot.vehicleId(), objectMapper.writeValueAsString(snapshot));
        } catch (JsonProcessingException e) {
            throw new DomainException(DomainExceptionCode.JSON_PROCESSING_ERROR);
        }
    }

    /**
     * 모든 차량 상태 삭제 (실험 초기화용).
     * KEYS는 Redis를 막으므로 운영에서는 SCAN을 써야 한다. 실험 데이터는 수십 개라 그대로 쓴다.
     */
    public void deleteAll() {
        Set<String> keys = redisTemplate.keys(KEY_PREFIX + "*");
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }
    }
}
