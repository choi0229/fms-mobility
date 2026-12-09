package com.fms.v3.domain.detection.dlq;

import com.fms.v3.domain.detection.repository.VehicleHoldRecordRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 차량 보류 여부. DB(vehicle_hold)가 기준이고, 처음 보는 차량만 DB에서 읽어 메모리에 둔다.
 * 같은 차량은 한 파티션 = 한 스레드에서만 다뤄지므로 차량 단위 경합은 없다.
 */
@Component
@RequiredArgsConstructor
public class VehicleHoldRegistry {

    private final VehicleHoldRecordRepository repository;
    private final Map<String, Boolean> cache = new ConcurrentHashMap<>();

    public boolean isHeld(String vehicleId) {
        Boolean held = cache.get(vehicleId);
        if (held == null) {
            held = repository.existsById(vehicleId);
            cache.put(vehicleId, held);
        }
        return held;
    }

    // DB 저장이 커밋된 뒤에 부른다
    public void markHeld(String vehicleId) {
        cache.put(vehicleId, true);
    }

    // 리셋·리밸런스: 다른 인스턴스가 보류했을 수 있으니 다시 읽게 한다
    public void clear() {
        cache.clear();
    }
}
