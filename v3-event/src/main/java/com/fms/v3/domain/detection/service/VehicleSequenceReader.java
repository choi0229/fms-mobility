package com.fms.v3.domain.detection.service;

import com.fms.common.detect.VehicleSnapshot;
import com.fms.v3.domain.detection.repository.VehicleStateRecordRepository;
import com.fms.v3.global.util.JsonConverter;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * 차량별 "다음에 처리할 묶음 번호"를 DB의 마지막 상태에서 읽는다.
 * 순서 전략이 파티션을 맡은 뒤 그 차량을 처음 볼 때 한 번만 부른다. 이후는 메모리에서 따라간다.
 */
@Component
@RequiredArgsConstructor
public class VehicleSequenceReader {

    // 단말기의 묶음 번호는 0부터 빈틈없이 증가한다고 가정한다. (골든 데이터 규칙)
    public static final long FIRST_SEQ = 0;

    private final VehicleStateRecordRepository stateRepository;
    private final JsonConverter json;

    @Transactional(readOnly = true)
    public long nextSeq(String vehicleId) {
        return stateRepository.findById(vehicleId)
                .map(record -> json.read(record.getSnapshot(), VehicleSnapshot.class).lastChunkSeq() + 1)
                .orElse(FIRST_SEQ);
    }
}
