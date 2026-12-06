package com.fms.v2.domain.detection.repository;

import com.fms.v2.domain.detection.entity.VehicleStateRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface VehicleStateRecordRepository extends JpaRepository<VehicleStateRecord, String> {

    @Modifying
    @Query(value = "TRUNCATE TABLE vehicle_state", nativeQuery = true)
    void truncate();
}