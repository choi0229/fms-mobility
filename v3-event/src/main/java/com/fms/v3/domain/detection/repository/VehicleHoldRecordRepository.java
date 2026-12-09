package com.fms.v3.domain.detection.repository;

import com.fms.v3.domain.detection.entity.VehicleHoldRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface VehicleHoldRecordRepository extends JpaRepository<VehicleHoldRecord, String> {

    @Modifying
    @Query(value = "TRUNCATE TABLE vehicle_hold", nativeQuery = true)
    void truncate();
}
