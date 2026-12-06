package com.fms.v2.domain.detection.repository;

import com.fms.v2.domain.detection.entity.TripEventRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.util.List;

public interface TripEventRecordRepository extends JpaRepository<TripEventRecord, Long> {

    // id 순서 = 탐지 순서
    List<TripEventRecord> findAllByOrderByIdAsc();

    @Modifying
    @Query(value = "TRUNCATE TABLE trip_event RESTART IDENTITY", nativeQuery = true)
    void truncate();
}