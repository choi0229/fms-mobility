package com.fms.v1.store;

import com.fms.common.trip.TripEvent;

import java.util.List;

/**
 * 발행된 이벤트 저장소. 실험 후 SequenceVerifier에 actual로 넘길 수 있게 조회도 지원한다.
 * TODO: 1차는 Redis List(차량별 키)로 충분하다.
 */
public interface EventStore {

    void append(List<TripEvent> events);

    List<TripEvent> findAll();
}
