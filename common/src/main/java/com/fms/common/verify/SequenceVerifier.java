package com.fms.common.verify;

import com.fms.common.trip.TripEvent;
import com.fms.common.trip.TripEventType;

import java.time.Instant;
import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * 모든 실험의 공통 채점기. 정답(expected)과 파이프라인 결과(actual)를 차량별로 비교한다.
 *
 * 채점 기준
 *   - 같은 이벤트 = TripEvent의 모든 필드(차량, 종류, 주차장 ID, 발생 시각)가 같음
 *   - missing    : 정답 개수 - 결과 개수 (0 미만은 0)
 *   - duplicated : 결과 개수 - 정답 개수 (0 미만은 0)
 *   - unexpected : 정답에 없는 이벤트 개수
 *   - outOfOrder : 정답에 있는 이벤트만, 처음 나온 것만 골라 정답 순서 위치를 나열했을 때
 *                  가장 긴 증가 부분 수열(LIS)에 들지 못한 개수 = 순서를 맞추려면 옮겨야 하는 최소 개수
 *   - 트립 완전 일치 : 정답 트립 구간(시작~종료 시각)의 탐지 결과가 누락·중복·오탐·순서 오류 없이 정답 트립과 같음
 *
 * 전제: 정답(expected)은 차량별로 발생 시각 순서대로 저장되어 있다.
 */
public class SequenceVerifier {

    public VerificationResult verify(List<TripEvent> expected, List<TripEvent> actual) {
        Map<String, List<TripEvent>> expectedByVehicle = groupByVehicle(expected);
        Map<String, List<TripEvent>> actualByVehicle = groupByVehicle(actual);

        Set<String> vehicleIds = new HashSet<>(expectedByVehicle.keySet());
        vehicleIds.addAll(actualByVehicle.keySet());

        VerificationResult total = VerificationResult.empty();
        for (String vehicleId : vehicleIds) {
            total = total.plus(verifyVehicle(
                    expectedByVehicle.getOrDefault(vehicleId, List.of()),
                    actualByVehicle.getOrDefault(vehicleId, List.of())
            ));
        }
        return total;
    }

    private VerificationResult verifyVehicle(List<TripEvent> expected, List<TripEvent> actual) {
        Map<TripEvent, Long> expectedCounts = countOf(expected);
        Map<TripEvent, Long> actualCounts = countOf(actual);

        int missing = 0;
        int duplicated = 0;
        for(Map.Entry<TripEvent, Long> entry : expectedCounts.entrySet()) {
            long exp = entry.getValue();
            long act = actualCounts.getOrDefault(entry.getKey(), 0L);
            missing += (int) Math.max(0, exp - act);
            duplicated += (int) Math.max(0, act - exp);
        }

        int unexpected = 0;
        for (Map.Entry<TripEvent, Long> entry : actualCounts.entrySet()) {
            if(!expectedCounts.containsKey(entry.getKey())) {
                unexpected += entry.getValue().intValue();
            }
        }

        int outOfOrder = countOutOfOrder(expected, actual);

        List<List<TripEvent>> trips = splitIntoTrips(expected);
        int perfectTrips = 0;
        for (List<TripEvent> trip : trips) {
            if (isPerfectTrip(trip, actual)) {
                perfectTrips++;
            }
        }

        return new VerificationResult(expected.size(), actual.size(), missing, duplicated, outOfOrder, unexpected, trips.size(), perfectTrips);
    }

    // 정답을 TRIP_START부터 TRIP_END까지 잘라 트립 목록을 만든다. 끝나지 않은 마지막 트립도 포함한다.
    private List<List<TripEvent>> splitIntoTrips(List<TripEvent> expected) {
        List<List<TripEvent>> trips = new ArrayList<>();
        List<TripEvent> current = null;
        for(TripEvent event : expected) {
            if(event.type() == TripEventType.TRIP_START) {
                current = new ArrayList<>();
                trips.add(current);
            }
            if(current != null) {
                current.add(event);
            }
            if(event.type() == TripEventType.TRIP_END){
                current = null;
            }
        }
        return trips;
    }

    // 트립 구간(시작 ~ 종료 시각)에 나온 탐지 결과가 정답 트립과 순서까지 정확히 같은가
    private boolean isPerfectTrip(List<TripEvent> trip, List<TripEvent> actual) {
        Instant from = trip.get(0).occurredAt();
        TripEvent last = trip.get(trip.size()-1);
        Instant to = last.type() == TripEventType.TRIP_END ? last.occurredAt() : Instant.MAX;

        List<TripEvent> actualInTrip = actual.stream()
                .filter(e -> !e.occurredAt().isBefore(from) && !e.occurredAt().isAfter(to))
                .toList();
        return actualInTrip.equals(trip);
    }

    private int countOutOfOrder(List<TripEvent> expected, List<TripEvent> actual) {
        Map<TripEvent, Integer> expectedIndex = new HashMap<>();
        for (int i = 0; i < expected.size(); i++) {
            expectedIndex.putIfAbsent(expected.get(i), i);
        }

        // 정답에 있는 이벤트만, 처음 나온것만 (중복, 오탑은 이미 다른 항목에서 셋다)
        Set<TripEvent> seen = new HashSet<>();
        List<Integer> positions = new ArrayList<>();
        for (TripEvent event : actual) {
            Integer index = expectedIndex.get(event);
            if(index != null && seen.add(event)) {
                positions.add(index);
            }
        }

        return positions.size() - longestIncreasingSubsequence(positions);
    }

    // O(n log n): tails[k] = 길이 k+1인 증가 수열의 가장 작은 끝값
    private int longestIncreasingSubsequence(List<Integer> values) {
        List<Integer> tails = new ArrayList<>();
        for (int value : values) {
            int lo = 0;
            int hi = tails.size();
            while(lo < hi) {
                int mid = (lo + hi) >>> 1;
                if(tails.get(mid) < value) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            if(lo == tails.size()) {
                tails.add(value);
            } else {
                tails.set(lo, value);
            }
        }
        return tails.size();
    }

    private Map<String, List<TripEvent>> groupByVehicle(List<TripEvent> events) {
        return events.stream()
                .collect(Collectors.groupingBy(TripEvent::vehicleId, LinkedHashMap::new, Collectors.toList()));
    }

    private Map<TripEvent, Long> countOf(List<TripEvent> events) {
        return events.stream()
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
    }
}
