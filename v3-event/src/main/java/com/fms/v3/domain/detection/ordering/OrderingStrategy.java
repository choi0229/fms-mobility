package com.fms.v3.domain.detection.ordering;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import org.apache.kafka.common.TopicPartition;

import java.util.Collection;

/**
 * 도착한 청크를 언제, 어떤 순서로 처리할지 정한다.
 * 모든 메서드는 컨슈머 스레드에서 호출된다. 한 파티션은 한 스레드만 호출하므로 파티션 단위 상태는 동기화가 필요 없다.
 * 처리를 마친 청크는 OffsetTracker에 완료로 표시해야 한다.
 */
public interface OrderingStrategy {

    void onChunk(TelemetryChunk chunk, ChunkMeta meta);

    // 새 레코드가 한동안 없을 때. 버퍼에 남은 청크를 내보낼 기회
    default void onIdle(Collection<TopicPartition> assigned){
    }

    // 파티션 반납·유실·새 할당. 버퍼에 있던 청크는 커밋 전이라 커밋 위치부터 다시 읽힌다
    default void onPartitionsReset(Collection<TopicPartition> partitions){
    }

    // 버퍼에서 기다리는 청크 수 (관찰용)
    default int buffered() {
        return 0;
    }

    // 리밸런스가 끝난 뒤 계속 맡는 파티션. 리밸런스 동안 처리하지 못한 시간을 기다린 시간에서 뺀다 (cooperative)
    default void onRebalanceCompleted(Collection<TopicPartition> retained) {
    }
}
