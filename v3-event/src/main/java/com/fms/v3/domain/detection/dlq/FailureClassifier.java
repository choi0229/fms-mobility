package com.fms.v3.domain.detection.dlq;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;

/**
 * 실패가 묶음 탓인지 인프라 탓인지 가른다.
 * 인프라 탓(DB·연결 장애)은 어느 묶음을 보내도 실패하므로 DLQ로 보내지 않고 파티션째 재시도한다.
 */
public final class FailureClassifier {

    private FailureClassifier() {
    }

    public static boolean isInfrastructure(Throwable e) {
        return e instanceof TransientDataAccessException          // 락 타임아웃 등 일시 장애
                || e instanceof DataAccessResourceFailureException // 커넥션 실패
                || e instanceof CannotCreateTransactionException   // 트랜잭션 시작 실패 (DB 다운)
                || e instanceof RecoverableDataAccessException;
    }
}
