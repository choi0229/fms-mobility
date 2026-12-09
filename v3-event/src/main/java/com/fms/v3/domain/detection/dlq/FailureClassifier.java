package com.fms.v3.domain.detection.dlq;

import org.hibernate.exception.JDBCConnectionException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;

import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransientConnectionException;

/**
 * 실패가 묶음 탓인지 인프라 탓인지 가른다.
 * 인프라 탓(DB·연결 장애)은 어느 묶음을 보내도 실패하므로 DLQ로 보내지 않고 파티션째 재시도한다.
 * 최상위 타입만 보면 놓친다: PostgreSQL 연결 종료(57P01)는 Hibernate가 일반 JDBC 예외로 감싸 JpaSystemException으로 올라온다.
 * 그래서 원인 체인을 따라 내려가며 SQLState까지 본다.
 * 롤백까지 실패하면 Spring은 원래 예외 대신 롤백 예외를 던진다(TransactionInterceptor "overridden by rollback exception"). 그래서 트랜잭션 예외도 인프라로 본다.
 */
public final class FailureClassifier {

    private static final int MAX_DEPTH = 16;

    private FailureClassifier() {
    }

    public static boolean isInfrastructure(Throwable e) {
        Throwable t = e;
        for (int depth = 0; t != null && depth < MAX_DEPTH; depth++, t = t.getCause()) {
            if (t instanceof TransientDataAccessException          // 락 타임아웃 등 일시 장애
                    || t instanceof DataAccessResourceFailureException // 커넥션 실패
                    || t instanceof org.springframework.transaction.TransactionException // 트랜잭션 시작·커밋·롤백 실패 (CannotCreateTransactionException 포함)
                    || t instanceof org.hibernate.TransactionException                   // 롤백 실패: 연결이 이미 끊겼다. Spring이 원래 예외 대신 이걸 던진다
                    || t instanceof RecoverableDataAccessException
                    || t instanceof JDBCConnectionException
                    || t instanceof SQLTransientConnectionException
                    || t instanceof SQLNonTransientConnectionException) {
                return true;
            }
            if (t instanceof SQLException sql && isConnectionState(sql.getSQLState())) {
                return true;
            }
        }
        return false;
    }

    // 08xxx: 연결 예외(I/O 오류 08006 포함), 57Pxx: 관리자 종료(57P01)·크래시 종료(57P02)·기동 중(57P03)
    private static boolean isConnectionState(String state) {
        return state != null && (state.startsWith("08") || state.startsWith("57P"));
    }
}
