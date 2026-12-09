package com.fms.v3.domain.detection.dlq;

import org.junit.jupiter.api.Test;
import org.springframework.orm.jpa.JpaSystemException;
import org.springframework.transaction.TransactionSystemException;

import java.sql.SQLException;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class FailureClassifierTest {

    @Test
    void 원인_체인_안의_SQLState_57P01은_인프라다() {
        // PostgreSQL 관리자 종료: Hibernate가 일반 JDBC 예외로 감싸 JpaSystemException으로 올라온다
        RuntimeException e = new JpaSystemException(new RuntimeException(new SQLException("x", "57P01")));

        assertThat(FailureClassifier.isInfrastructure(e)).isTrue();
    }

    @Test
    void SQLState_08006은_인프라다() {
        assertThat(FailureClassifier.isInfrastructure(new RuntimeException(new SQLException("io", "08006")))).isTrue();
    }

    @Test
    void SQLState_23505_unique_위반은_인프라가_아니다() {
        assertThat(FailureClassifier.isInfrastructure(new RuntimeException(new SQLException("dup", "23505")))).isFalse();
    }

    @Test
    void 원인_없는_IllegalStateException은_인프라가_아니다() {
        assertThat(FailureClassifier.isInfrastructure(new IllegalStateException("bad chunk"))).isFalse();
    }

    @Test
    void SQLState_없는_롤백_실패도_트랜잭션_예외라서_인프라다() {
        // 롤백까지 실패하면 Spring은 원래 예외 대신 롤백 예외를 던진다. 원인 SQLException에는 SQLState가 없다
        RuntimeException e = new JpaSystemException(
                new org.hibernate.TransactionException("Unable to rollback", new SQLException("closed", (String) null)));

        assertThat(FailureClassifier.isInfrastructure(e)).isTrue();
    }

    @Test
    void TransactionSystemException은_인프라다() {
        assertThat(FailureClassifier.isInfrastructure(new TransactionSystemException("Could not roll back"))).isTrue();
    }

    @Test
    void 자기_자신을_원인으로_돌려주는_예외도_끝난다() {
        RuntimeException self = new RuntimeException("self") {
            @Override
            public synchronized Throwable getCause() {
                return this;
            }
        };

        boolean result = assertTimeoutPreemptively(Duration.ofSeconds(1), () -> FailureClassifier.isInfrastructure(self));

        assertThat(result).isFalse();
    }

    @Test
    void 서로를_원인으로_가진_예외도_끝난다() {
        RuntimeException a = new RuntimeException("a");
        RuntimeException b = new RuntimeException("b");
        a.initCause(b);
        b.initCause(a);

        boolean result = assertTimeoutPreemptively(Duration.ofSeconds(1), () -> FailureClassifier.isInfrastructure(a));

        assertThat(result).isFalse();
    }

    @Test
    void 깊이_제한_안쪽의_SQLState만_본다() {
        // 최상위를 깊이 0으로 센다. 깊이 15까지 보고 16부터는 보지 않는다 (MAX_DEPTH = 16)
        assertThat(FailureClassifier.isInfrastructure(wrap(new SQLException("io", "08006"), 15))).isTrue();
        assertThat(FailureClassifier.isInfrastructure(wrap(new SQLException("io", "08006"), 16))).isFalse();
    }

    // cause를 depth겹 감싼다 → cause는 깊이 depth에 놓인다
    private static Throwable wrap(Throwable cause, int depth) {
        Throwable t = cause;
        for (int i = 0; i < depth; i++) {
            t = new RuntimeException("wrap " + i, t);
        }
        return t;
    }
}
