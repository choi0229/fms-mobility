-- 처리에 계속 실패한 차량. 보류 중인 차량의 묶음은 탐지하지 않고 DLQ로 보낸다
CREATE TABLE IF NOT EXISTS vehicle_hold (
                                            vehicle_id  VARCHAR(64)   PRIMARY KEY,
    chunk_seq   BIGINT        NULL,       -- 처음 실패한 묶음 번호 (역직렬화 실패면 NULL)
    reason      VARCHAR(512)  NOT NULL,
    held_at     TIMESTAMPTZ   NOT NULL
    );