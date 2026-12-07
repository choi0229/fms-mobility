DROP INDEX IF EXISTS idx_chunk_log_vehicle_seq;
ALTER TABLE chunk_log ADD CONSTRAINT uk_chunk_log_vehicle_seq UNIQUE (vehicle_id, chunk_seq);
ALTER TABLE vehicle_state ADD COLUMN version BIGINT NOT NULL DEFAULT 0;