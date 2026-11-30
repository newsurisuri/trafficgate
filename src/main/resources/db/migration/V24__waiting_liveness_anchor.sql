-- 기존 대기자의 실제 등록 시점은 추정하지 않는다.
ALTER TABLE queue_entry
    ADD COLUMN waiting_liveness_anchor_at timestamptz;
