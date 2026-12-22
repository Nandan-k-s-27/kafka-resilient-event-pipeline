-- PostgreSQL 16 schema for resilient Kafka event pipeline
-- Kept structurally aligned with SqliteMergeSink in src/pipeline/sink.py

CREATE TABLE IF NOT EXISTS processed_events (
    event_id            VARCHAR(128) PRIMARY KEY,
    event_type          VARCHAR(64)  NOT NULL,
    order_id            VARCHAR(128) NOT NULL,
    customer_id         VARCHAR(128) NOT NULL,
    amount_cents        BIGINT       NOT NULL,
    currency            VARCHAR(8)   NOT NULL,
    event_ts            TIMESTAMPTZ  NOT NULL,
    produced_at         TIMESTAMPTZ  NOT NULL,
    committed_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    partition_id        INTEGER      NOT NULL,
    kafka_offset        BIGINT       NOT NULL,
    schema_version      INTEGER      NOT NULL DEFAULT 1,
    payment_method      VARCHAR(64)  NULL,
    region              VARCHAR(32)  NOT NULL DEFAULT 'ap-south-1',
    is_late_within_wm   BOOLEAN      NOT NULL DEFAULT FALSE,
    update_count        INTEGER      NOT NULL DEFAULT 1,
    duplicate_count     INTEGER      NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_processed_events_event_ts ON processed_events (event_ts);
CREATE INDEX IF NOT EXISTS idx_processed_events_committed_at ON processed_events (committed_at);
CREATE INDEX IF NOT EXISTS idx_processed_events_order_id ON processed_events (order_id);

CREATE TABLE IF NOT EXISTS late_events_quarantine (
    event_id            VARCHAR(128) PRIMARY KEY,
    event_type          VARCHAR(64)  NOT NULL,
    order_id            VARCHAR(128) NOT NULL,
    customer_id         VARCHAR(128) NOT NULL,
    amount_cents        BIGINT       NOT NULL,
    currency            VARCHAR(8)   NOT NULL,
    event_ts            TIMESTAMPTZ  NOT NULL,
    produced_at         TIMESTAMPTZ  NOT NULL,
    watermark_ts        TIMESTAMPTZ  NOT NULL,
    lateness_seconds    DOUBLE PRECISION NOT NULL,
    partition_id        INTEGER      NOT NULL,
    kafka_offset        BIGINT       NOT NULL,
    schema_version      INTEGER      NOT NULL DEFAULT 1,
    payment_method      VARCHAR(64)  NULL,
    region              VARCHAR(32)  NOT NULL DEFAULT 'ap-south-1',
    quarantined_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_late_quarantine_event_ts ON late_events_quarantine (event_ts);

CREATE TABLE IF NOT EXISTS consumer_watermarks (
    group_id            VARCHAR(128) NOT NULL,
    topic               VARCHAR(128) NOT NULL,
    partition_id        INTEGER      NOT NULL,
    max_event_ts        TIMESTAMPTZ  NOT NULL,
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (group_id, topic, partition_id)
);

CREATE TABLE IF NOT EXISTS dlq_replay_audit (
    dlq_id              VARCHAR(192) PRIMARY KEY,
    original_topic      VARCHAR(128) NOT NULL,
    original_partition  INTEGER      NOT NULL,
    original_offset     BIGINT       NOT NULL,
    error_code          VARCHAR(64)  NOT NULL,
    error_message       TEXT         NOT NULL,
    target_event_id     VARCHAR(128) NULL,
    replayed_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    replay_status       VARCHAR(32)  NOT NULL,
    replay_attempts     INTEGER      NOT NULL DEFAULT 1
);

-- Production PostgreSQL 16 batched MERGE pattern executed by PostgresMergeSink.commit_batch:
--   1. Stage deduplicated batch rows in ON COMMIT DELETE ROWS temp table `tmp_processed_stage`
--   2. Identify new vs strictly-newer vs duplicate PKs via PK index lookup (no full table scan!)
--   3. Execute single set-based MERGE INTO processed_events AS tgt USING tmp_processed_stage AS src
--      - WHEN MATCHED AND src.event_ts > tgt.event_ts -> update ALL mutable columns & update_count + 1
--      - WHEN MATCHED AND src.event_ts <= tgt.event_ts -> keep payload & committed_at intact, bump duplicate_count
--      - WHEN NOT MATCHED -> INSERT
--   4. Insert late_events_quarantine (ON CONFLICT DO NOTHING) & monotonic consumer_watermarks in SAME transaction!
