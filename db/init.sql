-- Schema for log pipeline PostgreSQL storage

CREATE TABLE IF NOT EXISTS logs (
    id              BIGSERIAL PRIMARY KEY,
    timestamp       TIMESTAMPTZ NOT NULL,
    level           VARCHAR(20) NOT NULL,
    service         VARCHAR(255) NOT NULL,
    message         TEXT NOT NULL,
    trace_id        VARCHAR(64),
    span_id         VARCHAR(64),
    metadata        JSONB DEFAULT '{}',
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_logs_timestamp ON logs (timestamp);
CREATE INDEX idx_logs_level ON logs (level);
CREATE INDEX idx_logs_service ON logs (service);
CREATE INDEX idx_logs_trace_id ON logs (trace_id);

CREATE TABLE IF NOT EXISTS log_aggregations (
    id              BIGSERIAL PRIMARY KEY,
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    window_size     VARCHAR(10) NOT NULL,
    service         VARCHAR(255) NOT NULL,
    level           VARCHAR(20) NOT NULL,
    count           INTEGER NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_log_aggregations_window_start ON log_aggregations (window_start);
CREATE INDEX idx_log_aggregations_window_end ON log_aggregations (window_end);
CREATE INDEX idx_log_aggregations_service ON log_aggregations (service);
CREATE INDEX idx_log_aggregations_level ON log_aggregations (level);
CREATE INDEX idx_log_aggregations_window_size ON log_aggregations (window_size);

CREATE TABLE IF NOT EXISTS trace_spans (
    id              BIGSERIAL PRIMARY KEY,
    trace_id        VARCHAR(64) NOT NULL,
    span_id         VARCHAR(64) NOT NULL,
    parent_span_id  VARCHAR(64),
    service         VARCHAR(255) NOT NULL,
    operation       VARCHAR(255) NOT NULL,
    start_time      TIMESTAMPTZ NOT NULL,
    end_time        TIMESTAMPTZ,
    duration_ms     DOUBLE PRECISION,
    status          VARCHAR(20) NOT NULL DEFAULT 'OK',
    attributes      JSONB DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_trace_spans_trace_id ON trace_spans (trace_id);
CREATE INDEX idx_trace_spans_span_id ON trace_spans (span_id);
CREATE INDEX idx_trace_spans_parent_span_id ON trace_spans (parent_span_id);
CREATE INDEX idx_trace_spans_service ON trace_spans (service);
CREATE INDEX idx_trace_spans_operation ON trace_spans (operation);
CREATE INDEX idx_trace_spans_start_time ON trace_spans (start_time);
CREATE INDEX idx_trace_spans_status ON trace_spans (status);
