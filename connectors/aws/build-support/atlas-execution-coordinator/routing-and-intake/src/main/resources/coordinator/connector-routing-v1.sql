CREATE TABLE atlas_connector_attempt (
    tenant_id text NOT NULL,
    job_run_id text NOT NULL,
    attempt_id text NOT NULL,
    idempotency_key text NOT NULL,
    request_json text NOT NULL,
    route_json text NOT NULL,
    target_json text,
    native_identity_json text,
    last_sequence bigint NOT NULL DEFAULT 0,
    terminal boolean NOT NULL DEFAULT false,
    PRIMARY KEY (tenant_id, job_run_id, attempt_id),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE atlas_connector_current_attempt (
    tenant_id text NOT NULL,
    job_run_id text NOT NULL,
    attempt_id text,
    PRIMARY KEY (tenant_id, job_run_id),
    FOREIGN KEY (tenant_id, job_run_id, attempt_id)
      REFERENCES atlas_connector_attempt (tenant_id, job_run_id, attempt_id)
);

CREATE TABLE atlas_connector_command_outbox (
    tenant_id text NOT NULL,
    event_id text NOT NULL,
    topic text NOT NULL,
    partition_key text NOT NULL,
    payload text NOT NULL,
    fingerprint text NOT NULL,
    published_at timestamptz,
    PRIMARY KEY (tenant_id, event_id)
);
CREATE INDEX atlas_connector_pending_commands
    ON atlas_connector_command_outbox (tenant_id, event_id) WHERE published_at IS NULL;

CREATE TABLE atlas_connector_observation_inbox (
    tenant_id text NOT NULL,
    event_id text NOT NULL,
    job_run_id text NOT NULL,
    attempt_id text NOT NULL,
    sequence bigint NOT NULL,
    fingerprint text NOT NULL,
    PRIMARY KEY (tenant_id, event_id),
    UNIQUE (tenant_id, job_run_id, attempt_id, sequence)
);

CREATE TABLE atlas_connector_observation_quarantine (
    source text NOT NULL,
    fingerprint text NOT NULL,
    reason text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, fingerprint)
);
