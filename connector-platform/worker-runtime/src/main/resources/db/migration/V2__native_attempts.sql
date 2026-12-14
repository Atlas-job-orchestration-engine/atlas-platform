ALTER TABLE attempt_intent
    ADD COLUMN target_json text,
    ADD COLUMN correlation_token uuid UNIQUE,
    ADD COLUMN native_identity_json text,
    ADD COLUMN created_at timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN dispatched_at timestamptz,
    ADD COLUMN last_evidence_at timestamptz;

ALTER TABLE control_inbox
    ADD COLUMN received_at timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN processed_at timestamptz,
    ADD COLUMN idempotency_key text;

CREATE INDEX native_attempt_reconcile_idx ON attempt_intent (available_at, id)
    WHERE target_json IS NOT NULL AND state IN ('UNKNOWN', 'SUBMITTED', 'RUNNING');

CREATE TABLE native_event_inbox (
    attempt_id bigint NOT NULL REFERENCES attempt_intent (id),
    source text NOT NULL,
    event_id text NOT NULL,
    fingerprint text NOT NULL,
    payload text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz,
    PRIMARY KEY (attempt_id, source, event_id)
);
CREATE INDEX native_event_pending_idx ON native_event_inbox (attempt_id, received_at)
    WHERE processed_at IS NULL;

CREATE TABLE native_event_quarantine (
    source text NOT NULL,
    fingerprint text NOT NULL,
    reason text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, fingerprint)
);

ALTER TABLE observation_outbox ADD COLUMN created_at timestamptz NOT NULL DEFAULT now();

CREATE TABLE native_target_version (
    tenant_id text NOT NULL,
    target_ref text NOT NULL,
    target_version integer NOT NULL,
    fingerprint text NOT NULL,
    PRIMARY KEY (tenant_id, target_ref, target_version)
);
