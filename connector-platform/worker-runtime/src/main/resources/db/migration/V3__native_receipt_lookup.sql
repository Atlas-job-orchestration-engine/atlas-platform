CREATE INDEX native_receipt_lookup_idx ON attempt_intent (native_id)
    WHERE native_identity_json IS NOT NULL;
