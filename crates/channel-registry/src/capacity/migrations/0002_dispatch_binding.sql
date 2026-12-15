ALTER TABLE supply_reservations
    ADD COLUMN dispatch_trace UUID,
    ADD COLUMN hold_digest BYTEA,
    ADD CONSTRAINT supply_dispatch_trace_unique UNIQUE (dispatch_trace),
    ADD CONSTRAINT supply_dispatch_binding_valid CHECK (
        (dispatch_trace IS NULL AND hold_digest IS NULL)
        OR (dispatch_trace IS NOT NULL AND hold_digest IS NOT NULL
            AND octet_length(hold_digest) = 32 AND units = 1
            AND state IN ('running', 'settled'))
    );
