CREATE TABLE supply_suppliers (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    name TEXT NOT NULL CHECK (name <> ''),
    owner_id TEXT NOT NULL CHECK (owner_id <> ''),
    enabled BOOLEAN NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0)
);

CREATE TABLE supply_platforms (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    supplier_id TEXT NOT NULL REFERENCES supply_suppliers(id),
    enabled BOOLEAN NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0)
);

CREATE TABLE supply_channel_limits (
    channel TEXT PRIMARY KEY REFERENCES channel_registry(id),
    platform_id TEXT NOT NULL REFERENCES supply_platforms(id),
    enabled BOOLEAN NOT NULL,
    physical BIGINT CHECK (physical >= 0),
    committed BIGINT CHECK (committed >= 0),
    quota BIGINT CHECK (quota >= 0),
    healthy_until_ms BIGINT CHECK (healthy_until_ms >= 0),
    account_digest BYTEA NOT NULL CHECK (octet_length(account_digest) = 32),
    revision BIGINT NOT NULL CHECK (revision > 0)
);

CREATE TABLE supply_reservations (
    channel TEXT NOT NULL REFERENCES supply_channel_limits(channel),
    account_digest BYTEA NOT NULL CHECK (octet_length(account_digest) = 32),
    customer TEXT NOT NULL CHECK (customer <> ''),
    request TEXT NOT NULL CHECK (request <> ''),
    units BIGINT NOT NULL CHECK (units > 0),
    expires_ms BIGINT NOT NULL CHECK (expires_ms > 0),
    state TEXT NOT NULL CHECK (state IN ('pending', 'running', 'expired', 'released', 'settled')),
    consumed BIGINT CHECK (consumed BETWEEN 0 AND units),
    PRIMARY KEY(channel, customer, request),
    CHECK ((state = 'settled') = (consumed IS NOT NULL))
);
CREATE INDEX supply_pending_expiry ON supply_reservations(channel, expires_ms)
    WHERE state = 'pending';
