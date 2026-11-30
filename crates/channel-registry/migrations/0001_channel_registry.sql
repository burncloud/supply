CREATE TABLE channel_registry (
    id TEXT NOT NULL,
    kind TEXT NOT NULL,
    account TEXT NOT NULL,
    key_ref TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    CONSTRAINT channel_registry_pkey PRIMARY KEY (id),
    CONSTRAINT channel_registry_kind_check CHECK (kind IN ('qiniu')),
    CONSTRAINT channel_registry_account_check CHECK (account <> ''),
    CONSTRAINT channel_registry_key_ref_check CHECK (key_ref <> ''),
    CONSTRAINT channel_registry_updated_at_check CHECK (updated_at >= 0)
);
