CREATE TABLE catalog (
    model TEXT NOT NULL,
    channel TEXT NOT NULL,
    status TEXT NOT NULL,
    max_output_tokens BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    CONSTRAINT catalog_pkey PRIMARY KEY (model),
    CONSTRAINT catalog_status_check CHECK (status IN ('listed', 'delisted')),
    CONSTRAINT catalog_max_output_tokens_check CHECK (max_output_tokens > 0),
    CONSTRAINT catalog_updated_at_check CHECK (updated_at >= 0)
);
