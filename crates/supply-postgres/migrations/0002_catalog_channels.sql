ALTER TABLE catalog DROP CONSTRAINT catalog_pkey;
ALTER TABLE catalog ADD CONSTRAINT catalog_pkey PRIMARY KEY (model, channel);
