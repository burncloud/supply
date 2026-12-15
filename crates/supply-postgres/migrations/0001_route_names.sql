-- A signed snapshot owns all upstream names in its channel. Keep the marker
-- even for a complete empty snapshot: an ad-hoc listing must not imply a name.
CREATE TABLE catalog_feed_channels (
    channel text PRIMARY KEY CHECK (channel <> ''),
    revision bigint NOT NULL CHECK (revision > 0)
);
CREATE TABLE catalog_feed_names (
    channel text NOT NULL REFERENCES catalog_feed_channels(channel),
    model text NOT NULL,
    upstream text NOT NULL CHECK (btrim(upstream) <> ''),
    PRIMARY KEY(channel, model),
    UNIQUE(channel, upstream)
);
