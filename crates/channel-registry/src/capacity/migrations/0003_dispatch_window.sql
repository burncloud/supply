-- The caller may wait on a foreign key after start_bound_in returns.
-- Recheck after the caller's writes, while the channel policy is still locked.
CREATE FUNCTION supply_verify_dispatch_window() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    health_ms bigint;
    now_ms bigint;
BEGIN
    EXECUTE format('SELECT healthy_until_ms FROM %I.supply_channel_limits WHERE channel=$1 FOR SHARE',
                   TG_TABLE_SCHEMA)
        INTO health_ms USING NEW.channel;
    now_ms := floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint;
    IF NEW.expires_ms <= now_ms THEN
        RAISE EXCEPTION 'reservation expired' USING ERRCODE='23514', CONSTRAINT='supply_dispatch_deadline';
    END IF;
    IF health_ms IS NULL OR health_ms <= now_ms THEN
        RAISE EXCEPTION 'channel health expired' USING ERRCODE='23514', CONSTRAINT='supply_dispatch_health';
    END IF;
    RETURN NULL;
END $$;

CREATE CONSTRAINT TRIGGER supply_dispatch_window
    AFTER UPDATE ON supply_reservations
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW WHEN (OLD.state = 'pending' AND NEW.state = 'running')
    EXECUTE FUNCTION supply_verify_dispatch_window();
