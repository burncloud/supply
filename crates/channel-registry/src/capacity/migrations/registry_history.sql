-- This migration has a separate version table. Never backdate earlier events.
LOCK TABLE supply_suppliers, supply_platforms IN SHARE ROW EXCLUSIVE MODE;
CREATE TABLE supply_registry_history (
    subject text NOT NULL CHECK (subject IN ('supplier','platform')),
    id text NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    event text NOT NULL CHECK (event IN ('baseline','register','change')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    recorded_by name NOT NULL DEFAULT session_user,
    previous_record jsonb,
    current_record jsonb NOT NULL,
    PRIMARY KEY (subject, id, revision)
);
INSERT INTO supply_registry_history (subject,id,revision,event,current_record)
    SELECT 'supplier',s.id,s.revision,'baseline',to_jsonb(s) FROM supply_suppliers s
    UNION ALL
    SELECT 'platform',p.id,p.revision,'baseline',to_jsonb(p) FROM supply_platforms p;

CREATE FUNCTION supply_retain_registry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'registry records must be retained' USING ERRCODE='23514';
END $$;
CREATE TRIGGER retain_supplier BEFORE DELETE OR TRUNCATE ON supply_suppliers
    FOR EACH STATEMENT EXECUTE FUNCTION supply_retain_registry();
CREATE TRIGGER retain_platform BEFORE DELETE OR TRUNCATE ON supply_platforms
    FOR EACH STATEMENT EXECUTE FUNCTION supply_retain_registry();
CREATE TRIGGER retain_history BEFORE UPDATE OR DELETE OR TRUNCATE ON supply_registry_history
    FOR EACH STATEMENT EXECUTE FUNCTION supply_retain_registry();

-- Keep write access to the log separate from operational UPDATE privileges.
-- Resolve tables only in the schema of the trigger, even under SET search_path.
CREATE FUNCTION supply_audit_registry() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    active boolean;
    entity text := CASE TG_TABLE_NAME WHEN 'supply_suppliers' THEN 'supplier' ELSE 'platform' END;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF OLD IS NOT DISTINCT FROM NEW THEN RETURN NEW; END IF;
        IF NEW.id <> OLD.id OR NEW.revision - OLD.revision <> 1 THEN
            RAISE EXCEPTION 'revision conflict' USING ERRCODE='23514', CONSTRAINT='supply_revision';
        END IF;
    END IF;
    IF entity = 'platform' THEN
        IF TG_OP = 'UPDATE' AND NEW.supplier_id <> OLD.supplier_id THEN
            RAISE EXCEPTION 'immutable supplier' USING ERRCODE='23514', CONSTRAINT='supply_revision';
        END IF;
        IF TG_OP = 'INSERT' OR NEW.enabled THEN
            EXECUTE format('SELECT enabled FROM %I.supply_suppliers WHERE id=$1 FOR SHARE', TG_TABLE_SCHEMA)
                INTO active USING NEW.supplier_id;
            IF active IS NULL THEN RAISE EXCEPTION 'unknown supplier' USING ERRCODE='23503'; END IF;
            IF NOT active THEN
                RAISE EXCEPTION 'supplier disabled' USING ERRCODE='23514', CONSTRAINT='supply_active_parent';
            END IF;
        END IF;
    END IF;
    EXECUTE format('INSERT INTO %I.supply_registry_history
        (subject,id,revision,event,previous_record,current_record) VALUES ($1,$2,$3,$4,$5,$6)', TG_TABLE_SCHEMA)
        USING entity, NEW.id, NEW.revision,
              CASE TG_OP WHEN 'INSERT' THEN 'register' ELSE 'change' END, to_jsonb(OLD), to_jsonb(NEW);
    RETURN NEW;
END $$;
REVOKE EXECUTE ON FUNCTION supply_audit_registry() FROM PUBLIC;
CREATE TRIGGER audit_supplier AFTER INSERT OR UPDATE ON supply_suppliers
    FOR EACH ROW EXECUTE FUNCTION supply_audit_registry();
CREATE TRIGGER audit_platform AFTER INSERT OR UPDATE ON supply_platforms
    FOR EACH ROW EXECUTE FUNCTION supply_audit_registry();
