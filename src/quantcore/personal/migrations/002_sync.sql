ALTER TABLE personal.changes ADD COLUMN sync_record jsonb;
-- The runtime already has INSERT on changes. Existing history is grandfathered
-- by starting every new client at a fresh tenant-scoped bootstrap watermark.

CREATE TABLE personal.sync_cursors (
    tenant_id uuid NOT NULL,
    installation_id uuid NOT NULL,
    token uuid NOT NULL,
    consent_revision bigint NOT NULL CHECK (consent_revision > 0),
    after_sequence bigint NOT NULL CHECK (after_sequence >= 0),
    through_sequence bigint CHECK (through_sequence >= after_sequence),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, token),
    FOREIGN KEY (tenant_id, installation_id)
        REFERENCES personal.installations (tenant_id, id) ON DELETE CASCADE
);
CREATE INDEX sync_cursors_by_installation
    ON personal.sync_cursors (tenant_id, installation_id, expires_at, token);

CREATE TABLE personal.sync_batches (
    tenant_id uuid NOT NULL,
    installation_id uuid NOT NULL,
    batch_id uuid NOT NULL,
    fingerprint bytea NOT NULL,
    receipt jsonb NOT NULL,
    PRIMARY KEY (tenant_id, installation_id, batch_id),
    FOREIGN KEY (tenant_id, installation_id)
        REFERENCES personal.installations (tenant_id, id) ON DELETE CASCADE
);

DO $$
DECLARE table_name text;
BEGIN
    FOREACH table_name IN ARRAY ARRAY['sync_cursors', 'sync_batches'] LOOP
        EXECUTE format('ALTER TABLE personal.%I ENABLE ROW LEVEL SECURITY', table_name);
        EXECUTE format('ALTER TABLE personal.%I FORCE ROW LEVEL SECURITY', table_name);
        EXECUTE format(
            'CREATE POLICY tenant_scope ON personal.%I
             USING (tenant_id = personal.current_tenant())
             WITH CHECK (tenant_id = personal.current_tenant())',
            table_name
        );
    END LOOP;
END $$;

GRANT SELECT, INSERT, DELETE ON personal.sync_cursors TO quantcore_personal_runtime;
GRANT SELECT, INSERT ON personal.sync_batches TO quantcore_personal_runtime;
