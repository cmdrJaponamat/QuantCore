CREATE DOMAIN personal.exact_amount AS numeric
    CHECK (abs(VALUE) < 1e20 AND VALUE = trunc(VALUE, 18));

CREATE TABLE personal.users (
    tenant_id uuid PRIMARY KEY,
    account_id uuid NOT NULL UNIQUE,
    issuer text NOT NULL,
    subject text NOT NULL,
    UNIQUE (issuer, subject)
);

CREATE TABLE personal.tenant_streams (
    tenant_id uuid PRIMARY KEY REFERENCES personal.users ON DELETE CASCADE,
    last_sequence bigint NOT NULL DEFAULT 0 CHECK (last_sequence >= 0)
);

CREATE TABLE personal.installations (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    display_name text NOT NULL,
    revoked_at timestamptz,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE TABLE personal.game_profiles (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    game_namespace text NOT NULL,
    display_name text NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE TABLE personal.characters (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    profile_id uuid NOT NULL,
    display_name text NOT NULL,
    region text NOT NULL,
    ruleset text,
    realm_key text,
    faction text,
    external_ref text,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, profile_id) REFERENCES personal.game_profiles DEFERRABLE,
    UNIQUE (tenant_id, profile_id, external_ref)
);

CREATE TABLE personal.portfolios (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    display_name text NOT NULL,
    quote_currency jsonb NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE TABLE personal.portfolio_positions (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    portfolio_id uuid NOT NULL,
    asset jsonb NOT NULL,
    quantity personal.exact_amount NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, portfolio_id) REFERENCES personal.portfolios DEFERRABLE,
    UNIQUE (tenant_id, portfolio_id, asset)
);

CREATE TABLE personal.wallets (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    display_name text NOT NULL,
    character_id uuid,
    portfolio_id uuid,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    CHECK (num_nonnulls(character_id, portfolio_id) <= 1),
    FOREIGN KEY (tenant_id, character_id) REFERENCES personal.characters DEFERRABLE,
    FOREIGN KEY (tenant_id, portfolio_id) REFERENCES personal.portfolios DEFERRABLE
);

CREATE TABLE personal.balances (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    wallet_id uuid NOT NULL,
    currency jsonb NOT NULL,
    amount personal.exact_amount NOT NULL,
    observed_at timestamptz,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, wallet_id) REFERENCES personal.wallets DEFERRABLE,
    UNIQUE (tenant_id, wallet_id, currency)
);

CREATE TABLE personal.inventory (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    character_id uuid NOT NULL,
    asset jsonb NOT NULL,
    location_key text NOT NULL,
    quantity personal.exact_amount NOT NULL CHECK (quantity >= 0),
    observed_at timestamptz,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, character_id) REFERENCES personal.characters DEFERRABLE,
    UNIQUE (tenant_id, character_id, location_key, asset)
);

CREATE TABLE personal.transactions (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    character_id uuid,
    portfolio_id uuid,
    kind text NOT NULL CHECK (kind IN ('PURCHASE', 'SALE', 'TRANSFER', 'ADJUSTMENT', 'CORRECTION')),
    asset jsonb NOT NULL,
    quantity personal.exact_amount NOT NULL CHECK (quantity > 0),
    currency jsonb,
    unit_price personal.exact_amount CHECK (unit_price >= 0),
    total_value personal.exact_amount CHECK (total_value >= 0),
    fees personal.exact_amount CHECK (fees >= 0),
    occurred_at timestamptz,
    evidence_kind text NOT NULL
        CHECK (evidence_kind IN ('GAME_INVOICE', 'PROVIDER_RECORD', 'MANUAL', 'UNKNOWN')),
    source_event_ref text,
    correction_of uuid,
    revision bigint NOT NULL CHECK (revision = 1),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    CHECK (num_nonnulls(character_id, portfolio_id) >= 1),
    CHECK (currency IS NOT NULL OR num_nonnulls(unit_price, total_value, fees) = 0),
    CHECK ((kind = 'CORRECTION') = (correction_of IS NOT NULL) AND correction_of IS DISTINCT FROM id),
    FOREIGN KEY (tenant_id, character_id) REFERENCES personal.characters DEFERRABLE,
    FOREIGN KEY (tenant_id, portfolio_id) REFERENCES personal.portfolios DEFERRABLE,
    FOREIGN KEY (tenant_id, correction_of) REFERENCES personal.transactions DEFERRABLE
);

CREATE TABLE personal.listings (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    character_id uuid NOT NULL,
    asset jsonb NOT NULL,
    quantity personal.exact_amount NOT NULL CHECK (quantity > 0),
    currency jsonb,
    unit_price personal.exact_amount CHECK (unit_price >= 0),
    total_price personal.exact_amount CHECK (total_price >= 0),
    status text NOT NULL CHECK (status IN ('ACTIVE', 'SOLD', 'CANCELLED', 'EXPIRED', 'UNKNOWN')),
    observed_at timestamptz,
    source_listing_ref text,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    CHECK (currency IS NOT NULL OR num_nonnulls(unit_price, total_price) = 0),
    FOREIGN KEY (tenant_id, character_id) REFERENCES personal.characters DEFERRABLE,
    UNIQUE (tenant_id, character_id, source_listing_ref)
);

CREATE TABLE personal.preferences (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    profile_id uuid,
    locale text NOT NULL CHECK (locale ~ '^[A-Za-z]{2,8}([-_][A-Za-z0-9]{2,8})*$'),
    quote_currency jsonb,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, profile_id) REFERENCES personal.game_profiles DEFERRABLE,
    UNIQUE NULLS NOT DISTINCT (tenant_id, profile_id)
);

CREATE TABLE personal.consents (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    id uuid NOT NULL,
    purpose text NOT NULL CHECK (purpose IN ('PERSONAL_SYNC', 'MARKET_CONTRIBUTION')),
    policy_version text NOT NULL,
    granted boolean NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, purpose)
);

CREATE TABLE personal.changes (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    sequence bigint NOT NULL CHECK (sequence > 0),
    entity_kind text NOT NULL,
    entity_id uuid NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    deleted boolean NOT NULL,
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, sequence)
);

CREATE TABLE personal.mutation_receipts (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    mutation_id uuid NOT NULL,
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint) = 32),
    entity_id uuid NOT NULL,
    revision bigint NOT NULL,
    sequence bigint NOT NULL,
    PRIMARY KEY (tenant_id, mutation_id),
    FOREIGN KEY (tenant_id, sequence) REFERENCES personal.changes ON DELETE CASCADE
);

CREATE TABLE personal.access_audit (
    tenant_id uuid NOT NULL REFERENCES personal.users ON DELETE CASCADE,
    sequence bigint NOT NULL,
    installation_id uuid NOT NULL,
    action text NOT NULL CHECK (action IN ('INSTALLATION_REGISTERED', 'INSTALLATION_REVOKED',
                                         'CONSENT_CHANGED')),
    consent_purpose text,
    consent_version text,
    consent_granted boolean,
    CHECK (
        (action = 'CONSENT_CHANGED' AND num_nonnulls(consent_purpose, consent_version, consent_granted) = 3)
        OR
        (action <> 'CONSENT_CHANGED' AND num_nonnulls(consent_purpose, consent_version, consent_granted) = 0)
    ),
    PRIMARY KEY (tenant_id, sequence),
    FOREIGN KEY (tenant_id, sequence) REFERENCES personal.changes ON DELETE CASCADE,
    FOREIGN KEY (tenant_id, installation_id) REFERENCES personal.installations DEFERRABLE
);

CREATE INDEX changes_by_entity ON personal.changes (tenant_id, entity_kind, entity_id, sequence DESC);
CREATE INDEX access_audit_by_installation ON personal.access_audit (tenant_id, installation_id);
CREATE INDEX receipts_by_change ON personal.mutation_receipts (tenant_id, sequence);
CREATE INDEX wallets_by_character ON personal.wallets (tenant_id, character_id);
CREATE INDEX wallets_by_portfolio ON personal.wallets (tenant_id, portfolio_id);
CREATE UNIQUE INDEX transactions_source_event ON personal.transactions
    (tenant_id, character_id, portfolio_id, evidence_kind, source_event_ref) NULLS NOT DISTINCT
    WHERE source_event_ref IS NOT NULL;
CREATE INDEX transactions_by_portfolio ON personal.transactions (tenant_id, portfolio_id);
CREATE INDEX transactions_by_correction ON personal.transactions (tenant_id, correction_of);

CREATE FUNCTION personal.current_tenant() RETURNS uuid
LANGUAGE sql STABLE SET search_path = pg_catalog
AS $$
    SELECT NULLIF(current_setting('quantcore.tenant_id', true), '')::uuid
$$;
REVOKE ALL ON FUNCTION personal.current_tenant() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION personal.current_tenant() TO quantcore_personal_runtime;

DO $$
DECLARE table_name text;
BEGIN
    FOREACH table_name IN ARRAY ARRAY[
        'users', 'tenant_streams', 'installations', 'game_profiles', 'characters',
        'portfolios', 'portfolio_positions', 'wallets', 'balances', 'inventory',
        'transactions', 'listings', 'preferences', 'consents',
        'changes', 'mutation_receipts', 'access_audit'
    ] LOOP
        EXECUTE format('ALTER TABLE personal.%I ENABLE ROW LEVEL SECURITY', table_name);
        EXECUTE format('ALTER TABLE personal.%I FORCE ROW LEVEL SECURITY', table_name);
        EXECUTE format(
            'CREATE POLICY tenant_scope ON personal.%I
             USING (tenant_id = personal.current_tenant())
             WITH CHECK (tenant_id = personal.current_tenant())', table_name);
    END LOOP;
END $$;

GRANT SELECT, DELETE ON personal.users TO quantcore_personal_runtime;
GRANT SELECT, UPDATE (last_sequence) ON personal.tenant_streams TO quantcore_personal_runtime;
GRANT SELECT, INSERT ON personal.installations TO quantcore_personal_runtime;
GRANT UPDATE (display_name, revoked_at, revision, updated_at)
    ON personal.installations TO quantcore_personal_runtime;
GRANT SELECT, INSERT ON personal.transactions, personal.changes, personal.mutation_receipts,
    personal.access_audit TO quantcore_personal_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE ON personal.game_profiles, personal.characters,
    personal.portfolios, personal.portfolio_positions, personal.wallets, personal.balances,
    personal.inventory, personal.listings, personal.preferences
    TO quantcore_personal_runtime;
GRANT SELECT, INSERT, UPDATE ON personal.consents TO quantcore_personal_runtime;

CREATE FUNCTION personal.keep_installation_revoked() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at THEN
        RAISE EXCEPTION 'Installation revocation is irreversible' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER keep_installation_revoked BEFORE UPDATE ON personal.installations
FOR EACH ROW EXECUTE FUNCTION personal.keep_installation_revoked();
