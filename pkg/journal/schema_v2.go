package journal

const schemaV2DDL = `
CREATE TABLE IF NOT EXISTS account_probes (
    account_id      TEXT    NOT NULL REFERENCES accounts(account_id),
    scope           TEXT    NOT NULL CHECK (scope IN ('account', 'model', 'workspace')),
    scope_key       TEXT    NOT NULL DEFAULT '',
    generation      INTEGER NOT NULL CHECK (generation >= 1),
    source          TEXT    NOT NULL CHECK (source IN ('warm_rpc', 'cli_json', 'passive_signal', 'plugin_http')),
    availability    TEXT    NOT NULL CHECK (availability IN ('observed', 'unconfigured', 'unavailable', 'unsupported', 'error')),
    observed_at     INTEGER NOT NULL DEFAULT 0, -- Unix ns (0 when has_snapshot = 0)
    fetched_at      INTEGER NOT NULL,           -- Unix ns
    ttl_ns          INTEGER NOT NULL CHECK (ttl_ns >= 0),
    has_snapshot    INTEGER NOT NULL CHECK (has_snapshot IN (0, 1)),
    stale           INTEGER NOT NULL CHECK (stale IN (0, 1)),
    window_status   INTEGER NOT NULL CHECK (window_status BETWEEN 0 AND 3),
    remaining_bp    INTEGER CHECK (remaining_bp IS NULL OR (remaining_bp BETWEEN 0 AND 10000)),
    cooldown_until  INTEGER CHECK (cooldown_until IS NULL OR cooldown_until > 0),
    cooldown_kind   INTEGER NOT NULL DEFAULT 0 CHECK (cooldown_kind BETWEEN 0 AND 2),
    auth_state      INTEGER NOT NULL DEFAULT 0 CHECK (auth_state BETWEEN 0 AND 4),
    identity_digest TEXT    NOT NULL DEFAULT '',
    plan_type       TEXT,
    org_type        TEXT,
    rate_limit_tier TEXT,
    jwt_unverified  INTEGER NOT NULL DEFAULT 0 CHECK (jwt_unverified IN (0, 1)),
    windows_json    BLOB    NOT NULL DEFAULT '[]',
    balance_json    BLOB,
    last_error      TEXT    NOT NULL DEFAULT '',
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (account_id, scope, scope_key),
    CHECK ((window_status = 0 AND remaining_bp IS NULL) OR (window_status != 0 AND remaining_bp IS NOT NULL)),
    CHECK ((window_status = 3 AND remaining_bp = 0) OR (window_status != 3)),
    CHECK ((cooldown_kind = 0 AND cooldown_until IS NULL) OR (cooldown_kind != 0 AND cooldown_until IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS idx_account_probes_obs ON account_probes(account_id, observed_at);
`
