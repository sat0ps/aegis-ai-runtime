-- Version 001. Apply with a migration role, not the gateway role.
CREATE TABLE IF NOT EXISTS aegis_budget (
    tenant text PRIMARY KEY CHECK (length(tenant) BETWEEN 1 AND 128),
    token_limit bigint NOT NULL CHECK (token_limit >= 0),
    micro_limit bigint NOT NULL CHECK (micro_limit >= 0),
    tokens_committed bigint NOT NULL DEFAULT 0 CHECK (tokens_committed >= 0),
    micros_committed bigint NOT NULL DEFAULT 0 CHECK (micros_committed >= 0)
);

CREATE TABLE IF NOT EXISTS aegis_price (
    provider text NOT NULL,
    model text NOT NULL,
    version text NOT NULL,
    prompt_micros_per_token bigint NOT NULL CHECK (prompt_micros_per_token >= 0),
    completion_micros_per_token bigint NOT NULL CHECK (completion_micros_per_token >= 0),
    PRIMARY KEY (provider, model, version)
);

CREATE TABLE IF NOT EXISTS aegis_reservation (
    tenant text NOT NULL REFERENCES aegis_budget(tenant),
    request_key uuid NOT NULL,
    owner uuid NOT NULL,
    provider text NOT NULL,
    model text NOT NULL,
    price_version text NOT NULL,
    prompt_rate bigint NOT NULL CHECK (prompt_rate >= 0),
    completion_rate bigint NOT NULL CHECK (completion_rate >= 0),
    reserved_tokens bigint NOT NULL CHECK (reserved_tokens >= 0),
    reserved_micros bigint NOT NULL CHECK (reserved_micros >= 0),
    state text NOT NULL DEFAULT 'reserved' CHECK (state IN ('reserved','reconciled','ambiguous')),
    actual_prompt bigint CHECK (actual_prompt >= 0),
    actual_completion bigint CHECK (actual_completion >= 0),
    actual_micros bigint CHECK (actual_micros >= 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, request_key),
    FOREIGN KEY (provider, model, price_version) REFERENCES aegis_price(provider, model, version)
);
