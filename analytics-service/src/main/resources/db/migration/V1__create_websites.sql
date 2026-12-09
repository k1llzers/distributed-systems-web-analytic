CREATE TABLE websites (
    website_id UUID PRIMARY KEY,
    name VARCHAR(120) NOT NULL,
    domain VARCHAR(253) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT websites_domain_key UNIQUE (domain),
    CONSTRAINT websites_domain_normalized CHECK (domain = lower(btrim(domain)))
);
