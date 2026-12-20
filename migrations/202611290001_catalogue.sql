-- Catalogue control plane only. Source activation is intentionally impossible
-- until a separately reviewed migration introduces the enablement protocol.
CREATE SCHEMA rakyatdata;
REVOKE ALL ON SCHEMA rakyatdata FROM PUBLIC;

CREATE TABLE rakyatdata.agency (
    agency_id text COLLATE "C" PRIMARY KEY
        CHECK (octet_length(agency_id) BETWEEN 1 AND 128 AND btrim(agency_id) <> ''),
    name text NOT NULL CHECK (btrim(name) <> '')
);

CREATE TABLE rakyatdata.dataset (
    dataset_id text COLLATE "C" PRIMARY KEY
        CHECK (octet_length(dataset_id) BETWEEN 1 AND 128
            AND dataset_id ~ '^[a-z][a-z0-9_]*$'),
    publisher text NOT NULL CHECK (btrim(publisher) <> ''),
    source_url text NOT NULL CHECK (btrim(source_url) <> ''),
    license text CHECK (license IS NULL OR btrim(license) <> ''),
    cadence text NOT NULL CHECK (btrim(cadence) <> ''),
    verification text NOT NULL DEFAULT 'documentation_only'
        CHECK (verification IN ('documentation_only', 'live_verified', 'approved')),
    evidence_date date NOT NULL,
    enabled boolean NOT NULL DEFAULT false,
    CONSTRAINT dataset_activation_blocked CHECK (NOT enabled)
);

CREATE TABLE rakyatdata.dataset_agency (
    dataset_id text COLLATE "C" NOT NULL
        REFERENCES rakyatdata.dataset (dataset_id) ON DELETE RESTRICT,
    agency_id text COLLATE "C" NOT NULL
        REFERENCES rakyatdata.agency (agency_id) ON DELETE RESTRICT,
    PRIMARY KEY (dataset_id, agency_id)
);

CREATE INDEX dataset_agency_agency_idx
    ON rakyatdata.dataset_agency (agency_id, dataset_id);

CREATE TABLE rakyatdata.source (
    dataset_id text COLLATE "C" NOT NULL
        REFERENCES rakyatdata.dataset (dataset_id) ON DELETE RESTRICT,
    source_id text COLLATE "C" NOT NULL
        CHECK (octet_length(source_id) BETWEEN 1 AND 128 AND btrim(source_id) <> ''),
    access_url text NOT NULL CHECK (btrim(access_url) <> ''),
    source_type text NOT NULL CHECK (btrim(source_type) <> ''),
    cadence text NOT NULL CHECK (btrim(cadence) <> ''),
    verification text NOT NULL DEFAULT 'documentation_only'
        CHECK (verification IN ('documentation_only', 'live_verified', 'approved')),
    evidence_date date NOT NULL,
    config_revision text NOT NULL
        CHECK (octet_length(config_revision) BETWEEN 1 AND 256 AND btrim(config_revision) <> ''),
    PRIMARY KEY (dataset_id, source_id)
);

REVOKE ALL ON ALL TABLES IN SCHEMA rakyatdata FROM PUBLIC;

-- No runtime role grants, registry seed data, network calls or publication
-- tables yet. URL allowlist and credential rejection belong to the future
-- validated source configuration boundary, not a superficial SQL regex.
