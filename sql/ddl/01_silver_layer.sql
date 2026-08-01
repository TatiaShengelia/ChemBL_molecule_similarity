-- =====================================================================
-- DWH Layer 1: SILVER -- cleansed, typed, conformed ChEMBL entities
-- fetched from the ChEMBL REST web service
-- (https://www.ebi.ac.uk/chembl/api/data/). The API is keyed by chembl_id
-- (molregno is not exposed), so these tables use chembl_id as the natural
-- key. Only the columns needed downstream are kept.
--
-- The layer is named `silver` rather than `raw` because the ingestor already
-- splits the nested API payload, coerces types and drops unused columns --
-- i.e. it is cleansed, not as-is. A bronze (as-is landing) layer is
-- intentionally not implemented; the rationale is documented in the README.
--
-- This DDL is IDEMPOTENT: it is re-run at the start of every DAG run and must
-- never destroy already-ingested data (a full ChEMBL ingest takes hours).
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.chembl_id_lookup (
    chembl_id    VARCHAR(20) PRIMARY KEY,
    entity_type  VARCHAR(50),
    entity_id    BIGINT,               -- usually NULL (not exposed by the API)
    status       VARCHAR(10)
);

CREATE TABLE IF NOT EXISTS silver.molecule_dictionary (
    chembl_id      VARCHAR(20) PRIMARY KEY,
    pref_name      VARCHAR(255),
    molecule_type  VARCHAR(30)
);

CREATE TABLE IF NOT EXISTS silver.compound_properties (
    chembl_id         VARCHAR(20) PRIMARY KEY,
    mw_freebase       NUMERIC(12, 2),
    alogp             NUMERIC(12, 2),
    psa               NUMERIC(12, 2),
    cx_logp           NUMERIC(12, 2),
    molecular_species VARCHAR(50),
    full_mwt          NUMERIC(12, 2),
    aromatic_rings    INTEGER,
    heavy_atoms       INTEGER
);

CREATE TABLE IF NOT EXISTS silver.compound_structures (
    chembl_id          VARCHAR(20) PRIMARY KEY,
    canonical_smiles   TEXT,
    standard_inchi_key VARCHAR(27)
);

-- Ingest progress, so a failed/interrupted run resumes from the last committed
-- page instead of re-fetching the whole corpus from offset 0.
CREATE TABLE IF NOT EXISTS silver.ingest_checkpoint (
    resource    VARCHAR(50) PRIMARY KEY,
    next_offset BIGINT      NOT NULL DEFAULT 0,
    row_count   BIGINT      NOT NULL DEFAULT 0,
    completed   BOOLEAN     NOT NULL DEFAULT FALSE,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
