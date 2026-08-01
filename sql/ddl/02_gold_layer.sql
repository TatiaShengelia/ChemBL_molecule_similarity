-- =====================================================================
-- DWH Layer 2: GOLD -- dimensional data mart (star schema)
-- Populated by src/datamart/loader.py from the top-10 similarity results.
--
-- The fact table is a proper star-schema fact: it carries ONLY surrogate
-- foreign keys and measures. Natural keys (chembl_id) live exclusively in
-- the dimension, and every view joins through molecule_key.
--
-- This DDL is IDEMPOTENT (see 01_silver_layer.sql); the loader TRUNCATEs and
-- reloads both tables inside one transaction on every run.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS gold;

-- Dimension: only molecules referenced by the fact table (loader enforces this).
CREATE TABLE IF NOT EXISTS gold.dim_molecule (
    molecule_key      BIGSERIAL PRIMARY KEY,
    chembl_id         VARCHAR(20) NOT NULL UNIQUE,
    molecule_type     VARCHAR(30),
    mw_freebase       NUMERIC(12, 2),
    alogp             NUMERIC(12, 2),
    psa               NUMERIC(12, 2),
    cx_logp           NUMERIC(12, 2),
    molecular_species VARCHAR(50),
    full_mwt          NUMERIC(12, 2),
    aromatic_rings    INTEGER,
    heavy_atoms       INTEGER
);

-- Fact: top-N (default 10) most-similar targets per source molecule.
CREATE TABLE IF NOT EXISTS gold.fact_molecule_similarity (
    similarity_id                        BIGSERIAL PRIMARY KEY,
    source_molecule_key                  BIGINT NOT NULL
        REFERENCES gold.dim_molecule (molecule_key),
    target_molecule_key                  BIGINT NOT NULL
        REFERENCES gold.dim_molecule (molecule_key),
    tanimoto_score                       NUMERIC(9, 6) NOT NULL,
    has_duplicates_of_last_largest_score BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT uq_source_target UNIQUE (source_molecule_key, target_molecule_key)
);

CREATE INDEX IF NOT EXISTS ix_fact_source
    ON gold.fact_molecule_similarity (source_molecule_key);
CREATE INDEX IF NOT EXISTS ix_fact_target
    ON gold.fact_molecule_similarity (target_molecule_key);
CREATE INDEX IF NOT EXISTS ix_fact_score
    ON gold.fact_molecule_similarity (tanimoto_score DESC);
