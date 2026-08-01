-- Requirement 7a: Average similarity score per source molecule.
-- The fact table already contains only the top-10 targets per source.
-- Natural keys live in the dimension, so we join through molecule_key.
CREATE OR REPLACE VIEW gold.v_avg_similarity_per_source AS
SELECT
    sd.chembl_id                    AS source_chembl_id,
    ROUND(AVG(f.tanimoto_score), 6) AS avg_similarity_score,
    COUNT(*)                        AS n_targets
FROM gold.fact_molecule_similarity f
JOIN gold.dim_molecule sd ON sd.molecule_key = f.source_molecule_key
GROUP BY sd.chembl_id;
