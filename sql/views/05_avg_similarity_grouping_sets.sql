-- Requirement 8c: average similarity score at four aggregation levels in ONE
-- query WITHOUT UNION / UNION ALL, using GROUPING SETS.
--   i)   per source molecule
--   ii)  per (source aromatic_rings, source heavy_atoms)
--   iii) per source heavy_atoms
--   iv)  whole dataset
-- NULLs produced by the aggregation are replaced with 'TOTAL'. GROUPING() is
-- used rather than COALESCE so that genuine NULL values in the data (a molecule
-- with unknown heavy_atoms) stay NULL and are not mislabelled as 'TOTAL'.
CREATE OR REPLACE VIEW gold.v_avg_similarity_grouping AS
SELECT
    CASE WHEN GROUPING(sd.chembl_id) = 1 THEN 'TOTAL'
         ELSE sd.chembl_id END                         AS source_chembl_id,
    CASE WHEN GROUPING(sd.aromatic_rings) = 1 THEN 'TOTAL'
         ELSE sd.aromatic_rings::text END              AS aromatic_rings,
    CASE WHEN GROUPING(sd.heavy_atoms) = 1 THEN 'TOTAL'
         ELSE sd.heavy_atoms::text END                 AS heavy_atoms,
    ROUND(AVG(f.tanimoto_score), 6)                    AS avg_similarity_score,
    COUNT(*)                                           AS n_rows
FROM gold.fact_molecule_similarity f
JOIN gold.dim_molecule sd ON sd.molecule_key = f.source_molecule_key
GROUP BY GROUPING SETS (
    (sd.chembl_id),
    (sd.aromatic_rings, sd.heavy_atoms),
    (sd.heavy_atoms),
    ()
);
