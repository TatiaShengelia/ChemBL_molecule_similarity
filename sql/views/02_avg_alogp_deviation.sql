-- Requirement 7b: Average deviation of the similar (target) molecule's alogp
-- from the source molecule's alogp, over the top-10 targets of each source.
CREATE OR REPLACE VIEW gold.v_avg_alogp_deviation AS
SELECT
    sd.chembl_id                            AS source_chembl_id,
    ROUND(AVG(ABS(td.alogp - sd.alogp)), 6) AS avg_alogp_abs_deviation,
    ROUND(AVG(td.alogp - sd.alogp), 6)      AS avg_alogp_signed_deviation
FROM gold.fact_molecule_similarity f
JOIN gold.dim_molecule sd ON sd.molecule_key = f.source_molecule_key
JOIN gold.dim_molecule td ON td.molecule_key = f.target_molecule_key
WHERE sd.alogp IS NOT NULL AND td.alogp IS NOT NULL
GROUP BY sd.chembl_id;
