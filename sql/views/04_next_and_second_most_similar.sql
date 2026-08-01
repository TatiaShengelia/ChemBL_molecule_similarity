-- Requirement 8b: single query returning, for every (source, target) row:
--   * the similarity score
--   * next_most_similar_target  : the target ranked immediately AFTER the
--                                 current one within the same source (LEAD)
--   * second_most_similar_target: the target ranked #2 overall for the source
CREATE OR REPLACE VIEW gold.v_similar_with_neighbors AS
SELECT
    sd.chembl_id       AS source_chembl_id,
    td.chembl_id       AS target_chembl_id,
    f.tanimoto_score,
    LEAD(td.chembl_id) OVER w AS next_most_similar_target,
    NTH_VALUE(td.chembl_id, 2) OVER (
        PARTITION BY f.source_molecule_key
        ORDER BY f.tanimoto_score DESC, td.chembl_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS second_most_similar_target
FROM gold.fact_molecule_similarity f
JOIN gold.dim_molecule sd ON sd.molecule_key = f.source_molecule_key
JOIN gold.dim_molecule td ON td.molecule_key = f.target_molecule_key
WINDOW w AS (
    PARTITION BY f.source_molecule_key
    ORDER BY f.tanimoto_score DESC, td.chembl_id
);
