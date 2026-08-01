-- Requirement 8a: pivot view for 10 RANDOM source molecules.
--   * first column  = target molecule chembl_id
--   * other columns = one per chosen source molecule (its chembl_id)
--   * each cell     = Tanimoto similarity of that (source, target) pair
--
-- A plain SQL view cannot have a dynamic, data-dependent column list, so we
-- generate the view with a PL/pgSQL routine that picks 10 random sources and
-- emits conditional-aggregation columns. The `create_views` DAG task runs this
-- file after the fact table is loaded, which rebuilds the view.
--
-- The generated view is FILTERED to the 10 chosen sources. Without that filter
-- it would group over every target in the fact table (~1000 rows for 100
-- sources), and the ~900 targets belonging to other sources would come back as
-- rows of all-NULL cells.
CREATE OR REPLACE FUNCTION gold.refresh_pivot_random_sources()
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    col_list text;
    key_list text;
    ddl      text;
BEGIN
    -- 10 random source molecules present in the fact table
    SELECT
        string_agg(
            format(
                'MAX(CASE WHEN sd.chembl_id = %L THEN f.tanimoto_score END) AS %I',
                chembl_id, chembl_id
            ),
            ', ' ORDER BY chembl_id
        ),
        string_agg(molecule_key::text, ', ' ORDER BY chembl_id)
    INTO col_list, key_list
    FROM (
        SELECT f.source_molecule_key AS molecule_key, sd.chembl_id
        FROM gold.fact_molecule_similarity f
        JOIN gold.dim_molecule sd ON sd.molecule_key = f.source_molecule_key
        GROUP BY f.source_molecule_key, sd.chembl_id
        ORDER BY random()
        LIMIT 10
    ) picked;

    IF col_list IS NULL THEN
        RAISE EXCEPTION 'gold.fact_molecule_similarity is empty; cannot build pivot view';
    END IF;

    ddl := format($f$
        CREATE VIEW gold.v_pivot_random_sources AS
        SELECT td.chembl_id AS target_chembl_id, %s
        FROM gold.fact_molecule_similarity f
        JOIN gold.dim_molecule sd ON sd.molecule_key = f.source_molecule_key
        JOIN gold.dim_molecule td ON td.molecule_key = f.target_molecule_key
        WHERE f.source_molecule_key IN (%s)
        GROUP BY td.chembl_id
        ORDER BY td.chembl_id
    $f$, col_list, key_list);

    -- DROP + CREATE, not CREATE OR REPLACE: each refresh picks a different set of
    -- random sources, so the view's column list changes. CREATE OR REPLACE VIEW
    -- cannot rename or drop existing columns and would fail on every run after
    -- the first.
    EXECUTE 'DROP VIEW IF EXISTS gold.v_pivot_random_sources';
    EXECUTE ddl;
END;
$$;

-- Build it now if the fact table has data (no-op on a fresh database).
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM gold.fact_molecule_similarity LIMIT 1) THEN
        PERFORM gold.refresh_pivot_random_sources();
    END IF;
END $$;
