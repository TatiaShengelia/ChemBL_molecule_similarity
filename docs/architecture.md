# Architecture

## Overview

The pipeline finds the top-10 most structurally similar ChEMBL molecules for a
chosen set of source molecules, using Morgan fingerprints and Tanimoto
similarity, and exposes the results through a star-schema data mart and a set
of analytical views.

```
                         Airflow DAG: chembl_molecule_similarity
                         (LocalExecutor, Docker Compose)

  ┌────────────────┐   ┌───────────┐   ┌──────────────┐   ┌───────────────────┐
  │ check_s3_access│──▶│ init_dwh  │──▶│ ingest_chembl│──▶│ build_fingerprints │──▶ ...
  └────────────────┘   └───────────┘   └──────────────┘   └───────────────────┘
        │                    │                │                     │
   head_bucket +        DDL silver+gold   ChEMBL REST API     silver.compound_*
   write marker         (idempotent)      ──▶ S3 bronze/      ──▶ S3 fingerprints
   (fail fast)                            ──▶ silver.*            + _manifest.json

  ... ──▶ ┌──────────────────┐
          │ similarity_search│
          └──────────────────┘
             S3 fingerprints
             ──▶ full sim + top10 S3

  ... ──▶ ┌──────────────┐ ──▶ ┌─────────────────────────┐ ──▶ ┌──────────────┐
          │ load_datamart│      │backfill_legacy_properties│     │ create_views │
          └──────────────┘      └─────────────────────────┘     └──────────────┘
             dim + fact          cx_logp/molecular_species          5 SQL views
                                 (optional; no-op if unset)
```

## DWH layers (medallion)

| Layer | Where | Contents | Populated by |
|-------|-------|----------|--------------|
| Bronze | S3 `bronze/` | Raw ChEMBL API pages, landed as-is as gzipped JSON Lines before any parsing | `ingest_chembl` |
| Silver | PostgreSQL `silver` | The 4 ChEMBL entities (needed columns only, keyed by `chembl_id`): `chembl_id_lookup`, `molecule_dictionary`, `compound_properties`, `compound_structures`, plus `ingest_checkpoint` | `ingest_chembl` |
| Gold | PostgreSQL `gold` | `dim_molecule` (referenced molecules + properties), `fact_molecule_similarity` (top-10 pairs + score + tie flag), and the 5 analytical views | `load_datamart`, `create_views` |

Bronze lives in object storage rather than PostgreSQL - the standard medallion
pattern for semi-structured landing data that nothing queries relationally.

The distinction between bronze and silver is real here, not cosmetic: the
ingestor splits the nested API payload, coerces types and drops unused columns
before anything reaches `silver`, and a value `_to_float` cannot parse becomes
an indistinguishable NULL. Bronze preserves the original payload so silver can
be re-derived, or a suspicious NULL audited, without a multi-hour re-ingest.

**The middle of the pipeline is also object storage.** Fingerprints and the
per-molecule full similarity tables live in S3, never in PostgreSQL:

```
bronze (S3) --> silver (PostgreSQL) --> fingerprints + full similarity (S3) --> gold (PostgreSQL)
```

That is deliberate. The full similarity output is ~2.4M rows *per source
molecule*; object storage is the right home for it, and the relational layers
hold the modelled data on either side.

## Ingestion (ChEMBL web service)

Data is pulled from the ChEMBL REST API
(`https://www.ebi.ac.uk/chembl/api/data/`) by the `ingest_chembl` task - no
manual download. The `molecule` endpoint feeds `molecule_dictionary`,
`compound_properties` and `compound_structures` (each record nests all three);
the `chembl_id_lookup` endpoint (compounds only) feeds the fourth table. A
rate limiter (`src/ingestion/rate_limiter.py`, default 5 req/s) plus retry with
backoff on 429/5xx keeps access polite and resilient. `INGEST_MOLECULE_LIMIT`
and `INGEST_ID_LOOKUP_LIMIT` cap each endpoint independently for testing.

Each page is **landed in bronze before it is parsed** (see the layer table
above), so the raw payload survives independently of the mapping logic.

A full ingest is thousands of requests over several hours, so it is **committed
in batches and checkpointed**: the offset of the last committed page is stored
in `silver.ingest_checkpoint`, and an interrupted run resumes from there rather
than restarting at offset 0. Re-loading a page is harmless because every insert
is `ON CONFLICT DO NOTHING`, and re-landing a bronze page overwrites the same
deterministic key with byte-identical content. Consequently the DDL is
idempotent (`CREATE TABLE IF NOT EXISTS`) - `init_dwh` must never drop
already-ingested data at the start of a run.

### Note: `cx_logp` & `molecular_species`

These two dimension properties are ChemAxon-derived and are not published in
recent ChEMBL releases (incl. 37), so they are stored as NULL. The optional
`backfill_legacy_properties` task can fill them from an older release when
`LEGACY_PROPS_PATH` is configured.

## S3 layout

All objects live under `s3://de-school-educational-data/final_task/shengelia_tatia/`:

```
final_task/shengelia_tatia/
├── _preflight.txt          # marker written by check_s3_access
├── bronze/                 # raw API pages, landed before any parsing
│   ├── molecule/offset-00000000.jsonl.gz
│   └── chembl_id_lookup/offset-00000000.jsonl.gz
├── fingerprints/           # chunked Parquet (chembl_id, canonical_smiles, fp)
│   ├── part-00000.parquet
│   ├── ...
│   └── _manifest.json      # parts + n_bits/radius written by THIS run
├── sources/
│   └── source_molecules.parquet  # the 100 molecules this run searched for
├── similarity/
│   ├── full/               # req.4: one full similarity table per source molecule
│   │   ├── CHEMBL25.parquet
│   │   └── ...
│   └── top10/
│       └── top10.parquet   # req.5: combined top-10 with tie flag
```

### Rerun safety in S3

Object keys are deterministic, so a rerun overwrites rather than duplicates.
Two staleness cases are handled explicitly:

* **Leftover fingerprint parts.** Parts are named `part-NNNNN` and overwritten
  by name, so a run producing fewer parts than its predecessor would leave
  orphans in the prefix. `_load_corpus` reads only the parts listed in
  `_manifest.json`, never a prefix listing, so orphans are inert. The manifest
  also pins `n_bits`, making an `FP_NBITS` change fail loudly rather than
  corrupt the reshape.
* **Leftover full-similarity tables.** These are keyed by source molecule, so
  changing the chosen set orphans the old ones. Nothing reads them, and
  `similarity_search` logs a warning naming them. They are reported rather than
  deleted because the documented IAM policy grants Get/Put/List but not
  `s3:DeleteObject`.

The fingerprint files carry `canonical_smiles` next to the fingerprint, so the
objects in S3 are genuinely "files with compound structures" (task step 3) and
the similarity step never has to go back to the database.

## Choosing the 100 source molecules

The task leaves the choice to us. The default is a **deterministic
pseudo-random sample** - `ORDER BY md5(chembl_id) LIMIT 100` - which spreads
the picks across the whole corpus while staying reproducible across runs.
Ordering by `chembl_id` would sort lexicographically (CHEMBL1, CHEMBL10,
CHEMBL100, ...) and return only the oldest, smallest molecules in the database.
Set `SOURCE_IDS_PATH` to search an explicit list instead. Either way the chosen
set is written to `sources/source_molecules.parquet` so a run is auditable.

## Similarity & the tie flag

Fingerprints are loaded from S3 into one packed-bit NumPy matrix
(N * n_bits/8 bytes) and each source is scored against the whole corpus with
vectorised popcounts; `argpartition` then selects the top-10 without sorting
the rest of the corpus. `src/similarity/tanimoto.py` documents why this
replaced the per-object RDKit path, and the test suite pins the NumPy scores to
RDKit's `BulkTanimotoSimilarity` to 1e-6.

The self-match is excluded, results are ordered by score desc (chembl_id as a
stable tie-breaker), and the top-10 are kept. If more molecules share the 10th
(last) largest score than fit in the remaining slots, every returned row at
that boundary score is flagged `has_duplicates_of_last_largest_score = TRUE`.

## Views

| # | View | Requirement |
|---|------|-------------|
| 7a | `gold.v_avg_similarity_per_source` | Average similarity per source |
| 7b | `gold.v_avg_alogp_deviation` | Average alogp deviation of target from source |
| 8a | `gold.v_pivot_random_sources` (via `gold.refresh_pivot_random_sources()`) | Pivot of 10 random sources |
| 8b | `gold.v_similar_with_neighbors` | Next-most-similar + second-most-similar (one query) |
| 8c | `gold.v_avg_similarity_grouping` | Avg similarity over GROUPING SETS, NULL becomes 'TOTAL', no UNION |

`fact_molecule_similarity` stores only surrogate keys, so every view joins
`dim_molecule` to resolve `chembl_id` - the natural keys live in exactly one
place.
