# Column choices & justification

This document explains which columns are ingested and stored at each layer of
the pipeline, and why. The guiding principle is **ingest only what the task
needs**: a lean silver layer keeps ingestion fast and storage small, while the
gold data mart carries exactly the properties the requirements and views depend
on. The bronze layer is the exception - it deliberately keeps everything, so
the narrowing done in silver is reversible.

---

## 1. Silver layer

The full ChEMBL schema has dozens of tables and, in `compound_properties`
alone, ~25 columns. We deliberately ingest **only the four required tables and
only the columns used downstream**, rather than mirroring ChEMBL wholesale.
Rationale: fewer columns = faster paged API ingestion, less storage, and a
staging layer whose shape is driven by actual need rather than by copying
everything "just in case".

### `chembl_id_lookup`
| Column | Why |
|--------|-----|
| `chembl_id` | Natural key; the stable public identifier every other table joins on. |
| `entity_type` | Lets us confirm/filter to `COMPOUND` entries. |
| `entity_id` | Requested for completeness; not exposed by the REST API, so stored NULL. |
| `status` | Molecule lifecycle status (active/obsolete); cheap to keep for provenance. |

### `molecule_dictionary`
| Column | Why |
|--------|-----|
| `chembl_id` | Primary key of the molecule. |
| `pref_name` | Human-readable name, useful for inspecting/demoing results. |
| `molecule_type` | Required by the dimension (6a) to classify each molecule. |

We drop the many other `molecule_dictionary` columns (e.g. `max_phase`,
`therapeutic_flag`, `natural_product`, `chirality`, dozens more) because nothing
in the task uses them.

### `compound_properties`
Only the nine properties the dimension needs (see section 2). All other computed
descriptors in this ChEMBL table (`hba`, `hbd`, `rtb`, `qed_weighted`,
`cx_logd`, `cx_most_apka`, `mw_monoisotopic`, `full_molformula`, ...) are omitted
because they are neither required by 6a nor used by any view.

### `compound_structures`
| Column | Why |
|--------|-----|
| `chembl_id` | Key linking a structure to its molecule. |
| `canonical_smiles` | **The** input to Morgan fingerprinting - the core of the whole similarity task. |
| `standard_inchi_key` | Kept as a stable structural identifier for validation/debugging. |

We omit `molfile` and `standard_inchi` (bulky, redundant with SMILES for our
purposes).

### Key choice: `chembl_id`, not `molregno`
ChEMBL's relational dumps key molecules on the internal integer `molregno`. The
REST web service (our data source) does **not** expose `molregno` - it is
`chembl_id`-centric. We therefore use `chembl_id` as the natural key across the
silver layer. `chembl_id` is also the public, release-stable identifier, which
makes the results portable and human-checkable.

---

## 2. Gold dimension - `dim_molecule` (requirement 6a)

The ten properties are **prescribed by the task**, so the primary justification
is "the specification requires exactly these". What follows is *what* each one
is and *why it belongs* in a molecule dimension, grouped by role:

**Identity & classification**
| Column | Meaning | Role |
|--------|---------|------|
| `chembl_id` | Public molecule identifier | Business key of the dimension |
| `molecule_type` | Small molecule / protein / antibody / ... | Categorises the molecule |

**Physicochemical descriptors** (drug-likeness / property context)
| Column | Meaning | Role |
|--------|---------|------|
| `mw_freebase` | MW of the free-base (parent) form | Size of the active species |
| `alogp` | Calculated lipophilicity (logP) | **Used by view 7b** (alogp deviation) |
| `psa` | Topological polar surface area | Permeability-related descriptor |
| `cx_logp` | ChemAxon logP | Alternative lipophilicity *(NULL in v37 - see below)* |
| `molecular_species` | Acid / base / neutral / zwitterion | Ionisation class *(NULL in v37 - see below)* |
| `full_mwt` | MW of the full molecule incl. salts | Size of the formulated compound |

**Structural counts**
| Column | Meaning | Role |
|--------|---------|------|
| `aromatic_rings` | Number of aromatic rings | **Grouping key in view 8c** |
| `heavy_atoms` | Number of non-H atoms | **Grouping key in view 8c** |

Note that three of these - `alogp`, `aromatic_rings`, `heavy_atoms` - are not
just descriptive: the required analytical views (7b and 8c) compute on them
directly, so they are **functionally necessary**, not merely nice to have. The
remainder give reviewers meaningful chemical context for each molecule in the
top-10 results.

**Dimension scope.** `dim_molecule` contains **only molecules referenced by the
fact table** (as a source or a target), per 6a - it is not a full copy of every
ChEMBL molecule. The loader enforces this by inserting only referenced
`chembl_id`s.

**`cx_logp` and `molecular_species`.** Both are ChemAxon-derived properties that
recent ChEMBL releases (including release 37) no longer publish. We keep the
columns exactly as the spec requires but store NULL, and provide an optional
backfill from an older release (see README section 6c and `src/datamart/backfill.py`).

---

## 3. Gold fact - `fact_molecule_similarity` (requirement 6b)

| Column | Why |
|--------|-----|
| `source_molecule_key`, `target_molecule_key` | Surrogate FKs to `dim_molecule` - the source & target molecule references required by 6b, with referential integrity. |
| `tanimoto_score` | The similarity measure (6b). |
| `has_duplicates_of_last_largest_score` | The boundary-tie flag (6b / requirement 5). |

The fact carries **only surrogate keys and measures**. An earlier version also
denormalised `source_chembl_id`/`target_chembl_id` into the fact for
readability, but that left the natural key in two places and made the surrogate
keys decorative - the views joined on `chembl_id` and never used them. Natural
keys now live solely in the dimension and every view joins through
`molecule_key`, which is the textbook star-schema shape.

The fact holds **only the top-10 targets per source**, which is what every view
in requirements 7-8 operates on. The complete score tables live in S3 (below).

---

## 4. Intermediate files (S3)

**Bronze pages** (`bronze/<resource>/offset-*.jsonl.gz`): the API response
records verbatim - **no column selection at all**. That is the point of the
layer: silver drops columns and coerces types, bronze keeps everything so those
decisions can be revisited without re-contacting ChEMBL. This is also where the
columns omitted from silver (`max_phase`, `qed_weighted`, `molfile`, ...) remain
available should they ever be needed.

**Fingerprint files** (`fingerprints/part-*.parquet`): `chembl_id`,
`canonical_smiles` and `fp` (packed bit-vector, 256 bytes at 2048 bits).
`canonical_smiles` is carried alongside the fingerprint so these objects are
genuinely "files with compound structures" as task step 3 describes, and so the
similarity step never has to return to the database. The packed encoding is
what lets the search load the corpus straight into a NumPy matrix.

**Source molecules** (`sources/source_molecules.parquet`): the `chembl_id`s
this run searched for. Persisted so a run is reproducible and auditable - see
README section 5b for how the default sample is chosen.

**Full similarity tables** (`similarity/full/<chembl_id>.parquet`, req. 4):
`source_chembl_id`, `target_chembl_id`, `tanimoto_score` - the complete score
table for each source molecule. The constant source column is dictionary-encoded.

**Top-10** (`similarity/top10/top10.parquet`, req. 5): source and target
`chembl_id`, score and tie flag - i.e. the fact measures plus natural keys,
before the loader resolves them to surrogate keys.
