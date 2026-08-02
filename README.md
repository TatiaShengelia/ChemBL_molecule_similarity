# ChEMBL Molecule Similarity Search

Identify the **top-10 most structurally similar molecules** for a chosen set of
ChEMBL molecules, using RDKit Morgan fingerprints and Tanimoto similarity,
orchestrated with Airflow, stored across a bronze/silver/gold medallion DWH in
AWS S3 and PostgreSQL.

- **ETL/DWH:** medallion layers - `bronze` (raw API pages in S3), `silver` and
  `gold` (star schema) in PostgreSQL
- **Orchestration:** Apache Airflow (LocalExecutor) via Docker Compose
- **Storage:** AWS S3 for fingerprints and similarity Parquet files
- **Chemistry:** RDKit Morgan fingerprints (radius=2, nBits=2048), Tanimoto
- **Alerts:** Microsoft Teams webhook on task failure

See [`docs/architecture.md`](docs/architecture.md) for the full design and S3 layout.

---

## 1. Prerequisites

- Docker + Docker Compose
- ~30 GB free disk (full ChEMBL PostgreSQL dump + fingerprints)
- An AWS S3 bucket and credentials with write access to the target prefix
- Python 3.10 (only needed to run the tests locally)

## 2. Configuration

Copy the example env file and fill in your values:

```bash
cp .env.example .env
```

Key variables (see `.env.example` for the full list):

| Variable | Purpose |
|----------|---------|
| `S3_BUCKET`, `S3_PREFIX` | Target bucket and `final_task/shengelia_tatia` prefix |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION` | S3 credentials |
| `CHEMBL_API_*` | ChEMBL REST API base URL, rate limit, page size |
| `INGEST_MOLECULE_LIMIT`, `INGEST_ID_LOOKUP_LIMIT` | Optional per-endpoint ingest caps (the two endpoints page independently) |
| `DWH_*` | Connection to the target DWH (`chembl_dwh`) |
| `FP_RADIUS`, `FP_NBITS`, `CHOSEN_MOLECULE_LIMIT`, `TOP_N`, `SCORING_CHUNK_SIZE` | Pipeline parameters |
| `SOURCE_IDS_PATH` | Optional explicit list of source molecules (see section 5b) |
| `TEAMS_WEBHOOK_URL` | **Failure-alert webhook - see below** |

### Where to put the Teams webhook

Paste your Microsoft Teams **Incoming Webhook** URL into your **local `.env`
only**, as `TEAMS_WEBHOOK_URL=...`. It is read at runtime by
`src/notifications/teams.py`. `.env` is git-ignored, so the webhook is **never
committed**. If the variable is empty, the pipeline still runs and simply skips
notifications.

## 3. Ingestion (ChEMBL REST web service)

Data is fetched from the ChEMBL REST API
(<https://www.ebi.ac.uk/chembl/api/data/>) **automatically inside the pipeline**
- there is no manual download. The `ingest_chembl` task pages through the API
and loads the 4 required entities into the `silver` schema:

* `molecule` endpoint --> `molecule_dictionary`, `compound_properties`,
  `compound_structures` (each molecule record carries all three, nested)
* `chembl_id_lookup` endpoint (filtered to `entity_type=COMPOUND`) -->
  `chembl_id_lookup`

Because the API is keyed by `chembl_id` (molregno is not exposed), the silver
tables use `chembl_id` as their natural key.

A **rate limiter** (`src/ingestion/rate_limiter.py`) caps request throughput
(default 5 req/s, `CHEMBL_RATE_LIMIT_PER_SEC`) and requests retry with
exponential backoff on 429/5xx responses, so ingestion stays polite and robust.

Ingesting the full corpus (~2.4M molecules) is many thousand paged requests and
takes a while. For development, cap each endpoint with `INGEST_MOLECULE_LIMIT`
and `INGEST_ID_LOOKUP_LIMIT` in `.env` (e.g. `1000`); leave them empty for a
full run.

### Ingest throughput

A full molecule ingest moves ~2.9M records of ~3.9 KB each - roughly **9 GB of
uncompressed JSON**. That, not the pipeline, is the cost. Measured against the
live API:

| Lever | Result |
|---|---|
| Deep-offset pagination | Not a factor - offsets 0 to 2M all respond in ~4s |
| `only=` field selection | 18% fewer bytes, **no** time saved |
| Nested `only=` to drop `molfile` | Not supported; silently ignored |
| gzip (`Accept-Encoding`) | Not served by ChEMBL |
| **Parallel page fetches** | **1.84x measured** (4 workers) |

So `CHEMBL_FETCH_WORKERS` (default 4) is the one lever that works. Pages are
fetched concurrently but **committed in strict offset order**, so the
checkpoint stays gap-free and a resume can never skip a page. Set it to `1` for
the original serial behaviour.

More than 4 workers gains little: ChEMBL contends with itself, and individual
request throughput drops as workers are added. Even at 4 the pipeline runs at
~0.4 req/s against the 5 req/s limit it sets for itself.

Expect several hours for a full ingest. The spec requires the REST API; ChEMBL
also publishes bulk database dumps, which would make this minutes, but those
are out of scope by requirement 1.

### Resuming an interrupted ingest

Rows are committed every `db_batch` rows rather than in one long transaction,
and the offset of the last committed page is recorded in
`silver.ingest_checkpoint`. If the task fails or you stop it, **just re-run the
DAG** - it picks up where it left off instead of re-fetching hours of data.
Re-loading a page is harmless (every insert is `ON CONFLICT DO NOTHING`).

For the same reason the DDL is idempotent (`CREATE TABLE IF NOT EXISTS`):
`init_dwh` runs at the start of every DAG run and must never drop data that
took hours to ingest. To rebuild the schemas from scratch, drop them
explicitly:

```bash
docker compose exec postgres psql -U airflow -d chembl_dwh -c "DROP SCHEMA IF EXISTS silver CASCADE; DROP SCHEMA IF EXISTS gold CASCADE;"
```

Note that a run capped by `INGEST_*_LIMIT` is *not* marked complete, so a later
run continues past the cap. Clear `silver.ingest_checkpoint` if you want a
capped run to start over.

## 4. Launch

**Before your first run, check `.env` has all four of these:**

| Variable | Why |
|---|---|
| `S3_BUCKET` | Must be your real bucket, not the `de-school-bucket` placeholder |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | Needed by `check_s3_access`, the first task |
| `AWS_SESSION_TOKEN` | Only if the key ID starts with `ASIA` (temporary/AWS Academy credentials). Leave empty for an `AKIA` key |
| `INGEST_MOLECULE_LIMIT` | e.g. `1000` for a quick test run |
| `INGEST_ID_LOOKUP_LIMIT` | e.g. `1000` - **separate cap**; without it this endpoint ingests all ~2.4M rows |

**On Linux, set your uid first** so the container can write task logs into the
bind-mounted `./logs` (the Airflow image runs as UID 50000; Docker would create
the directory root-owned). Not needed on Docker Desktop for Windows/macOS:

```bash
echo "AIRFLOW_UID=$(id -u)" >> .env
```

### Step 1 - start the stack

```bash
docker compose build
```

```bash
docker compose up -d
```

> **This starts Airflow. It does not run the pipeline.** The DAG is defined with
> `schedule=None` and starts paused, so **nothing is ingested and
> nothing is written to S3 until you trigger it by hand** in Step 3. If you run
> `docker compose up` and then find the S3 prefix empty and the `silver`/`gold`
> schemas missing, that is expected - you have not reached Step 3 yet.

> **Edited `.env` after the containers started?** `env_file` is read only at
> container start, so re-create them or your change has no effect:
> `docker compose up -d --force-recreate`

### Step 2 - check the stack is healthy

```bash
docker compose ps
```

Expect `postgres` healthy, `airflow-init` exited `0`, and webserver + scheduler
running. If the DAG later fails to appear in the UI, that is an import error:
`docker compose logs airflow-scheduler`.

### Step 3 - trigger the DAG

1. Open <http://localhost:8080> and log in with `AIRFLOW_ADMIN_USER` /
   `AIRFLOW_ADMIN_PASSWORD` from your `.env` (defaults: `admin` / `admin`).
2. Find **`chembl_molecule_similarity`** in the DAG list. It shows as *Paused*.
3. Click the **toggle on the far left** to un-pause it.
4. Click the **▶ play button on the right** --> *Trigger DAG*.

Only now does anything happen. Task order:

```
check_s3_access --> init_dwh --> ingest_chembl --> build_fingerprints
    --> similarity_search --> load_datamart --> backfill_legacy_properties --> create_views
```

`check_s3_access` runs first on purpose. It verifies the bucket exists, is
yours, and that the prefix is writable - otherwise a typo in `S3_BUCKET` would
only surface at the first upload in `build_fingerprints`, i.e. *after* the
multi-hour ingest. It never creates a bucket: auto-creating would turn a typo
into a silently-created junk bucket instead of a loud failure.

### Why there is no schedule

The DAG is declared `schedule=None` - manual trigger only. That is a decision,
not an omission.

A full run takes several hours and depends entirely on a third-party service
that demonstrably goes down (the ChEMBL API returned HTTP 500 for roughly an
hour during development). Putting that on a cron would mean runs starting while
the previous one is still going, or firing into a dead upstream and burning
retries unattended. `max_active_runs=1` would then be suppressing a problem the
schedule created. ChEMBL itself publishes roughly one release a quarter, so
there is no daily or hourly cadence worth tracking.

To schedule it anyway, set `schedule` to a cron expression or a `timedelta` -
for example `schedule="@monthly"`. Everything else in the pipeline already
supports unattended operation: the ingest checkpoints and resumes, the DDL is
idempotent, and every task alerts on failure.

### Re-running a single stage

You do not have to re-run the whole chain. In the Airflow UI, click the task you
want to start from, choose **Clear**, and tick **Downstream**. That task and
everything after it re-run inside the existing DAG run, leaving earlier work
untouched.

This is the normal way to iterate: `similarity_search` onward takes minutes,
while `ingest_chembl` and `build_fingerprints` are the expensive stages and
rarely need repeating. `ingest_chembl` is cheap to re-run in any case - it reads
`silver.ingest_checkpoint`, sees the endpoint is complete, and returns
immediately.

### Step 4 - watch it

Open the **Graph** tab; tasks turn green as they pass. `check_s3_access`
finishes in ~2 seconds and is your fast confirmation that `S3_BUCKET` and the
IAM permissions are correct. Click any task --> **Log** to see its output.

With both `INGEST_*_LIMIT` values set to `1000` the whole run takes about five
minutes. With them empty it is a full-corpus run and takes hours - see section 3.

## 4b. Troubleshooting the first run

| Symptom | Cause | Fix |
|---|---|---|
| S3 prefix empty, `silver`/`gold` relations don't exist | The DAG has not been triggered. `docker compose up` only starts Airflow | Step 3 above |
| `check_s3_access` fails immediately | Wrong `S3_BUCKET`, bucket owned by another account, or missing `s3:PutObject` | Read the task Log - the error names which one |
| `check_s3_access` fails with `InvalidAccessKeyId` | Either the key is wrong, **or** they are temporary (`ASIA...`) credentials missing their session token | If the key ID starts with `ASIA`, set `AWS_SESSION_TOKEN` too; if it starts with `AKIA`, leave that empty |
| Changed `.env` but nothing changed | `env_file` is read only at container start | `docker compose up -d --force-recreate` |
| `ingest_chembl` runs far longer than expected | The two endpoints are capped **separately**. Setting only `INGEST_MOLECULE_LIMIT` leaves `chembl_id_lookup` uncapped (~2.4M rows) | Set **both** `INGEST_MOLECULE_LIMIT` and `INGEST_ID_LOOKUP_LIMIT` |
| DAG missing from the UI | Import error in the DAG file | `docker compose logs airflow-scheduler` |
| `airflow-init` restarting forever | Usually a DB connection problem (the admin-user step is already `\|\| true`) | `docker compose logs airflow-init` |
| Task failed but no Teams alert | `TEAMS_WEBHOOK_URL` empty - alerting is skipped by design, the failure is still recorded | Set the webhook, or ignore in dev |

> **No manual PostgreSQL install is needed.** `docker compose` runs a
> `postgres:15` container that hosts two databases: `airflow` (Airflow metadata)
> and `chembl_dwh` (the DWH), the latter created automatically on first boot by
> `docker/init-dwh-db.sh`. The `init_dwh` task then builds the `silver` and
> `gold` schemas inside `chembl_dwh`.

## 5. What lands in S3

Uploaded automatically by the pipeline (no manual step needed):

```
s3://de-school-educational-data/final_task/shengelia_tatia/
├── _preflight.txt                        # written by check_s3_access
├── bronze/
│   ├── molecule/offset-*.jsonl.gz        # raw API pages, landed as-is
│   └── chembl_id_lookup/offset-*.jsonl.gz
├── fingerprints/
│   ├── part-*.parquet                    # chembl_id, canonical_smiles, fp
│   └── _manifest.json                    # the parts THIS run wrote
├── sources/source_molecules.parquet      # the molecules this run searched for
└── similarity/
    ├── full/<source_chembl_id>.parquet   # full similarity table per molecule
    └── top10/top10.parquet               # top-10 per source with tie flag
```

The fingerprint files carry `canonical_smiles` alongside the packed
fingerprint, so they are genuinely "files with compound structures" (task step
3) and the similarity step reads structures and fingerprints from S3 in one go.

**About `_manifest.json`.** Part files are named deterministically
(`part-00000`, `part-00001`, ...) and overwritten by name, so if an earlier run
produced *more* parts, the leftovers would still be sitting in the prefix. The
similarity step therefore reads only the parts named in the manifest rather
than listing the prefix, and the manifest also records `n_bits` - so changing
`FP_NBITS` without rebuilding fails loudly instead of corrupting the corpus
matrix.

Re-running with a *different* set of source molecules also leaves the previous
run's `similarity/full/*.parquet` behind. Nothing reads those (the loader only
consumes `top10.parquet`), and `similarity_search` logs a warning listing them.
They are reported rather than deleted because the documented IAM policy grants
Get/Put/List but not `s3:DeleteObject`.

### How much space a full run needs

S3 has no size limit and no "space remaining" figure - storage is billed per
GB-month, so the only real constraint is any budget the course has set.

| Output | Estimate |
|--------|----------|
| `similarity/full/` | ~3-4 GB (100 files * ~2.4M rows; this dominates) |
| `fingerprints/` | ~0.6-0.8 GB (fingerprint bits are high-entropy and compress poorly) |
| `bronze/` | ~1-2 GB gzipped |
| everything else | negligible |

**Total ~6-7 GB.** Set `BRONZE_ENABLED=false` to drop the bronze portion, or
lower `CHOSEN_MOLECULE_LIMIT` while testing - `similarity/full/` scales
linearly with it.

To measure what has been used:

```bash
aws s3 ls s3://de-school-educational-data/final_task/shengelia_tatia/ --recursive --summarize --human-readable
```

## 5b. Which 100 molecules are searched, and why

The task specifies *how many* source molecules to search for, not *which* - the
choice is ours. The default is a **deterministic pseudo-random sample**:

```sql
SELECT chembl_id FROM silver.compound_structures
WHERE canonical_smiles IS NOT NULL
ORDER BY md5(chembl_id) LIMIT 100
```

Hashing spreads the picks across the whole corpus while staying byte-for-byte
reproducible between runs. The obvious alternative, `ORDER BY chembl_id`, sorts
lexicographically - `CHEMBL1, CHEMBL10, CHEMBL100, ...` - and would return only
the oldest and smallest molecules in the database, which is both a biased
sample and a much less interesting one for the analytical views.

To search a specific set instead, point `SOURCE_IDS_PATH` at a `.txt` (one
chembl_id per line), `.csv` or `.parquet` file with a `chembl_id` column, local
or `s3://`. Either way, the chosen set is written to
`sources/source_molecules.parquet` so any run can be reproduced and audited.

> **If you run the steps outside Docker / want to upload manually**, point
> `S3_BUCKET`/`S3_PREFIX` at your bucket and the code will `put_object` under
> that prefix. Make sure the IAM user has `s3:PutObject`, `s3:GetObject` and
> `s3:ListBucket` on `arn:aws:s3:::de-school-educational-data/final_task/shengelia_tatia/*`.

## 6. Querying the results

### Connecting to the DWH

The DWH runs in the `postgres` container. Connect either from inside Docker or
from a client on your host (the container maps port `5432`).

From the command line (inside the container):

```bash
docker compose exec postgres psql -U airflow -d chembl_dwh
```

From a host client (psql, DBeaver, PyCharm Database, pgAdmin, ...):

```
Host: localhost   Port: 5432
Database: chembl_dwh
User: <DWH_USER>  Password: <DWH_PASSWORD>     # both from your .env
```

(These defaults come from `docker-compose.yaml` / `.env`; change them there if
you like.) Then run the view queries:


```sql
-- 7a average similarity per source
SELECT * FROM gold.v_avg_similarity_per_source;
-- 7b average alogp deviation
SELECT * FROM gold.v_avg_alogp_deviation;
-- 8a pivot of 10 random sources
SELECT * FROM gold.v_pivot_random_sources;
-- 8b next & second most similar
SELECT * FROM gold.v_similar_with_neighbors;
-- 8c grouped averages (no UNION, NULL becomes TOTAL)
SELECT * FROM gold.v_avg_similarity_grouping;
```

The pivot view (8a) has a data-dependent column list, so it is generated by
`gold.refresh_pivot_random_sources()`. The `create_views` task runs
`sql/views/03_pivot_random_sources.sql`, whose trailing `DO` block calls that
function whenever the fact table has rows - so the view is rebuilt on every
pipeline run. To re-roll the random pick by hand at any time:

```sql
SELECT gold.refresh_pivot_random_sources();
```

> **Using an external PostgreSQL (e.g. AWS RDS) instead of the Docker one:**
> point the `DWH_*` variables in `.env` at your instance - no code changes. The
> pipeline only creates/owns the `silver` and `gold` schemas, so make sure those
> schema names are free there. (Keep Airflow's own metadata on the Docker
> `postgres`; don't move it to your external DB.)

## 6b. DWH layers (medallion)

Three layers, following the medallion convention:

| Layer | Where | Contents |
|-------|-------|----------|
| Bronze | S3 `bronze/` | Raw ChEMBL API pages, landed as-is (gzipped JSON Lines) before any parsing |
| Silver | PostgreSQL `silver` | The 4 required ChEMBL entities, cleansed and typed, plus `ingest_checkpoint` |
| Gold | PostgreSQL `gold` | `dim_molecule` + `fact_molecule_similarity` (star schema) and the 5 views |

**Bronze lives in object storage, not PostgreSQL.** That is the standard
medallion pattern, not a compromise: the landed payloads are semi-structured
JSON that nothing queries relationally, and S3 is far cheaper per GB than a
database. `src/ingestion/chembl_api.py` writes each page to
`bronze/<resource>/offset-XXXXXXXX.jsonl.gz` *before* parsing it.

**Why bronze earns its place here.** The silver layer is genuinely cleansed,
not raw - the ingestor splits the nested API payload, coerces types and drops
unused columns before anything is stored. In particular, a value that
`_to_float` cannot parse becomes an indistinguishable NULL. Without bronze,
recovering from a mapper bug or auditing one of those NULLs would mean
re-ingesting the whole corpus from the API, which takes hours. With bronze, the
original payload is on disk and silver can be rebuilt from it.

Keys are deterministic, so a resumed or repeated ingest overwrites rather than
duplicates. A full run lands roughly 1-2 GB gzipped; set `BRONZE_ENABLED=false`
to skip it if bucket storage is ever constrained (at the cost of the
replayability described above).

So the overall shape is:

```
bronze (S3) --> silver (PostgreSQL) --> fingerprints + full similarity (S3) --> gold (PostgreSQL)
```

Note that the middle of the pipeline is also object storage: the full
similarity output is ~2.4M rows *per source molecule*, which belongs in S3
rather than a database.

## 6c. Data note: `cx_logp` and `molecular_species`

The gold dimension keeps all 10 required properties, but two of them -
**`cx_logp`** and **`molecular_species`** - are ChemAxon-derived fields that
recent ChEMBL releases (including release 37, the current one) **no longer
publish**. They are absent from the web service, so the pipeline stores them as
**NULL**. The columns are retained in `gold.dim_molecule` exactly as the spec
requires; they simply carry no value for release-37 data.

**Optional backfill from an older release.** If you have access to an older
ChEMBL release that still contains these columns, set `LEGACY_PROPS_PATH` in
`.env` to a Parquet/CSV file (local path or `s3://bucket/key`) with columns
`chembl_id, cx_logp, molecular_species`. The `backfill_legacy_properties` DAG
task then fills the NULLs for matching molecules. If the variable is empty the
task is a no-op. See `src/datamart/backfill.py` for how to export the lookup
from, e.g., a ChEMBL 33 database.

## 6d. Why these columns?

The rationale for every column ingested and stored at each layer - the `silver`
tables, the `dim_molecule` dimension (requirement 6a), the fact table (6b) and
the S3 intermediate files - is documented in
[`docs/COLUMN_CHOICES.md`](docs/COLUMN_CHOICES.md). In short: the silver layer
ingests only the columns used downstream, and the dimension carries exactly the
ten spec-mandated properties - three of which (`alogp`, `aromatic_rings`,
`heavy_atoms`) are consumed directly by the required views.

## 7. Tests

```bash
pip install -r requirements-dev.txt
pytest                 # 100 tests; 95 pass locally, 5 need Airflow (see below)
flake8 .               # PEP8 / style
mypy .                 # static type checking
```

Covered: Morgan fingerprinting and packed-bit serialisation, Tanimoto scoring
(pinned to RDKit's reference implementation to 1e-6), top-N selection and the
tie flag, the ChEMBL client's paging/resume logic, bronze landing, the S3
preflight check, config loading, the S3 store and the full similarity step
(all against `moto`'s mock S3), and the gold loader's SQL shape. DAG-integrity
tests need Airflow, which is not a project dependency, so `test_dag_integrity.py`
skips outside the container. Depending on your pytest version that appears as
either `1 skipped` (the module skipped as a unit) or `5 skipped` (its five test
functions counted individually) - both mean the same thing. Run them properly
with:

```bash
docker compose run --rm airflow-scheduler pytest /opt/airflow/project/tests
```

## 8. Project layout

```
config/            static YAML config
dags/              Airflow DAG
docker/            Dockerfile + DWH init script
sql/ddl/           silver + gold DDL
sql/views/         the 5 analytical views
src/               ingestion, fingerprints, similarity, datamart, s3, notifications
tests/             pytest suite
```

## 9. Example results

All output below is from a full run against ChEMBL via the REST web service.

| | |
|---|---|
| Molecules ingested | 2,921,148 (`molecule` endpoint `total_count`) |
| `chembl_id_lookup` rows | 3,081,236 (`entity_type=COMPOUND`) |
| Source molecules searched | 100 (deterministic sample - see section 5b) |
| Fact rows | 1,000 (100 sources * top-10) |
| Mean Tanimoto | 0.6919 |
| Score range | 0.3585 - 1.0000 |
| Rows carrying the tie flag | 35 |

### Top-10 output (requirements 4 and 5)

From `similarity/top10/top10.parquet`:

```
   source_chembl_id target_chembl_id  tanimoto_score  has_duplicates_of_last_largest_score
0       CHEMBL50790      CHEMBL46780        0.671875                                 False
1       CHEMBL50790      CHEMBL46434        0.592105                                 False
2       CHEMBL50790     CHEMBL298578        0.585714                                 False
3       CHEMBL50790     CHEMBL299743        0.577465                                 False
4       CHEMBL50790     CHEMBL300305        0.563380                                 False
5       CHEMBL50790     CHEMBL299580        0.562500                                 False
6       CHEMBL50790      CHEMBL48517        0.541667                                 False
7       CHEMBL50790      CHEMBL48882        0.535211                                 False
8       CHEMBL50790      CHEMBL48717        0.534247                                 False
9       CHEMBL50790     CHEMBL299515        0.513889                                 False
10    CHEMBL4575022    CHEMBL4438736        0.740741                                 False
11    CHEMBL4575022      CHEMBL78797        0.660377                                 False
12    CHEMBL4575022    CHEMBL4559845        0.602941                                 False
```

**Sanity check - the top hit is a genuine close analog.** For source
`CHEMBL50790` the best match is `CHEMBL46780`:

```
CHEMBL50790  CN(c1ccc2c(c1)nc(Cc1ccc(C(=N)N)cc1)n2C)S(=O)(=O)c1ccccc1
CHEMBL46780  Cn1c(Cc2ccc(C(=N)N)cc2)nc2cc(NS(=O)(=O)c3ccccc3)ccc21
```

Both carry the same N-methylbenzimidazole core, the same benzamidine arm
(`Cc1ccc(C(=N)N)cc1`) and the same phenylsulfonamide; they differ essentially by
one N-methyl. The neighbour chembl_ids also cluster (`46xxx`, `48xxx`,
`298-300xxx`) - because ChEMBL IDs follow deposition order, that means the
search recovered congeneric series from structure alone.

### The `has_duplicates_of_last_largest_score` flag (requirement 5)

All ten targets for `CHEMBL5566095`:

```
    source     |    target     | tanimoto_score | flag
---------------+---------------+----------------+------
 CHEMBL5566095 | CHEMBL5563225 |       0.822581 | f
 CHEMBL5566095 | CHEMBL5563558 |       0.772727 | f
 CHEMBL5566095 | CHEMBL5589667 |       0.772727 | f
 CHEMBL5566095 | CHEMBL5569474 |       0.761194 | f
 CHEMBL5566095 | CHEMBL5573730 |       0.761194 | f
 CHEMBL5566095 | CHEMBL5565769 |       0.757576 | f
 CHEMBL5566095 | CHEMBL5571658 |       0.757576 | f
 CHEMBL5566095 | CHEMBL5572524 |       0.757576 | f
 CHEMBL5566095 | CHEMBL5574403 |       0.750000 | f
 CHEMBL5566095 | CHEMBL5574098 |       0.746269 | t
```

Only the 10th-place score is flagged: further molecules share `0.746269` and
were cut off. The three mid-list tie groups (`0.772727` x2, `0.761194` x2,
`0.757576` x3) are correctly *not* flagged, because all of them fit inside the
top-10 and nothing was excluded at those scores.

### Why some pairs score exactly 1.0000

Perfect scores between distinct chembl_ids are expected. Requirement 2 specifies
**binary** Morgan fingerprints (radius=2, nBits=2048), which record *which* atom
environments are present, not how many. An unbranched alkyl chain stops
producing new radius-2 environments after ~6 carbons, so homologs collapse to
identical bit vectors:

```
   chembl_id   |                 canonical_smiles                  | chain
---------------+--------------------------------------------------+-------
 CHEMBL2079201 | CCCCCCCCCCCC[n+]1ccc(-c2cc[n+](C)cc2)cc1         | C12
 CHEMBL2078653 | CCCCCCCCCCCCCC[n+]1ccc(-c2cc[n+](C)cc2)cc1       | C14
 CHEMBL2079348 | CCCCCCCCCCCCCCCC[n+]1ccc(-c2cc[n+](C)cc2)cc1     | C16
 CHEMBL2078663 | CCCCCCCCCCCCCCCCCC[n+]1ccc(-c2cc[n+](C)cc2)cc1   | C18
 CHEMBL2078660 | CCCCCCCCCCCCCCCCCCCC[n+]1ccc(-c2cc[n+](C)cc2)cc1 | C20
```

This 4,4′-bipyridinium series differs only in chain length, and every pair
scores 1.0. Count-based fingerprints would separate them, at the cost of
deviating from the specified configuration. (Morgan also ignores stereochemistry
by default, which collapses stereoisomers the same way.)

### Data mart (requirement 6)

`gold.dim_molecule` - only molecules referenced by the fact table:

```
   chembl_id   | molecule_type  | mw_freebase | alogp |  psa  | full_mwt | aromatic_rings | heavy_atoms
---------------+----------------+-------------+-------+-------+----------+----------------+-------------
 CHEMBL10073   | Small molecule |      272.35 |  3.05 | 53.85 |   272.35 |              2 |          20
 CHEMBL105534  | Small molecule |      399.51 |  4.76 | 38.77 |   399.51 |              2 |          29
 CHEMBL1076624 | Small molecule |      526.67 |  4.63 | 48.91 |   642.74 |              2 |          38
 CHEMBL1076625 | Small molecule |      526.67 |  4.63 | 48.91 |   642.74 |              2 |          38
```

`cx_logp` and `molecular_species` are omitted above because they are NULL for
release-37 data - see section 6c.

### 7a - average similarity per source

```
 source_chembl_id | avg_similarity_score | n_targets
------------------+----------------------+-----------
 CHEMBL4522933    |             0.972770 |        10
 CHEMBL2079201    |             0.946963 |        10
 CHEMBL3728769    |             0.902702 |        10
 CHEMBL262172     |             0.881906 |        10
 CHEMBL3657037    |             0.875255 |        10
```

`CHEMBL2079201` ranks second precisely because of the homolog effect above.

### 7b - average alogp deviation of neighbours from the source

```
 source_chembl_id | avg_alogp_abs_deviation | avg_alogp_signed_deviation
------------------+-------------------------+----------------------------
 CHEMBL1801589    |                0.130000 |                  -0.084000
 CHEMBL3491826    |                0.181000 |                  -0.157000
 CHEMBL345743     |                0.237000 |                  -0.101000
 CHEMBL5770820    |                0.246000 |                   0.014000
 CHEMBL5075527    |                0.246000 |                   0.168000
```

Both absolute and signed means are reported: the absolute value shows how far
neighbours drift in lipophilicity, the signed value whether they drift
systematically up or down.

### 8a - pivot of 10 random source molecules

Targets down the side, one column per randomly chosen source, similarity in the
cells (11 columns; trimmed here for width):

```
 target_chembl_id | CHEMBL1096593 | CHEMBL3144852 | CHEMBL3728769 | ...
------------------+---------------+---------------+---------------+----
 CHEMBL1094269    |      0.540984 |               |               |
 CHEMBL1094303    |      0.532258 |               |               |
 CHEMBL1095595    |      0.679245 |               |               |
 CHEMBL1095596    |      0.618182 |               |               |
```

The matrix is sparse by nature - a target usually appears in only one source's
top-10, so most cells are empty. Re-roll the random selection with
`SELECT gold.refresh_pivot_random_sources();`.

### 8b - next and second-most-similar target, in one query

```
 source_chembl_id | target_chembl_id | tanimoto_score | next_most_similar_target | second_most_similar_target
------------------+------------------+----------------+--------------------------+----------------------------
 CHEMBL5566095    | CHEMBL5563225    |       0.822581 | CHEMBL5563558            | CHEMBL5563558
 CHEMBL5566095    | CHEMBL5589667    |       0.772727 | CHEMBL5569474            | CHEMBL5563558
 CHEMBL5566095    | CHEMBL5563558    |       0.772727 | CHEMBL5589667            | CHEMBL5563558
 CHEMBL5566095    | CHEMBL5569474    |       0.761194 | CHEMBL5573730            | CHEMBL5563558
```

`next_most_similar_target` walks down the ranking (`LEAD`), while
`second_most_similar_target` is constant per source - the source's overall
runner-up (`NTH_VALUE(..., 2)`).

### 8c - averages over four grouping levels, no UNION

Per source molecule:

```
 source_chembl_id | aromatic_rings | heavy_atoms | avg_similarity_score | n_rows
------------------+----------------+-------------+----------------------+--------
 CHEMBL1096593    | TOTAL          | TOTAL       |             0.569879 |     10
 CHEMBL1099376    | TOTAL          | TOTAL       |             0.788723 |     10
```

Per (aromatic_rings, heavy_atoms):

```
 TOTAL            | 0              | 24          |             0.526168 |     10
 TOTAL            | 0              | 30          |             0.756859 |     10
```

Per heavy_atoms:

```
 TOTAL            | TOTAL          | 14          |             0.631416 |     20
 TOTAL            | TOTAL          | 16          |             0.620008 |     20
```

Whole dataset:

```
 TOTAL            | TOTAL          | TOTAL       |             0.691850 |   1000
```

All four levels come from a single `GROUPING SETS` query with no `UNION`.
`'TOTAL'` is produced via `GROUPING()`, so a genuine NULL in the data stays
NULL rather than being mislabelled as an aggregate.

## 10. Known limitations and trade-offs

Each of these is a deliberate decision or a measured constraint, not an
oversight. The linked section gives the reasoning and the evidence.

| # | Limitation | Why it stands |
|---|---|---|
| 1 | **A full ingest takes hours.** ~2.9M molecule records, ~9 GB of uncompressed JSON, over a REST API | Requirement 1 mandates the web service; ChEMBL's bulk dumps would take minutes but are out of scope. `only=` saves 18% of bytes and no time, nested `only=` is unsupported, and gzip is not served - all measured. Parallel fetching (1.84x) is the only lever that works. See [section 3](#ingest-throughput) |
| 2 | **`cx_logp` and `molecular_species` are always NULL** | ChemAxon-derived fields that ChEMBL release 37 no longer publishes. The columns are kept because requirement 6a names them; `LEGACY_PROPS_PATH` backfills them from an older release if you have one. See [section 6c](#6c-data-note-cx_logp-and-molecular_species) |
| 3 | **Distinct molecules can score exactly 1.0** | Requirement 2 specifies *binary* Morgan fingerprints, which record which atom environments exist, not how many. Alkyl homologs (C12 through C20) and stereoisomers therefore collapse to identical bit vectors. Count-based fingerprints would separate them but deviate from the spec. See [section 9](#why-some-pairs-score-exactly-10000) |
| 4 | **Orphaned `similarity/full/` files are reported, not deleted** | Changing the source set leaves the previous run's per-source tables behind. The documented IAM policy grants Get/Put/List but not `s3:DeleteObject`, so `similarity_search` logs them instead of removing them. Nothing reads them. See [section 5](#5-what-lands-in-s3) |
| 5 | **The two ingest endpoints cap separately** | `INGEST_MOLECULE_LIMIT` does not cap `chembl_id_lookup`; they page independently, so a shared cap would load N unrelated lookup ids. Setting only one is the most common setup mistake. See [section 4b](#4b-troubleshooting-the-first-run) |
| 6 | **No schedule - manual trigger only** | A multi-hour job against an upstream that returned HTTP 500 for an hour during development is a poor fit for cron. See [Why there is no schedule](#why-there-is-no-schedule) |
| 7 | **The 100 source molecules are a sample, not a prescribed set** | The task specifies how many, not which. The default is a deterministic `ORDER BY md5(chembl_id)` sample, overridable via `SOURCE_IDS_PATH`, and the chosen set is written to S3 so any run is reproducible. See [section 5b](#5b-which-100-molecules-are-searched-and-why) |
| 8 | **Only the top-10 pairs reach the data mart** | The full similarity tables are ~2.9M rows *per source molecule* - they live in S3 as Parquet (requirement 4) and are not queryable from SQL. Requirements 7 and 8 operate on the top-10 only |
| 9 | **5 of the 100 tests need Airflow** | `test_dag_integrity.py` skips outside the container, since Airflow is supplied by the Docker image rather than `requirements.txt`. See [section 7](#7-tests) |

Two things that are **not** limitations, though they look like candidates:

- **Bronze is complete.** Every page fetched by `ingest_chembl` is landed before
  parsing, so silver is re-derivable without re-contacting ChEMBL - unless
  `BRONZE_ENABLED=false`, which trades that guarantee for ~1-2 GB of storage.
- **Re-running one stage is supported.** Clear a task with *Downstream* selected
  rather than re-triggering the DAG. See
  [Re-running a single stage](#re-running-a-single-stage).
