"""Ingest the 4 required ChEMBL entities from the ChEMBL REST web service.

Source: https://www.ebi.ac.uk/chembl/api/data/ (the official ChEMBL web
service). The pipeline pages through the API automatically -- there is no
manual download step -- and a rate limiter keeps request throughput polite.

The ``molecule`` endpoint returns, per molecule, everything we need for three
silver tables at once:
  * molecule_dictionary  <- molecule_chembl_id, pref_name, molecule_type
  * compound_properties  <- nested ``molecule_properties``
  * compound_structures  <- nested ``molecule_structures``
The ``chembl_id_lookup`` endpoint (filtered to entity_type=COMPOUND) feeds the
fourth table.

Bronze landing
--------------
Every raw API page is written to the bronze layer in S3 -- gzipped JSON Lines,
exactly as the API returned it -- *before* any parsing or type coercion. That
is what makes silver re-derivable without re-contacting ChEMBL: a bug in the
mappers below, or a value that ``_to_float`` silently turned into NULL, can be
investigated and reprocessed from the landed payloads instead of paying for a
multi-hour re-ingest. Keys are deterministic (``offset-XXXXXXXX``), so a
resumed run overwrites rather than duplicates. Disable with BRONZE_ENABLED=false.

Transactions and resumability
-----------------------------
A full ChEMBL ingest is thousands of requests and can run for hours. Rows are
therefore committed every ``db_batch`` rows rather than in one giant
transaction (which would block autovacuum for the whole run and lose all work
on any failure), and the offset of the last committed page is recorded in
``<silver>.ingest_checkpoint`` so an interrupted run resumes where it stopped
instead of restarting from offset 0. Re-inserting an already-loaded page is
harmless: every insert is ``ON CONFLICT DO NOTHING``.

Note: numeric fields come back from the API as strings; they are coerced with
``_to_float`` / ``_to_int`` (returning None on missing/invalid values).
"""
from __future__ import annotations

import logging
import threading
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.config import AppConfig
from src.db import bulk_insert, connect, fetch_all
from src.ingestion.rate_limiter import RateLimiter
from src.s3.client import S3Store

log = logging.getLogger(__name__)

MOLECULE_RESOURCE = "molecule"
ID_LOOKUP_RESOURCE = "chembl_id_lookup"


# --------------------------------------------------------------------------- #
# Value coercion helpers
# --------------------------------------------------------------------------- #
def _to_float(value: Any) -> Optional[float]:
    try:
        return float(value) if value is not None and value != "" else None
    except (TypeError, ValueError):
        return None


def _to_int(value: Any) -> Optional[int]:
    try:
        return int(value) if value is not None and value != "" else None
    except (TypeError, ValueError):
        return None


# --------------------------------------------------------------------------- #
# HTTP client with pagination + retries + rate limiting
# --------------------------------------------------------------------------- #
class ChemblApiClient:
    """Pages a ChEMBL API list endpoint."""

    def __init__(
        self,
        base_url: str,
        rate_limiter: RateLimiter,
        page_size: int = 1000,
        max_retries: int = 5,
        timeout: int = 60,
        fetch_workers: int = 1,
    ):
        self.base_url = base_url.rstrip("/")
        self.page_size = page_size
        self.timeout = timeout
        self.fetch_workers = max(1, fetch_workers)
        # Set from page_meta on the first page of a run; used for progress logs.
        self.total_count: Optional[int] = None
        self._limiter = rate_limiter
        self._max_retries = max_retries
        # requests.Session is not documented as thread-safe, so each fetch
        # thread gets its own (and therefore its own connection pool).
        self._local = threading.local()

    @property
    def _session(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is None:
            session = self._build_session(self._max_retries)
            self._local.session = session
        return session

    @staticmethod
    def _build_session(max_retries: int) -> requests.Session:
        session = requests.Session()
        retry = Retry(
            total=max_retries,
            backoff_factor=1.0,  # 1s, 2s, 4s, ... between retries
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET",),
            respect_retry_after_header=True,
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        session.headers.update({"Accept": "application/json"})
        return session

    def _get(self, path: str, params: Optional[dict] = None) -> dict:
        self._limiter.acquire()
        url = path if path.startswith("http") else f"{self.base_url}{path}"
        resp = self._session.get(url, params=params, timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def _page_params(self, offset: int, filters: Optional[dict]) -> dict:
        params = {"limit": self.page_size, "offset": offset, "format": "json"}
        if filters:
            params.update(filters)
        return params

    def _note_total(self, resource: str, payload: dict) -> None:
        if self.total_count is None:
            total = payload.get("page_meta", {}).get("total_count")
            if total is not None:
                self.total_count = int(total)
                log.info("Endpoint %s reports total_count=%s", resource, self.total_count)

    def iter_pages(
        self,
        resource: str,
        list_key: str,
        filters: Optional[dict] = None,
        start_offset: int = 0,
        workers: Optional[int] = None,
    ) -> Iterator[Tuple[int, List[dict]]]:
        """Yield ``(next_offset, records)`` for each page of a list endpoint.

        Paging uses explicit ``offset`` parameters rather than following the
        API's ``page_meta.next`` link. Both are offset paging under the hood,
        but an explicit offset is a value we can persist as a checkpoint and
        resume from.

        With ``workers > 1``, pages are fetched concurrently but **yielded in
        strict offset order**. That ordering is what keeps the checkpoint
        meaningful: the caller commits in order, so "everything below
        next_offset is committed" stays true and an interrupted run still
        resumes without gaps. ``workers=1`` is the original serial path.
        """
        workers = self.fetch_workers if workers is None else workers
        if workers <= 1:
            yield from self._iter_pages_serial(resource, list_key, filters, start_offset)
        else:
            yield from self._iter_pages_concurrent(
                resource, list_key, filters, start_offset, workers
            )

    def _iter_pages_serial(
        self,
        resource: str,
        list_key: str,
        filters: Optional[dict],
        start_offset: int,
    ) -> Iterator[Tuple[int, List[dict]]]:
        offset = start_offset
        path = f"/chembl/api/data/{resource}.json"
        while True:
            payload = self._get(path, params=self._page_params(offset, filters))
            records = payload.get(list_key, [])
            if not records:
                break
            self._note_total(resource, payload)

            offset += len(records)
            yield offset, records

            if self.total_count is not None and offset >= self.total_count:
                break

    def _iter_pages_concurrent(
        self,
        resource: str,
        list_key: str,
        filters: Optional[dict],
        start_offset: int,
        workers: int,
    ) -> Iterator[Tuple[int, List[dict]]]:
        """Sliding window of in-flight page requests, consumed in order.

        At most ``workers`` requests are outstanding. Results are popped from
        the left of the queue, so a page is only ever yielded once every
        earlier page has been. Over-fetching at the end of the corpus is
        bounded by ``workers - 1`` pages, and those are cancelled once an empty
        page proves we are done.
        """
        path = f"/chembl/api/data/{resource}.json"
        pending: deque[Tuple[int, Future]] = deque()
        next_submit = start_offset

        def fetch(offset: int) -> dict:
            return self._get(path, params=self._page_params(offset, filters))

        with ThreadPoolExecutor(max_workers=workers) as pool:

            def refill() -> None:
                nonlocal next_submit
                while len(pending) < workers:
                    if self.total_count is not None and next_submit >= self.total_count:
                        return
                    pending.append((next_submit, pool.submit(fetch, next_submit)))
                    next_submit += self.page_size

            refill()
            try:
                while pending:
                    page_offset, future = pending.popleft()
                    payload = future.result()
                    records = payload.get(list_key, [])
                    if not records:
                        break
                    self._note_total(resource, payload)

                    yield page_offset + len(records), records
                    refill()
            finally:
                # Stop speculative work on early exit (empty page, caller break,
                # or an exception propagating out of future.result()).
                for _offset, future in pending:
                    future.cancel()

    def iter_records(
        self, resource: str, list_key: str, filters: Optional[dict] = None
    ) -> Iterator[dict]:
        """Flatten :meth:`iter_pages` into a stream of records."""
        for _offset, records in self.iter_pages(resource, list_key, filters):
            yield from records


# --------------------------------------------------------------------------- #
# Record mappers (API JSON -> silver table rows)
# --------------------------------------------------------------------------- #
def map_molecule(record: Dict[str, Any]) -> Dict[str, Optional[tuple]]:
    """Split one molecule record into (dictionary, properties, structures) rows.

    Returns a dict with keys 'dictionary', 'properties', 'structures'; a value
    is None when that section is absent (e.g. no structure)."""
    chembl_id = record.get("molecule_chembl_id")
    props = record.get("molecule_properties") or {}
    struct = record.get("molecule_structures") or {}

    dictionary = (chembl_id, record.get("pref_name"), record.get("molecule_type"))

    # NOTE: cx_logp and molecular_species are ChemAxon-derived properties that
    # recent ChEMBL releases (incl. 37) no longer publish, so props.get(...)
    # returns None -> stored as NULL. See README 'Data note' + optional backfill.
    properties = None
    if record.get("molecule_properties") is not None:
        properties = (
            chembl_id,
            _to_float(props.get("mw_freebase")),
            _to_float(props.get("alogp")),
            _to_float(props.get("psa")),
            _to_float(props.get("cx_logp")),
            props.get("molecular_species"),
            _to_float(props.get("full_mwt")),
            _to_int(props.get("aromatic_rings")),
            _to_int(props.get("heavy_atoms")),
        )

    structures = None
    if struct.get("canonical_smiles"):
        structures = (
            chembl_id,
            struct.get("canonical_smiles"),
            struct.get("standard_inchi_key"),
        )
    return {"dictionary": dictionary, "properties": properties, "structures": structures}


def map_id_lookup(record: Dict[str, Any]) -> tuple:
    return (
        record.get("chembl_id"),
        record.get("entity_type"),
        _to_int(record.get("entity_id")),  # usually absent in the API -> None
        record.get("status"),
    )


# --------------------------------------------------------------------------- #
# Checkpointing
# --------------------------------------------------------------------------- #
def read_checkpoint(cfg: AppConfig, resource: str) -> Tuple[int, bool]:
    """Return ``(next_offset, completed)`` for a resource; (0, False) if new."""
    rows = fetch_all(
        cfg.dwh,
        f"""SELECT next_offset, completed
            FROM {cfg.silver_schema}.ingest_checkpoint
            WHERE resource = %s""",
        (resource,),
    )
    return (int(rows[0][0]), bool(rows[0][1])) if rows else (0, False)


def write_checkpoint(
    conn, schema: str, resource: str, next_offset: int, row_count: int, completed: bool
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            INSERT INTO {schema}.ingest_checkpoint
                (resource, next_offset, row_count, completed, updated_at)
            VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (resource) DO UPDATE
               SET next_offset = EXCLUDED.next_offset,
                   row_count   = EXCLUDED.row_count,
                   completed   = EXCLUDED.completed,
                   updated_at  = now()
            """,
            (resource, next_offset, row_count, completed),
        )


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #
def _client(cfg: AppConfig) -> ChemblApiClient:
    return ChemblApiClient(
        base_url=cfg.api_base_url,
        rate_limiter=RateLimiter(cfg.api_rate_limit_per_sec),
        page_size=cfg.api_page_size,
        max_retries=cfg.api_max_retries,
        fetch_workers=cfg.api_fetch_workers,
    )


def _progress(client: ChemblApiClient, offset: int) -> str:
    """' / 3081236 (41.2%)' when the endpoint reported a total, else ''."""
    if not client.total_count:
        return ""
    return f" / {client.total_count} ({100.0 * offset / client.total_count:.1f}%)"


def _flush(
    conn, table: str, columns: List[str], rows: Iterable[Optional[tuple]]
) -> int:
    """Insert rows, dropping the Nones.

    ``map_molecule`` returns None for a section the API omitted (a molecule with
    no structure, or no properties), so the batches legitimately contain gaps.
    """
    return bulk_insert(conn, table, columns, [r for r in rows if r is not None])


def land_bronze(
    cfg: AppConfig,
    s3: Optional[S3Store],
    resource: str,
    start_offset: int,
    records: List[dict],
) -> Optional[str]:
    """Write one raw API page to the bronze layer, unparsed.

    No-op when bronze is disabled or no S3 store was supplied (unit tests).
    The key is derived from the page's start offset, so re-landing the same
    page after a resume overwrites it instead of creating a duplicate.
    """
    if not cfg.land_bronze or s3 is None:
        return None
    key = cfg.s3.key("bronze", resource, f"offset-{start_offset:08d}.jsonl.gz")
    return s3.put_jsonl_gz(key, records)


def ingest_molecules(
    cfg: AppConfig, client: ChemblApiClient, s3: Optional[S3Store] = None
) -> Dict[str, int]:
    """Stream molecules, landing each raw page in bronze and populating the 3
    molecule-based silver tables."""
    schema = cfg.silver_schema
    counts = {
        "molecule_dictionary": 0,
        "compound_properties": 0,
        "compound_structures": 0,
    }
    start_offset, completed = read_checkpoint(cfg, MOLECULE_RESOURCE)
    if completed:
        log.info("Molecule ingest already marked complete; skipping.")
        return counts
    if start_offset:
        log.info("Resuming molecule ingest from offset %s", start_offset)

    # properties/structures are Optional: the API omits those sections for some
    # molecules, and _flush drops the Nones.
    batch_dict: List[Optional[tuple]] = []
    batch_props: List[Optional[tuple]] = []
    batch_struct: List[Optional[tuple]] = []
    limit = cfg.ingest_molecule_limit
    processed = 0
    next_offset = start_offset

    def flush(conn):
        counts["molecule_dictionary"] += _flush(
            conn, f"{schema}.molecule_dictionary",
            ["chembl_id", "pref_name", "molecule_type"], batch_dict)
        counts["compound_properties"] += _flush(
            conn, f"{schema}.compound_properties",
            ["chembl_id", "mw_freebase", "alogp", "psa", "cx_logp",
             "molecular_species", "full_mwt", "aromatic_rings", "heavy_atoms"],
            batch_props)
        counts["compound_structures"] += _flush(
            conn, f"{schema}.compound_structures",
            ["chembl_id", "canonical_smiles", "standard_inchi_key"], batch_struct)
        batch_dict.clear()
        batch_props.clear()
        batch_struct.clear()

    hit_limit = False
    with connect(cfg.dwh) as conn:
        for next_offset, records in client.iter_pages(
            MOLECULE_RESOURCE, "molecules", start_offset=start_offset
        ):
            # Bronze first: land the payload before anything can transform it.
            land_bronze(
                cfg, s3, MOLECULE_RESOURCE, next_offset - len(records), records
            )
            for record in records:
                rows = map_molecule(record)
                batch_dict.append(rows["dictionary"])
                batch_props.append(rows["properties"])
                batch_struct.append(rows["structures"])
            processed += len(records)

            if len(batch_dict) >= cfg.api_db_batch:
                flush(conn)
                write_checkpoint(
                    conn, schema, MOLECULE_RESOURCE, next_offset,
                    counts["molecule_dictionary"], False,
                )
                conn.commit()  # bound the transaction; keep the work durable
                log.info(
                    "Committed molecules up to offset %s%s",
                    next_offset, _progress(client, next_offset),
                )

            if limit and processed >= limit:
                hit_limit = True
                break

        flush(conn)
        write_checkpoint(
            conn, schema, MOLECULE_RESOURCE, next_offset,
            counts["molecule_dictionary"], not hit_limit,
        )
    log.info("Ingested molecules: %s", counts)
    return counts


def ingest_id_lookup(
    cfg: AppConfig, client: ChemblApiClient, s3: Optional[S3Store] = None
) -> Dict[str, int]:
    """Stream chembl_id_lookup (compounds only) into the silver table.

    Capped by its own INGEST_ID_LOOKUP_LIMIT. It deliberately does NOT reuse
    INGEST_MOLECULE_LIMIT: the two endpoints are paged independently, so a
    shared cap would load N arbitrary lookup ids that mostly do not correspond
    to the N molecules ingested from the other endpoint.
    """
    schema = cfg.silver_schema
    start_offset, completed = read_checkpoint(cfg, ID_LOOKUP_RESOURCE)
    if completed:
        log.info("chembl_id_lookup ingest already marked complete; skipping.")
        return {"chembl_id_lookup": 0}
    if start_offset:
        log.info("Resuming chembl_id_lookup ingest from offset %s", start_offset)

    columns = ["chembl_id", "entity_type", "entity_id", "status"]
    limit = cfg.ingest_id_lookup_limit
    batch: List[tuple] = []
    total = 0
    processed = 0
    next_offset = start_offset
    hit_limit = False

    with connect(cfg.dwh) as conn:
        for next_offset, records in client.iter_pages(
            ID_LOOKUP_RESOURCE,
            "chembl_id_lookups",
            filters={"entity_type": "COMPOUND"},
            start_offset=start_offset,
        ):
            land_bronze(
                cfg, s3, ID_LOOKUP_RESOURCE, next_offset - len(records), records
            )
            batch.extend(map_id_lookup(r) for r in records)
            processed += len(records)

            if len(batch) >= cfg.api_db_batch:
                total += bulk_insert(
                    conn, f"{schema}.chembl_id_lookup", columns, batch)
                batch.clear()
                write_checkpoint(
                    conn, schema, ID_LOOKUP_RESOURCE, next_offset, total, False)
                conn.commit()
                log.info(
                    "Committed chembl_id_lookup up to offset %s%s",
                    next_offset, _progress(client, next_offset),
                )

            if limit and processed >= limit:
                hit_limit = True
                break

        if batch:
            total += bulk_insert(conn, f"{schema}.chembl_id_lookup", columns, batch)
        write_checkpoint(
            conn, schema, ID_LOOKUP_RESOURCE, next_offset, total, not hit_limit)
    log.info("Ingested chembl_id_lookup rows: %s", total)
    return {"chembl_id_lookup": total}


def ingest_all(cfg: AppConfig, s3: Optional[S3Store] = None) -> Dict[str, int]:
    """Full ingestion (requirement 1): all 4 tables via the ChEMBL web service.

    Pass an ``S3Store`` to land raw pages in the bronze layer as it goes.
    """
    client = _client(cfg)
    counts: Dict[str, int] = {}
    counts.update(ingest_id_lookup(cfg, client, s3))
    counts.update(ingest_molecules(cfg, client, s3))
    return counts


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO)
    from src.config import get_config

    _cfg = get_config()
    print(ingest_all(_cfg, S3Store(bucket=_cfg.s3.bucket, region=_cfg.s3.region)))
