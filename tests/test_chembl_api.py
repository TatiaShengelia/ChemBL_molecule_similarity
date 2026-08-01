"""Tests for ChEMBL API record mappers and paginated client (mocked HTTP)."""
import threading

import pytest

from src.ingestion.chembl_api import (
    ChemblApiClient,
    _to_float,
    _to_int,
    map_id_lookup,
    map_molecule,
)
from src.ingestion.rate_limiter import RateLimiter


def test_value_coercion():
    assert _to_float("3.14") == 3.14
    assert _to_float(None) is None
    assert _to_float("") is None
    assert _to_float("n/a") is None
    assert _to_int("5") == 5
    assert _to_int(None) is None


def test_map_molecule_full_record():
    rec = {
        "molecule_chembl_id": "CHEMBL25",
        "pref_name": "ASPIRIN",
        "molecule_type": "Small molecule",
        "molecule_properties": {
            "mw_freebase": "180.16", "alogp": "1.31", "psa": "63.60",
            "cx_logp": "1.24", "molecular_species": "ACID",
            "full_mwt": "180.16", "aromatic_rings": 1, "heavy_atoms": 13,
        },
        "molecule_structures": {
            "canonical_smiles": "CC(=O)Oc1ccccc1C(=O)O",
            "standard_inchi_key": "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
        },
    }
    out = map_molecule(rec)
    assert out["dictionary"] == ("CHEMBL25", "ASPIRIN", "Small molecule")
    assert out["properties"][0] == "CHEMBL25"
    assert out["properties"][2] == 1.31          # alogp coerced to float
    assert out["properties"][7] == 1             # aromatic_rings int
    assert out["structures"][1] == "CC(=O)Oc1ccccc1C(=O)O"


def test_map_molecule_missing_sections():
    rec = {"molecule_chembl_id": "CHEMBL_X", "molecule_properties": None,
           "molecule_structures": None}
    out = map_molecule(rec)
    assert out["dictionary"][0] == "CHEMBL_X"
    assert out["properties"] is None
    assert out["structures"] is None


def test_map_id_lookup():
    rec = {"chembl_id": "CHEMBL25", "entity_type": "COMPOUND", "status": "ACTIVE"}
    assert map_id_lookup(rec) == ("CHEMBL25", "COMPOUND", None, "ACTIVE")


def _fake_client(monkeypatch, pages, workers=1):
    """A client whose _get() returns canned pages and records the params sent.

    Pages are served by *offset* rather than call order, so the same fake works
    for the serial and concurrent paths.
    """
    seen = []
    lock = threading.Lock()

    def fake_get(self, path, params=None):
        with lock:
            seen.append(params)
        index = params["offset"] // params["limit"]
        return pages[index] if index < len(pages) else {"page_meta": {}}

    monkeypatch.setattr(ChemblApiClient, "_get", fake_get)
    client = ChemblApiClient(
        "https://example.org", RateLimiter(1000), fetch_workers=workers
    )
    return client, seen


def test_client_follows_pagination(monkeypatch):
    pages = [
        {"molecules": [{"molecule_chembl_id": "A"}, {"molecule_chembl_id": "B"}],
         "page_meta": {"total_count": 3}},
        {"molecules": [{"molecule_chembl_id": "C"}],
         "page_meta": {"total_count": 3}},
    ]
    client, seen = _fake_client(monkeypatch, pages)
    client.page_size = 2
    ids = [r["molecule_chembl_id"] for r in client.iter_records("molecule", "molecules")]
    assert ids == ["A", "B", "C"]
    assert len(seen) == 2


def test_paging_uses_explicit_offsets(monkeypatch):
    """Explicit offsets (not page_meta.next) are what make the ingest resumable."""
    pages = [
        {"molecules": [{"molecule_chembl_id": "A"}, {"molecule_chembl_id": "B"}],
         "page_meta": {"total_count": 4}},
        {"molecules": [{"molecule_chembl_id": "C"}, {"molecule_chembl_id": "D"}],
         "page_meta": {"total_count": 4}},
    ]
    client, seen = _fake_client(monkeypatch, pages)
    client.page_size = 2
    list(client.iter_pages("molecule", "molecules"))
    assert [p["offset"] for p in seen] == [0, 2]
    assert all(p["limit"] == 2 for p in seen)


def test_iter_pages_resumes_from_start_offset(monkeypatch):
    pages = [
        {"molecules": [{"molecule_chembl_id": "C"}],
         "page_meta": {"total_count": 3}},
    ]
    client, seen = _fake_client(monkeypatch, pages)
    out = list(client.iter_pages("molecule", "molecules", start_offset=2))
    assert seen[0]["offset"] == 2
    # The yielded offset is the NEXT one to request -- i.e. what gets checkpointed.
    assert out[0][0] == 3


def test_iter_pages_stops_on_empty_page(monkeypatch):
    pages = [
        {"molecules": [{"molecule_chembl_id": "A"}], "page_meta": {}},
        {"molecules": [], "page_meta": {}},
    ]
    client, seen = _fake_client(monkeypatch, pages)
    client.page_size = 1  # the fake serves pages by offset // limit
    assert len(list(client.iter_pages("molecule", "molecules"))) == 1
    assert len(seen) == 2


def _numbered_pages(n_pages, per_page=2):
    """n_pages pages of `per_page` records, ids R0, R1, ... in order."""
    total = n_pages * per_page
    return [
        {
            "molecules": [
                {"molecule_chembl_id": f"R{p * per_page + i}"} for i in range(per_page)
            ],
            "page_meta": {"total_count": total},
        }
        for p in range(n_pages)
    ]


# --- concurrent fetching --------------------------------------------------
def test_concurrent_yields_pages_in_strict_offset_order(monkeypatch):
    """The checkpoint invariant depends on this: pages may be *fetched* out of
    order, but must be *yielded* in order, or a resume could skip a page."""
    pages = _numbered_pages(8)
    client, _seen = _fake_client(monkeypatch, pages, workers=4)
    client.page_size = 2

    offsets = [off for off, _records in client.iter_pages("molecule", "molecules")]
    assert offsets == sorted(offsets)
    assert offsets == [2, 4, 6, 8, 10, 12, 14, 16]


def test_concurrent_returns_identical_records_to_serial(monkeypatch):
    pages = _numbered_pages(8)

    serial_client, _ = _fake_client(monkeypatch, pages, workers=1)
    serial_client.page_size = 2
    serial = [r["molecule_chembl_id"]
              for r in serial_client.iter_records("molecule", "molecules")]

    concurrent_client, _ = _fake_client(monkeypatch, pages, workers=4)
    concurrent_client.page_size = 2
    concurrent = [r["molecule_chembl_id"]
                  for r in concurrent_client.iter_records("molecule", "molecules")]

    assert concurrent == serial
    assert serial == [f"R{i}" for i in range(16)]


def test_concurrent_stops_at_empty_page_without_yielding_beyond(monkeypatch):
    pages = _numbered_pages(3)
    for page in pages:
        page["page_meta"] = {}  # no total_count: must rely on the empty page
    client, _seen = _fake_client(monkeypatch, pages, workers=4)
    client.page_size = 2

    out = list(client.iter_pages("molecule", "molecules"))
    assert [off for off, _ in out] == [2, 4, 6]


def test_concurrent_respects_start_offset(monkeypatch):
    pages = _numbered_pages(8)
    client, _seen = _fake_client(monkeypatch, pages, workers=4)
    client.page_size = 2

    out = list(client.iter_pages("molecule", "molecules", start_offset=10))
    assert [off for off, _ in out] == [12, 14, 16]
    assert out[0][1][0]["molecule_chembl_id"] == "R10"


def test_total_count_is_recorded_for_progress_logging(monkeypatch):
    pages = _numbered_pages(4)
    client, _seen = _fake_client(monkeypatch, pages, workers=4)
    client.page_size = 2

    list(client.iter_pages("molecule", "molecules"))
    assert client.total_count == 8


def test_worker_failure_propagates_and_does_not_skip(monkeypatch):
    """If a page ultimately fails, the run must stop rather than silently
    advance past it -- otherwise the checkpoint would record a gap."""
    pages = _numbered_pages(6)
    client, _seen = _fake_client(monkeypatch, pages, workers=3)
    client.page_size = 2

    original = ChemblApiClient._get

    def flaky(self, path, params=None):
        if params["offset"] == 6:
            raise RuntimeError("page 3 is broken")
        return original(self, path, params)

    monkeypatch.setattr(ChemblApiClient, "_get", flaky)

    yielded = []
    with pytest.raises(RuntimeError, match="page 3 is broken"):
        for off, _records in client.iter_pages("molecule", "molecules"):
            yielded.append(off)

    # Everything before the bad page was yielded; nothing after it.
    assert yielded == [2, 4, 6]


def test_id_lookup_filter_is_sent(monkeypatch):
    pages = [{"chembl_id_lookups": [], "page_meta": {}}]
    client, seen = _fake_client(monkeypatch, pages)
    list(
        client.iter_pages(
            "chembl_id_lookup", "chembl_id_lookups", filters={"entity_type": "COMPOUND"}
        )
    )
    assert seen[0]["entity_type"] == "COMPOUND"
