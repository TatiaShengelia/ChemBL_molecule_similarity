"""Tests for vectorised Tanimoto scoring and top-N selection with the tie flag."""
import numpy as np
from rdkit import DataStructs

from src.fingerprints.morgan import (
    fingerprint_from_smiles,
    fingerprint_to_bytes,
    packed_to_array,
)
from src.similarity.tanimoto import bulk_tanimoto, popcounts, select_top_n

SMILES = [
    "CC(=O)OC1=CC=CC=C1C(=O)O",       # aspirin
    "CC(=O)NC1=CC=C(O)C=C1",          # paracetamol
    "CCO",                            # ethanol
    "CC(C)CC1=CC=C(C=C1)C(C)C(=O)O",  # ibuprofen
    "C1=CC=CC=C1",                    # benzene
]


def _matrix(smiles_list):
    fps = [fingerprint_from_smiles(s) for s in smiles_list]
    matrix = np.vstack([packed_to_array(fingerprint_to_bytes(fp)) for fp in fps])
    return fps, matrix


def test_matches_rdkit_bulk_tanimoto():
    """The NumPy implementation must agree with RDKit's reference to 1e-6.

    This is the load-bearing test for the vectorised rewrite: it pins the fast
    path to the library implementation it replaced.
    """
    fps, matrix = _matrix(SMILES)
    for i in range(len(SMILES)):
        got = bulk_tanimoto(matrix[i], matrix)
        want = DataStructs.BulkTanimotoSimilarity(fps[i], fps)
        assert np.allclose(got, want, atol=1e-6)


def test_self_similarity_is_one():
    _, matrix = _matrix(SMILES)
    scores = bulk_tanimoto(matrix[0], matrix)
    assert scores[0] == 1.0
    assert np.all((scores >= 0.0) & (scores <= 1.0))


def test_chunking_does_not_change_results():
    _, matrix = _matrix(SMILES)
    whole = bulk_tanimoto(matrix[0], matrix, chunk_size=1000)
    chunked = bulk_tanimoto(matrix[0], matrix, chunk_size=2)
    assert np.array_equal(whole, chunked)


def test_precomputed_popcounts_match():
    _, matrix = _matrix(SMILES)
    assert np.array_equal(
        bulk_tanimoto(matrix[0], matrix),
        bulk_tanimoto(matrix[0], matrix, popcounts(matrix)),
    )


def test_empty_fingerprints_score_zero_not_nan():
    matrix = np.zeros((2, 256), dtype=np.uint8)
    scores = bulk_tanimoto(matrix[0], matrix)
    assert np.array_equal(scores, np.zeros(2, dtype=np.float32))


# --- top-N selection ------------------------------------------------------
def test_select_top_n_orders_and_limits():
    top = select_top_n(["T1", "T2", "T3", "T4"], np.array([0.9, 0.5, 0.7, 0.1]), top_n=2)
    assert [r["target_chembl_id"] for r in top] == ["T1", "T3"]


def test_select_top_n_excludes_self():
    top = select_top_n(
        ["SELF", "T1", "T2"], np.array([1.0, 0.8, 0.6]), top_n=2, exclude_index=0
    )
    assert "SELF" not in [r["target_chembl_id"] for r in top]
    assert [r["target_chembl_id"] for r in top] == ["T1", "T2"]


def test_ties_broken_by_chembl_id_ascending():
    # Deterministic ordering keeps repeated runs byte-for-byte reproducible.
    top = select_top_n(["T9", "T1", "T5"], np.array([0.5, 0.5, 0.5]), top_n=3)
    assert [r["target_chembl_id"] for r in top] == ["T1", "T5", "T9"]


def test_flag_true_when_excluded_ties_exist():
    # top_n=2, three targets share the boundary score 0.5 -> one is excluded.
    top = select_top_n(["A", "B", "C", "D"], np.array([0.9, 0.5, 0.5, 0.5]), top_n=2)
    flags = {r["target_chembl_id"]: r["has_duplicates_of_last_largest_score"] for r in top}
    # A is above the boundary -> not flagged; B is at the boundary with excluded ties.
    assert flags["A"] is False
    assert flags["B"] is True


def test_flag_false_when_no_excluded_ties():
    top = select_top_n(["A", "B", "C"], np.array([0.9, 0.5, 0.4]), top_n=2)
    assert all(r["has_duplicates_of_last_largest_score"] is False for r in top)


def test_flag_false_when_all_ties_fit_in_top_n():
    # Two boundary ties but both fit within top_n=3 -> no exclusion, no flag.
    top = select_top_n(["A", "B", "C"], np.array([0.9, 0.5, 0.5]), top_n=3)
    assert all(r["has_duplicates_of_last_largest_score"] is False for r in top)


def test_top_n_larger_than_corpus():
    top = select_top_n(["A", "B"], np.array([0.9, 0.5]), top_n=10)
    assert [r["target_chembl_id"] for r in top] == ["A", "B"]


def test_returns_empty_when_only_self_available():
    assert select_top_n(["SELF"], np.array([1.0]), top_n=10, exclude_index=0) == []


def test_scores_are_rounded_to_precision():
    top = select_top_n(["A"], np.array([0.123456789]), top_n=1, precision=6)
    assert top[0]["tanimoto_score"] == 0.123457
