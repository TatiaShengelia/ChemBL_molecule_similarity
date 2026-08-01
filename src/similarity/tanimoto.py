"""Vectorised Tanimoto similarity search and top-N selection.

Fingerprints are held as a single NumPy ``uint8`` matrix of packed bits
(N molecules x n_bits/8 bytes), so scoring one source against the whole corpus
is a handful of array operations rather than N Python-level comparisons.

Why not ``DataStructs.BulkTanimotoSimilarity``: it requires the corpus to live
as N individual ``ExplicitBitVect`` objects (~2-3 GB of Python objects for
ChEMBL) and returns a Python list, which then has to be wrapped in N objects
and fully sorted. At 2.4M molecules x 100 sources that is ~240M allocations and
100 full sorts. The packed matrix is ~614 MB for the same corpus, and
``argpartition`` finds the top 10 without sorting the other 2.4M rows.

Tanimoto for bit vectors:  |A & B| / (|A| + |B| - |A & B|)
"""
from __future__ import annotations

from typing import List, Sequence

import numpy as np

# popcount[b] = number of set bits in byte value b. Indexing a uint8 array with
# this LUT turns "count bits" into a single vectorised gather.
_POPCOUNT = (
    np.unpackbits(np.arange(256, dtype=np.uint8)[:, None], axis=1)
    .sum(axis=1)
    .astype(np.uint8)
)

DEFAULT_CHUNK = 200_000


def popcounts(matrix: np.ndarray, chunk_size: int = DEFAULT_CHUNK) -> np.ndarray:
    """Set-bit count of every row of a packed fingerprint matrix.

    Computed in chunks so the intermediate LUT gather never materialises a
    full copy of the corpus.
    """
    out = np.empty(matrix.shape[0], dtype=np.int32)
    for start in range(0, matrix.shape[0], chunk_size):
        stop = min(start + chunk_size, matrix.shape[0])
        out[start:stop] = _POPCOUNT[matrix[start:stop]].sum(axis=1, dtype=np.int32)
    return out


def bulk_tanimoto(
    query: np.ndarray,
    matrix: np.ndarray,
    matrix_popcounts: np.ndarray | None = None,
    chunk_size: int = DEFAULT_CHUNK,
) -> np.ndarray:
    """Tanimoto score of ``query`` against every row of ``matrix``.

    ``query`` is a 1-D uint8 array of packed bits; ``matrix`` is (N, n_bytes).
    Pass ``matrix_popcounts`` (from :func:`popcounts`) to avoid recomputing the
    corpus bit counts for every source molecule.

    Returns a float32 array of length N. A pair where both fingerprints are
    empty scores 0.0 rather than raising on a zero denominator.
    """
    if matrix_popcounts is None:
        matrix_popcounts = popcounts(matrix, chunk_size)

    query_popcount = int(_POPCOUNT[query].sum())
    out = np.zeros(matrix.shape[0], dtype=np.float32)

    for start in range(0, matrix.shape[0], chunk_size):
        stop = min(start + chunk_size, matrix.shape[0])
        intersection = _POPCOUNT[matrix[start:stop] & query].sum(axis=1, dtype=np.int32)
        union = matrix_popcounts[start:stop] + query_popcount - intersection
        block = out[start:stop]  # view into `out`
        np.divide(
            intersection.astype(np.float32),
            union.astype(np.float32),
            out=block,
            where=union > 0,
        )
    return out


def select_top_n(
    ids: Sequence[str],
    scores: np.ndarray,
    top_n: int = 10,
    exclude_index: int | None = None,
    precision: int = 6,
) -> List[dict]:
    """Return the top-N most similar targets for one source molecule.

    ``exclude_index`` removes the source itself (self-match, score 1.0) from the
    candidate set. When more molecules share the last (N-th largest) score than
    there are remaining slots, every returned row carrying that boundary score
    is flagged ``has_duplicates_of_last_largest_score = True``.

    Ties are broken by chembl_id ascending so repeated runs are reproducible.
    """
    rounded = np.round(np.asarray(scores, dtype=np.float64), precision)
    if exclude_index is not None:
        rounded = rounded.copy()
        rounded[exclude_index] = -1.0  # sentinel below the Tanimoto range [0, 1]

    available = rounded.size - (1 if exclude_index is not None else 0)
    if available <= 0:
        return []
    keep = min(top_n, available)

    # The N-th largest score -- the "last largest" boundary. argpartition costs
    # O(n) and leaves the remaining rows unsorted.
    boundary = float(rounded[np.argpartition(-rounded, keep - 1)[:keep]].min())

    # Every row at or above the boundary, ordered deterministically. This set is
    # `keep` rows plus however many extra molecules tie on the boundary score.
    candidates = np.flatnonzero(rounded >= boundary)
    # .tolist() yields Python ints; indexing a Sequence with a NumPy integer
    # works at runtime but is not what Sequence.__getitem__ accepts.
    candidate_ids = np.array([ids[i] for i in candidates.tolist()])
    candidates = candidates[np.lexsort((candidate_ids, -rounded[candidates]))]
    top = candidates[:keep]

    total_at_boundary = int(np.count_nonzero(rounded == boundary))
    kept_at_boundary = int(np.count_nonzero(rounded[top] == boundary))
    has_excluded_ties = total_at_boundary > kept_at_boundary

    return [
        {
            "target_chembl_id": ids[i],
            "tanimoto_score": float(rounded[i]),
            "has_duplicates_of_last_largest_score": bool(
                rounded[i] == boundary and has_excluded_ties
            ),
        }
        for i in top.tolist()
    ]
