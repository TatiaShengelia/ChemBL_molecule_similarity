"""Tests for Morgan fingerprint computation and serialisation."""
import numpy as np
from rdkit import DataStructs

from src.fingerprints.morgan import (
    fingerprint_from_bytes,
    fingerprint_from_smiles,
    fingerprint_to_bytes,
    iter_fingerprints,
    packed_to_array,
)

ASPIRIN = "CC(=O)OC1=CC=CC=C1C(=O)O"


def test_valid_smiles_returns_fp_of_right_size():
    fp = fingerprint_from_smiles(ASPIRIN, radius=2, n_bits=2048)
    assert fp is not None
    assert fp.GetNumBits() == 2048
    assert fp.GetNumOnBits() > 0


def test_invalid_smiles_returns_none():
    assert fingerprint_from_smiles("not_a_molecule") is None
    assert fingerprint_from_smiles("") is None


def test_bytes_round_trip_is_lossless():
    fp = fingerprint_from_smiles(ASPIRIN)
    restored = fingerprint_from_bytes(fingerprint_to_bytes(fp))
    assert DataStructs.TanimotoSimilarity(fp, restored) == 1.0


def test_packed_bytes_are_one_bit_per_bit():
    """2048 bits must serialise to exactly 256 bytes.

    The similarity step reshapes the concatenated blobs into an (N, 256) matrix,
    so a change in this packing would silently corrupt the corpus.
    """
    packed = fingerprint_to_bytes(fingerprint_from_smiles(ASPIRIN, n_bits=2048))
    assert len(packed) == 2048 // 8


def test_packed_to_array_preserves_bit_count():
    fp = fingerprint_from_smiles(ASPIRIN)
    arr = packed_to_array(fingerprint_to_bytes(fp))
    assert arr.dtype == np.uint8
    assert int(np.unpackbits(arr).sum()) == fp.GetNumOnBits()


def test_iter_fingerprints_skips_invalid():
    records = [
        (1, "CHEMBL1", ASPIRIN),
        (2, "CHEMBL2", "garbage"),
        (3, "CHEMBL3", "CCO"),
    ]
    out = list(iter_fingerprints(records))
    assert [r[0] for r in out] == [1, 3]
    assert all(isinstance(r[2], (bytes, bytearray)) for r in out)
