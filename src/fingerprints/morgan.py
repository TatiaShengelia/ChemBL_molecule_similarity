"""Morgan (ECFP) fingerprint computation with RDKit.

Fingerprints are computed with radius=2, nBits=2048 (ECFP4-equivalent) and
serialised as **packed bits** (``DataStructs.BitVectToBinaryText``): 2048 bits
become exactly 256 bytes. That format is chosen deliberately over
``ExplicitBitVect.ToBinary()`` because it can be loaded straight into a NumPy
``uint8`` matrix with ``np.frombuffer``, which is what lets
``src/similarity/tanimoto.py`` score the whole corpus vectorised instead of one
RDKit object at a time. It is also ~3x smaller on disk.
"""
from __future__ import annotations

from functools import lru_cache
from typing import Any, Iterable, Iterator, Optional

import numpy as np
from rdkit import Chem, DataStructs, RDLogger
from rdkit.Chem import rdFingerprintGenerator

RDLogger.DisableLog("rdApp.*")  # silence per-molecule parse warnings


@lru_cache(maxsize=8)
def _generator(radius: int, n_bits: int):
    """Cached Morgan generator.

    ``rdFingerprintGenerator`` replaces the deprecated
    ``rdMolDescriptors.GetMorganFingerprintAsBitVect`` (RDKit >= 2022.09).
    Generators are reusable and thread-safe for read-only use, so we build one
    per (radius, n_bits) pair instead of per molecule.
    """
    return rdFingerprintGenerator.GetMorganGenerator(radius=radius, fpSize=n_bits)


def fingerprint_from_smiles(
    smiles: str, radius: int = 2, n_bits: int = 2048
) -> Optional[DataStructs.ExplicitBitVect]:
    """Return the Morgan fingerprint for a SMILES string, or None if invalid."""
    if not smiles:
        return None
    mol = Chem.MolFromSmiles(smiles)
    if mol is None:
        return None
    return _generator(radius, n_bits).GetFingerprint(mol)


def fingerprint_to_bytes(fp: DataStructs.ExplicitBitVect) -> bytes:
    """Serialise a fingerprint to packed bits (n_bits / 8 bytes)."""
    return DataStructs.BitVectToBinaryText(fp)


def fingerprint_from_bytes(blob: bytes) -> DataStructs.ExplicitBitVect:
    """Rebuild an RDKit fingerprint from packed bits."""
    return DataStructs.CreateFromBinaryText(blob)


def packed_to_array(blob: bytes) -> np.ndarray:
    """View packed fingerprint bytes as a 1-D ``uint8`` array (no copy of bits).

    Bit order within each byte is irrelevant for Tanimoto: the metric only ever
    counts set bits of AND/OR results, and the ordering is consistent across
    every fingerprint written by this module.
    """
    return np.frombuffer(blob, dtype=np.uint8)


def iter_fingerprints(
    records: Iterable[tuple[Any, str, str]],
    radius: int = 2,
    n_bits: int = 2048,
) -> Iterator[tuple[Any, str, bytes]]:
    """Yield (id_key, chembl_id, packed_fp_bytes) for each valid (id_key,
    chembl_id, smiles) record. Invalid / unparseable structures are skipped."""
    for id_key, chembl_id, smiles in records:
        fp = fingerprint_from_smiles(smiles, radius=radius, n_bits=n_bits)
        if fp is not None:
            yield id_key, chembl_id, fingerprint_to_bytes(fp)
