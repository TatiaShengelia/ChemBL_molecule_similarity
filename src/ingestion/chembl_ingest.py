"""Deprecated: ingestion now uses the ChEMBL REST web service.

This module previously loaded from a manually restored PostgreSQL dump. The
pipeline was switched to the automated API ingestor so that data fetch is a
first-class pipeline step (no manual download). Kept only as a compatibility
re-export; import from ``src.ingestion.chembl_api`` directly in new code.
"""
from src.ingestion.chembl_api import ingest_all  # noqa: F401
