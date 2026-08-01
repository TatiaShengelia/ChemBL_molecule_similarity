"""Thin PostgreSQL helpers (psycopg2) shared across the pipeline."""
from __future__ import annotations

import contextlib
from typing import Iterable, Iterator, Sequence

import psycopg2
from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import execute_values

from src.config import DbConfig


@contextlib.contextmanager
def connect(cfg: DbConfig) -> Iterator[PgConnection]:
    """Yield a psycopg2 connection with commit/rollback handling."""
    conn = psycopg2.connect(
        host=cfg.host,
        port=cfg.port,
        dbname=cfg.dbname,
        user=cfg.user,
        password=cfg.password,
    )
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def run_sql_file(cfg: DbConfig, path: str) -> None:
    """Execute every statement in a .sql file."""
    with open(path, "r", encoding="utf-8") as fh:
        sql = fh.read()
    with connect(cfg) as conn, conn.cursor() as cur:
        cur.execute(sql)


def execute(cfg: DbConfig, sql: str, params: Sequence | None = None) -> None:
    with connect(cfg) as conn, conn.cursor() as cur:
        cur.execute(sql, params)


def fetch_all(cfg: DbConfig, sql: str, params: Sequence | None = None) -> list[tuple]:
    with connect(cfg) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def bulk_insert(
    conn: PgConnection,
    table: str,
    columns: Sequence[str],
    rows: Iterable[Sequence],
    page_size: int = 5000,
) -> int:
    """COPY-like batched INSERT using execute_values.

    Returns the number of rows ACTUALLY inserted. Because the statement is
    ``ON CONFLICT DO NOTHING``, that is not the same as the number of rows
    offered -- re-ingesting an already-loaded page inserts zero. Each
    ``execute_values`` call is sized so it issues exactly one statement, which
    is what makes ``cur.rowcount`` meaningful here.
    """
    cols = ", ".join(columns)
    template = f"INSERT INTO {table} ({cols}) VALUES %s ON CONFLICT DO NOTHING"
    total = 0
    with conn.cursor() as cur:
        batch: list[Sequence] = []
        for row in rows:
            batch.append(row)
            if len(batch) >= page_size:
                execute_values(cur, template, batch, page_size=page_size)
                total += cur.rowcount
                batch.clear()
        if batch:
            execute_values(cur, template, batch, page_size=page_size)
            total += cur.rowcount
    return total
