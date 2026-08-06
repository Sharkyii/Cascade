"""Shared Postgres connection helper for the local Kubeflow pipelines.

Defaults match the local docker-compose.yml Postgres service. Point
DATABASE_URL at a different instance (e.g. Neon) to run a pipeline
against it instead.
"""

from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Iterator

import psycopg
from psycopg import Connection


def default_connection_string() -> str:
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://cascade:cascade_local_dev@localhost:5432/cascade",
    )


@contextmanager
def connect(connection_string: str | None = None) -> Iterator[Connection]:
    conn = psycopg.connect(connection_string or default_connection_string())
    try:
        yield conn
    finally:
        conn.close()
