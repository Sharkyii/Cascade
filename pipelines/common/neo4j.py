"""Shared Neo4j Bolt connection helper for the local Kubeflow pipelines.

Defaults match the local docker-compose.yml Neo4j service. Point these
env vars at a different instance (e.g. Neo4j Aura) to run a pipeline
against it instead.
"""

from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Iterator

from neo4j import Driver, GraphDatabase, Session


def default_uri() -> str:
    return os.environ.get("NEO4J_URI", "bolt://localhost:7687")


def default_user() -> str:
    return os.environ.get("NEO4J_USER", "neo4j")


def default_password() -> str:
    return os.environ.get("NEO4J_PASSWORD", "cascade_local_dev")


@contextmanager
def driver(
    uri: str | None = None,
    user: str | None = None,
    password: str | None = None,
) -> Iterator[Driver]:
    d = GraphDatabase.driver(
        uri or default_uri(),
        auth=(user or default_user(), password or default_password()),
    )
    try:
        yield d
    finally:
        d.close()


@contextmanager
def session(
    uri: str | None = None,
    user: str | None = None,
    password: str | None = None,
) -> Iterator[Session]:
    with driver(uri, user, password) as d, d.session() as s:
        yield s
