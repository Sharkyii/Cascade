"""Read API over cascade.resolved_news (postgres/init/003_resolved_news.sql).

    GET /health                          is Postgres reachable?
    GET /companies/{isin}/news           one company's news, newest first
    GET /news                            all resolved news, newest first

List endpoints take `limit` (1-100, default 20) and `cursor`, and return
{"items": [...], "next_cursor": "..."}. Pass next_cursor back to get the
next page; it is null on the last page.

Pagination is keyset (cursor), not OFFSET. The cursor encodes the
(published_ts, content_hash) of the last item on the page, and the next
query asks for rows after it, using the index on
(primary_isin, published_ts DESC, content_hash). Each page costs the same
no matter how deep you go, and rows inserted while you page don't shift
items between pages the way OFFSET would.

    uvicorn services.api.app:app --port 8000
"""

from __future__ import annotations

import base64
import binascii
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Protocol

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

ISIN_PATTERN = r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$"
UNRESOLVED = "UNRESOLVED"

COLUMNS = """content_hash, cluster_id, primary_isin, mentioned_isins, entity_confidence,
    resolution_method, title, body, published_ts, ingested_ts, event_ts"""

# Index order is (published_ts DESC, content_hash ASC), so the query orders
# the same way and the cursor condition reads: older timestamp, or the same
# timestamp with a larger content_hash. The extra `published_ts <= ts` lets
# Postgres start the index scan right at the cursor instead of filtering
# its way there.
COMPANY_FIRST_PAGE = f"""
SELECT {COLUMNS} FROM cascade.resolved_news
WHERE primary_isin = %(isin)s
ORDER BY published_ts DESC, content_hash ASC
LIMIT %(limit)s
"""
COMPANY_NEXT_PAGE = f"""
SELECT {COLUMNS} FROM cascade.resolved_news
WHERE primary_isin = %(isin)s
  AND published_ts <= %(ts)s
  AND (published_ts < %(ts)s OR content_hash > %(hash)s)
ORDER BY published_ts DESC, content_hash ASC
LIMIT %(limit)s
"""
ALL_FIRST_PAGE = f"""
SELECT {COLUMNS} FROM cascade.resolved_news
WHERE primary_isin <> '{UNRESOLVED}'
ORDER BY published_ts DESC, content_hash ASC
LIMIT %(limit)s
"""
ALL_NEXT_PAGE = f"""
SELECT {COLUMNS} FROM cascade.resolved_news
WHERE primary_isin <> '{UNRESOLVED}'
  AND published_ts <= %(ts)s
  AND (published_ts < %(ts)s OR content_hash > %(hash)s)
ORDER BY published_ts DESC, content_hash ASC
LIMIT %(limit)s
"""


# --- cursor ----------------------------------------------------------------


def encode_cursor(published_ts: datetime, content_hash: str) -> str:
    raw = json.dumps({"ts": published_ts.isoformat(), "h": content_hash}).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded))
        ts = datetime.fromisoformat(data["ts"])
        if ts.tzinfo is None:
            raise ValueError("cursor timestamp has no timezone")
        return ts, str(data["h"])
    except (binascii.Error, ValueError, KeyError, TypeError) as exc:
        raise HTTPException(status_code=400, detail="invalid cursor") from exc


# --- storage ---------------------------------------------------------------


class NewsStore(Protocol):
    def ping(self) -> None: ...
    def query(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]: ...


class PostgresStore:
    def __init__(self, dsn: str):
        self.pool = ConnectionPool(
            dsn, min_size=1, max_size=int(os.environ.get("API_DB_POOL_SIZE", "10")), open=False,
            kwargs={"connect_timeout": 5},
        )

    def open(self) -> None:
        self.pool.open(wait=False)

    def close(self) -> None:
        self.pool.close()

    def ping(self) -> None:
        with self.pool.connection(timeout=3) as conn:
            conn.execute("SELECT 1")

    def query(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        with self.pool.connection(timeout=5) as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            return cur.fetchall()


def _serialize(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    for key in ("published_ts", "ingested_ts", "event_ts"):
        if out.get(key) is not None:
            out[key] = out[key].isoformat()
    return out


def _page(store: NewsStore, first_sql: str, next_sql: str, params: dict, limit: int, cursor: str | None) -> dict:
    params = {**params, "limit": limit + 1}  # one extra row tells us whether another page exists
    if cursor:
        ts, content_hash = decode_cursor(cursor)
        rows = store.query(next_sql, {**params, "ts": ts, "hash": content_hash})
    else:
        rows = store.query(first_sql, params)

    has_more = len(rows) > limit
    rows = rows[:limit]
    next_cursor = encode_cursor(rows[-1]["published_ts"], rows[-1]["content_hash"]) if has_more else None
    return {"items": [_serialize(r) for r in rows], "next_cursor": next_cursor}


# --- app -------------------------------------------------------------------


def create_app(store: NewsStore | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if store is None:
            pg = PostgresStore(
                os.environ.get("DATABASE_URL", "postgresql://cascade:cascade_local_dev@localhost:5432/cascade")
            )
            pg.open()
            app.state.store = pg
            yield
            pg.close()
        else:
            app.state.store = store
            yield

    app = FastAPI(title="Cascade news API", lifespan=lifespan)

    def get_store(request: Request) -> NewsStore:
        return request.app.state.store

    # The pool runs blocking psycopg calls, so these are plain `def`
    # endpoints: FastAPI runs them in its threadpool.

    @app.get("/health")
    def health(store: NewsStore = Depends(get_store)):
        try:
            store.ping()
        except Exception as exc:  # noqa: BLE001 -- any failure means "not healthy"
            return JSONResponse(status_code=503, content={"status": "unavailable", "postgres": str(exc)[:200]})
        return {"status": "ok", "postgres": "ok"}

    @app.get("/companies/{isin}/news")
    def company_news(
        isin: str = Path(pattern=ISIN_PATTERN, description="12-character ISIN, e.g. INE002A01018"),
        limit: int = Query(20, ge=1, le=100),
        cursor: str | None = Query(None),
        store: NewsStore = Depends(get_store),
    ):
        return _page(store, COMPANY_FIRST_PAGE, COMPANY_NEXT_PAGE, {"isin": isin}, limit, cursor)

    @app.get("/news")
    def all_news(
        limit: int = Query(20, ge=1, le=100),
        cursor: str | None = Query(None),
        store: NewsStore = Depends(get_store),
    ):
        return _page(store, ALL_FIRST_PAGE, ALL_NEXT_PAGE, {}, limit, cursor)

    return app


app = create_app()
