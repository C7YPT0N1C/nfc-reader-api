"""NFC tap API.

Env:
  DATABASE_URL     postgres://user:pass@host:5432/db   (required)
  READER_TOKENS    "pi-1:secret1,pi-2:secret2"         (one bearer token per reader)
  DASHBOARD_TOKEN  bearer token for the read endpoints  (optional; unset = open)

Many replicas can be run as the API is stateless, Postgres is the only shared state. Each replica uses up to 10 Postgres connections.
"""

import logging
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format="%(levelname)s:     %(name)s: %(message)s")
log = logging.getLogger("nfc-api")

VERSION = "1.1"
DATABASE_URL = os.environ["DATABASE_URL"]
READER_TOKENS = dict(
    pair.split(":", 1)
    for pair in os.environ.get("READER_TOKENS", "").split(",")
    if ":" in pair
)
DASHBOARD_TOKEN = os.environ.get("DASHBOARD_TOKEN")

HEARTBEAT_TIMEOUT = 90          # agent counts as offline after this many seconds of silence
SCHEMA_LOCK_ID = 7_314_159      # advisory lock: replicas starting together don't race on DDL
STARTED_AT = datetime.now(timezone.utc)

SCHEMA = """
CREATE TABLE IF NOT EXISTS taps (
    id          BIGSERIAL PRIMARY KEY,
    event_id    UUID UNIQUE NOT NULL,
    reader_id   TEXT NOT NULL,
    uid         TEXT NOT NULL,
    tapped_at   TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS taps_tapped_at_idx   ON taps (tapped_at DESC);
CREATE INDEX IF NOT EXISTS taps_uid_time_idx    ON taps (uid, tapped_at DESC);
CREATE INDEX IF NOT EXISTS taps_reader_time_idx ON taps (reader_id, tapped_at DESC);

-- Latest heartbeat from each agent (one row per reader_id).
CREATE TABLE IF NOT EXISTS agents (
    reader_id   TEXT PRIMARY KEY,
    hostname    TEXT,
    device      TEXT,          -- NFC reader name, NULL if no reader is plugged in
    pending     INTEGER,       -- taps queued on the Pi, not yet delivered
    started_at  TIMESTAMPTZ,
    last_seen   TIMESTAMPTZ NOT NULL
);

-- Clean up the live-stream trigger from the previous version, if present.
DROP TRIGGER IF EXISTS taps_notify_trg ON taps;
DROP FUNCTION IF EXISTS taps_notify();
DROP INDEX IF EXISTS taps_uid_idx;
"""


def iso(dt: datetime | None) -> str | None:
    return dt.astimezone(timezone.utc).isoformat() if dt else None


def normalise_uid(uid: str | None) -> str | None:
    """Accept '04:a1:b2', '04 A1 B2' or '04a1b2'; compare as '04A1B2'."""
    return "".join(c for c in uid if c not in ": -").upper() if uid else None


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=10)
    async with app.state.db.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", SCHEMA_LOCK_ID)
            await conn.execute(SCHEMA)
    if not READER_TOKENS:
        log.warning("READER_TOKENS is empty: agents will be rejected")
    yield
    await app.state.db.close()


app = FastAPI(title="NFC API", version=VERSION, lifespan=lifespan)


# --- auth ---------------------------------------------------------------------

def bearer(authorization: str | None = Header(default=None)) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "missing bearer token")
    return authorization.removeprefix("Bearer ").strip()


def check_reader(reader_id: str, token: str) -> None:
    expected = READER_TOKENS.get(reader_id)
    if expected is None or not secrets.compare_digest(token, expected):
        raise HTTPException(403, "unknown reader or bad token")


def require_dashboard(authorization: str | None = Header(default=None)) -> None:
    if DASHBOARD_TOKEN is None:
        return
    if not secrets.compare_digest(bearer(authorization), DASHBOARD_TOKEN):
        raise HTTPException(403, "bad token")


# --- from the agent -----------------------------------------------------------

class TapIn(BaseModel):
    event_id: UUID                                   # made on the Pi; makes retries safe
    reader_id: str = Field(min_length=1, max_length=64)
    uid: str = Field(pattern=r"^[0-9A-F]{8,20}$")    # 4, 7 or 10 byte UIDs as hex
    ts: datetime


class HeartbeatIn(BaseModel):
    reader_id: str = Field(min_length=1, max_length=64)
    hostname: str | None = None
    device: str | None = None       # None = no NFC reader detected
    pending: int = 0
    started_at: datetime | None = None


@app.post("/taps")
async def create_tap(tap: TapIn, token: str = Depends(bearer)):
    check_reader(tap.reader_id, token)
    ts = tap.ts if tap.ts.tzinfo else tap.ts.replace(tzinfo=timezone.utc)
    row = await app.state.db.fetchrow(
        """
        INSERT INTO taps (event_id, reader_id, uid, tapped_at)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (event_id) DO NOTHING
        RETURNING id
        """,
        tap.event_id, tap.reader_id, tap.uid, ts,
    )
    if row is None:
        return {"accepted": True, "duplicate": True}     # a retry of a stored tap
    return {"accepted": True, "duplicate": False, "id": row["id"]}


@app.post("/heartbeat")
async def heartbeat(hb: HeartbeatIn, token: str = Depends(bearer)):
    check_reader(hb.reader_id, token)
    await app.state.db.execute(
        """
        INSERT INTO agents (reader_id, hostname, device, pending, started_at, last_seen)
        VALUES ($1, $2, $3, $4, $5, now())
        ON CONFLICT (reader_id) DO UPDATE SET
            hostname = EXCLUDED.hostname, device = EXCLUDED.device,
            pending = EXCLUDED.pending, started_at = EXCLUDED.started_at,
            last_seen = EXCLUDED.last_seen
        """,
        hb.reader_id, hb.hostname, hb.device, hb.pending, hb.started_at,
    )
    return {"ok": True}


# --- for the CLI --------------------------------------------------------------

@app.get("/health")
async def health():
    """Server status. No auth, so load balancers and Coolify can call it."""
    try:
        await app.state.db.fetchval("SELECT 1")
        db_ok = True
    except Exception:
        db_ok = False
    body = {
        "status": "ok" if db_ok else "degraded",
        "db": db_ok,
        "version": VERSION,
        "started_at": iso(STARTED_AT),
        "uptime_s": int((datetime.now(timezone.utc) - STARTED_AT).total_seconds()),
    }
    if not db_ok:
        raise HTTPException(503, body)
    return body


@app.get("/readers", dependencies=[Depends(require_dashboard)])
async def list_readers():
    """Every configured reader: is its agent alive, is the NFC reader plugged in,
    how many taps are stuck on the Pi, and its latest tap."""
    rows = await app.state.db.fetch(
        """
        SELECT r.reader_id,
               a.hostname, a.device, a.pending, a.started_at, a.last_seen,
               now() - a.last_seen < make_interval(secs => $2) AS online,
               last.uid AS last_uid, last.tapped_at AS last_tap,
               day.n AS taps_24h
        FROM unnest($1::text[]) AS r(reader_id)
        LEFT JOIN agents a ON a.reader_id = r.reader_id
        LEFT JOIN LATERAL (
            SELECT uid, tapped_at FROM taps
            WHERE taps.reader_id = r.reader_id
            ORDER BY tapped_at DESC LIMIT 1
        ) last ON true
        LEFT JOIN LATERAL (
            SELECT count(*) AS n FROM taps
            WHERE taps.reader_id = r.reader_id AND tapped_at > now() - interval '24 hours'
        ) day ON true
        ORDER BY r.reader_id
        """,
        sorted(READER_TOKENS), HEARTBEAT_TIMEOUT,
    )
    out = []
    for r in rows:
        if r["last_seen"] is None:
            agent = "never seen"
        else:
            agent = "online" if r["online"] else "offline"
        out.append({
            "reader_id": r["reader_id"],
            "agent": agent,
            "device": r["device"] if r["online"] else None,
            "device_ok": bool(r["online"] and r["device"]),
            "pending": r["pending"],
            "hostname": r["hostname"],
            "agent_started": iso(r["started_at"]),
            "last_seen": iso(r["last_seen"]),
            "last_tap": iso(r["last_tap"]),
            "last_uid": r["last_uid"],
            "taps_24h": r["taps_24h"],
        })
    return out


@app.get("/taps", dependencies=[Depends(require_dashboard)])
async def list_taps(
    limit: int = Query(50, ge=1, le=1000),
    uid: str | None = None,
    reader_id: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    before_id: int | None = Query(None, description="paging: taps older than this id"),
):
    # Only add the filters actually given, so Postgres picks the right index.
    # Values are always parameters; only fixed clause text goes into the SQL.
    where, args = [], []
    for clause, value in (
        ("uid = {}", normalise_uid(uid)),
        ("reader_id = {}", reader_id),
        ("tapped_at >= {}", since),
        ("tapped_at < {}", until),
        ("id < {}", before_id),
    ):
        if value is not None:
            args.append(value)
            where.append(clause.format(f"${len(args)}"))
    sql = "SELECT id, event_id, reader_id, uid, tapped_at, received_at FROM taps"
    if where:
        sql += " WHERE " + " AND ".join(where)
    args.append(limit)
    sql += f" ORDER BY id DESC LIMIT ${len(args)}"

    rows = await app.state.db.fetch(sql, *args)
    return [
        {
            "id": r["id"],
            "event_id": str(r["event_id"]),
            "reader_id": r["reader_id"],
            "uid": r["uid"],
            "tapped_at": iso(r["tapped_at"]),
            "received_at": iso(r["received_at"]),
        }
        for r in rows
    ]


@app.get("/cards", dependencies=[Depends(require_dashboard)])
async def list_cards(limit: int = Query(100, ge=1, le=1000), since: datetime | None = None):
    """Every card seen, most recent first."""
    rows = await app.state.db.fetch(
        """
        SELECT uid, count(*) AS taps, min(tapped_at) AS first_seen, max(tapped_at) AS last_seen,
               (array_agg(reader_id ORDER BY tapped_at DESC))[1] AS last_reader
        FROM taps
        WHERE $1::timestamptz IS NULL OR tapped_at >= $1
        GROUP BY uid
        ORDER BY last_seen DESC
        LIMIT $2
        """,
        since, limit,
    )
    return [
        {
            "uid": r["uid"],
            "taps": r["taps"],
            "first_seen": iso(r["first_seen"]),
            "last_seen": iso(r["last_seen"]),
            "last_reader": r["last_reader"],
        }
        for r in rows
    ]
