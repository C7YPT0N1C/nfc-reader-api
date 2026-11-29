#!/usr/bin/env python3
"""Command-line client for the NFC API.

  nfc status                     server + every reader at a glance (exit 1 if anything is down)
  nfc readers                    full detail for each reader / agent
  nfc taps  [--uid UID] [--reader ID] [--since 2h|7d|2026-11-29] [--until ...] [-n 20]
  nfc cards [--since 7d] [-n 100]

Installed in the API's Docker image as `nfc`, so from Coolify's terminal for the
API container (or `docker exec <container> nfc status`) it works with no setup:
it talks to the API on localhost and uses the container's own DASHBOARD_TOKEN.

Overrides (flag or env var), e.g. to run it from another machine:
  --api    NFC_API              default http://127.0.0.1:8000
  --token  NFC_DASHBOARD_TOKEN  default: $DASHBOARD_TOKEN
Add --json to any command for raw JSON.
"""

import argparse
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone

import requests


# --- formatting ---------------------------------------------------------------

def local_time(value: str | None) -> str:
    if not value:
        return "-"
    return datetime.fromisoformat(value).astimezone().strftime("%Y-%m-%d %H:%M:%S")


def ago(value: str | None) -> str:
    if not value:
        return "never"
    secs = int((datetime.now(timezone.utc) - datetime.fromisoformat(value)).total_seconds())
    return duration(max(secs, 0)) + " ago"


def duration(secs: int) -> str:
    d, rem = divmod(secs, 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    if d:
        return f"{d}d {h}h"
    if h:
        return f"{h}h {m}m"
    if m:
        return f"{m}m {s}s"
    return f"{s}s"


def table(rows: list[dict], columns: list[tuple[str, str]]) -> None:
    """columns: [(key, heading), ...]"""
    if not rows:
        print("(nothing)")
        return
    cells = [["-" if r.get(k) is None else str(r[k]) for k, _ in columns] for r in rows]
    widths = [max(len(h), *(len(c[i]) for c in cells)) for i, (_, h) in enumerate(columns)]
    print("  ".join(h.ljust(w) for (_, h), w in zip(columns, widths)))
    print("  ".join("-" * w for w in widths))
    for c in cells:
        print("  ".join(v.ljust(w) for v, w in zip(c, widths)).rstrip())


def parse_when(text: str) -> str:
    """'30m', '2h', '7d' (ago) or an ISO date/time (local time if no zone) -> ISO UTC."""
    m = re.fullmatch(r"(\d+)\s*([smhdw])", text.strip().lower())
    if m:
        secs = int(m[1]) * {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[m[2]]
        dt = datetime.now(timezone.utc) - timedelta(seconds=secs)
    else:
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            raise argparse.ArgumentTypeError(f"can't read time {text!r}: use 2h, 7d or 2026-11-29T14:00")
        if dt.tzinfo is None:
            dt = dt.astimezone()          # treat as local time
    return dt.astimezone(timezone.utc).isoformat()


# --- API access ---------------------------------------------------------------

class Api:
    def __init__(self, base: str, token: str | None):
        self.base = base.rstrip("/")
        self.session = requests.Session()
        if token:
            self.session.headers["Authorization"] = f"Bearer {token}"

    def get(self, path: str, quiet_errors: bool = False, **params):
        params = {k: v for k, v in params.items() if v is not None}
        try:
            r = self.session.get(self.base + path, params=params, timeout=10)
        except requests.RequestException as e:
            if quiet_errors:
                return None
            sys.exit(f"can't reach API at {self.base}: {e.__class__.__name__}")
        if r.status_code in (401, 403):
            sys.exit("API refused the request: set --token / NFC_DASHBOARD_TOKEN")
        if quiet_errors and r.status_code == 503:
            return r.json().get("detail")
        if not r.ok:
            sys.exit(f"API error {r.status_code}: {r.text[:300]}")
        return r.json()


# --- commands -----------------------------------------------------------------

def cmd_status(api: Api, a) -> int:
    health = api.get("/health", quiet_errors=True)
    readers = api.get("/readers") if health else []
    if a.json:
        print(json.dumps({"server": health, "readers": readers}, indent=2))
    else:
        if health is None:
            print(f"Server    DOWN   can't reach {api.base}")
        else:
            print(f"Server    {health['status'].upper():<6} v{health['version']}, up {duration(health['uptime_s'])}  ({api.base})")
            print(f"Database  {'OK' if health['db'] else 'DOWN'}")
        if readers:
            print()
            rows = [{
                "reader_id": r["reader_id"],
                "agent": r["agent"].upper() if r["agent"] != "online" else "online",
                "device": ("connected" if r["device_ok"] else "MISSING") if r["agent"] == "online" else "-",
                "pending": r["pending"] if r["agent"] == "online" else None,
                "last_tap": ago(r["last_tap"]),
            } for r in readers]
            table(rows, [("reader_id", "READER"), ("agent", "AGENT"), ("device", "NFC READER"),
                         ("pending", "QUEUED"), ("last_tap", "LAST TAP")])
    problems = (
        health is None or not health.get("db")
        or any(r["agent"] != "online" or not r["device_ok"] for r in readers)
    )
    return 1 if problems else 0


def cmd_readers(api: Api, a) -> int:
    readers = api.get("/readers")
    if a.json:
        print(json.dumps(readers, indent=2))
        return 0
    for i, r in enumerate(readers):
        if i:
            print()
        print(f"{r['reader_id']}")
        print(f"  agent        {r['agent']}" + (f"  (last heard {ago(r['last_seen'])})" if r["last_seen"] else ""))
        print(f"  host         {r['hostname'] or '-'}")
        print(f"  agent up     {ago(r['agent_started']).removesuffix(' ago') if r['agent_started'] else '-'}"
              + ("  (as of last heartbeat)" if r["agent"] == "offline" else ""))
        print(f"  NFC reader   {r['device'] or ('NOT DETECTED' if r['agent'] == 'online' else '-')}")
        print(f"  queued taps  {r['pending'] if r['pending'] is not None else '-'}")
        print(f"  last tap     {local_time(r['last_tap'])}  {r['last_uid'] or ''}".rstrip())
        print(f"  taps (24h)   {r['taps_24h']}")
    return 0


def cmd_taps(api: Api, a) -> int:
    rows = api.get("/taps", uid=a.uid, reader_id=a.reader, since=a.since, until=a.until, limit=a.n)
    if a.json:
        print(json.dumps(rows, indent=2))
        return 0
    for r in rows:
        r["when"] = local_time(r["tapped_at"])
    table(rows, [("when", "TIME"), ("reader_id", "READER"), ("uid", "UID"), ("id", "ID")])
    return 0


def cmd_cards(api: Api, a) -> int:
    rows = api.get("/cards", since=a.since, limit=a.n)
    if a.json:
        print(json.dumps(rows, indent=2))
        return 0
    for r in rows:
        r["first"] = local_time(r["first_seen"])
        r["last"] = local_time(r["last_seen"])
    table(rows, [("uid", "UID"), ("taps", "TAPS"), ("last", "LAST SEEN"),
                 ("last_reader", "LAST READER"), ("first", "FIRST SEEN")])
    return 0


# --- entry point --------------------------------------------------------------

def main() -> None:
    p = argparse.ArgumentParser(prog="nfc", description="Check and query the NFC tap system.")
    p.add_argument("--api", default=os.environ.get("NFC_API", "http://127.0.0.1:8000"),
                   help="API base URL (env NFC_API, default http://127.0.0.1:8000)")
    p.add_argument("--token",
                   default=os.environ.get("NFC_DASHBOARD_TOKEN") or os.environ.get("DASHBOARD_TOKEN"),
                   help="dashboard token (env NFC_DASHBOARD_TOKEN, else DASHBOARD_TOKEN)")
    p.add_argument("--json", action="store_true", help="print raw JSON")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status", help="server and readers at a glance").set_defaults(fn=cmd_status)
    sub.add_parser("readers", help="full detail per reader").set_defaults(fn=cmd_readers)

    t = sub.add_parser("taps", help="recent taps, newest first")
    t.add_argument("--uid", help="only this card (04A1B2, 04:a1:b2, ...)")
    t.add_argument("--reader", help="only this reader")
    t.add_argument("--since", type=parse_when, help="e.g. 30m, 2h, 7d, 2026-11-29")
    t.add_argument("--until", type=parse_when, help="same formats as --since")
    t.add_argument("-n", type=int, default=20, help="how many (default 20, max 1000)")
    t.set_defaults(fn=cmd_taps)

    c = sub.add_parser("cards", help="every card seen, most recent first")
    c.add_argument("--since", type=parse_when, help="only count taps since, e.g. 7d")
    c.add_argument("-n", type=int, default=100, help="how many (default 100)")
    c.set_defaults(fn=cmd_cards)

    a = p.parse_args()
    sys.exit(a.fn(Api(a.api, a.token), a))


if __name__ == "__main__":
    main()
