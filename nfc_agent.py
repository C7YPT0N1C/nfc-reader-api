"""NFC agent for the Raspberry Pi.

Reads UIDs from an ACR1252U over PC/SC and POSTs each tap to the API.
Taps are queued in SQLite first, so nothing is lost while the API is down;
the sender replays them in order with a stable event_id (server dedupes).

Run:
  python3 nfc_agent.py --url https://nfc-api.example/taps --token <secret> --reader-id pi-1

Every option can also come from an env var (NFC_API_URL, NFC_API_TOKEN,
NFC_READER_ID, NFC_QUEUE_PATH); command-line flags win. Ctrl+C to stop.
"""

import argparse
import json
import logging
import os
import signal
import socket
import sqlite3
import sys
import threading
import uuid
from datetime import datetime, timezone

import requests
from smartcard.Exceptions import CardConnectionException, NoCardException
from smartcard.System import readers
from smartcard.util import toHexString

# Set from command-line args / env in main().
API_URL = ""
API_TOKEN = ""
READER_ID = "pi-1"

DEFAULT_QUEUE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "nfc_queue.db")

POLL_INTERVAL = 0.2
HEARTBEAT_INTERVAL = 30   # API marks the agent offline after 90s without one
GET_UID = [0xFF, 0xCA, 0x00, 0x00, 0x00]

log = logging.getLogger("nfc-agent")


class TapQueue:
    """Durable FIFO in SQLite. One short-lived connection per call keeps it thread-safe."""

    def __init__(self, path: str):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self.path = path
        self.wakeup = threading.Event()
        self._exec("PRAGMA journal_mode=WAL")
        self._exec(
            "CREATE TABLE IF NOT EXISTS pending ("
            " seq INTEGER PRIMARY KEY AUTOINCREMENT,"
            " payload TEXT NOT NULL)"
        )

    def _exec(self, sql, args=()):
        conn = sqlite3.connect(self.path, timeout=10)
        try:
            with conn:
                return conn.execute(sql, args).fetchone()
        finally:
            conn.close()

    def put(self, uid: str) -> None:
        payload = {
            "event_id": str(uuid.uuid4()),
            "reader_id": READER_ID,
            "uid": uid,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        self._exec("INSERT INTO pending (payload) VALUES (?)", (json.dumps(payload),))
        self.wakeup.set()

    def peek(self):
        return self._exec("SELECT seq, payload FROM pending ORDER BY seq LIMIT 1")

    def ack(self, seq: int) -> None:
        self._exec("DELETE FROM pending WHERE seq = ?", (seq,))

    def depth(self) -> int:
        return self._exec("SELECT COUNT(*) FROM pending")[0]


def find_reader(stop: threading.Event):
    """Block until a reader is present; prefer the contactless (PICC) interface."""
    warned = False
    while not stop.is_set():
        try:
            found = readers()
        except Exception:
            found = []
        if found:
            return next((r for r in found if "PICC" in str(r)), found[0])
        if not warned:
            log.warning("no reader found (is pcscd running / reader plugged in?); retrying")
            warned = True
        stop.wait(5)
    return None


def read_loop(queue: TapQueue, stop: threading.Event) -> None:
    reader = find_reader(stop)
    if reader is None:
        return
    log.info("using reader: %s", reader)

    last_uid = None  # UID currently resting on the reader; None when field is empty
    while not stop.is_set():
        conn = None
        try:
            conn = reader.createConnection()
            conn.connect()
            data, sw1, sw2 = conn.transmit(GET_UID)
            if (sw1, sw2) == (0x90, 0x00):
                uid = toHexString(data).replace(" ", "")
                if uid != last_uid:          # debounce: one event per presentation
                    last_uid = uid
                    queue.put(uid)
                    log.info("tap %s queued (pending=%d)", uid, queue.depth())
            else:
                log.warning("GET UID failed: SW=%02X%02X", sw1, sw2)
        except (NoCardException, CardConnectionException):
            last_uid = None                  # card removed; next tap of same card counts
        except Exception as e:               # reader unplugged, pcscd restarted, etc.
            log.warning("reader error (%s); re-detecting", e)
            last_uid = None
            stop.wait(1)
            reader = find_reader(stop)
            if reader is None:
                return
            log.info("using reader: %s", reader)
        finally:
            if conn is not None:
                try:
                    conn.disconnect()
                except Exception:
                    pass
        stop.wait(POLL_INTERVAL)


def heartbeat_loop(queue: TapQueue, stop: threading.Event) -> None:
    """Every HEARTBEAT_INTERVAL, tell the API this agent is alive, whether an NFC
    reader is plugged in, and how many taps are still waiting to be sent."""
    started_at = datetime.now(timezone.utc).isoformat()
    hostname = socket.gethostname()
    url = API_URL.rsplit("/", 1)[0] + "/heartbeat"      # .../taps -> .../heartbeat
    session = requests.Session()
    session.headers["Authorization"] = f"Bearer {API_TOKEN}"

    while not stop.is_set():
        try:
            found = readers()
            picc = next((r for r in found if "PICC" in str(r)), found[0] if found else None)
            device = str(picc) if picc else None
        except Exception:
            device = None
        try:
            session.post(url, timeout=5, json={
                "reader_id": READER_ID,
                "hostname": hostname,
                "device": device,
                "pending": queue.depth(),
                "started_at": started_at,
            })
        except requests.RequestException:
            pass        # the sender thread already logs connectivity problems
        stop.wait(HEARTBEAT_INTERVAL)


def send_loop(queue: TapQueue, stop: threading.Event) -> None:
    session = requests.Session()
    session.headers.update({
        "Authorization": f"Bearer {API_TOKEN}",
        "Content-Type": "application/json",
    })
    backoff = 1.0

    while not stop.is_set():
        item = queue.peek()
        if item is None:
            queue.wakeup.wait(5)
            queue.wakeup.clear()
            continue

        seq, payload = item
        try:
            resp = session.post(API_URL, data=payload, timeout=5)
        except requests.RequestException as e:
            log.warning("API unreachable (%s); retry in %.0fs", e, backoff)
            stop.wait(backoff)
            backoff = min(backoff * 2, 30)
            continue

        if resp.ok:
            queue.ack(seq)
            backoff = 1.0
            log.info("sent %s -> %s", json.loads(payload)["uid"], resp.text[:200])
        elif resp.status_code in (400, 422):
            # Malformed: retrying will never succeed. Drop it so the queue doesn't wedge.
            log.error("API rejected tap, dropping: %s %s", resp.status_code, resp.text[:200])
            queue.ack(seq)
        else:
            # 401/403 = config problem, 5xx/429 = server problem: keep it and retry.
            log.warning("API returned %s; retry in %.0fs", resp.status_code, backoff)
            stop.wait(backoff)
            backoff = min(backoff * 2, 30)


def parse_args():
    p = argparse.ArgumentParser(description="Send NFC taps from a PC/SC reader to the API.")
    p.add_argument("--url", default=os.environ.get("NFC_API_URL"),
                   help="API endpoint, e.g. https://nfc-api.example/taps (env NFC_API_URL)")
    p.add_argument("--token", default=os.environ.get("NFC_API_TOKEN"),
                   help="bearer token for this reader (env NFC_API_TOKEN)")
    p.add_argument("--reader-id", default=os.environ.get("NFC_READER_ID", "pi-1"),
                   help="reader name, must match READER_TOKENS on the API (default: pi-1)")
    p.add_argument("--queue", default=os.environ.get("NFC_QUEUE_PATH", DEFAULT_QUEUE),
                   help=f"offline queue file (default: {DEFAULT_QUEUE})")
    p.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    args = p.parse_args()
    if not args.url or not args.token:
        p.error("--url and --token are required (or set NFC_API_URL / NFC_API_TOKEN)")
    return args


def main() -> None:
    global API_URL, API_TOKEN, READER_ID
    args = parse_args()
    API_URL, API_TOKEN, READER_ID = args.url, args.token, args.reader_id

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stdout,
    )
    queue = TapQueue(args.queue)
    stop = threading.Event()

    def shutdown(*_):
        log.info("shutting down")
        stop.set()
        queue.wakeup.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    threads = [
        threading.Thread(target=read_loop, args=(queue, stop), name="reader", daemon=True),
        threading.Thread(target=send_loop, args=(queue, stop), name="sender", daemon=True),
        threading.Thread(target=heartbeat_loop, args=(queue, stop), name="heartbeat", daemon=True),
    ]
    for t in threads:
        t.start()
    log.info("agent started as %s -> %s (pending=%d)", READER_ID, API_URL, queue.depth())
    while not stop.is_set():
        stop.wait(1)
    for t in threads:
        t.join(timeout=5)


if __name__ == "__main__":
    main()
