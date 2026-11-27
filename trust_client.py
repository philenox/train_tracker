"""
Background STOMP client for the Network Rail TRUST (Train Movement) feed.
Maintains real-time delay estimates for trains, keyed by headcode.

Processes two message types:
  Type 1 (Activation): train_id → headcode mapping
  Type 3 (Movement):   delay in minutes from timetable_variation field

Delay records expire after 4 hours to avoid stale data.
"""

import json
import os
import threading
import time
import zlib
from datetime import datetime, timedelta

import stomp

import datalog
import feed_status
from feed_status import FeedHealth

HOST  = "publicdatafeeds.networkrail.co.uk"
PORT  = 61618
TOPIC = "/topic/TRAIN_MVT_ALL_TOC"

_lock = threading.Lock()

# train_id (10-char TRUST ID) → headcode (4-char signalling ID)
_activations: dict = {}

# train_id → CIF train UID, kept only so the log can join to the timetable
_uids: dict = {}

# Set to fn(headcode) -> bool to choose which trains' messages are logged
log_filter = None

# Activation, cancellation, movement, reinstatement, and changes of origin,
# identity and location
LOGGED_TYPES = {"0001", "0002", "0003", "0005", "0006", "0007", "0008"}

# headcode → {"delay_secs": int, "stanox": str, "updated_at": datetime}
_delays: dict = {}

EXPIRY_SECS         = 4 * 3600
CACHE_PATH          = ".trust_cache.json"
CACHE_SAVE_INTERVAL = 30


def _save_cache():
    with _lock:
        data = {
            hc: {"delay_secs": d["delay_secs"], "updated_at": d["updated_at"].isoformat()}
            for hc, d in _delays.items()
        }
    try:
        with open(CACHE_PATH, "w") as f:
            json.dump(data, f)
    except Exception:
        pass


def _load_cache():
    try:
        with open(CACHE_PATH) as f:
            data = json.load(f)
    except Exception:
        return
    now    = datetime.now()
    loaded = {}
    for hc, d in data.items():
        try:
            ts = datetime.fromisoformat(d["updated_at"])
            if (now - ts).total_seconds() < EXPIRY_SECS:
                loaded[hc] = {"delay_secs": d["delay_secs"], "updated_at": ts}
        except Exception:
            pass
    with _lock:
        _delays.update(loaded)


def get_delay(headcode: str) -> int | None:
    """
    Return delay in seconds for a headcode (positive = late, negative = early).
    Returns None if no recent data is available.
    """
    with _lock:
        rec = _delays.get(headcode)
    if rec is None:
        return None
    age = (datetime.now() - rec["updated_at"]).total_seconds()
    if age > EXPIRY_SECS:
        return None
    return rec["delay_secs"]


def delay_count() -> int:
    """Number of trains with active delay records (for status display)."""
    with _lock:
        cutoff = datetime.now() - timedelta(seconds=EXPIRY_SECS)
        return sum(1 for r in _delays.values() if r["updated_at"] > cutoff)


def _log_row(msg_type: str, body: dict) -> dict | None:
    """The log row for a message, or None if it isn't about a train we watch."""
    def field(key):
        return str(body.get(key) or "").strip()

    train_id = field("train_id")
    ids      = [i for i in (train_id, field("revised_train_id")) if i]
    codes    = [_activations.get(i) or i[2:6] for i in ids]
    if log_filter is None or not any(log_filter(c) for c in codes):
        return None
    return {
        "msg_type":         msg_type,
        "train_id":         train_id,
        "headcode":         codes[0] if train_id else "",
        "train_uid":        _uids.get(train_id, ""),
        "stanox":           field("loc_stanox"),
        "event_type":       field("event_type"),
        "actual_ts_ms":     field("actual_timestamp"),
        "planned_ts_ms":    field("planned_timestamp"),
        "variation_mins":   field("timetable_variation"),
        "variation_status": field("variation_status"),
        # Movements are fully covered above; keep everything for the rarer types
        "body":             "" if msg_type == "0003" else json.dumps(body, separators=(",", ":")),
    }


def _decompress(body):
    if isinstance(body, bytes):
        try:
            return zlib.decompress(body, zlib.MAX_WBITS | 16).decode("utf-8")
        except zlib.error:
            return body.decode("utf-8", errors="replace")
    return body


health = FeedHealth("TRUST", stale_after=600)


class _Listener(stomp.ConnectionListener):
    def __init__(self, conn):
        self.conn = conn

    def on_connected(self, frame):
        hb = next((l for l in self.conn.transport.listeners.values()
                   if hasattr(l, "send_sleep")), None)
        print(f"[trust_client] connected: server heart-beat={frame.headers.get('heart-beat')} "
              f"send_every={getattr(hb, 'send_sleep', None)}s")

    def on_disconnected(self):
        health.disconnected()
        print("[trust_client] disconnected; keepalive thread will reconnect")

    def on_error(self, frame):
        health.error(frame.headers, frame.body)
        print(f"[trust_client] STOMP error: headers={frame.headers} body={frame.body!r}")

    def on_message(self, frame):
        health.message()
        self.conn.ack(frame.headers["message-id"], frame.headers["subscription"])
        try:
            messages = json.loads(_decompress(frame.body))
        except Exception:
            return
        if not isinstance(messages, list):
            messages = [messages]
        rows = []
        for msg in messages:
            header   = msg.get("header", {})
            body     = msg.get("body", {})
            msg_type = header.get("msg_type", "")
            if msg_type == "0001":
                self._handle_activation(body)
            elif msg_type == "0003":
                self._handle_movement(body)
            if datalog.enabled() and msg_type in LOGGED_TYPES:
                row = _log_row(msg_type, body)
                if row:
                    rows.append(row)
        datalog.write("trust", rows)

    def _handle_activation(self, body):
        train_id = body.get("train_id", "").strip()
        # schedule_wtt_id is the headcode (4 chars) + a check character, e.g. "1G331"
        wtt_id   = body.get("schedule_wtt_id", "").strip()
        headcode = wtt_id[:4] if len(wtt_id) >= 4 else wtt_id
        if not train_id or not headcode:
            return
        with _lock:
            _activations[train_id] = headcode
            _uids[train_id] = str(body.get("train_uid") or "").strip()
            # Bound memory — prune when we exceed 50k entries
            if len(_activations) > 50_000:
                for k in list(_activations)[:10_000]:
                    del _activations[k]
                    _uids.pop(k, None)

    def _handle_movement(self, body):
        train_id  = body.get("train_id", "").strip()
        variation = body.get("timetable_variation", "").strip()
        status    = body.get("variation_status", "").strip()

        # Headcode is embedded in train_id at [2:6], e.g. "845Z371Y09" → "5Z37".
        # Fall back to the activation map if we have it (slightly more reliable).
        headcode = _activations.get(train_id) or (train_id[2:6] if len(train_id) >= 6 else None)
        if not headcode or not variation:
            return

        try:
            minutes = int(variation)
        except ValueError:
            return

        # timetable_variation is the absolute value; status gives the sign
        if status == "EARLY":
            minutes = -minutes
        elif status == "ON TIME":
            minutes = 0

        with _lock:
            _delays[headcode] = {
                "delay_secs": minutes * 60,
                "updated_at": datetime.now(),
            }


def _connect(conn):
    username = os.environ["NR_USERNAME"]
    password = os.environ["NR_PASSWORD"]
    conn.connect(
        username=username,
        passcode=password,
        wait=True,
        headers={"client-id": f"{username}-trust"},
    )
    conn.subscribe(
        destination=TOPIC,
        id="trust-mvt",
        ack="client-individual",
        headers={"activemq.subscriptionName": f"{username}-trust-mvt"},
    )
    health.connected()


def start():
    """Start the TRUST client in a daemon thread. Returns the connection."""
    _load_cache()

    def _new_connection():
        c = stomp.Connection(
            [(HOST, PORT)],
            heartbeats=(15000, 15000),
            heart_beat_receive_scale=2.5,
        )
        c.set_listener("", _Listener(c))
        return c

    conn = _new_connection()
    try:
        _connect(conn)
    except Exception as e:
        # Network may not be up yet at boot; the keepalive thread keeps retrying.
        health.connect_failed(e)
        feed_status.teardown(conn)
        print(f"[trust_client] initial connect failed: {e}")

    def _cache_loop():
        while True:
            time.sleep(CACHE_SAVE_INTERVAL)
            _save_cache()

    threading.Thread(target=feed_status.keep_connected, daemon=True, name="trust-keepalive",
                     args=("trust", health, _new_connection, _connect, conn)).start()
    threading.Thread(target=_cache_loop, daemon=True, name="trust-cache").start()
    return conn
