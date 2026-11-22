"""
Connection health tracking for the STOMP feed clients.

Each client owns a FeedHealth and reports connects, disconnects, errors and
received messages to it. The display reads snapshot()/problem() to show
whether a feed needs attention.
"""

import random
import threading
import time
from collections import deque

FLAP_WINDOW_SECS = 3600
FLAP_THRESHOLD   = 4      # drops within the window that count as "flapping"


class FeedHealth:
    def __init__(self, name: str, stale_after: float):
        self.name        = name
        self.stale_after = stale_after   # seconds of silence before the feed is "stale"
        self._lock       = threading.Lock()
        self._connected  = False
        self._start      = time.time()
        self._last_msg   = None
        self._msg_count  = 0
        self._drops      = deque()       # timestamps of recent disconnects/errors
        self._last_error = ""
        self._last_connect_fail = ""

    def connected(self):
        with self._lock:
            self._connected = True
            self._last_connect_fail = ""

    def disconnected(self):
        with self._lock:
            self._connected = False
            self._drops.append(time.time())

    def connect_failed(self, exc):
        with self._lock:
            self._connected = False
            self._last_connect_fail = str(exc)[:80]

    def error(self, headers, body):
        with self._lock:
            self._last_error = f"{headers} {body}".strip()[:200]

    def message(self):
        with self._lock:
            self._last_msg = time.time()
            self._msg_count += 1

    def snapshot(self) -> dict:
        now = time.time()
        with self._lock:
            while self._drops and now - self._drops[0] > FLAP_WINDOW_SECS:
                self._drops.popleft()
            return {
                "name":         self.name,
                "connected":    self._connected,
                "msg_age":      None if self._last_msg is None else now - self._last_msg,
                "msg_count":    self._msg_count,
                "drops_1h":     len(self._drops),
                "uptime":       now - self._start,
                "last_error":   self._last_error,
                "connect_fail": self._last_connect_fail,
            }

    def problem(self) -> str | None:
        """Short status word if the feed needs attention, else None."""
        s = self.snapshot()
        if not s["connected"]:
            return "DOWN"
        # Allow a start-up grace period before calling silence "stale"
        silent = s["msg_age"] if s["msg_age"] is not None else s["uptime"]
        if silent > self.stale_after:
            return "STALE"
        if s["drops_1h"] >= FLAP_THRESHOLD:
            return "FLAPPING"
        return None


RETRY_BASE_SECS   = 5
RETRY_MAX_SECS    = 120
STABLE_SECS       = 60    # a connection must survive this long to reset the backoff


def teardown(conn):
    """Fully close a stomp.py Connection so it holds no socket, thread or server session."""
    for fn in (lambda: conn.transport.set_connected(False),
               conn.transport.disconnect_socket,
               conn.transport.stop):
        try:
            fn()
        except Exception:
            pass


def keep_connected(tag, health, new_connection, connect, conn):
    """
    Reconnect forever. Every failed or dropped connection is torn down before the
    next attempt (a leaked half-open connection keeps its server-side session and
    makes the next CONNECT fail with 'Exception getting session'), and retries back
    off exponentially so a struggling link isn't hammered.
    """
    failures     = 0
    connected_at = time.monotonic() if conn.is_connected() else None
    delay        = RETRY_BASE_SECS
    while True:
        time.sleep(delay + random.uniform(0, 2))
        if conn.is_connected():
            if connected_at and time.monotonic() - connected_at > STABLE_SECS:
                failures = 0
            delay = RETRY_BASE_SECS
            continue
        if connected_at and time.monotonic() - connected_at < STABLE_SECS:
            failures += 1   # dropped soon after connecting: treat as a failed attempt
        teardown(conn)
        try:
            conn = new_connection()
            connect(conn)
            connected_at = time.monotonic()
            print(f"[{tag}_client] reconnected")
        except Exception as e:
            failures    += 1
            connected_at = None
            health.connect_failed(e)
            teardown(conn)
            print(f"[{tag}_client] reconnect failed ({failures} in a row): {e}")
        delay = min(RETRY_BASE_SECS * 2 ** failures, RETRY_MAX_SECS)
