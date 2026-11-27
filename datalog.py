"""
datalog.py — Append-only daily CSV logs, for tuning predictions against the
camera's record of trains passing the window.

Logging is off until enable() is called (display.py does this), so other tools
that use the feed clients write nothing.  A failed write is reported and
otherwise ignored: logging must never take down a feed or the display.

Files, one per day, in the log directory:
  td_YYYY-MM-DD.csv           every berth message in the Reading TD areas
  trust_YYYY-MM-DD.csv        TRUST messages for headcodes seen around Reading
  predictions_YYYY-MM-DD.csv  each change to the list of predicted trains
  status_YYYY-MM-DD.csv       feed health once a minute, with code versions
  schedule_YYYY-MM-DD.csv.gz  the day's timetable

All *_ms columns are Unix milliseconds, as in the camera logs.  The exception is
TRUST's own actual_ts_ms / planned_ts_ms, which are stored as received and run
an hour ahead during British Summer Time.
"""

import csv
import gzip
import hashlib
import os
import threading
import time
from datetime import date, datetime
from pathlib import Path

FIELDS = {
    "td": ["timestamp", "recv_ts_ms", "td_ts_ms", "area_id", "msg_type",
           "from_berth", "to_berth", "headcode"],
    "trust": ["timestamp", "recv_ts_ms", "msg_type", "train_id", "headcode",
              "train_uid", "stanox", "event_type", "actual_ts_ms",
              "planned_ts_ms", "variation_mins", "variation_status", "body"],
    "predictions": ["timestamp", "recv_ts_ms", "event", "rank", "in_top4",
                    "direction", "headcode", "uid", "eta_ms", "sched_eta_ms",
                    "source", "floored", "basis_berth", "basis_ts_ms",
                    "last_berth", "last_berth_ts_ms", "delay_secs",
                    "train_class", "sched_reading", "atoc_code"],
    "status": ["timestamp", "recv_ts_ms", "feed", "connected", "problem",
               "msg_age_s", "msg_count", "drops_1h", "code_version",
               "routing_version"],
}

_lock  = threading.Lock()
_dir: Path | None = None
_open: dict = {}        # stream → (date, file, DictWriter)
_failed: set = set()    # streams whose last write failed, to report once


def enable(directory):
    global _dir
    with _lock:
        _dir = Path(directory)


def enabled() -> bool:
    return _dir is not None


def ms(when: datetime | None):
    """A local datetime as Unix milliseconds, or '' for None."""
    return "" if when is None else int(round(when.timestamp() * 1000))


def _path_for(stream: str, day: date) -> Path:
    """Today's file for a stream, starting a new one if the columns have changed."""
    header = ",".join(FIELDS[stream])
    n = 1
    while True:
        suffix = "" if n == 1 else f"_{n}"
        path = _dir / f"{stream}_{day.isoformat()}{suffix}.csv"
        if not path.exists() or path.stat().st_size == 0:
            return path
        with open(path, newline="") as f:
            if f.readline().rstrip("\r\n") == header:
                return path
        n += 1


def _writer(stream: str):
    today = date.today()
    entry = _open.get(stream)
    if entry and entry[0] == today:
        return entry[1], entry[2]
    if entry:
        del _open[stream]
        entry[1].close()
    _dir.mkdir(parents=True, exist_ok=True)
    path   = _path_for(stream, today)
    f      = open(path, "a", newline="")
    writer = csv.DictWriter(f, fieldnames=FIELDS[stream])
    if f.tell() == 0:
        writer.writeheader()
    _open[stream] = (today, f, writer)
    return f, writer


def write(stream: str, rows: list[dict]):
    """Append rows to a stream, stamping each with the time. Never raises."""
    if _dir is None or not rows:
        return
    try:
        now   = time.time()
        stamp = {"timestamp": datetime.fromtimestamp(now).isoformat(),
                 "recv_ts_ms": int(round(now * 1000))}
        with _lock:
            f, writer = _writer(stream)
            for row in rows:
                writer.writerow({**stamp, **row})
            f.flush()
        _failed.discard(stream)
    except Exception as e:
        if stream not in _failed:
            _failed.add(stream)
            print(f"[datalog] cannot write {stream} log: {e}")


def write_schedule(day: date, fieldnames: list, rows, source_mtime: float):
    """
    Save the day's timetable, replacing an earlier copy only if the schedule
    database has changed since it was written.  Never raises.
    """
    if _dir is None:
        return
    try:
        _dir.mkdir(parents=True, exist_ok=True)
        path = _dir / f"schedule_{day.isoformat()}.csv.gz"
        if path.exists() and path.stat().st_mtime >= source_mtime:
            return
        rows = rows()
        if not rows:
            return
        tmp = path.with_name(path.name + ".tmp")
        with gzip.open(tmp, "wt", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(fieldnames)
            writer.writerows(rows)
        os.replace(tmp, path)
    except Exception as e:
        print(f"[datalog] cannot write schedule extract: {e}")


def file_version(*paths) -> str:
    """Short hash of some files' contents, to tell which code or table was in use."""
    h = hashlib.md5()
    for path in paths:
        try:
            h.update(Path(path).read_bytes())
        except OSError:
            h.update(b"missing")
    return h.hexdigest()[:10]


class PredictionLog:
    """
    Writes a row when a predicted train appears, changes or disappears, rather
    than the whole list on every refresh.
    """

    ETA_STEP_SECS = 5   # smaller ETA movements aren't worth a row

    def __init__(self, shown: int = 4):
        self.shown = shown
        self._last: dict = {}   # (uid, headcode, direction) → last row written
        self._day = None

    def update(self, trains: list[dict]):
        if self._day != date.today():       # make each day's file self-contained
            self._day, self._last = date.today(), {}
        rows, current = [], {}
        for rank, t in enumerate(trains):
            key = (t["uid"], t["headcode"], t["direction"])
            row = {
                "rank":             rank,
                "in_top4":          int(rank < self.shown),
                "direction":        t["direction"],
                "headcode":         t["headcode"],
                "uid":              t["uid"],
                "eta_ms":           ms(t["eta"]),
                "sched_eta_ms":     ms(t["sched_eta"]),
                "source":           t["source"],
                "floored":          int(t["floored"]),
                "basis_berth":      t["basis_berth"] or "",
                "basis_ts_ms":      ms(t["basis_ts"]),
                "last_berth":       t["last_berth"] or "",
                "last_berth_ts_ms": ms(t["last_berth_ts"]),
                "delay_secs":       "" if t["delay_secs"] is None else t["delay_secs"],
                "train_class":      t["train_class"],
                "sched_reading":    t["sched_reading"],
                "atoc_code":        t["atoc_code"],
            }
            old = self._last.get(key)
            if old is None:
                rows.append({**row, "event": "new"})
            elif self._changed(old, row):
                rows.append({**row, "event": "change"})
            else:
                row = old   # compare against what was written, so slow drift shows
            current[key] = row
        rows += [{**old, "event": "gone"}
                 for key, old in self._last.items() if key not in current]
        self._last = current
        write("predictions", rows)

    def _changed(self, old: dict, new: dict) -> bool:
        if any(old[k] != new[k] for k in
               ("in_top4", "source", "floored", "basis_berth", "basis_ts_ms",
                "last_berth", "delay_secs")):
            return True
        # A floored ETA is just "now + floor", so its movement carries nothing
        return (not new["floored"]
                and abs(new["eta_ms"] - old["eta_ms"]) >= self.ETA_STEP_SECS * 1000)
