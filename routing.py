"""
routing.py — Load and query the berth routing table built by analyse_routes.py.

The table maps (berth, direction) → {p_visible, eta_mean, eta_std, n_trains, ...}.
Direction is 'WB' (→ berth 1757) or 'EB' (→ berth 1724), or '??' for trains
that were in the Reading TD area but never reached a visible berth.

If routing_table.json doesn't exist, all lookups return None / False and the
prediction engine falls back to TRUST + schedule as before.
"""

import json
import os
from datetime import datetime

ROUTING_TABLE_PATH   = "routing_table.json"
OFF_PATH_MIN_SAMPLES = 5   # min observations to confidently call a berth off-path
MIN_CLASS_SAMPLES    = 3   # min per-class observations before using class-specific stats
MAIN_CHAIN_SHARE     = 0.5  # share of the busiest berth's samples needed to set the ETA floor

_table: dict      = {}
_loaded_at: datetime | None = None
_table_mtime: float | None  = None


def _load():
    global _table, _loaded_at, _table_mtime
    if not os.path.exists(ROUTING_TABLE_PATH):
        _table = {}
        return
    mtime = os.path.getmtime(ROUTING_TABLE_PATH)
    if mtime == _table_mtime:
        return   # already up to date
    with open(ROUTING_TABLE_PATH) as f:
        _table = json.load(f)
    _table_mtime = mtime
    _loaded_at   = datetime.now()


def _entry(berth: str, direction: str, train_class: str | None = None) -> dict | None:
    """
    Look up a routing table entry.  If train_class is given, tries the
    class-specific key first ("BERTH__DIR__CLASS"), then falls back to the
    overall key ("BERTH__DIR") if the class entry is absent or has fewer than
    MIN_CLASS_SAMPLES observations.
    """
    _load()
    if train_class:
        class_key = f"{berth}__{direction}__{train_class}"
        class_entry = _table.get(class_key)
        if class_entry and class_entry.get("n_trains", 0) >= MIN_CLASS_SAMPLES:
            return class_entry
    return _table.get(f"{berth}__{direction}")


def lookup(berth: str, direction: str, train_class: str | None = None) -> dict | None:
    """Return the full routing table entry for (berth, direction[, class]), or None."""
    return _entry(berth, direction, train_class)


def eta_secs(berth: str, direction: str, train_class: str | None = None) -> float | None:
    """Return mean ETA in seconds from this berth to the visible berth, or None."""
    entry = _entry(berth, direction, train_class)
    return entry["eta_mean"] if entry and entry.get("eta_mean") is not None else None


def p_visible(berth: str, direction: str, train_class: str | None = None) -> float | None:
    """Return fraction of observed trains from this berth that reached the visible berth."""
    entry = _entry(berth, direction, train_class)
    return entry["p_visible"] if entry else None


def is_on_path(berth: str, direction: str, train_class: str | None = None) -> bool:
    """
    True if this berth is in a known WB or EB chain leading to a visible berth
    with high confidence (p_visible >= 0.8, at least 2 observed samples).

    When train_class is supplied the class-specific p_visible is used if the
    entry has enough samples, giving more accurate predictions for freight,
    ECS, and the express/local passenger split.
    """
    entry = _entry(berth, direction, train_class)
    if not entry:
        return False
    return entry.get("p_visible", 0) >= 0.8 and entry.get("n_trains", 0) >= 2


def is_off_path(berth: str) -> bool:
    """
    True if this berth was observed often enough in the Reading area but never
    led to a visible berth for either direction.  Used to drop trains from the
    display that have been confirmed as heading to a platform/depot/other route.

    Requires OFF_PATH_MIN_SAMPLES observations to avoid false negatives from
    berths we simply didn't observe often enough.
    """
    _load()
    has_directional = (
        f"{berth}__WB" in _table or
        f"{berth}__EB" in _table
    )
    if has_directional:
        return False
    unk = _table.get(f"{berth}__??")
    if unk and unk.get("n_trains", 0) >= OFF_PATH_MIN_SAMPLES:
        return True
    return False


def max_eta_secs(direction: str) -> float | None:
    """
    Return the eta_mean of the furthest-out berth on the main chain for this
    direction.

    Used as a floor when a train has no TD position: if it hasn't been seen anywhere
    in the area it must still be at least this far away.

    A berth is on the main chain if it has at least MAIN_CHAIN_SHARE of the
    observations of the best-sampled berth.  Rarely used berths are ignored: a
    couple of trains that dwelt or reversed can give a mean of 40+ minutes.
    """
    _load()
    entries = [
        v for k, v in _table.items()
        if k.endswith(f"__{direction}") and v.get("eta_mean") is not None
    ]
    if not entries:
        return None
    threshold = MAIN_CHAIN_SHARE * max(v["n_trains"] for v in entries)
    return max(v["eta_mean"] for v in entries if v["n_trains"] >= threshold)


def loaded() -> bool:
    """Return True if a routing table has been successfully loaded."""
    _load()
    return bool(_table)
