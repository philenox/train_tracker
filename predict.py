"""
predict.py — Schedule-first prediction engine.

Queries today's CIF schedules for trains physically passing through the
visible berths west of Reading (between Reading station and Tilehurst),
computes berth ETA from scheduled Reading time, and returns them sorted
by ETA.

Offsets measured empirically from td_data.csv vs CIF schedule:
  WB: berth 1757 ≈ Reading departure + 70s
  EB: berth 1724 ≈ Reading arrival  − 210s
"""

import sqlite3
from datetime import datetime, date, timedelta

import routing
import schedule_db
import td_client
import trust_client

# Measured offsets (seconds)
WB_OFFSET_SECS =  70
EB_OFFSET_SECS = 210   # subtracted from Reading arrival

# A visible-berth crossing this close to a service's expected time was that service
SAME_SERVICE_SECS = 3600

# Without a live TD position, a service this far past its expected time (timetable
# plus any delay) is assumed to have gone, or not to be coming
STALE_SECS = 15 * 60

# Any schedule that contains one of these is on the main line west of Reading
WEST_TIPLOCS = {"GORASTR", "TILHRST", "RDNGMLW", "PANGBRN", "TILHEJN"}

# Operators to include — passenger + freight/departmental (ZZ)
PASSENGER_ATOC = {"GW", "XC", "XR", "SW", "HX", "LS", "WR", "AW", "EM", "VT", "LM", "NT", "TP", "CS", "ZZ"}


def _parse_cif_time(t_str, ref_date: date) -> datetime | None:
    """Parse HHMM or HHMMH CIF time string into a datetime on ref_date."""
    if not t_str:
        return None
    t = t_str.replace("H", "").strip()
    if len(t) != 4:
        return None
    try:
        hh, mm = int(t[:2]), int(t[2:])
        return datetime(ref_date.year, ref_date.month, ref_date.day, hh, mm)
    except ValueError:
        return None


def _get_locations(conn, uid, stp, start_date):
    return conn.execute(
        "SELECT * FROM schedule_locations WHERE uid=? AND stp_indicator=? AND start_date=? ORDER BY seq",
        (uid, stp, start_date),
    ).fetchall()


def _get_direction(locs) -> str | None:
    """Return 'WB' or 'EB' based on position of RDNGSTN vs west-of-Reading TIPLOCs."""
    tiplocs = [l["tiploc"] for l in locs]
    rdng_idx  = next((i for i, t in enumerate(tiplocs) if t == "RDNGSTN"), None)
    west_idx  = next((i for i, t in enumerate(tiplocs) if t in WEST_TIPLOCS), None)
    if rdng_idx is None or west_idx is None:
        return None
    return "WB" if rdng_idx < west_idx else "EB"


def _get_reading_loc(locs, direction: str):
    """Return the schedule_location row for RDNGSTN."""
    for loc in locs:
        if loc["tiploc"] == "RDNGSTN":
            return loc
    return None


def _get_terminus(locs):
    """Return the TIPLOC code of the last scheduled stop."""
    for loc in reversed(locs):
        if loc["location_type"] in ("LT", "LO"):
            return loc["tiploc"]
    return locs[-1]["tiploc"] if locs else None


def _get_origin(locs):
    """Return the TIPLOC code of the first scheduled stop."""
    for loc in locs:
        if loc["location_type"] in ("LO", "LT"):
            return loc["tiploc"]
    return locs[0]["tiploc"] if locs else None


def _classify_train(headcode: str, locs: list) -> str:
    """
    Classify a train into one of four routing categories:
      'freight'           — headcode first digit 0, 4, or 6
      'ecs'               — headcode first digit 5 (empty coaching stock)
      'passenger_local'   — passenger train with >3 stops after Reading
      'passenger_express' — passenger train with ≤3 stops after Reading

    Uses the schedule locations already loaded for this train, so no extra
    DB query is needed.
    """
    if not headcode:
        return "passenger_express"
    first = headcode[0]
    if first in "046":
        return "freight"
    if first == "5":
        return "ecs"

    # Passenger: count intermediate calling points after Reading
    rdng_idx = next((i for i, l in enumerate(locs) if l["tiploc"] == "RDNGSTN"), None)
    if rdng_idx is None:
        return "passenger_express"
    stops_after = sum(
        1 for l in locs[rdng_idx + 1:]
        if l["arrival"] or l["departure"]
    )
    return "passenger_local" if stops_after > 3 else "passenger_express"


def _active_schedules(conn, day: date) -> list:
    """
    The schedules running on a day, applying STP priority (N > O > P): for each
    UID only the highest-priority non-cancelled schedule is used, and a C record
    for a UID on this date cancels the entire service.
    """
    d       = day.isoformat()
    day_idx = day.weekday() + 1        # position in days_runs: 1=Mon … 7=Sun
    return conn.execute(
        """
        SELECT s.* FROM schedules s
        WHERE s.start_date <= ?
          AND s.end_date   >= ?
          AND substr(s.days_runs, ?, 1) = '1'
          AND s.stp_indicator != 'C'
          AND s.stp_indicator = (
              SELECT MIN(s2.stp_indicator)
              FROM schedules s2
              WHERE s2.uid          = s.uid
                AND s2.start_date  <= ?
                AND s2.end_date    >= ?
                AND substr(s2.days_runs, ?, 1) = '1'
                AND s2.stp_indicator != 'C'
          )
          AND NOT EXISTS (
              SELECT 1 FROM schedules sc
              WHERE sc.uid           = s.uid
                AND sc.stp_indicator = 'C'
                AND sc.start_date   <= ?
                AND sc.end_date     >= ?
          )
        """,
        (d, d, day_idx, d, d, day_idx, d, d),
    ).fetchall()


TIMETABLE_FIELDS = ["uid", "stp_indicator", "headcode", "atoc_code", "power_type",
                    "timing_load", "speed", "seq", "tiploc", "location_type",
                    "arrival", "departure", "pass_time", "platform", "line"]


def timetable(day: date) -> list[list]:
    """Every location of every schedule running on a day, as TIMETABLE_FIELDS rows."""
    conn = schedule_db.db_connect()
    rows = []
    for s in _active_schedules(conn, day):
        for loc in _get_locations(conn, s["uid"], s["stp_indicator"], s["start_date"]):
            rows.append([s[f] for f in TIMETABLE_FIELDS[:7]]
                        + [loc[f] for f in TIMETABLE_FIELDS[7:]])
    conn.close()
    return rows


def get_upcoming(n: int = 6, lookahead_mins: int = 120) -> list[dict]:
    """
    Return up to n upcoming trains sorted by berth ETA.

    Each entry is a dict with:
      direction       'WB' or 'EB'
      headcode        e.g. '1G33'
      eta             datetime of predicted berth pass
      destination     human-readable station name
      sched_reading   scheduled Reading time string (HHMM)
      atoc_code       operator
      uid             CIF train UID
    """
    conn    = schedule_db.db_connect()
    now     = datetime.now()
    today   = now.date()
    cutoff  = now + timedelta(minutes=lookahead_mins)

    schedules = _active_schedules(conn, today)

    results = []

    for s in schedules:
        # Passenger services only
        if s["atoc_code"] not in PASSENGER_ATOC:
            continue

        locs = _get_locations(conn, s["uid"], s["stp_indicator"], s["start_date"])
        tiploc_set = {l["tiploc"] for l in locs}

        # Must pass through Reading AND through the main line west of Reading
        if "RDNGSTN" not in tiploc_set or not (tiploc_set & WEST_TIPLOCS):
            continue

        direction = _get_direction(locs)
        if not direction:
            continue

        rdng_loc = _get_reading_loc(locs, direction)
        if not rdng_loc:
            continue

        if direction == "WB":
            t_str = rdng_loc["departure"] or rdng_loc["pass_time"]
            offset = timedelta(seconds=WB_OFFSET_SECS)
        else:
            t_str = rdng_loc["arrival"] or rdng_loc["pass_time"]
            offset = timedelta(seconds=-EB_OFFSET_SECS)

        sched_dt = _parse_cif_time(t_str, today)
        if not sched_dt:
            continue

        # A time more than 12h past belongs to tomorrow's service.  Settle this
        # before the checks below compare it with the clock.
        if (now - sched_dt).total_seconds() > 12 * 3600:
            sched_dt += timedelta(days=1)

        headcode_str = s["headcode"] or "????"
        timetable_eta = sched_dt + offset   # before any delay or floor
        floored       = False
        delay_secs   = trust_client.get_delay(headcode_str)
        source       = "SCHED"
        train_class  = _classify_train(headcode_str, locs)

        # Check if the train is already in the TD area with a known routing
        pos = td_client.get_position(headcode_str)
        if pos and direction:
            berth = pos["berth"]
            if routing.is_off_path(berth):
                continue  # confirmed not passing our section
            if routing.is_on_path(berth, direction, train_class):
                eta_s = routing.eta_secs(berth, direction, train_class)
                if eta_s is not None:
                    eta    = pos["ts"] + timedelta(seconds=eta_s)
                    source = "TD"

        if source != "TD":
            # Already gone past: don't list it again as still to come.  The time
            # window stops an earlier service with the same headcode matching.
            crossed = td_client.crossed_at(headcode_str, direction)
            expected = timetable_eta + timedelta(seconds=delay_secs or 0)
            if crossed and abs((crossed - expected).total_seconds()) < SAME_SERVICE_SECS:
                continue

            # A TRUST delay record or an old berth position mustn't keep it listed
            # for hours.
            if (now - expected).total_seconds() > STALE_SECS:
                continue

            if delay_secs is not None:
                sched_dt += timedelta(seconds=delay_secs)
                source    = "TRUST"
            eta = sched_dt + offset

            # Drop trains with no TD position and no TRUST data whose schedule
            # ETA is already more than max_eta_secs in the past — they're either
            # cancelled or severely delayed with no evidence of actually coming.
            chain_floor = routing.max_eta_secs(direction)
            if (chain_floor is not None
                    and pos is None
                    and delay_secs is None
                    and (now - eta).total_seconds() > chain_floor):
                continue

            # Floor ETA: without a confirmed on-path TD position we can't trust
            # the schedule or TRUST data. Push ETA out to the chain entry time
            # so trains don't appear imminent before we've seen them in the area.
            chain_floor = routing.max_eta_secs(direction)
            if chain_floor is not None:
                floor_eta = now + timedelta(seconds=chain_floor)
                if eta < floor_eta:
                    eta     = floor_eta
                    floored = True

        # Only include trains within our window
        if eta < now - timedelta(minutes=5) or eta > cutoff:
            continue

        terminus    = _get_terminus(locs)
        destination = schedule_db.tiploc_name(conn, terminus) if terminus else "?"
        origin_tip  = _get_origin(locs)
        origin      = schedule_db.tiploc_name(conn, origin_tip) if origin_tip else "?"

        results.append({
            "direction":    direction,
            "headcode":     headcode_str,
            "eta":          eta,
            "origin":       origin,
            "destination":  destination,
            "sched_reading": t_str or "????",
            "atoc_code":    s["atoc_code"],
            "uid":          s["uid"],
            "delay_secs":   delay_secs,
            "source":       source,
            "train_class":  train_class,
            # Not displayed: records how the ETA was arrived at, for the logs
            "sched_eta":        timetable_eta,
            "floored":          floored,
            "basis_berth":      pos["berth"] if source == "TD" else None,
            "basis_ts":         pos["ts"] if source == "TD" else None,
            "last_berth":       pos["berth"] if pos else None,
            "last_berth_ts":    pos["ts"] if pos else None,
        })

    conn.close()

    # Phase 1: dedup by (headcode, ETA minute) — same CIF record in multiple windows
    seen = set()
    unique = []
    for r in sorted(results, key=lambda x: x["eta"]):
        key = (r["headcode"], r["eta"].replace(second=0, microsecond=0))
        if key not in seen:
            seen.add(key)
            unique.append(r)

    # Phase 2: dedup by (direction, ETA proximity) — same physical train under
    # different headcodes (e.g. STP overlay with a different reporting number).
    # Minimum real headway is ~3 min; 2 min threshold is safe.
    deduped = []
    for r in unique:
        too_close = any(
            r["direction"] == prev["direction"]
            and abs((r["eta"] - prev["eta"]).total_seconds()) < 120
            for prev in deduped
        )
        if not too_close:
            deduped.append(r)

    return deduped[:n]


def lookup_headcode(headcode: str) -> dict | None:
    """
    Look up a headcode directly in today's schedule, regardless of time window.
    Returns a minimal dict with direction, destination, atoc_code, uid — or None
    if not found (e.g. freight with no CIF entry).

    Used to enrich TD-detected trains that fall outside the get_upcoming() window.
    """
    conn    = schedule_db.db_connect()
    today   = date.today()
    day_idx = today.weekday()

    rows = conn.execute(
        """
        SELECT s.* FROM schedules s
        WHERE s.headcode    =  ?
          AND s.start_date  <= ?
          AND s.end_date    >= ?
          AND substr(s.days_runs, ?, 1) = '1'
          AND s.stp_indicator != 'C'
          AND s.stp_indicator = (
              SELECT MIN(s2.stp_indicator)
              FROM schedules s2
              WHERE s2.uid           = s.uid
                AND s2.headcode      = s.headcode
                AND s2.start_date   <= ?
                AND s2.end_date     >= ?
                AND substr(s2.days_runs, ?, 1) = '1'
                AND s2.stp_indicator != 'C'
          )
        LIMIT 1
        """,
        (headcode,
         today.isoformat(), today.isoformat(), day_idx + 1,
         today.isoformat(), today.isoformat(), day_idx + 1),
    ).fetchone()

    if not rows:
        conn.close()
        return None

    locs       = _get_locations(conn, rows["uid"], rows["stp_indicator"], rows["start_date"])
    direction  = _get_direction(locs)
    terminus   = _get_terminus(locs)
    dest       = schedule_db.tiploc_name(conn, terminus) if terminus else "?"
    origin_tip = _get_origin(locs)
    origin     = schedule_db.tiploc_name(conn, origin_tip) if origin_tip else "?"
    conn.close()

    return {
        "direction":   direction or "??",
        "origin":      origin,
        "destination": dest,
        "atoc_code":   rows["atoc_code"],
        "uid":         rows["uid"],
    }


if __name__ == "__main__":
    print(f"Upcoming trains (next 2 hours):\n")
    trains = get_upcoming(n=10)
    if not trains:
        print("  None found.")
    else:
        print(f"  {'Dir'}  {'ETA':>8}  {'Sched':>5}  {'Headcode'}  {'Destination'}")
        print("  " + "-" * 60)
        for t in trains:
            mins = int((t["eta"] - datetime.now()).total_seconds() / 60)
            print(
                f"  {t['direction']}   {t['eta'].strftime('%H:%M:%S')}  "
                f"{t['sched_reading']:>5}  {t['headcode']:>4}      {t['destination']}"
            )
