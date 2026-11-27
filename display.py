#!/usr/bin/env python3
"""
display.py — Train tracker LED matrix display.

Shows the next 5 trains predicted to pass the visible berths west of
Reading, sorted by ETA, with direction, time, and destination.

Layout (128x64, 5 rows of 12px):
  ┌────────────────────────┐
  │ WB 22:29 Bristol TM    │
  ├────────────────────────┤
  │ EB 22:30 London Pad    │
  ├────────────────────────┤
  │ WB 22:45 Oxford        │
  ├────────────────────────┤
  │ EB 22:51 London Pad    │
  ├────────────────────────┤
  │ WB 23:10 Cardiff       │
  └────────────────────────┘

ETA shown as HH:MM when >90s away, or "XXs" countdown when imminent.
TD real-time detections update the display immediately when a train
crosses a visible berth.
"""

import contextlib
import io
import os
import signal
import sys
import threading
import time
from datetime import date, datetime

from dotenv import load_dotenv
from rgbmatrix import RGBMatrix, RGBMatrixOptions, graphics

try:
    import RPi.GPIO as GPIO
except ImportError:
    GPIO = None

import datalog
import predict
import routing
import schedule_db
import td_client
import trust_client

load_dotenv()

REFRESH_SECS      = 5     # schedule prediction refresh
TD_REFRESH        = 1     # display redraw rate
ROW_H             = 12    # pixels per row — 5 rows fit in 64 physical rows
MAX_JOURNEY_CHARS = 16    # characters visible in journey field (128px wide display)
TD_INJECT_TTL     = 120   # seconds to keep a TD-detected train visible after passing
DB_CHECK_INTERVAL = 3600  # check schedule staleness every hour
SCROLL_PERIOD     = 10    # seconds of static (truncated) display before scrolling
SCROLL_STEPS      = 34    # number of 1-second scroll steps
SCROLL_SPEED      = 1     # characters advanced per scroll step
SCROLL_TICK       = 0.25  # seconds per scroll step

DAY_BRIGHTNESS    = 100   # matrix brightness, percent
NIGHT_BRIGHTNESS  = 15
DIM_START         = (19, 0)   # fade down to NIGHT_BRIGHTNESS starting at 19:00
DIM_END           = (7, 0)    # fade back up to DAY_BRIGHTNESS starting at 07:00
FADE_MINUTES      = 30

BUTTON_PIN        = 25    # setup button (shared with mode_manager: hold 3s = setup mode)
STATUS_SHOW_SECS  = 20    # how long a short press keeps the status screen up
DB_STALE_HOURS    = 30    # schedule DB older than this needs attention

HERE              = os.path.dirname(os.path.abspath(__file__))
LOG_DIR           = os.path.join(HERE, "data", "live")  # see datalog.py
LOG_PREDICTIONS   = 20    # trains recorded per refresh (4 are displayed)
STATUS_LOG_SECS   = 60
CODE_FILES        = ("display.py", "predict.py", "routing.py", "td_client.py", "trust_client.py")

EASTER_EGG_INTERVAL  = 7 * 24 * 3600   # once per week
EASTER_EGG_MSG       = "  love you Beckett  -  Dad  "
EASTER_EGG_STATE     = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".easter_egg_last")

# Path to the rpi-rgb-led-matrix fonts directory
FONT_DIR = os.environ.get("LED_FONT_DIR", "/home/plenox/rpi-rgb-led-matrix/fonts")

# Authentic UK departure board amber — warm sodium-lamp orange, not yellow
COLOR_AMBER     = graphics.Color(255, 140, 0)
COLOR_DIM_AMBER = graphics.Color(160, 88, 0)


def make_matrix():
    options = RGBMatrixOptions()
    options.rows = 64
    options.cols = 128
    options.hardware_mapping = 'adafruit-hat'
    options.led_rgb_sequence = 'BRG'
    options.gpio_slowdown = 5
    options.multiplexing = 0
    options.disable_hardware_pulsing = False
    options.drop_privileges = False
    matrix = RGBMatrix(options=options)
    return matrix


def load_font(name="5x8.bdf"):
    font = graphics.Font()
    font.LoadFont(os.path.join(FONT_DIR, name))
    return font


def _fmt_eta(eta: datetime) -> str:
    secs = int((eta - datetime.now()).total_seconds())
    if secs < 0:
        return "now"
    if secs < 90:
        return f"{secs}s"
    return eta.strftime("%H:%M")


def _journey_text(origin: str, dest: str, scroll_tick: int) -> str:
    """Return the journey string for the current scroll_tick.
    For short journeys (fits in MAX_JOURNEY_CHARS) always returns the full string.
    For long journeys: shows truncated text for SCROLL_PERIOD seconds, then slides
    a MAX_JOURNEY_CHARS-wide window across the full string over SCROLL_STEPS seconds,
    then repeats.
    """
    full = f"{origin} > {dest}"                                                                                                                                                                                                                  
    if len(full) <= MAX_JOURNEY_CHARS:                                                                                                                                                                                                           
        return full                   
    overflow = len(full) - MAX_JOURNEY_CHARS                                                                                                                                                                                                     
    static_ticks = int(SCROLL_PERIOD / SCROLL_TICK)
    scroll_ticks = SCROLL_STEPS
    phase = scroll_tick % (static_ticks + scroll_ticks)                                                                                                                                                                                          
    if phase < static_ticks:                           
        return full[:MAX_JOURNEY_CHARS - 1] + "~"                                                                                                                                                                                                
    offset = min((phase - static_ticks) * SCROLL_SPEED, overflow)
    return full[offset:offset + MAX_JOURNEY_CHARS]

def render(matrix, canvas, font, time_font, trains, scroll_tick: int):
    """Render up to 4 upcoming trains + current time onto the LED matrix canvas.

    Rows 0-3 show trains; row 4 always shows the current time.
    Returns the new canvas (after SwapOnVSync).
    """
    canvas.Clear()

    for row, train in enumerate(trains[:4]):
        # 5x7 font: ascent ~6px; baseline at row_top+8 keeps text within 12px row
        y_baseline = row * ROW_H + 8

        eta_str = _fmt_eta(train["eta"])
        origin  = train.get("origin", "?")
        dest    = train["destination"]
        journey = _journey_text(origin, dest, scroll_tick)
        line    = f"{train['direction']} {eta_str:<5} {journey}"

        graphics.DrawText(canvas, font, 2, y_baseline, COLOR_AMBER, line)

        div_y = (row + 1) * ROW_H - 1
        graphics.DrawLine(canvas, 0, div_y, 127, div_y, COLOR_DIM_AMBER)

    # Fill remaining train rows with placeholder if fewer than 4 trains
    for row in range(len(trains[:4]), 4):
        y_baseline = row * ROW_H + 8
        graphics.DrawText(canvas, font, 2, y_baseline, COLOR_DIM_AMBER, "-- no data --")
        div_y = (row + 1) * ROW_H - 1
        graphics.DrawLine(canvas, 0, div_y, 127, div_y, COLOR_DIM_AMBER)

    # Row 4: current time, centered (7x13 font: 8 chars × 7px = 56px → x=36, baseline=60)
    time_str = datetime.now().strftime("%H:%M:%S")
    graphics.DrawText(canvas, time_font, 36, 60, COLOR_AMBER, time_str)

    return matrix.SwapOnVSync(canvas)


def target_brightness(now: datetime) -> int:
    """Matrix brightness (percent) for the time of day: dim at night, with linear fades."""
    m     = now.hour * 60 + now.minute + now.second / 60
    start = DIM_START[0] * 60 + DIM_START[1]
    end   = DIM_END[0] * 60 + DIM_END[1]
    span  = DAY_BRIGHTNESS - NIGHT_BRIGHTNESS

    if start <= m < start + FADE_MINUTES:                 # evening fade down
        level = DAY_BRIGHTNESS - span * (m - start) / FADE_MINUTES
    elif m >= start + FADE_MINUTES or m < end:            # night
        level = NIGHT_BRIGHTNESS
    elif m < end + FADE_MINUTES:                          # morning fade up
        level = NIGHT_BRIGHTNESS + span * (m - end) / FADE_MINUTES
    else:                                                 # day
        level = DAY_BRIGHTNESS
    return round(level)


def _fmt_age(secs) -> str:
    if secs is None:
        return "never"
    if secs < 120:
        return f"{int(secs)}s"
    if secs < 7200:
        return f"{int(secs // 60)}m"
    return f"{int(secs // 3600)}h"


def _feed_line(health) -> str:
    s = health.snapshot()
    state = health.problem() or "OK"
    return f"{s['name']:<5} {state:<8} {_fmt_age(s['msg_age'])} d{s['drops_1h']}"


def status_lines() -> list[str]:
    """Rows for the status screen: one per feed, the schedule DB, and a verdict."""
    td_p, tr_p = td_client.health.problem(), trust_client.health.problem()
    db_h = schedule_db.db_age_hours()
    db_bad = db_h is None or db_h > DB_STALE_HOURS
    db_line = "DB    " + ("MISSING" if db_h is None else f"{'OLD' if db_bad else 'OK'}      {db_h:.0f}h")
    if td_p:
        verdict = f"FIX TD: {td_p}"
    elif tr_p:
        verdict = f"FIX TRUST: {tr_p}"
    elif db_bad:
        verdict = "FIX: SCHEDULE DB"
    else:
        verdict = "ALL OK"
    return [_feed_line(td_client.health), _feed_line(trust_client.health), db_line, verdict]


def render_status(matrix, canvas, font, time_font):
    canvas.Clear()
    for row, line in enumerate(status_lines()):
        bad = row == 3 and line != "ALL OK"
        graphics.DrawText(canvas, font, 2, row * ROW_H + 8,
                          COLOR_AMBER if (bad or row < 3) else COLOR_DIM_AMBER, line)
        graphics.DrawLine(canvas, 0, (row + 1) * ROW_H - 1, 127, (row + 1) * ROW_H - 1, COLOR_DIM_AMBER)
    graphics.DrawText(canvas, time_font, 36, 60, COLOR_AMBER, datetime.now().strftime("%H:%M:%S"))
    return matrix.SwapOnVSync(canvas)


def _log_status_forever():
    """Record feed health every minute, so outages can be excluded from scoring."""
    code = datalog.file_version(*(os.path.join(HERE, f) for f in CODE_FILES))
    while True:
        table = datalog.file_version(routing.ROUTING_TABLE_PATH)
        rows = []
        for health in (td_client.health, trust_client.health):
            s = health.snapshot()
            rows.append({
                "feed":            s["name"],
                "connected":       int(s["connected"]),
                "problem":         health.problem() or "",
                "msg_age_s":       "" if s["msg_age"] is None else round(s["msg_age"], 1),
                "msg_count":       s["msg_count"],
                "drops_1h":        s["drops_1h"],
                "code_version":    code,
                "routing_version": table,
            })
        datalog.write("status", rows)
        time.sleep(STATUS_LOG_SECS)


def _log_timetable(watched: set):
    """Save today's timetable and note its headcodes as ones worth logging."""
    try:
        today = date.today()
        rows  = predict.timetable(today)
        col   = predict.TIMETABLE_FIELDS.index("headcode")
        watched.update(r[col] for r in rows if r[col])
        datalog.write_schedule(today, predict.TIMETABLE_FIELDS, lambda: rows,
                               os.path.getmtime(schedule_db.DB_PATH))
    except Exception as e:
        print(f"[datalog] timetable: {e}")


def _easter_egg_due() -> bool:
    """Return True once per EASTER_EGG_INTERVAL; record the timestamp."""
    try:
        with open(EASTER_EGG_STATE) as f:
            last = float(f.read().strip())
        if time.time() - last < EASTER_EGG_INTERVAL:
            return False
    except FileNotFoundError:
        # First run: set baseline now so the first message appears one week later.
        with open(EASTER_EGG_STATE, "w") as f:
            f.write(str(time.time()))
        return False
    except Exception:
        return False
    with open(EASTER_EGG_STATE, "w") as f:
        f.write(str(time.time()))
    return True


def _run_easter_egg(matrix, canvas, font) -> object:
    """Scroll EASTER_EGG_MSG across the full display and return the canvas."""
    # 7x13 font: roughly 7px per char
    char_px    = 7
    text_width = len(EASTER_EGG_MSG) * char_px
    y_baseline = 40   # vertically centred for 7x13 font in 64px display
    step_px    = 2    # pixels per frame
    frame_s    = 0.03 # seconds per frame

    x = 128
    while x > -text_width:
        canvas.Clear()
        graphics.DrawText(canvas, font, x, y_baseline, COLOR_AMBER, EASTER_EGG_MSG)
        canvas = matrix.SwapOnVSync(canvas)
        x -= step_px
        time.sleep(frame_s)

    time.sleep(0.5)
    canvas.Clear()
    canvas = matrix.SwapOnVSync(canvas)
    return canvas


def main():
    if not os.environ.get("NR_USERNAME") or not os.environ.get("NR_PASSWORD"):
        print("Error: NR_USERNAME/NR_PASSWORD not set in .env")
        sys.exit(1)

    schedule_db.refresh_if_stale()

    datalog.enable(LOG_DIR)
    watched_headcodes: set = set()
    _log_timetable(watched_headcodes)
    trust_client.log_filter = (lambda hc: hc in watched_headcodes
                               or td_client.get_position(hc) is not None)

    matrix    = make_matrix()
    canvas    = matrix.CreateFrameCanvas()
    font      = load_font("5x7.bdf")
    time_font = load_font("7x13.bdf")

    print("Starting TD feed listener...")
    td_client.start()

    print("Starting TRUST feed listener...")
    trust_client.start()

    threading.Thread(target=_log_status_forever, daemon=True, name="status-log").start()

    last_board = None
    brightness = None
    status_until = 0.0   # monotonic deadline; a short button press extends it

    def _button_watch():
        """A press under 3s shows the status screen (3s+ is handled by mode_manager)."""
        if GPIO is None:
            return
        GPIO.setwarnings(False)
        GPIO.setmode(GPIO.BCM)
        GPIO.setup(BUTTON_PIN, GPIO.IN, pull_up_down=GPIO.PUD_UP)
        pressed_at = None
        while True:
            low = GPIO.input(BUTTON_PIN) == GPIO.LOW
            if low and pressed_at is None:
                pressed_at = time.monotonic()
            elif not low and pressed_at is not None:
                held = time.monotonic() - pressed_at
                pressed_at = None
                if 0.05 <= held < 3:
                    nonlocal status_until
                    status_until = time.monotonic() + STATUS_SHOW_SECS
            time.sleep(0.05)

    threading.Thread(target=_button_watch, daemon=True, name="status-button").start()

    _base_trains      = []
    _base_trains_lock = threading.Lock()
    last_db_check         = 0
    last_easter_egg_check = 0

    def _bg_db_refresh():
        with contextlib.redirect_stdout(io.StringIO()):
            schedule_db.refresh_if_stale()
        _log_timetable(watched_headcodes)

    prediction_log = datalog.PredictionLog()

    def _predict_worker():
        nonlocal _base_trains
        while True:
            try:
                result = predict.get_upcoming(n=LOG_PREDICTIONS)
                with _base_trains_lock:
                    _base_trains = result[:4]
                prediction_log.update(result)
            except Exception as e:
                print(f"[predict] Error: {e}")
            time.sleep(REFRESH_SECS)

    threading.Thread(target=_predict_worker, daemon=True, name="predict").start()

    def shutdown(sig, frame):
        matrix.Clear()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    print("Running — press Ctrl+C to stop")
    while True:
        now = time.time()

        if now - last_db_check >= DB_CHECK_INTERVAL:
            threading.Thread(target=_bg_db_refresh, daemon=True, name="db-refresh").start()
            last_db_check = now

        if now - last_easter_egg_check >= 60:
            last_easter_egg_check = now
            if _easter_egg_due():
                canvas = _run_easter_egg(matrix, canvas, time_font)

        b = target_brightness(datetime.now())
        if b != brightness:
            matrix.brightness = brightness = b

        if time.monotonic() < status_until:
            canvas = render_status(matrix, canvas, font, time_font)
            time.sleep(0.25)
            continue

        with _base_trains_lock:
            trains = list(_base_trains)

        # Check if TD has a recent detection to inject/update
        for berth, direction in [
            (td_client.WESTBOUND_BERTH, "WB"),
            (td_client.EASTBOUND_BERTH, "EB"),
        ]:
            last = td_client.get_last(berth)
            if not last:
                continue
            secs_ago = (datetime.now() - last["time"]).total_seconds()
            if secs_ago > TD_INJECT_TTL:
                continue
            existing = next(
                (t for t in trains
                 if t["headcode"] == last["headcode"] and t["direction"] == direction),
                None,
            )
            if existing:
                dest   = existing["destination"]
                origin = existing.get("origin", "?")
            else:
                sched  = predict.lookup_headcode(last["headcode"])
                dest   = sched["destination"] if sched else "not in CIF"
                origin = sched["origin"]      if sched else "?"
            detected = {
                "direction":     direction,
                "headcode":      last["headcode"],
                "eta":           last["time"],
                "origin":        origin,
                "destination":   dest,
                "sched_reading": "--",
                "atoc_code":     "??",
                "uid":           "td-visible",
                "delay_secs":    None,
                "source":        "TD",
            }
            trains = [t for t in trains
                      if not (t["headcode"] == last["headcode"]
                              and t["direction"] == direction)]
            trains.insert(0, detected)
            trains = trains[:4]

        try:
            canvas = render(matrix, canvas, font, time_font, trains, int(time.time()/SCROLL_TICK))
        except Exception as e:
            print(f"[render] Error: {e}")
            try:
                canvas.Clear()
                err_font = load_font("4x6.bdf")
                graphics.DrawText(canvas, err_font, 0, 6, COLOR_AMBER,
                                  f"Err: {str(e)[:28]}")
                canvas = matrix.SwapOnVSync(canvas)
            except Exception:
                pass

        # Log to stdout only when the board changes (it redraws 4x a second)
        board = [f"  {t['direction']}  {_fmt_eta(t['eta']):<6}  {t.get('origin', '?')} > {t['destination']}"
                 for t in trains[:4]]
        if board != last_board:
            print("\n".join(board) + "\n")
            last_board = board

        time.sleep(SCROLL_TICK)


if __name__ == "__main__":
    main()
