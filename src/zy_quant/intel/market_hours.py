from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, Optional, Tuple
from zoneinfo import ZoneInfo

ET_TZ = ZoneInfo("America/New_York")

# Official NYSE / NASDAQ full-day closures (2021 - 2027)
NYSE_HOLIDAYS = {
    # 2021
    date(2021, 1, 1), date(2021, 1, 18), date(2021, 2, 15), date(2021, 4, 2),
    date(2021, 5, 31), date(2021, 7, 5), date(2021, 9, 6), date(2021, 11, 25), date(2021, 12, 24),
    # 2022
    date(2022, 1, 17), date(2022, 2, 21), date(2022, 4, 15), date(2022, 5, 30),
    date(2022, 6, 20), date(2022, 7, 4), date(2022, 9, 5), date(2022, 11, 24), date(2022, 12, 26),
    # 2023
    date(2023, 1, 2), date(2023, 1, 16), date(2023, 2, 20), date(2023, 4, 7),
    date(2023, 5, 29), date(2023, 6, 19), date(2023, 7, 4), date(2023, 9, 4),
    date(2023, 11, 23), date(2023, 12, 25),
    # 2024
    date(2024, 1, 1), date(2024, 1, 15), date(2024, 2, 19), date(2024, 3, 29),
    date(2024, 5, 27), date(2024, 6, 19), date(2024, 7, 4), date(2024, 9, 2),
    date(2024, 11, 28), date(2024, 12, 25),
    # 2025
    date(2025, 1, 1), date(2025, 1, 9), date(2025, 1, 20), date(2025, 2, 17),
    date(2025, 4, 18), date(2025, 5, 26), date(2025, 6, 19), date(2025, 7, 4),
    date(2025, 9, 1), date(2025, 11, 27), date(2025, 12, 25),
    # 2026
    date(2026, 1, 1),   # New Year's Day
    date(2026, 1, 19),  # MLK Jr. Day
    date(2026, 2, 16),  # Presidents' Day
    date(2026, 4, 3),   # Good Friday
    date(2026, 5, 25),  # Memorial Day
    date(2026, 6, 19),  # Juneteenth
    date(2026, 7, 3),   # Independence Day (Observed)
    date(2026, 9, 7),   # Labor Day
    date(2026, 11, 26), # Thanksgiving Day
    date(2026, 12, 25), # Christmas Day
    # 2027
    date(2027, 1, 1),
    date(2027, 1, 18),
    date(2027, 2, 15),
    date(2027, 3, 26),
    date(2027, 5, 31),
    date(2027, 6, 18),
    date(2027, 7, 5),
    date(2027, 9, 6),
    date(2027, 11, 25),
    date(2027, 12, 24),
}

# Official NYSE 13:00 ET early-close sessions (2021 - 2027)
NYSE_EARLY_CLOSE_DATES = {
    date(2021, 11, 26),
    date(2022, 11, 25),
    date(2023, 7, 3), date(2023, 11, 24),
    date(2024, 7, 3), date(2024, 11, 29), date(2024, 12, 24),
    date(2025, 7, 3), date(2025, 11, 28), date(2025, 12, 24),
    date(2026, 11, 27), # Day after Thanksgiving (closes 13:00 ET)
    date(2026, 12, 24), # Christmas Eve (closes 13:00 ET)
    date(2027, 11, 26),
}


@dataclass(frozen=True)
class MarketSessionStatus:
    is_open: bool
    phase: str  # REGULAR_OPEN | PRE_MARKET | AFTER_HOURS | CLOSED_HOLIDAY_OR_WEEKEND
    et_now_str: str
    next_open_et_str: str
    next_open_local_str: str
    minutes_until_open: int
    message: str


def is_trading_day(d: date) -> bool:
    return d.weekday() < 5 and d not in NYSE_HOLIDAYS


def session_close_time(d: date) -> time:
    return time(13, 0) if d in NYSE_EARLY_CLOSE_DATES else time(16, 0)


def add_trading_days(start_d: date, trading_days: int) -> date:
    """Advances (or steps back if negative) strictly by NYSE `is_trading_day()` sessions."""
    if trading_days == 0:
        return start_d
    step = 1 if trading_days > 0 else -1
    remaining = abs(trading_days)
    cur = start_d
    while remaining > 0:
        cur = cur + timedelta(days=step)
        if is_trading_day(cur):
            remaining -= 1
    return cur


def count_trading_days_between(start_d: date, end_d: date) -> int:
    """Counts NYSE trading sessions in `(start_d, end_d]` (0 when `end_d <= start_d`)."""
    if end_d <= start_d:
        return 0
    cnt = 0
    cur = start_d + timedelta(days=1)
    while cur <= end_d:
        if is_trading_day(cur):
            cnt += 1
        cur += timedelta(days=1)
    return cnt


def daily_bar_session_date(bar_ts: datetime) -> date:
    """
    Canonical US session-date extractor for `1d` daily bars across all providers:
      - Futu (`YYYY-MM-DD 00:00:00Z`), Alpaca (`04:00Z`/`05:00Z`), and Noon-UTC (`12:00Z`) daily
        bars encode the exact session calendar date in UTC (`hour < 17`) — converting `00:00Z`
        via `.astimezone(ET_TZ)` would erroneously roll back `-1` day to `19:00/20:00 ET`!
      - Timestamps at or after `17:00 UTC` (e.g. EOD snapshots stamped at `20:00/21:00 UTC`)
        are converted via `ET_TZ`.
    """
    if bar_ts.tzinfo is None:
        return bar_ts.date()
    utc_dt = bar_ts.astimezone(timezone.utc)
    if utc_dt.hour < 17:
        return utc_dt.date()
    return utc_dt.astimezone(ET_TZ).date()


def next_regular_open(now_et: datetime) -> datetime:
    cur_date = now_et.date()
    open_today = datetime.combine(cur_date, time(9, 30), tzinfo=ET_TZ)
    if is_trading_day(cur_date) and now_et < open_today:
        return open_today

    probe = cur_date + timedelta(days=1)
    while not is_trading_day(probe):
        probe += timedelta(days=1)
    return datetime.combine(probe, time(9, 30), tzinfo=ET_TZ)


def get_us_market_session(now_utc: Optional[datetime] = None) -> MarketSessionStatus:
    ref_utc = now_utc or datetime.now(timezone.utc)
    if ref_utc.tzinfo is None:
        ref_utc = ref_utc.replace(tzinfo=timezone.utc)

    now_et = ref_utc.astimezone(ET_TZ)
    local_tz = datetime.now().astimezone().tzinfo or timezone.utc
    cur_date = now_et.date()
    et_str = now_et.strftime("%Y-%m-%d %H:%M ET")

    if is_trading_day(cur_date):
        rth_open = datetime.combine(cur_date, time(9, 30), tzinfo=ET_TZ)
        rth_close = datetime.combine(cur_date, session_close_time(cur_date), tzinfo=ET_TZ)
        pre_open = datetime.combine(cur_date, time(4, 0), tzinfo=ET_TZ)

        if rth_open <= now_et < rth_close:
            mins_left = max(1, int((rth_close - now_et).total_seconds() // 60))
            close_hm = rth_close.strftime("%H:%M ET")
            return MarketSessionStatus(
                is_open=True,
                phase="REGULAR_OPEN",
                et_now_str=et_str,
                next_open_et_str=et_str,
                next_open_local_str="OPEN NOW",
                minutes_until_open=0,
                message=f"US Market OPEN ({et_str}) · {mins_left}m until {close_hm} close",
            )

        nxt_et = next_regular_open(now_et)
        nxt_local = nxt_et.astimezone(local_tz)
        mins_until = max(1, int((nxt_et - now_et).total_seconds() // 60))
        phase = "PRE_MARKET" if pre_open <= now_et < rth_open else "AFTER_HOURS"
        phase_cn = "盘前待开盘" if phase == "PRE_MARKET" else "已收盘休市"
        return MarketSessionStatus(
            is_open=False,
            phase=phase,
            et_now_str=et_str,
            next_open_et_str=nxt_et.strftime("%Y-%m-%d %H:%M ET"),
            next_open_local_str=nxt_local.strftime("%Y-%m-%d %H:%M"),
            minutes_until_open=mins_until,
            message=(
                f"美股{phase_cn} ({et_str}) — 自动 Scan 已暂停，"
                f"将于 {nxt_local.strftime('%m-%d %H:%M')} (美东 09:30) 自动恢复"
            ),
        )

    nxt_et = next_regular_open(now_et)
    nxt_local = nxt_et.astimezone(local_tz)
    mins_until = max(1, int((nxt_et - now_et).total_seconds() // 60))
    reason_cn = "节假日休市" if cur_date in NYSE_HOLIDAYS else "周末休市"
    return MarketSessionStatus(
        is_open=False,
        phase="CLOSED_HOLIDAY_OR_WEEKEND",
        et_now_str=et_str,
        next_open_et_str=nxt_et.strftime("%Y-%m-%d %H:%M ET"),
        next_open_local_str=nxt_local.strftime("%Y-%m-%d %H:%M"),
        minutes_until_open=mins_until,
        message=(
            f"美股{reason_cn} ({et_str}) — 自动 Scan 已暂停，"
            f"将于 {nxt_local.strftime('%m-%d %H:%M')} (美东 09:30) 自动恢复"
        ),
    )


def next_scheduled_daemon_wake(now_utc: Optional[datetime] = None) -> Dict[str, Any]:
    """
    Computes the next launchd `StartCalendarInterval` scheduled daemon wake in `ET_TZ`:
      - Regular trading days (16:00 ET close): `09:20 ET` (Pre-Open) and `15:25 ET` (EOD)
      - Early-close days (13:00 ET close): `09:20 ET` only (daemon stays awake through close;
        no `12:25 ET` plist trigger exists)
    """
    ref_utc = now_utc or datetime.now(timezone.utc)
    if ref_utc.tzinfo is None:
        ref_utc = ref_utc.replace(tzinfo=timezone.utc)
    now_et = ref_utc.astimezone(ET_TZ)

    for day_offset in range(0, 15):
        probe_d = now_et.date() + timedelta(days=day_offset)
        if not is_trading_day(probe_d):
            continue
        candidates = [
            (datetime.combine(probe_d, time(9, 20), tzinfo=ET_TZ), "PRE_OPEN_WINDOW"),
        ]
        if session_close_time(probe_d) == time(16, 0):
            candidates.append(
                (datetime.combine(probe_d, time(15, 25), tzinfo=ET_TZ), "EOD_WINDOW")
            )
        for cand_et, label in candidates:
            if cand_et > now_et:
                mins_until = max(1, int((cand_et - now_et).total_seconds() // 60))
                return {
                    "next_wake_et_str": cand_et.strftime("%Y-%m-%d %H:%M ET"),
                    "next_wake_utc_iso": cand_et.astimezone(timezone.utc).isoformat(),
                    "window_label": label,
                    "minutes_until_wake": mins_until,
                }

    fallback_et = next_regular_open(now_et) - timedelta(minutes=10)
    return {
        "next_wake_et_str": fallback_et.strftime("%Y-%m-%d %H:%M ET"),
        "next_wake_utc_iso": fallback_et.astimezone(timezone.utc).isoformat(),
        "window_label": "PRE_OPEN_WINDOW",
        "minutes_until_wake": max(1, int((fallback_et - now_et).total_seconds() // 60)),
    }


def evaluate_pre_wake_gate(
    now_utc: Optional[datetime],
    strategy_mode: str,
    open_gap_done: bool,
    post_close_done: bool,
    needs_rth_watch: bool,
) -> Tuple[bool, str]:
    """
    Shared pre-wake window gate for `deploy/run_daemon.sh`.
    Returns `(should_start, reason_code)`.
    """
    ref_utc = now_utc or datetime.now(timezone.utc)
    if ref_utc.tzinfo is None:
        ref_utc = ref_utc.replace(tzinfo=timezone.utc)
    now_et = ref_utc.astimezone(ET_TZ)
    cur_d = now_et.date()
    if not is_trading_day(cur_d):
        return False, "SKIP_NON_TRADING_DAY"

    s = get_us_market_session(ref_utc)
    close_t = session_close_time(cur_d)
    close_m = close_t.hour * 60 + close_t.minute
    hm = now_et.hour * 60 + now_et.minute

    if strategy_mode != "swing_1d":
        if s.is_open or (s.phase == "PRE_MARKET" and s.minutes_until_open <= 45):
            return True, "ACTIVE_WINDOW"
        if close_m <= hm <= close_m + 15:
            return True, "ACTIVE_POST_CLOSE"
        return False, f"SKIP_{s.phase}"

    in_open_window = (9 * 60 + 10) <= hm <= (9 * 60 + 50)
    in_eod_window = (close_m - 40) <= hm <= (close_m + 20)
    is_early_close = close_t != time(16, 0)
    missed_open_guard = s.is_open and not open_gap_done
    missed_settlement = (close_m < hm <= close_m + 35) and not post_close_done

    if (
        in_open_window
        or in_eod_window
        or (s.is_open and (is_early_close or needs_rth_watch))
        or missed_open_guard
        or missed_settlement
    ):
        return True, "ACTIVE_WINDOW"
    return False, f"SKIP_SWING_IDLE_{hm:04d}"


def evaluate_scheduled_auto_exit_window(
    now_utc: Optional[datetime],
    strategy_mode: str,
    active_order_count: int,
    open_gap_done: bool,
    post_close_done: bool,
    all_gtc_protected: bool,
) -> Tuple[bool, str]:
    """
    Canonical between-tick scheduled auto-exit predicate shared by `TradingDaemon.run_forever`.
      - Active open orders defer ALL idle exits (`WAIT_ORDERS|<n>`).
      - Non-trading days (`EXIT_IDLE_NON_TRADING_DAY`), overnight (`< 09:10 ET`,
        `EXIT_IDLE_OVERNIGHT`), and post-close (`EXIT_IDLE_POST_CLOSE`) always exit cleanly.
      - Midday exit (`09:50 ET <= now < close - 40m`, `EXIT_IDLE_MIDDAY_GTC_ARMED`) occurs
        strictly on regular-close days (`16:00 ET`) after `OPEN_GAP_GUARD` completes and
        every non-sweep open position is whole-share protected by a live server-side GTC STOP.
    """
    if active_order_count > 0:
        return False, f"WAIT_ORDERS|{active_order_count}"

    ref_utc = now_utc or datetime.now(timezone.utc)
    if ref_utc.tzinfo is None:
        ref_utc = ref_utc.replace(tzinfo=timezone.utc)
    now_et = ref_utc.astimezone(ET_TZ)
    cur_d = now_et.date()
    if not is_trading_day(cur_d):
        return True, "EXIT_IDLE_NON_TRADING_DAY"

    s = get_us_market_session(ref_utc)
    close_t = session_close_time(cur_d)
    close_m = close_t.hour * 60 + close_t.minute
    now_m = now_et.hour * 60 + now_et.minute

    if now_m < (9 * 60 + 10):
        return True, "EXIT_IDLE_OVERNIGHT"

    if (not s.is_open) and (s.phase != "PRE_MARKET"):
        if strategy_mode != "swing_1d":
            if now_m >= close_m + 5:
                return True, "EXIT_IDLE_POST_CLOSE"
        else:
            if (post_close_done and now_m >= close_m + 2) or now_m >= close_m + 35:
                return True, "EXIT_IDLE_POST_CLOSE"

    is_early_close = close_t != time(16, 0)
    if (
        strategy_mode == "swing_1d"
        and (not is_early_close)
        and (9 * 60 + 50) <= now_m < (close_m - 40)
        and open_gap_done
        and all_gtc_protected
    ):
        return True, "EXIT_IDLE_MIDDAY_GTC_ARMED"

    return False, "KEEP_RUNNING"
