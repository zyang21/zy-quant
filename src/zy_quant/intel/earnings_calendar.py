from __future__ import annotations

from bisect import bisect_left
import json
import logging
import os
import threading
import time
from datetime import date, datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

import httpx

from zy_quant.intel.market_hours import ET_TZ, add_trading_days
from zy_quant.models import EarningsEvent

logger = logging.getLogger(__name__)

_SEC_HEADERS = {
    "User-Agent": "zy-quant historical-earnings-seeder@zyquant.local",
    "Accept": "application/json",
}
_SEC_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
_SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
_SEC_EFTS_URL = "https://efts.sec.gov/LATEST/search-index"
_NASDAQ_SURPRISE_URL = "https://api.nasdaq.com/api/company/{symbol}/earnings-surprise"


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    """Atomically writes JSON to `path` via PID+TID-unique `.tmp` sibling + `os.replace()`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, indent=2) + "\n")
            fh.flush()
        os.replace(tmp_path, path)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


def classify_earnings_timestamp_et(dt: datetime) -> str:
    """
    Classifies an earnings announcement timestamp in US Eastern Time (`ET_TZ`):
      - local time < 09:30 ET  -> 'BMO' (Before Market Open)
      - local time >= 16:00 ET -> 'AMC' (After Market Close)
      - otherwise              -> 'UNKNOWN'
    Naive datetimes are treated as already anchored in `ET_TZ`.
    """
    local_dt = dt.replace(tzinfo=ET_TZ) if dt.tzinfo is None else dt.astimezone(ET_TZ)
    local_t = local_dt.time()
    if local_t < dt_time(9, 30):
        return "BMO"
    if local_t >= dt_time(16, 0):
        return "AMC"
    return "UNKNOWN"


def _dedupe_and_sort_events(events: Iterable[EarningsEvent]) -> List[EarningsEvent]:
    """Deduplicates earnings events by `report_date` (preferring BMO/AMC over UNKNOWN) and sorts ascending."""
    by_date: Dict[date, EarningsEvent] = {}
    for ev in events:
        sym = ev.symbol.strip().upper()
        timing = (ev.timing or "UNKNOWN").strip().upper()
        if timing not in ("BMO", "AMC", "UNKNOWN"):
            timing = "UNKNOWN"
        norm = EarningsEvent(symbol=sym, report_date=ev.report_date, timing=timing)
        prev = by_date.get(norm.report_date)
        if prev is None or (prev.timing == "UNKNOWN" and norm.timing in ("BMO", "AMC")):
            by_date[norm.report_date] = norm
    return [by_date[d] for d in sorted(by_date.keys())]


class HistoricalEarningsStore:
    """
    Multi-quarter causal historical earnings store keyed by uppercase symbol.
    Events per symbol are deduplicated by `report_date` and sorted ascending.
    """

    def __init__(
        self, events_by_symbol: Optional[Mapping[str, Sequence[EarningsEvent]]] = None
    ) -> None:
        self._events_by_symbol: Dict[str, List[EarningsEvent]] = {}
        self._dates_by_symbol: Dict[str, List[date]] = {}
        for sym, evs in (events_by_symbol or {}).items():
            sym_u = str(sym).strip().upper()
            if not sym_u:
                continue
            norm = _dedupe_and_sort_events(
                EarningsEvent(symbol=sym_u, report_date=ev.report_date, timing=ev.timing)
                for ev in evs
            )
            if norm:
                self._events_by_symbol[sym_u] = norm
                self._dates_by_symbol[sym_u] = [e.report_date for e in norm]

    @property
    def events_by_symbol(self) -> Dict[str, List[EarningsEvent]]:
        return {k: list(v) for k, v in self._events_by_symbol.items()}

    def __len__(self) -> int:
        return len(self._events_by_symbol)

    @classmethod
    def from_json(cls, path: Path) -> "HistoricalEarningsStore":
        if not path.exists():
            return cls({})
        raw = json.loads(path.read_text(encoding="utf-8"))
        raw_map = raw.get("events_by_symbol") if isinstance(raw, dict) else None
        if not isinstance(raw_map, dict):
            return cls({})
        parsed: Dict[str, List[EarningsEvent]] = {}
        for sym, items in raw_map.items():
            sym_u = str(sym).strip().upper()
            if not sym_u or not isinstance(items, list):
                continue
            ev_list: List[EarningsEvent] = []
            for item in items:
                if not isinstance(item, dict) or not item.get("date"):
                    continue
                try:
                    rep_d = date.fromisoformat(str(item["date"])[:10])
                except ValueError:
                    continue
                timing = str(item.get("timing") or "UNKNOWN").strip().upper()
                if timing not in ("BMO", "AMC", "UNKNOWN"):
                    timing = "UNKNOWN"
                ev_list.append(EarningsEvent(symbol=sym_u, report_date=rep_d, timing=timing))
            if ev_list:
                parsed[sym_u] = ev_list
        return cls(parsed)

    @classmethod
    def from_mapping(cls, raw: Optional[Mapping[str, Any]]) -> "HistoricalEarningsStore":
        if not raw:
            return cls({})
        parsed: Dict[str, List[EarningsEvent]] = {}
        for sym, val in raw.items():
            sym_u = str(sym).strip().upper()
            if not sym_u or val is None:
                continue
            if isinstance(val, EarningsEvent):
                parsed[sym_u] = [val]
            elif isinstance(val, Sequence) and not isinstance(val, (str, bytes)):
                ev_list = [ev for ev in val if isinstance(ev, EarningsEvent)]
                if ev_list:
                    parsed[sym_u] = ev_list
        return cls(parsed)

    def resolve_for_date(
        self, symbol: str, as_of_date: date
    ) -> tuple[Optional[EarningsEvent], Optional[EarningsEvent]]:
        """
        Resolves `(nearest_upcoming, most_recent_past)` strictly causally on `as_of_date`:
          - `nearest_upcoming`: first event with `ev.report_date >= as_of_date`
          - `most_recent_past`: last event whose reaction date (`add_trading_days(ev.report_date, 1)`
            for AMC else `ev.report_date`) is strictly `< as_of_date`.
        """
        sym_u = symbol.strip().upper()
        evs = self._events_by_symbol.get(sym_u)
        if not evs:
            return None, None
        dates = self._dates_by_symbol[sym_u]
        idx = bisect_left(dates, as_of_date)
        upcoming = evs[idx] if idx < len(evs) else None
        past: Optional[EarningsEvent] = None
        for i in range(idx - 1, -1, -1):
            cand = evs[i]
            reaction_date = (
                add_trading_days(cand.report_date, 1)
                if (cand.timing or "").upper() == "AMC"
                else cand.report_date
            )
            if reaction_date < as_of_date:
                past = cand
                break
        return upcoming, past

    def resolve_upcoming_map(
        self, as_of_date: date, symbols: Optional[Iterable[str]] = None
    ) -> Dict[str, EarningsEvent]:
        target_syms = (
            [str(s).strip().upper() for s in symbols]
            if symbols is not None
            else list(self._events_by_symbol.keys())
        )
        out: Dict[str, EarningsEvent] = {}
        for sym_u in target_syms:
            up, _ = self.resolve_for_date(sym_u, as_of_date)
            if up is not None:
                out[sym_u] = up
        return out


def _fetch_sec_edgar_events(
    symbols: Sequence[str],
    start_date: date,
    end_date: date,
    client: httpx.Client,
    pace_sec: float = 0.0,
) -> Dict[str, List[EarningsEvent]]:
    """Fetches historical SEC EDGAR 8-K Item 2.02 earnings release dates & ET timings."""
    out: Dict[str, List[EarningsEvent]] = {}
    try:
        r_map = client.get(_SEC_TICKERS_URL, headers=_SEC_HEADERS)
        if r_map.status_code != 200:
            return out
        raw_tickers = r_map.json()
        cik_by_sym = {
            str(v.get("ticker") or "").strip().upper(): str(v.get("cik_str")).zfill(10)
            for v in raw_tickers.values()
            if isinstance(v, dict) and v.get("ticker") and v.get("cik_str") is not None
        }
    except Exception as exc:
        logger.debug("SEC company_tickers lookup failed: %s", exc)
        return out

    for sym in symbols:
        cik = cik_by_sym.get(sym)
        if not cik:
            continue
        sym_evs: List[EarningsEvent] = []
        recent_earliest: Optional[date] = None
        has_archives = False
        try:
            if pace_sec > 0:
                time.sleep(pace_sec)
            resp = client.get(_SEC_SUBMISSIONS_URL.format(cik=cik), headers=_SEC_HEADERS)
            if resp.status_code == 200:
                filings = resp.json().get("filings") or {}
                recent = filings.get("recent") or {}
                has_archives = bool(filings.get("files"))
                forms = recent.get("form") or []
                items_col = recent.get("items") or []
                acc_col = recent.get("acceptanceDateTime") or []
                fdates = recent.get("filingDate") or []
                for f_str in fdates:
                    if isinstance(f_str, str) and len(f_str) >= 10:
                        try:
                            fd = date.fromisoformat(f_str[:10])
                            if recent_earliest is None or fd < recent_earliest:
                                recent_earliest = fd
                        except ValueError:
                            pass
                for form, items, acc, fdate in zip(forms, items_col, acc_col, fdates):
                    if form != "8-K" or "2.02" not in (items or []):
                        continue
                    timing = "UNKNOWN"
                    rep_d: Optional[date] = None
                    if isinstance(acc, str) and acc:
                        try:
                            dt_utc = datetime.fromisoformat(acc.replace("Z", "+00:00"))
                            local_dt = (
                                dt_utc.replace(tzinfo=ET_TZ)
                                if dt_utc.tzinfo is None
                                else dt_utc.astimezone(ET_TZ)
                            )
                            rep_d = local_dt.date()
                            timing = classify_earnings_timestamp_et(local_dt)
                        except ValueError:
                            rep_d = None
                    if rep_d is None and isinstance(fdate, str) and len(fdate) >= 10:
                        try:
                            rep_d = date.fromisoformat(fdate[:10])
                        except ValueError:
                            rep_d = None
                    if rep_d is not None and start_date <= rep_d <= end_date:
                        sym_evs.append(EarningsEvent(symbol=sym, report_date=rep_d, timing=timing))

            # Mega-filers (e.g. JPM/GS/MS/C) rotate older 8-Ks out of `recent`; query EFTS once
            if has_archives and (recent_earliest is None or recent_earliest > start_date):
                if pace_sec > 0:
                    time.sleep(pace_sec)
                r_efts = client.get(
                    _SEC_EFTS_URL,
                    headers=_SEC_HEADERS,
                    params={
                        "forms": "8-K",
                        "ciks": cik,
                        "dateRange": "custom",
                        "startdt": start_date.isoformat(),
                        "enddt": end_date.isoformat(),
                        "q": '"2.02"',
                    },
                )
                if r_efts.status_code == 200:
                    hits = ((r_efts.json().get("hits") or {}).get("hits")) or []
                    for h in hits:
                        src = h.get("_source") or {}
                        if src.get("form") != "8-K" or "2.02" not in (src.get("items") or []):
                            continue
                        fd_str = str(src.get("file_date") or "")[:10]
                        if len(fd_str) == 10:
                            try:
                                rep_d = date.fromisoformat(fd_str)
                                if start_date <= rep_d <= end_date:
                                    sym_evs.append(
                                        EarningsEvent(symbol=sym, report_date=rep_d, timing="UNKNOWN")
                                    )
                            except ValueError:
                                pass
        except Exception as exc:
            logger.debug("SEC EDGAR earnings fetch failed for %s: %s", sym, exc)

        if sym_evs:
            out[sym] = sym_evs
    return out


def _fetch_nasdaq_surprise_events(
    symbols: Sequence[str],
    start_date: date,
    end_date: date,
    client: httpx.Client,
) -> Dict[str, List[EarningsEvent]]:
    """Fallback for foreign private issuers / symbols without SEC 8-K Item 2.02 filings."""
    out: Dict[str, List[EarningsEvent]] = {}
    for sym in symbols:
        try:
            resp = client.get(
                _NASDAQ_SURPRISE_URL.format(symbol=sym),
                headers=EarningsCalendarFeed.HEADERS,
            )
            if resp.status_code != 200:
                continue
            rows = (
                ((resp.json().get("data") or {}).get("earningsSurpriseTable") or {}).get("rows")
                or []
            )
            sym_evs: List[EarningsEvent] = []
            for row in rows:
                raw_d = str(row.get("dateReported") or "").strip()
                if not raw_d:
                    continue
                try:
                    rep_d = datetime.strptime(raw_d, "%m/%d/%Y").date()
                except ValueError:
                    continue
                if start_date <= rep_d <= end_date:
                    sym_evs.append(EarningsEvent(symbol=sym, report_date=rep_d, timing="UNKNOWN"))
            if sym_evs:
                out[sym] = sym_evs
        except Exception as exc:
            logger.debug("Nasdaq earnings-surprise fallback failed for %s: %s", sym, exc)
    return out


def seed_historical_earnings_json(
    symbols: Sequence[str],
    start_date: date,
    end_date: date,
    out_path: Path,
    http_client: Optional[httpx.Client] = None,
) -> Dict[str, Any]:
    """
    Seeds multi-quarter historical earnings dates & ET timings (`BMO`/`AMC`/`UNKNOWN`) into JSON:
      1. Primary: `yfinance.Ticker(sym).get_earnings_dates(limit=36)` classified via
         `classify_earnings_timestamp_et()`.
      2. Fallback for missing/rate-limited symbols: SEC EDGAR `8-K` Item `2.02` acceptance timestamps
         (+ EFTS archive search for mega-filers) and Nasdaq `earnings-surprise` for foreign issuers.
      3. Deduplicates by `(symbol, report_date)` preferring `BMO`/`AMC` over `UNKNOWN`, sorts
         ascending, and atomically writes `out_path` via PID-unique `.tmp` + `os.replace()`.
    """
    import yfinance as yf

    clean_syms = list(
        dict.fromkeys(str(s).strip().upper() for s in symbols if s and str(s).strip())
    )
    collected: Dict[str, List[EarningsEvent]] = {s: [] for s in clean_syms}

    yf_rate_limited = False
    consec_rate_limits = 0
    for sym in clean_syms:
        if yf_rate_limited:
            break
        try:
            df = yf.Ticker(sym).get_earnings_dates(limit=36)
            consec_rate_limits = 0
            if df is None or len(df) == 0:
                continue
            for ts in df.index:
                raw_dt = ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts
                if not isinstance(raw_dt, datetime):
                    continue
                local_dt = (
                    raw_dt.replace(tzinfo=ET_TZ)
                    if raw_dt.tzinfo is None
                    else raw_dt.astimezone(ET_TZ)
                )
                rep_d = local_dt.date()
                if start_date <= rep_d <= end_date:
                    collected[sym].append(
                        EarningsEvent(
                            symbol=sym,
                            report_date=rep_d,
                            timing=classify_earnings_timestamp_et(local_dt),
                        )
                    )
        except Exception as exc:
            err_msg = str(exc).lower()
            if "rate limit" in err_msg or "too many requests" in err_msg or type(exc).__name__ == "YFRateLimitError":
                consec_rate_limits += 1
                if consec_rate_limits >= 3:
                    yf_rate_limited = True
                    logger.warning("yfinance rate-limited; falling back to SEC EDGAR + Nasdaq.")
            else:
                consec_rate_limits = 0
            logger.debug("yfinance get_earnings_dates failed for %s: %s", sym, exc)

    missing_syms = [s for s in clean_syms if not collected[s]]
    if missing_syms:
        owned = http_client is None
        client = http_client or httpx.Client(timeout=15.0)
        try:
            sec_evs = _fetch_sec_edgar_events(
                missing_syms,
                start_date=start_date,
                end_date=end_date,
                client=client,
                pace_sec=0.11 if owned else 0.0,
            )
            for sym, evs in sec_evs.items():
                collected[sym].extend(evs)

            still_missing = [s for s in missing_syms if not collected[s]]
            if still_missing:
                nasdaq_evs = _fetch_nasdaq_surprise_events(
                    still_missing,
                    start_date=start_date,
                    end_date=end_date,
                    client=client,
                )
                for sym, evs in nasdaq_evs.items():
                    collected[sym].extend(evs)
        finally:
            if owned:
                client.close()

    events_by_symbol: Dict[str, List[Dict[str, str]]] = {}
    total_events = 0
    for sym in clean_syms:
        deduped = _dedupe_and_sort_events(collected[sym])
        if deduped:
            events_by_symbol[sym] = [
                {"date": ev.report_date.isoformat(), "timing": ev.timing} for ev in deduped
            ]
            total_events += len(deduped)

    payload = {
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "events_by_symbol": events_by_symbol,
    }
    _atomic_write_json(out_path, payload)

    symbols_seeded = len(events_by_symbol)
    coverage_pct = round((symbols_seeded / len(clean_syms)) * 100.0, 2) if clean_syms else 0.0
    return {
        "symbols_requested": len(clean_syms),
        "symbols_seeded": symbols_seeded,
        "total_events": total_events,
        "coverage_pct": coverage_pct,
        "out_path": str(out_path),
    }


def normalize_nasdaq_earnings_timing(raw_time: str) -> str:
    """
    Maps Nasdaq calendar `time` strings into canonical timing buckets:
      - 'time-pre-market' -> 'BMO' (act on T-1 close)
      - 'time-after-hours' -> 'AMC' (act on T-0 close)
      - 'time-not-supplied' / unknown -> 'UNKNOWN' (fail-safe treated as T-1 close!)
    """
    t = (raw_time or "").strip().lower()
    if "pre-market" in t or t == "bmo":
        return "BMO"
    if "after-hours" in t or t == "amc":
        return "AMC"
    return "UNKNOWN"


class EarningsCalendarFeed:
    """
    Zero-key US Equities Earnings Blackout Calendar (`data/cache/earnings_calendar.json`):
      - Queries Nasdaq public earnings calendar JSON across `[today - 2d .. today + 16d]`
        (covering the full +14 calendar-day / 10 trading-day swing entry buffer!)
      - Preserves `BMO` vs `AMC` timing so `PRE_EARNINGS_CUSHION` acts on `T-1` close for BMO/UNKNOWN
        and `T-0` close for AMC
      - Caches locally for 12 hours so intraday/EOD cycles read in O(1) memory/disk
    """

    NASDAQ_URL = "https://api.nasdaq.com/api/calendar/earnings"
    HEADERS = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
        "Accept": "application/json, text/plain, */*",
        "Origin": "https://www.nasdaq.com",
        "Referer": "https://www.nasdaq.com/",
    }

    def __init__(
        self,
        cache_path: Optional[Path] = None,
        ttl_hours: int = 12,
        lookahead_days: int = 16,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        self.cache_path = cache_path
        self.ttl = timedelta(hours=ttl_hours)
        self.lookahead_days = lookahead_days
        self._http_client = http_client
        self._mem_cache: Optional[tuple[datetime, Dict[str, EarningsEvent]]] = None

    def get_upcoming_events(
        self,
        symbols: Optional[Iterable[str]] = None,
        ref_day: Optional[date] = None,
        allow_network: bool = True,
    ) -> Dict[str, EarningsEvent]:
        now = datetime.now(timezone.utc)
        target_set = {s.upper() for s in symbols} if symbols is not None else None

        if self._mem_cache and (now - self._mem_cache[0]) < self.ttl:
            return self._filter(self._mem_cache[1], target_set)

        disk_map = self._read_disk_cache(now)
        if disk_map is not None:
            self._mem_cache = (now, disk_map)
            return self._filter(disk_map, target_set)

        if not allow_network:
            return {}

        today = ref_day or now.astimezone(ET_TZ).date()
        stale_disk = self._read_disk_cache(now, ignore_ttl=True)
        merged: Dict[str, EarningsEvent] = dict(stale_disk) if stale_disk else {}
        forward_expected = 0
        forward_ok = 0
        any_http_ok = False
        transport_failed = False

        try:
            owned = self._http_client is None
            client = self._http_client or httpx.Client(timeout=6.0, headers=self.HEADERS)
            try:
                # Look back 10 calendar days (~7 trading days) so PEAD T+1..T+5 is reachable!
                for offset in range(-10, self.lookahead_days + 1):
                    q_day = today + timedelta(days=offset)
                    if q_day.weekday() >= 5:
                        continue
                    if q_day >= today:
                        forward_expected += 1
                    resp = client.get(self.NASDAQ_URL, params={"date": q_day.isoformat()})
                    if resp.status_code != 200:
                        continue
                    any_http_ok = True
                    if q_day >= today:
                        forward_ok += 1
                    # Only replace cached entries belonging to this confirmed HTTP-200 date!
                    merged = {k: v for k, v in merged.items() if v.report_date != q_day}
                    rows = ((resp.json().get("data") or {}).get("rows")) or []
                    for r in rows:
                        sym = str(r.get("symbol") or "").strip().upper()
                        if not sym:
                            continue
                        timing = normalize_nasdaq_earnings_timing(str(r.get("time") or ""))
                        ev = EarningsEvent(symbol=sym, report_date=q_day, timing=timing)
                        if sym not in merged:
                            merged[sym] = ev
                        else:
                            prev_d = merged[sym].report_date
                            if (q_day >= today and prev_d < today) or (
                                abs((q_day - today).days) < abs((prev_d - today).days)
                            ):
                                merged[sym] = ev
            finally:
                if owned:
                    client.close()
        except Exception as exc:
            transport_failed = True
            logger.debug("Earnings calendar network refresh interrupted: %s", exc)

        # Only persist refreshed TTL when forward window succeeded without mid-loop transport truncation!
        forward_complete = (forward_expected == 0) or (forward_ok == forward_expected)
        if any_http_ok and not transport_failed and forward_complete:
            self._mem_cache = (now, merged)
            self._write_disk_cache(now, merged)
            return self._filter(merged, target_set)

        if merged:
            return self._filter(merged, target_set)
        return {}

    def get_upcoming_earnings(
        self,
        symbols: Optional[Iterable[str]] = None,
        ref_day: Optional[date] = None,
        allow_network: bool = True,
    ) -> Dict[str, date]:
        """Backward-compatible helper returning `symbol -> report_date`."""
        events = self.get_upcoming_events(symbols=symbols, ref_day=ref_day, allow_network=allow_network)
        return {sym: ev.report_date for sym, ev in events.items()}

    @staticmethod
    def _filter(
        full_map: Dict[str, EarningsEvent], target_set: Optional[set[str]]
    ) -> Dict[str, EarningsEvent]:
        if target_set is None:
            return dict(full_map)
        return {k: v for k, v in full_map.items() if k in target_set}

    def _read_disk_cache(
        self, now: datetime, ignore_ttl: bool = False
    ) -> Optional[Dict[str, EarningsEvent]]:
        if self.cache_path is None or not self.cache_path.exists():
            return None
        try:
            raw = json.loads(self.cache_path.read_text(encoding="utf-8"))
            updated_at = datetime.fromisoformat(str(raw["updated_at"]))
            if not ignore_ttl and (now - updated_at) >= self.ttl:
                return None
            out: Dict[str, EarningsEvent] = {}
            events_raw = raw.get("events")
            if isinstance(events_raw, dict):
                for k, info in events_raw.items():
                    sym = str(k).upper()
                    out[sym] = EarningsEvent(
                        symbol=sym,
                        report_date=date.fromisoformat(str(info["date"])),
                        timing=str(info.get("timing") or "UNKNOWN").upper(),
                    )
                return out
            # Backward compatibility with legacy {"dates": {"NVDA": "2026-11-20"}} cache files
            for k, v in (raw.get("dates") or {}).items():
                sym = str(k).upper()
                out[sym] = EarningsEvent(symbol=sym, report_date=date.fromisoformat(str(v)), timing="UNKNOWN")
            return out
        except Exception:
            return None

    def _write_disk_cache(self, now: datetime, mapping: Dict[str, EarningsEvent]) -> None:
        if self.cache_path is None:
            return
        payload = {
            "updated_at": now.isoformat(),
            "dates": {k: v.report_date.isoformat() for k, v in mapping.items()},
            "events": {
                k: {"date": v.report_date.isoformat(), "timing": v.timing}
                for k, v in mapping.items()
            },
        }
        try:
            _atomic_write_json(self.cache_path, payload)
        except Exception:
            pass
