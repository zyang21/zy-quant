#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

mkdir -p "${ROOT_DIR}/data" "${ROOT_DIR}/logs"

# Pre-wake window gate (Two-Window Wake: 09:20 ET Open Guard & 15:25 ET EOD Window).
# Exits 0 in <0.3s when invoked off-hours so caffeinate -is is never held outside active windows.
SHOULD_START="$(
    "${ROOT_DIR}/.venv/bin/python" - "${ROOT_DIR}" <<'PY'
import sys
from datetime import datetime, timezone
from pathlib import Path

from zy_quant.config import AppSettings
from zy_quant.intel.market_hours import ET_TZ, evaluate_pre_wake_gate, get_us_market_session
from zy_quant.storage.state_store import StateStore

root = Path(sys.argv[1])
now_utc = datetime.now(timezone.utc)
now_et = now_utc.astimezone(ET_TZ)
today_iso = now_et.date().isoformat()
sess = get_us_market_session(now_utc)
settings = AppSettings.load(root)
store = StateStore(settings.resolve_db_path())

open_guard_done = store.has_completed_pipeline_phase(today_iso, "OPEN_GAP_GUARD")
settlement_done = store.has_completed_pipeline_phase(today_iso, "POST_CLOSE_SETTLEMENT")
sweep_sym = (settings.strategy_cfg.cash_sweep.symbol or "SGOV").strip().upper()
positions = store.get_positions()
needs_rth_watch = any(
    p.symbol.upper() != sweep_sym
    and p.stop_order_type != "TREASURY_SWEEP"
    and str(p.broker_stop_order_id or "") != "SWEEP-NO-STOP"
    and (
        p.shares < 1.0
        or not p.broker_stop_order_id
        or str(p.broker_stop_order_id).startswith(("SIM-", "PAPER-"))
    )
    for p in positions.values()
)

ok, reason = evaluate_pre_wake_gate(
    now_utc=now_utc,
    strategy_mode=settings.strategy_cfg.mode,
    open_gap_done=open_guard_done,
    post_close_done=settlement_done,
    needs_rth_watch=needs_rth_watch,
)
print(f"{'YES' if ok else 'NO'}|{reason}|{sess.et_now_str}|{sess.minutes_until_open}")
PY
)"

IFS='|' read -r DECISION REASON ET_NOW MINS_UNTIL <<< "${SHOULD_START}"
if [[ "${DECISION}" != "YES" ]]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Scheduled pre-wake skipped: reason=${REASON}, et=${ET_NOW}, mins_until_open=${MINS_UNTIL}"
    exit 0
fi

echo "[$(date '+%Y-%m-%d %H:%M:%S')] Scheduled window active (${ET_NOW}, reason=${REASON}); starting headless daemon..."

CHILD_PID=""

cleanup() {
    if [[ -n "${CHILD_PID}" ]] && kill -0 "${CHILD_PID}" 2>/dev/null; then
        # macOS caffeinate -is execs the target command in CHILD_PID and monitors it from a forked child,
        # so SIGTERM to CHILD_PID goes directly to `zy-quant daemon --scheduled` and releases caffeinate on exit.
        kill -TERM "${CHILD_PID}" 2>/dev/null || true
        wait "${CHILD_PID}" 2>/dev/null || true
    fi
    exit 0
}

trap cleanup TERM INT HUP

# Keep system and network awake only during active scheduled windows (allows display sleep).
# Idle-exit evaluation runs strictly between completed ticks inside `zy-quant daemon --scheduled`.
/usr/bin/caffeinate -is "${ROOT_DIR}/.venv/bin/zy-quant" daemon --scheduled &
CHILD_PID=$!

set +e
wait "${CHILD_PID}"
EXIT_CODE=$?
set -e

if [[ "${EXIT_CODE}" -eq 0 ]]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Scheduled daemon exited cleanly to standby (code=0); releasing caffeinate."
else
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Scheduled daemon exited with code=${EXIT_CODE}." >&2
fi
exit "${EXIT_CODE}"
