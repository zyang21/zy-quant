#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

WEB_LABEL="com.zyquant.web"
DAEMON_LABEL="com.zyquant.daemon"
UID_NUM="$(id -u)"
DOMAIN="gui/${UID_NUM}"
WEB_PLIST_SRC="${SCRIPT_DIR}/com.zyquant.web.plist"
WEB_PLIST_DST="${HOME}/Library/LaunchAgents/${WEB_LABEL}.plist"
DAEMON_PLIST_SRC="${SCRIPT_DIR}/com.zyquant.daemon.plist"
DAEMON_PLIST_DST="${HOME}/Library/LaunchAgents/${DAEMON_LABEL}.plist"

SUPERKILL=0
case "${1:-}" in
    --superkill|—superkill)
        SUPERKILL=1
        ;;
    "")
        ;;
    *)
        echo "Usage: $0 [--superkill]" >&2
        exit 1
        ;;
esac

wait_until_unloaded() {
    local label="$1"
    for _ in {1..25}; do
        if ! launchctl print "${DOMAIN}/${label}" >/dev/null 2>&1; then
            return 0
        fi
        sleep 0.2
    done
}

bootstrap_plist() {
    local label="$1"
    local plist_dst="$2"
    launchctl enable "${DOMAIN}/${label}" 2>/dev/null || true
    for _ in 1 2 3 4 5; do
        if launchctl bootstrap "${DOMAIN}" "${plist_dst}" 2>/dev/null; then
            return 0
        fi
        if launchctl print "${DOMAIN}/${label}" >/dev/null 2>&1; then
            return 0
        fi
        sleep 0.4
    done
    launchctl bootstrap "${DOMAIN}" "${plist_dst}"
}

run_sudo_cmd() {
    local desc="$1"
    shift
    if sudo -n "$@" 2>/dev/null; then
        echo "    ${desc}: OK."
    else
        echo "    WARN: Password required for '${desc}'. Run manually: sudo $*"
    fi
}

if [[ "${SUPERKILL}" -eq 1 ]]; then
    echo "==> [1/4] SUPERKILL: Disarming and removing both launchd agents (${WEB_LABEL} + ${DAEMON_LABEL})..."
    for entry in "${WEB_LABEL}:${WEB_PLIST_DST}" "${DAEMON_LABEL}:${DAEMON_PLIST_DST}"; do
        lbl="${entry%%:*}"
        dst="${entry#*:}"
        launchctl bootout "${DOMAIN}/${lbl}" 2>/dev/null || true
        launchctl bootout "${DOMAIN}" "${dst}" 2>/dev/null || true
        wait_until_unloaded "${lbl}"
        launchctl disable "${DOMAIN}/${lbl}" 2>/dev/null || true
        rm -f "${dst}"
        echo "    Removed ${dst} and disabled ${DOMAIN}/${lbl}."
    done
else
    echo "==> [1/3] Booting out resident Web UI (${WEB_LABEL}) and stopping active Daemon (${DAEMON_LABEL}, schedule kept armed)..."
    mkdir -p "${HOME}/Library/LaunchAgents"
    # Boot out com.zyquant.web FIRST so KeepAlive=true does not respawn it during cleanup.
    launchctl bootout "${DOMAIN}/${WEB_LABEL}" 2>/dev/null || true
    launchctl bootout "${DOMAIN}" "${WEB_PLIST_DST}" 2>/dev/null || true
    wait_until_unloaded "${WEB_LABEL}"

    if [[ ! -f "${DAEMON_PLIST_DST}" ]] || ! cmp -s "${DAEMON_PLIST_SRC}" "${DAEMON_PLIST_DST}"; then
        echo "    Reloading updated daemon launchd plist (RunAtLoad=false)..."
        launchctl bootout "${DOMAIN}/${DAEMON_LABEL}" 2>/dev/null || true
        launchctl bootout "${DOMAIN}" "${DAEMON_PLIST_DST}" 2>/dev/null || true
        wait_until_unloaded "${DAEMON_LABEL}"
        cp "${DAEMON_PLIST_SRC}" "${DAEMON_PLIST_DST}"
        bootstrap_plist "${DAEMON_LABEL}" "${DAEMON_PLIST_DST}"
    else
        if launchctl print "${DOMAIN}/${DAEMON_LABEL}" >/dev/null 2>&1; then
            launchctl kill SIGTERM "${DOMAIN}/${DAEMON_LABEL}" 2>/dev/null || true
        else
            bootstrap_plist "${DAEMON_LABEL}" "${DAEMON_PLIST_DST}"
        fi
    fi
fi

STEP_TOTAL=$([[ "${SUPERKILL}" -eq 1 ]] && echo "4" || echo "3")
echo "==> [2/${STEP_TOTAL}] Cleaning up residual zy-quant and caffeinate processes..."
pkill -TERM -f "deploy/run_daemon.sh" 2>/dev/null || true
pkill -TERM -f "zy-quant (dashboard|daemon)" 2>/dev/null || true
pkill -TERM -f "caffeinate.*zy-quant" 2>/dev/null || true

for _ in {1..10}; do
    if ! pgrep -f "zy-quant (dashboard|daemon)" >/dev/null 2>&1 && \
       ! pgrep -f "caffeinate.*zy-quant" >/dev/null 2>&1; then
        break
    fi
    sleep 0.5
done

if pgrep -f "zy-quant (dashboard|daemon)" >/dev/null 2>&1 || \
   pgrep -f "caffeinate.*zy-quant" >/dev/null 2>&1; then
    echo "    Timeout reached; force-killing residual processes..."
    pkill -KILL -f "deploy/run_daemon.sh" 2>/dev/null || true
    pkill -KILL -f "caffeinate.*zy-quant" 2>/dev/null || true
    pkill -KILL -f "zy-quant (dashboard|daemon)" 2>/dev/null || true
fi

echo "==> [3/${STEP_TOTAL}] Checking macOS SleepDisabled setting..."
if pmset -g | grep -qE 'SleepDisabled[[:space:]]+1'; then
    run_sudo_cmd "Restore macOS sleep (pmset -a disablesleep 0)" pmset -a disablesleep 0
else
    echo "    SleepDisabled is already 0."
fi

if [[ "${SUPERKILL}" -eq 1 ]]; then
    echo "==> [4/4] Checking hardware repeating wake schedule (pmset)..."
    if pmset -g sched 2>/dev/null | grep -qiE 'wakeorpoweron|wake'; then
        run_sudo_cmd "Clear hardware wake schedule (pmset repeat cancel)" pmset repeat cancel
    else
        echo "    No repeating hardware wake schedule active."
    fi
fi

SLEEP_DISABLED_NOW="$(pmset -g | awk '/SleepDisabled/{print $2}')"
DAEMON_SCHEDULE_STATE="UNINSTALLED (disarmed)"
if launchctl print "${DOMAIN}/${DAEMON_LABEL}" >/dev/null 2>&1; then
    DAEMON_SCHEDULE_STATE="ARMED (Mon-Fri 09:20 ET & 15:25 ET, skips NYSE holidays)"
elif [[ -f "${DAEMON_PLIST_DST}" ]]; then
    DAEMON_SCHEDULE_STATE="NOT_LOADED"
fi

echo ""
echo "================ Service Status ================"
echo "  Web UI State      : $([[ "${SUPERKILL}" -eq 1 ]] && echo "SUPERKILLED (removed)" || echo "STOPPED (booted out)")"
echo "  Daemon State      : $([[ "${SUPERKILL}" -eq 1 ]] && echo "SUPERKILLED (removed)" || echo "STOPPED")"
echo "  Daemon Schedule   : ${DAEMON_SCHEDULE_STATE}"
echo "  zy-quant Procs    : $(pgrep -fc 'zy-quant (dashboard|daemon)' || true)"
echo "  caffeinate Procs  : $(pgrep -fc 'caffeinate.*zy-quant' || true)"
echo "  SleepDisabled     : ${SLEEP_DISABLED_NOW:-0}"
echo "================================================"
