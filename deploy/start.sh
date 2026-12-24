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

ENABLE_CLAMSHELL=0
if [[ "${1:-}" == "--clamshell" || "${1:-}" == "—clamshell" ]]; then
    ENABLE_CLAMSHELL=1
fi

for req_plist in "${WEB_PLIST_SRC}" "${DAEMON_PLIST_SRC}"; do
    if [[ ! -f "${req_plist}" ]]; then
        echo "ERROR: Missing plist at ${req_plist}" >&2
        exit 1
    fi
done

if [[ ! -x "${ROOT_DIR}/.venv/bin/zy-quant" ]]; then
    echo "ERROR: Missing executable at ${ROOT_DIR}/.venv/bin/zy-quant" >&2
    exit 1
fi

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

sync_and_bootstrap() {
    local label="$1"
    local plist_src="$2"
    local plist_dst="$3"
    if [[ ! -f "${plist_dst}" ]] || ! cmp -s "${plist_src}" "${plist_dst}"; then
        launchctl bootout "${DOMAIN}/${label}" 2>/dev/null || true
        launchctl bootout "${DOMAIN}" "${plist_dst}" 2>/dev/null || true
        wait_until_unloaded "${label}"
        cp "${plist_src}" "${plist_dst}"
        bootstrap_plist "${label}" "${plist_dst}"
    elif ! launchctl print "${DOMAIN}/${label}" >/dev/null 2>&1; then
        bootstrap_plist "${label}" "${plist_dst}"
    fi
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

read -r BROKER_PROVIDER TRD_ENV WEB_HOST WEB_PORT < <(
    "${ROOT_DIR}/.venv/bin/python" - "${ROOT_DIR}" <<'PY'
import sys
from pathlib import Path
from zy_quant.config import AppSettings

s = AppSettings.load(Path(sys.argv[1]))
print(
    s.runtime_cfg.broker_provider,
    s.effective_trd_env,
    s.runtime_cfg.web.host,
    s.runtime_cfg.web.port,
)
PY
)

echo "==> [1/4] Checking broker & market-data configuration (${BROKER_PROVIDER} / ${TRD_ENV})..."
if [[ "${BROKER_PROVIDER}" == "schwab" && "${TRD_ENV}" == "REAL" ]]; then
    if [[ -f "${ROOT_DIR}/data/.schwab_tokens.json" ]]; then
        echo "    Schwab OAuth token file detected (${ROOT_DIR}/data/.schwab_tokens.json)."
    else
        echo "    NOTE: Missing ${ROOT_DIR}/data/.schwab_tokens.json; run '.venv/bin/zy-quant auth schwab' before live session."
    fi
else
    echo "    Active execution mode: ${BROKER_PROVIDER} (${TRD_ENV}) - zero local desktop gateway needed."
fi

echo "==> [2/4] Syncing launchd plists (${WEB_LABEL} + ${DAEMON_LABEL})..."
mkdir -p "${HOME}/Library/LaunchAgents" "${ROOT_DIR}/data" "${ROOT_DIR}/logs"

sync_and_bootstrap "${WEB_LABEL}" "${WEB_PLIST_SRC}" "${WEB_PLIST_DST}"
sync_and_bootstrap "${DAEMON_LABEL}" "${DAEMON_PLIST_SRC}" "${DAEMON_PLIST_DST}"

# Unconditionally kickstart resident Web Terminal (zero caffeinate).
launchctl kickstart -k "${DOMAIN}/${WEB_LABEL}"
# Trigger scheduled headless daemon (exits 0 in <0.3s off-hours; runs immediately inside active windows).
launchctl kickstart -k "${DOMAIN}/${DAEMON_LABEL}" 2>/dev/null || true

echo "==> [3/4] Checking sleep prevention settings..."
if [[ "${ENABLE_CLAMSHELL}" -eq 1 ]]; then
    echo "    --clamshell enabled; applying non-interactive 'sudo -n pmset -a disablesleep 1'..."
    run_sudo_cmd "Enable closed-lid sleep override (pmset -a disablesleep 1)" pmset -a disablesleep 1
else
    echo "    Resident Web UI uses zero caffeinate; active trading windows use 'caffeinate -is' automatically."
fi

echo "==> [4/4] Waiting for Web Terminal readiness (http://${WEB_HOST}:${WEB_PORT})..."
READY=0
for _ in {1..20}; do
    if curl -fsS -o /dev/null "http://${WEB_HOST}:${WEB_PORT}/" 2>/dev/null; then
        READY=1
        break
    fi
    sleep 0.5
done

WEB_PID="$(pgrep -f 'zy-quant dashboard' | head -n 1 || true)"
DAEMON_PID="$(pgrep -f 'zy-quant daemon' | head -n 1 || true)"
CAF_PID="$(pgrep -f 'caffeinate.*zy-quant' | head -n 1 || true)"
SLEEP_DISABLED_NOW="$(pmset -g | awk '/SleepDisabled/{print $2}')"

echo ""
echo "================ Service Status ================"
if [[ "${READY}" -eq 1 ]]; then
    echo "  Web UI State      : RUNNING (HTTP ready, zero caffeinate)"
else
    echo "  Web UI State      : STARTING (check /tmp/zy-quant-web.err.log)"
fi
if [[ -n "${DAEMON_PID}" ]]; then
    echo "  Daemon State      : ACTIVE (PID ${DAEMON_PID}, caffeinate PID ${CAF_PID:-N/A})"
else
    echo "  Daemon State      : SCHEDULED_STANDBY (ARMED for 09:20 ET & 15:25 ET)"
fi
echo "  Web Terminal URL  : http://${WEB_HOST}:${WEB_PORT}"
echo "  Web PID           : ${WEB_PID:-N/A}"
echo "  SleepDisabled     : ${SLEEP_DISABLED_NOW:-0}"
echo "  Web Logs          : /tmp/zy-quant-web.out.log | /tmp/zy-quant-web.err.log"
echo "  Daemon Logs       : /tmp/zy-quant-daemon.out.log | /tmp/zy-quant-daemon.err.log"
echo "================================================"
