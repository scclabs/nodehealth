#!/usr/bin/env bash
# Reference NPD custom-plugin script for GPUThrottled=True (L1 soft slow-node watch).
# Detects sustained thermal/power throttling, loaded SM clock degradation, and
# surging NVLink replay/CRC errors without false-positiving on idle GPUs.
#
# Exit codes follow node-problem-detector custom-plugin-monitor conventions:
#   0 = OK (nominal)
#   1 = NonOK (triggers GPUThrottled=True)
set -uo pipefail

MIN_SM_CLOCK_RATIO="0.75"
MIN_UTIL_FOR_CLOCK=50
MAX_TEMP_C=85
MAX_NVLINK_ERR_DELTA=50
STATE_FILE="${GPU_THROTTLE_STATE_FILE:-/var/run/nodehealth-npd/gpu_nvlink.state}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --min-sm-clock-ratio) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MIN_SM_CLOCK_RATIO="$2"; shift 2 ;;
    --min-util-for-clock) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MIN_UTIL_FOR_CLOCK="$2"; shift 2 ;;
    --max-temp-c) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MAX_TEMP_C="$2"; shift 2 ;;
    --max-nvlink-err-delta) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MAX_NVLINK_ERR_DELTA="$2"; shift 2 ;;
    --state-file) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; STATE_FILE="$2"; shift 2 ;;
    *) shift ;;
  esac
done

emit_fail() {
  printf '%s\n' "$*" | cut -c1-240
  exit 1
}

if ! command -v nvidia-smi >/dev/null 2>&1; then
  emit_fail "nvidia-smi unavailable on GPU node"
fi

# Prefer modern clocks_event_reasons.* fields, falling back to clocks_throttle_reasons.* on older drivers.
QUERY_OUT=$(nvidia-smi --query-gpu=index,utilization.gpu,clocks.current.sm,clocks.max.sm,temperature.gpu,clocks_event_reasons.hw_thermal_slowdown,clocks_event_reasons.hw_power_brake_slowdown,clocks_event_reasons.sw_thermal_slowdown --format=csv,noheader,nounits 2>/dev/null || true)
if [[ -z "${QUERY_OUT}" ]] || grep -qiE "Field .* is not a valid field" <<<"${QUERY_OUT}"; then
  QUERY_OUT=$(nvidia-smi --query-gpu=index,utilization.gpu,clocks.current.sm,clocks.max.sm,temperature.gpu,clocks_throttle_reasons.hw_thermal_slowdown,clocks_throttle_reasons.hw_power_brake_slowdown,clocks_throttle_reasons.sw_thermal_slowdown --format=csv,noheader,nounits 2>/dev/null || true)
fi

if [[ -z "${QUERY_OUT}" ]]; then
  emit_fail "nvidia-smi clock/throttle query returned empty output"
fi

CHECKED=0
FAILURES=()
while IFS=',' read -r idx util cur_sm max_sm temp hw_therm hw_pwr sw_therm; do
  idx=$(tr -d ' ' <<<"${idx}")
  util=$(tr -d ' ' <<<"${util}")
  cur_sm=$(tr -d ' ' <<<"${cur_sm}")
  max_sm=$(tr -d ' ' <<<"${max_sm}")
  temp=$(tr -d ' ' <<<"${temp}")
  hw_therm=$(tr -d ' ' <<<"${hw_therm}")
  hw_pwr=$(tr -d ' ' <<<"${hw_pwr}")
  sw_therm=$(tr -d ' ' <<<"${sw_therm}")
  [[ -n "${idx}" ]] || continue
  CHECKED=$((CHECKED + 1))

  if [[ "${hw_therm}" == "Active" ]]; then
    FAILURES+=("gpu${idx}:hw_thermal_slowdown")
  fi
  if [[ "${hw_pwr}" == "Active" ]]; then
    FAILURES+=("gpu${idx}:hw_power_brake")
  fi
  if [[ "${sw_therm}" == "Active" ]]; then
    FAILURES+=("gpu${idx}:sw_thermal_slowdown")
  fi
  if [[ "${temp}" =~ ^[0-9]+$ && "${temp}" -gt "${MAX_TEMP_C}" ]]; then
    FAILURES+=("gpu${idx}:temp=${temp}C>${MAX_TEMP_C}C")
  fi

  # Check SM clock ratio ONLY under active compute load to avoid false alarms on idle power-saving clocks.
  if [[ "${util}" =~ ^[0-9]+$ && "${util}" -ge "${MIN_UTIL_FOR_CLOCK}" && \
        "${cur_sm}" =~ ^[0-9]+$ && "${max_sm}" =~ ^[0-9]+$ && "${max_sm}" -gt 0 ]]; then
    if ! awk -v c="${cur_sm}" -v m="${max_sm}" -v r="${MIN_SM_CLOCK_RATIO}" 'BEGIN{exit !(c >= m * r)}'; then
      FAILURES+=("gpu${idx}:sm_clock=${cur_sm}/${max_sm}MHz(util=${util}%)")
    fi
  fi
done <<<"${QUERY_OUT}"

if (( CHECKED == 0 )); then
  emit_fail "No GPUs reported by nvidia-smi clock/throttle query"
fi

# Optional NVLink Replay/CRC error delta check (detects degraded links that remain Active).
if (( MAX_NVLINK_ERR_DELTA > 0 )) && [[ -n "${STATE_FILE}" ]]; then
  NVL_ERR_OUT=$(nvidia-smi nvlink -e 2>/dev/null || true)
  if [[ -n "${NVL_ERR_OUT}" ]]; then
    CUR_NVL_ERR=$(awk '
      /Replay Errors|CRC .* Errors|Recovery Errors/ {
        for (i = NF; i >= 1; i--) {
          if ($i ~ /^[0-9]+$/) { sum += $i; break }
        }
      }
      END { print sum + 0 }
    ' <<<"${NVL_ERR_OUT}")
    PREV_NVL_ERR=""
    if [[ -r "${STATE_FILE}" ]]; then
      PREV_NVL_ERR=$(tr -d ' \n' < "${STATE_FILE}" 2>/dev/null || true)
    fi
    STATE_DIR=$(dirname "${STATE_FILE}")
    mkdir -p "${STATE_DIR}" 2>/dev/null || true
    printf '%s\n' "${CUR_NVL_ERR}" > "${STATE_FILE}.tmp" 2>/dev/null && \
      mv -f "${STATE_FILE}.tmp" "${STATE_FILE}" 2>/dev/null || true

    if [[ "${PREV_NVL_ERR}" =~ ^[0-9]+$ && "${CUR_NVL_ERR}" =~ ^[0-9]+$ && "${CUR_NVL_ERR}" -ge "${PREV_NVL_ERR}" ]]; then
      DELTA=$((CUR_NVL_ERR - PREV_NVL_ERR))
      if (( DELTA > MAX_NVLINK_ERR_DELTA )); then
        FAILURES+=("nvlink_err_delta=${DELTA}>${MAX_NVLINK_ERR_DELTA}")
      fi
    fi
  fi
fi

if (( ${#FAILURES[@]} > 0 )); then
  JOINED=$(IFS=';'; echo "${FAILURES[*]}")
  emit_fail "GPU throttled or degraded (${JOINED})"
fi

printf 'All %d GPUs nominal (no throttling, temp<=%sC)\n' "${CHECKED}" "${MAX_TEMP_C}"
exit 0
