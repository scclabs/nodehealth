#!/usr/bin/env bash
# Reference NPD custom-plugin script for StorageMountUnhealthy=True (liveness)
# and optional StorageSlowIO=True (--latency-probe mode).
#
# Exit codes follow node-problem-detector custom-plugin-monitor conventions:
#   0 = OK (mount present and responsive within latency bound)
#   1 = NonOK (mount missing, stale, hung, or I/O latency exceeds threshold)
set -uo pipefail

TIMEOUT_SEC="${STORAGE_PROBE_TIMEOUT_SEC:-5}"
MOUNTS_FILE="${STORAGE_PROC_MOUNTS:-/proc/mounts}"
REQUIRE_MOUNTPOINT="${STORAGE_REQUIRE_MOUNTPOINT:-true}"
LATENCY_PROBE=false
MAX_LATENCY_MS=500
TARGET=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --timeout) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; TIMEOUT_SEC="$2"; shift 2 ;;
    --skip-mountpoint-check) REQUIRE_MOUNTPOINT="false"; shift ;;
    --latency-probe) LATENCY_PROBE="true"; shift ;;
    --max-latency-ms) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MAX_LATENCY_MS="$2"; shift 2 ;;
    *) TARGET="$1"; shift ;;
  esac
done

emit_fail() {
  printf '%s\n' "$*" | cut -c1-240
  exit 1
}

now_ms() {
  local up sec frac ms
  # Prefer a monotonic clock so wall-clock steps (NTP/VM adjustments) cannot
  # zero out the measured latency and mask slow storage I/O.
  if read -r up _ 2>/dev/null < /proc/uptime && [[ "${up}" =~ ^[0-9]+\.[0-9]+$ ]]; then
    sec="${up%%.*}"
    frac="${up#*.}000"
    printf '%s\n' "$((10#${sec} * 1000 + 10#${frac:0:3}))"
    return 0
  fi
  if command -v python3 >/dev/null 2>&1; then
    ms=$(python3 -c 'import time; print(time.monotonic_ns() // 1000000)' 2>/dev/null || true)
    if [[ "${ms}" =~ ^[0-9]+$ ]]; then
      printf '%s\n' "${ms}"
      return 0
    fi
  fi
  ms=$(date +%s%3N 2>/dev/null || true)
  if [[ "${ms}" =~ ^[0-9]+$ ]]; then
    printf '%s\n' "${ms}"
    return 0
  fi
  printf '%s000\n' "$(date +%s)"
}

if [[ -z "${TARGET}" ]]; then
  emit_fail "Usage: check_storage_mount.sh [--latency-probe --max-latency-ms 500] <mount-path>"
fi

if [[ "${REQUIRE_MOUNTPOINT}" == "true" ]]; then
  if command -v mountpoint >/dev/null 2>&1 && [[ "${MOUNTS_FILE}" == "/proc/mounts" ]]; then
    if ! mountpoint -q "${TARGET}" 2>/dev/null; then
      emit_fail "Storage path is not mounted: ${TARGET}"
    fi
  elif [[ -r "${MOUNTS_FILE}" ]]; then
    if ! awk -v p="${TARGET}" '$2 == p { found=1; exit 0 } END { exit !found }' "${MOUNTS_FILE}"; then
      emit_fail "Storage path missing from ${MOUNTS_FILE}: ${TARGET}"
    fi
  fi
fi

run_bounded() {
  if command -v timeout >/dev/null 2>&1; then
    timeout --kill-after=2s "${TIMEOUT_SEC}s" "$@"
  else
    "$@"
  fi
}

if ! run_bounded stat "${TARGET}" >/dev/null 2>&1; then
  emit_fail "Storage mount stat failed or timed out (${TIMEOUT_SEC}s): ${TARGET}"
fi

if ! run_bounded ls -1 "${TARGET}" >/dev/null 2>&1; then
  emit_fail "Storage mount directory probe failed or timed out (${TIMEOUT_SEC}s): ${TARGET}"
fi

if [[ "${LATENCY_PROBE}" == "true" ]]; then
  HOST_TAG=$(hostname 2>/dev/null | tr -cd 'a-zA-Z0-9._-' | cut -c1-32)
  PROBE_FILE=$(run_bounded mktemp "${TARGET}/.nodehealth-io-probe-${HOST_TAG:-node}-XXXXXX" 2>/dev/null || true)
  if [[ -z "${PROBE_FILE}" ]]; then
    emit_fail "Storage write probe failed to create temp file (${TIMEOUT_SEC}s): ${TARGET}"
  fi
  trap 'run_bounded rm -f "${PROBE_FILE}" 2>/dev/null || true' EXIT
  START_MS=$(now_ms)
  if [[ -n "${MOCK_STORAGE_PROBE_DELAY_MS:-}" && "${MOCK_STORAGE_PROBE_DELAY_MS}" =~ ^[0-9]+$ ]]; then
    if command -v python3 >/dev/null 2>&1; then
      python3 -c "import time; time.sleep(${MOCK_STORAGE_PROBE_DELAY_MS}/1000.0)"
    else
      sleep 1
    fi
  fi
  if ! run_bounded dd if=/dev/zero of="${PROBE_FILE}" bs=4096 count=1 >/dev/null 2>&1; then
    emit_fail "Storage write probe failed or timed out (${TIMEOUT_SEC}s): ${TARGET}"
  fi
  if ! run_bounded cat "${PROBE_FILE}" >/dev/null 2>&1; then
    emit_fail "Storage read probe failed or timed out (${TIMEOUT_SEC}s): ${TARGET}"
  fi
  rm -f "${PROBE_FILE}" 2>/dev/null || true
  END_MS=$(now_ms)
  ELAPSED_MS=$((END_MS - START_MS))
  if (( ELAPSED_MS > MAX_LATENCY_MS )); then
    emit_fail "Storage I/O degraded on ${TARGET}: 4KB write+read=${ELAPSED_MS}ms > ${MAX_LATENCY_MS}ms"
  fi
  printf 'Storage mount healthy: %s (4KB probe=%dms <= %dms)\n' "${TARGET}" "${ELAPSED_MS}" "${MAX_LATENCY_MS}"
  exit 0
fi

printf 'Storage mount healthy: %s\n' "${TARGET}"
exit 0
