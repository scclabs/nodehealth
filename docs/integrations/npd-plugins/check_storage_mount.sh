#!/usr/bin/env bash
# Reference NPD custom-plugin script for StorageMountUnhealthy=True (L1 watch).
# Compatible with docs/integrations/npd-rules-example.yaml:
#   /opt/nodehealth-plugins/check_storage_mount.sh /mnt/training-shared
#
# Exit codes follow node-problem-detector custom-plugin-monitor conventions:
#   0 = OK (mount present and responsive)
#   1 = NonOK (mount missing, stale, or hung past timeout)
set -uo pipefail

TIMEOUT_SEC="${STORAGE_PROBE_TIMEOUT_SEC:-5}"
MOUNTS_FILE="${STORAGE_PROC_MOUNTS:-/proc/mounts}"
REQUIRE_MOUNTPOINT="${STORAGE_REQUIRE_MOUNTPOINT:-true}"
TARGET=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --timeout) TIMEOUT_SEC="$2"; shift 2 ;;
    --skip-mountpoint-check) REQUIRE_MOUNTPOINT="false"; shift ;;
    *) TARGET="$1"; shift ;;
  esac
done

emit_fail() {
  printf '%s\n' "$*" | cut -c1-240
  exit 1
}

if [[ -z "${TARGET}" ]]; then
  emit_fail "Usage: check_storage_mount.sh <mount-path>"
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

printf 'Storage mount healthy: %s\n' "${TARGET}"
exit 0
