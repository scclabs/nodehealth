#!/usr/bin/env bash
# Reference NPD custom-plugin script for RDMADegraded=True (L1 deterministic watch).
# Compatible with docs/integrations/npd-rules-example.yaml:
#   /opt/nodehealth-plugins/check_rdma_degraded.sh --min-rate-gbps 200 --max-symbol-errors 100
#
# Exit codes follow node-problem-detector custom-plugin-monitor conventions:
#   0 = OK (healthy)
#   1 = NonOK (triggers RDMADegraded=True)
set -uo pipefail

MIN_RATE_GBPS=200
MAX_SYMBOL_ERRORS=100
SYSFS_IB="${RDMA_SYSFS_ROOT:-/sys/class/infiniband}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --min-rate-gbps) MIN_RATE_GBPS="$2"; shift 2 ;;
    --max-symbol-errors) MAX_SYMBOL_ERRORS="$2"; shift 2 ;;
    --sysfs-root) SYSFS_IB="$2"; shift 2 ;;
    *) shift ;;
  esac
done

emit_fail() {
  printf '%s\n' "$*" | cut -c1-240
  exit 1
}

if [[ ! -d "${SYSFS_IB}" ]]; then
  emit_fail "RDMA sysfs directory missing: ${SYSFS_IB}"
fi

CHECKED=0
FAILURES=()
for port in "${SYSFS_IB}"/*/ports/*; do
  [[ -d "${port}" ]] || continue
  CHECKED=$((CHECKED + 1))
  dev=$(basename "$(dirname "$(dirname "${port}")")")
  pnum=$(basename "${port}")
  state=$(cat "${port}/state" 2>/dev/null || true)
  phys=$(cat "${port}/phys_state" 2>/dev/null || true)
  rate=$(awk '{print $1}' "${port}/rate" 2>/dev/null || echo 0)

  if [[ "${state}" != *"ACTIVE"* || "${phys}" != *"LinkUp"* ]]; then
    FAILURES+=("${dev}:${pnum}=down(${state:-unknown})")
    continue
  fi
  if ! awk -v r="${rate}" -v m="${MIN_RATE_GBPS}" 'BEGIN{exit !(r >= m)}'; then
    FAILURES+=("${dev}:${pnum}=rate_${rate}G<${MIN_RATE_GBPS}G")
  fi

  sym_err=0
  for cf in "${port}/counters/symbol_error" "${port}/counters/port_rcv_errors"; do
    [[ -r "${cf}" ]] || continue
    v=$(cat "${cf}" 2>/dev/null || echo 0)
    [[ "${v}" =~ ^[0-9]+$ ]] && sym_err=$((sym_err + v))
  done
  if (( sym_err > MAX_SYMBOL_ERRORS )); then
    FAILURES+=("${dev}:${pnum}=errors_${sym_err}>${MAX_SYMBOL_ERRORS}")
  fi
done

if (( CHECKED == 0 )); then
  emit_fail "No RDMA ports detected under ${SYSFS_IB}"
fi

if (( ${#FAILURES[@]} > 0 )); then
  JOINED=$(IFS=';'; echo "${FAILURES[*]}")
  emit_fail "RDMA degraded (${JOINED})"
fi

printf 'All %d RDMA ports nominal (>=%sGbps, errors<=%s)\n' "${CHECKED}" "${MIN_RATE_GBPS}" "${MAX_SYMBOL_ERRORS}"
exit 0
