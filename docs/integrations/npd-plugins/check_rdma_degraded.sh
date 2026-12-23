#!/usr/bin/env bash
# Reference NPD custom-plugin script for RDMADegraded=True (L1 watch).
# Supports sliding-window counter deltas via --state-file so long-lived nodes
# with historical cumulative counters do not trigger false positives, while also
# monitoring RoCEv2 out-of-sequence/retransmit errors and PFC pause storms.
#
# Exit codes follow node-problem-detector custom-plugin-monitor conventions:
#   0 = OK (healthy)
#   1 = NonOK (triggers RDMADegraded=True)
set -uo pipefail

MIN_RATE_GBPS=200
MAX_SYMBOL_ERRORS=""
MAX_ERROR_DELTA=10
MAX_ROCE_ERR_DELTA=50
MAX_PFC_PAUSE_DELTA=5000
STATE_FILE="${RDMA_STATE_FILE:-/var/run/nodehealth-npd/rdma_counters.state}"
SYSFS_IB="${RDMA_SYSFS_ROOT:-/sys/class/infiniband}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --min-rate-gbps) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MIN_RATE_GBPS="$2"; shift 2 ;;
    --max-symbol-errors) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MAX_SYMBOL_ERRORS="$2"; shift 2 ;;
    --max-error-delta) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MAX_ERROR_DELTA="$2"; shift 2 ;;
    --max-roce-err-delta) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MAX_ROCE_ERR_DELTA="$2"; shift 2 ;;
    --max-pfc-pause-delta) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MAX_PFC_PAUSE_DELTA="$2"; shift 2 ;;
    --state-file) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; STATE_FILE="$2"; shift 2 ;;
    --sysfs-root) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; SYSFS_IB="$2"; shift 2 ;;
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

read_prev_counter() {
  local key="$1"
  [[ -n "${STATE_FILE}" && -r "${STATE_FILE}" ]] || return 1
  awk -v k="${key}" '$1 == k { print $2; found=1; exit } END { exit !found }' "${STATE_FILE}" 2>/dev/null
}

sum_files() {
  local total=0 f v
  for f in "$@"; do
    [[ -r "${f}" ]] || continue
    v=$(cat "${f}" 2>/dev/null || echo 0)
    [[ "${v}" =~ ^[0-9]+$ ]] && total=$((total + v))
  done
  printf '%s\n' "${total}"
}

CHECKED=0
FAILURES=()
NEXT_STATE=()

for port in "${SYSFS_IB}"/*/ports/*; do
  [[ -d "${port}" ]] || continue
  CHECKED=$((CHECKED + 1))
  dev=$(basename "$(dirname "$(dirname "${port}")")")
  pnum=$(basename "${port}")
  pkey="${dev}:${pnum}"
  state=$(cat "${port}/state" 2>/dev/null || true)
  phys=$(cat "${port}/phys_state" 2>/dev/null || true)
  rate=$(awk '{print $1}' "${port}/rate" 2>/dev/null || echo 0)

  if [[ "${state}" != *"ACTIVE"* || "${phys}" != *"LinkUp"* ]]; then
    FAILURES+=("${pkey}=down(${state:-unknown})")
    continue
  fi
  if ! [[ "${rate}" =~ ^[0-9]+(\.[0-9]+)?$ ]] || ! awk -v r="${rate}" -v m="${MIN_RATE_GBPS}" 'BEGIN{exit !(r+0 >= m+0)}'; then
    FAILURES+=("${pkey}=rate_${rate:-invalid}G<${MIN_RATE_GBPS}G")
  fi

  link_err=$(sum_files \
    "${port}/counters/symbol_error" \
    "${port}/counters/port_rcv_errors" \
    "${port}/counters/port_xmit_discards" \
    "${port}/counters/local_link_integrity_errors" \
    "${port}/counters/excessive_buffer_overrun_errors")

  roce_err=$(sum_files \
    "${port}/hw_counters/out_of_sequence" \
    "${port}/hw_counters/packet_seq_err" \
    "${port}/hw_counters/rnr_nak_retry_err")

  pfc_pause=0
  for pf in "${port}"/hw_counters/rx_prio*_pause_duration; do
    [[ -r "${pf}" ]] || continue
    pv=$(cat "${pf}" 2>/dev/null || echo 0)
    [[ "${pv}" =~ ^[0-9]+$ ]] && pfc_pause=$((pfc_pause + pv))
  done

  if [[ -n "${STATE_FILE}" ]]; then
    NEXT_STATE+=("${pkey}.link ${link_err}")
    NEXT_STATE+=("${pkey}.roce ${roce_err}")
    NEXT_STATE+=("${pkey}.pfc ${pfc_pause}")

    if prev_link=$(read_prev_counter "${pkey}.link") && [[ "${prev_link}" =~ ^[0-9]+$ && "${link_err}" -ge "${prev_link}" ]]; then
      d_link=$((link_err - prev_link))
      if (( d_link > MAX_ERROR_DELTA )); then
        FAILURES+=("${pkey}=link_err_delta_${d_link}>${MAX_ERROR_DELTA}")
      fi
    fi
    if prev_roce=$(read_prev_counter "${pkey}.roce") && [[ "${prev_roce}" =~ ^[0-9]+$ && "${roce_err}" -ge "${prev_roce}" ]]; then
      d_roce=$((roce_err - prev_roce))
      if (( d_roce > MAX_ROCE_ERR_DELTA )); then
        FAILURES+=("${pkey}=roce_err_delta_${d_roce}>${MAX_ROCE_ERR_DELTA}")
      fi
    fi
    if prev_pfc=$(read_prev_counter "${pkey}.pfc") && [[ "${prev_pfc}" =~ ^[0-9]+$ && "${pfc_pause}" -ge "${prev_pfc}" ]]; then
      d_pfc=$((pfc_pause - prev_pfc))
      if (( d_pfc > MAX_PFC_PAUSE_DELTA )); then
        FAILURES+=("${pkey}=pfc_pause_delta_${d_pfc}>${MAX_PFC_PAUSE_DELTA}")
      fi
    fi
  elif [[ -n "${MAX_SYMBOL_ERRORS}" && "${MAX_SYMBOL_ERRORS}" =~ ^[0-9]+$ ]]; then
    # Legacy absolute counter mode when --state-file is explicitly disabled.
    if (( link_err > MAX_SYMBOL_ERRORS )); then
      FAILURES+=("${pkey}=errors_${link_err}>${MAX_SYMBOL_ERRORS}")
    fi
  fi
done

if [[ -n "${STATE_FILE}" && ${#NEXT_STATE[@]} -gt 0 ]]; then
  STATE_DIR=$(dirname "${STATE_FILE}")
  mkdir -p "${STATE_DIR}" 2>/dev/null || true
  printf '%s\n' "${NEXT_STATE[@]}" > "${STATE_FILE}.tmp" 2>/dev/null && \
    mv -f "${STATE_FILE}.tmp" "${STATE_FILE}" 2>/dev/null || true
fi

if (( CHECKED == 0 )); then
  emit_fail "No RDMA ports detected under ${SYSFS_IB}"
fi

if (( ${#FAILURES[@]} > 0 )); then
  JOINED=$(IFS=';'; echo "${FAILURES[*]}")
  emit_fail "RDMA degraded (${JOINED})"
fi

printf 'All %d RDMA ports nominal (>=%sGbps, err_delta<=%s)\n' "${CHECKED}" "${MIN_RATE_GBPS}" "${MAX_ERROR_DELTA}"
exit 0
