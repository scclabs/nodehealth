#!/usr/bin/env bash
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/lib_metrics.sh"

STREAM_BIN=$(find_tool stream_omp || true)
if [[ -z "${STREAM_BIN}" ]]; then
  log_warn "stream_omp binary not found"
  emit_metric "host_mem_bw_gbps" 0 "GB/s"
  exit 0
fi

# Run STREAM per NUMA node when numactl is available and multiple NUMA nodes exist,
# taking the minimum so a degraded DIMM channel on one socket is never masked.
MIN_GBPS=999999
MEASURED=0

run_stream_once() {
  local label="$1"
  shift
  local out mbps gbps
  out="/tmp/stream_${label}.log"
  if "$@" >"${out}" 2>&1; then
    mbps=$(awk '/^Triad:/ {print $2}' "${out}" | tail -n 1)
    if [[ -n "${mbps}" ]]; then
      gbps=$(awk -v m="${mbps}" 'BEGIN{printf "%.2f", m / 1000.0}')
      log_info "STREAM label=${label} triad=${gbps} GB/s"
      MIN_GBPS=$(awk -v a="${MIN_GBPS}" -v b="${gbps}" 'BEGIN{print (b<a)?b:a}')
      MEASURED=$((MEASURED + 1))
    fi
  else
    log_warn "STREAM failed label=${label}: $(tail -n 3 "${out}" 2>/dev/null)"
  fi
}

if command -v numactl >/dev/null 2>&1 && [[ "${STREAM_PER_NUMA:-true}" == "true" ]]; then
  NODE_LIST=()
  ONLINE_SPEC=""
  if [[ -r /sys/devices/system/node/online ]]; then
    ONLINE_SPEC=$(tr -d '[:space:]' </sys/devices/system/node/online)
  fi
  if [[ -n "${ONLINE_SPEC}" ]]; then
    IFS=',' read -r -a PARTS <<< "${ONLINE_SPEC}"
    for part in "${PARTS[@]}"; do
      if [[ "${part}" =~ ^([0-9]+)-([0-9]+)$ ]]; then
        for ((n = BASH_REMATCH[1]; n <= BASH_REMATCH[2]; n++)); do
          NODE_LIST+=("${n}")
        done
      elif [[ "${part}" =~ ^[0-9]+$ ]]; then
        NODE_LIST+=("${part}")
      fi
    done
  fi

  if (( ${#NODE_LIST[@]} > 0 )); then
    for n in "${NODE_LIST[@]}"; do
      run_stream_once "numa${n}" numactl --cpunodebind="${n}" --membind="${n}" "${STREAM_BIN}"
    done
  fi
fi

if (( MEASURED == 0 )); then
  run_stream_once "all" "${STREAM_BIN}"
fi

(( MEASURED == 0 )) && MIN_GBPS=0
emit_metric "host_mem_bw_gbps" "${MIN_GBPS}" "GB/s"
