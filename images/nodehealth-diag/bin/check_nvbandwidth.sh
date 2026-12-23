#!/usr/bin/env bash
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/lib_metrics.sh"

MODE="quick"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) [[ $# -ge 2 ]] || { log_warn "Missing value for $1"; exit 1; }; MODE="$2"; shift 2 ;;
    *) shift ;;
  esac
done

NVBW_BIN=$(find_tool nvbandwidth || true)
if [[ -z "${NVBW_BIN}" ]]; then
  log_warn "nvbandwidth binary not found"
  emit_metric "hbm_min_bw_gbps" 0 "GB/s"
  emit_metric "pcie_h2d_min_bw_gbps" 0 "GB/s"
  emit_metric "pcie_d2h_min_bw_gbps" 0 "GB/s"
  [[ "${MODE}" == "full" ]] && emit_metric "p2p_min_bw_gbps" 0 "GB/s"
  exit 0
fi

OUT="/tmp/nvbandwidth.json"
ERR="/tmp/nvbandwidth.err"
TESTS=(device_local_copy host_to_device_memcpy_ce device_to_host_memcpy_ce)
if [[ "${MODE}" == "full" ]]; then
  TESTS+=(device_to_device_memcpy_read_ce)
fi

if ! "${NVBW_BIN}" -j -t "${TESTS[@]}" >"${OUT}" 2>"${ERR}"; then
  log_warn "nvbandwidth failed: $(tail -n 5 "${ERR}" 2>/dev/null)"
  emit_metric "hbm_min_bw_gbps" 0 "GB/s"
  emit_metric "pcie_h2d_min_bw_gbps" 0 "GB/s"
  emit_metric "pcie_d2h_min_bw_gbps" 0 "GB/s"
  [[ "${MODE}" == "full" ]] && emit_metric "p2p_min_bw_gbps" 0 "GB/s"
  exit 0
fi

extract_min() {
  local test_name="$1"
  jq -r --arg t "${test_name}" '
    (.nvbandwidth.testcases // .testcases // [])[]
    | select(.name == $t and (.status // "Passed") == "Passed")
    | ([.bandwidth_matrix[][] | (tonumber? // 0) | select(. > 0)] | min) // 0
  ' "${OUT}" 2>/dev/null | head -n 1 || echo "0"
}

HBM_MIN=$(extract_min "device_local_copy")
H2D_MIN=$(extract_min "host_to_device_memcpy_ce")
D2H_MIN=$(extract_min "device_to_host_memcpy_ce")
HBM_MIN="${HBM_MIN:-0}"
H2D_MIN="${H2D_MIN:-0}"
D2H_MIN="${D2H_MIN:-0}"
log_info "nvbandwidth hbm_min=${HBM_MIN} pcie_h2d_min=${H2D_MIN} pcie_d2h_min=${D2H_MIN} GB/s"
emit_metric "hbm_min_bw_gbps"      "${HBM_MIN}" "GB/s"
emit_metric "pcie_h2d_min_bw_gbps" "${H2D_MIN}" "GB/s"
emit_metric "pcie_d2h_min_bw_gbps" "${D2H_MIN}" "GB/s"

if [[ "${MODE}" == "full" ]]; then
  P2P_STATUS=$(jq -r '(.nvbandwidth.testcases // .testcases // [])[] | select(.name == "device_to_device_memcpy_read_ce") | .status // ""' "${OUT}" 2>/dev/null | head -n 1 || true)
  P2P_MIN=$(extract_min "device_to_device_memcpy_read_ce")
  P2P_MIN="${P2P_MIN:-0}"
  if [[ "${P2P_STATUS}" == "Waived" ]]; then
    log_info "nvbandwidth device_to_device_memcpy_read_ce waived on this GPU SKU"
  else
    log_info "nvbandwidth p2p_min=${P2P_MIN} GB/s"
  fi
  emit_metric "p2p_min_bw_gbps" "${P2P_MIN}" "GB/s"
fi
