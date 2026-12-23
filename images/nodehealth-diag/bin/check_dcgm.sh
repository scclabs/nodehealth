#!/usr/bin/env bash
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/lib_metrics.sh"

LEVEL="2"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --level) [[ $# -ge 2 ]] || { log_warn "Missing value for $1"; exit 1; }; LEVEL="$2"; shift 2 ;;
    *) shift ;;
  esac
done

DCGM_MODE="${DCGM_MODE:-auto}"

run_nvidia_smi_fallback() {
  local expected="${DIAG_GPU_COUNT:-0}"
  local actual=0
  actual=$(nvidia-smi -L 2>/dev/null | wc -l | tr -d ' ')
  if [[ -z "${actual}" || "${actual}" -le 0 ]]; then
    log_warn "nvidia-smi fallback found no GPUs"
    emit_metric "dcgm_diag_pass" 0 "bool"
    return 0
  fi
  if [[ "${expected}" -gt 0 && "${actual}" -lt "${expected}" ]]; then
    log_warn "nvidia-smi fallback GPU count mismatch actual=${actual} expected=${expected}"
    emit_metric "dcgm_diag_pass" 0 "bool"
    return 0
  fi
  # Check basic health: ECC uncorrectable errors (if supported), pending row remaps, PCIe width/gen > 0.
  local bad=0 checked=0 idx pcie_gen pcie_width ecc_unc remap_fail
  while IFS=',' read -r idx pcie_gen pcie_width ecc_unc remap_fail; do
    idx=$(echo "${idx}" | tr -d ' ')
    [[ -n "${idx}" ]] || continue
    checked=$((checked + 1))
    pcie_gen=$(echo "${pcie_gen}" | tr -d ' ')
    pcie_width=$(echo "${pcie_width}" | tr -d ' ')
    ecc_unc=$(echo "${ecc_unc}" | tr -d ' ')
    remap_fail=$(echo "${remap_fail}" | tr -d ' ')
    if [[ "${pcie_gen}" =~ ^[0-9]+$ && "${pcie_gen}" -le 0 ]]; then
      log_warn "GPU ${idx} reported invalid PCIe gen=${pcie_gen}"
      bad=1
    fi
    if [[ "${pcie_width}" =~ ^[0-9]+$ && "${pcie_width}" -le 0 ]]; then
      log_warn "GPU ${idx} reported invalid PCIe width=${pcie_width}"
      bad=1
    fi
    if [[ "${ecc_unc}" =~ ^[0-9]+$ && "${ecc_unc}" -gt 0 ]]; then
      log_warn "GPU ${idx} reported uncorrectable ECC errors=${ecc_unc}"
      bad=1
    fi
    if [[ "${remap_fail}" =~ ^[0-9]+$ && "${remap_fail}" -gt 0 ]]; then
      log_warn "GPU ${idx} reported remapped rows failure=${remap_fail}"
      bad=1
    fi
  done < <(nvidia-smi --query-gpu=index,pcie.link.gen.current,pcie.link.width.current,ecc.errors.uncorrected.volatile.total,remapped_rows.failure --format=csv,noheader,nounits 2>/dev/null)

  if [[ "${checked}" -eq 0 ]]; then
    log_warn "nvidia-smi fallback returned 0 GPU health rows"
    emit_metric "dcgm_diag_pass" 0 "bool"
  elif [[ "${bad}" -eq 0 ]]; then
    log_info "DCGM fallback (nvidia-smi health check) passed gpus=${actual}"
    emit_metric "dcgm_diag_pass" 1 "bool"
  else
    emit_metric "dcgm_diag_pass" 0 "bool"
  fi
}

if [[ "${DCGM_MODE}" == "nvidia-smi-fallback" ]]; then
  log_info "Running nvidia-smi health check (DCGM_MODE=${DCGM_MODE})"
  run_nvidia_smi_fallback
  exit 0
fi

if ! command -v dcgmi >/dev/null 2>&1; then
  if [[ "${DCGM_MODE}" == "strict" ]]; then
    log_warn "dcgmi binary missing in DCGM_MODE=strict; failing closed"
    emit_metric "dcgm_diag_pass" 0 "bool"
    exit 0
  fi
  log_info "dcgmi unavailable; running nvidia-smi health check (DCGM_MODE=${DCGM_MODE})"
  run_nvidia_smi_fallback
  exit 0
fi

HOST_ARGS=()
LOCAL_PID=""
if [[ -n "${DCGM_REMOTE_HOSTENGINE_INFO:-}" ]]; then
  HOST_ARGS=(--host "${DCGM_REMOTE_HOSTENGINE_INFO}")
elif command -v nv-hostengine >/dev/null 2>&1; then
  mkdir -p /tmp/dcgm
  nv-hostengine -n -b 127.0.0.1 --port 5556 --home-dir /tmp/dcgm --pid /tmp/dcgm/nv-hostengine.pid >/tmp/dcgm-hostengine.log 2>&1 &
  LOCAL_PID=$!
  trap '[[ -n "${LOCAL_PID}" ]] && kill "${LOCAL_PID}" 2>/dev/null || true' EXIT
  sleep 2
  HOST_ARGS=(--host "127.0.0.1:5556")
fi

# Check whether GPUs on this node are DCGM-supported (e.g. consumer GeForce RTX cards
# are unsupported by dcgmi diag; in auto mode fall back cleanly to nvidia-smi health checks).
DISC_OUT="/tmp/dcgm_discovery.txt"
dcgmi discovery "${HOST_ARGS[@]}" -l >"${DISC_OUT}" 2>&1 || true
if grep -qiE "0 GPUs found|not supported|unsupported" "${DISC_OUT}" && [[ "${DCGM_MODE}" == "auto" ]]; then
  log_info "DCGM does not support this GPU model in auto mode; falling back to nvidia-smi health check"
  run_nvidia_smi_fallback
  exit 0
fi

DIAG_SPEC="${LEVEL}"
if [[ "${LEVEL}" == "3" && "${DCGM_ENABLE_EUD:-false}" != "true" ]]; then
  DIAG_SPEC="software,memory,pcie,diagnostic,targeted_stress,targeted_power"
fi

OUT="/tmp/dcgm_diag.json"
ERR="/tmp/dcgm_diag.err"
if dcgmi diag "${HOST_ARGS[@]}" -r "${DIAG_SPEC}" -j >"${OUT}" 2>"${ERR}"; then
  FAILED_CNT=$(jq '[.. | objects | select(has("status")) | .status | select(. == "Fail")] | length' "${OUT}" 2>/dev/null || echo "1")
  PASS_CNT=$(jq '[.. | objects | select(has("status")) | .status | select(. == "Pass")] | length' "${OUT}" 2>/dev/null || echo "0")
  if [[ "${FAILED_CNT}" == "0" && "${PASS_CNT}" =~ ^[0-9]+$ && "${PASS_CNT}" -gt 0 ]]; then
    emit_metric "dcgm_diag_pass" 1 "bool"
  else
    log_warn "DCGM diagnostic failed or had no passing checks (failed=${FAILED_CNT} passed=${PASS_CNT})"
    emit_metric "dcgm_diag_pass" 0 "bool"
  fi
else
  if [[ "${DCGM_MODE}" == "auto" ]] && grep -qiE "not supported|unsupported|GeForce|No GPUs|NVVS" "${OUT}" "${ERR}" 2>/dev/null; then
    log_info "dcgmi diag unsupported on this GPU SKU in auto mode; falling back to nvidia-smi health check"
    run_nvidia_smi_fallback
  else
    log_warn "dcgmi diag failed: $(tail -n 5 "${ERR}" 2>/dev/null)"
    emit_metric "dcgm_diag_pass" 0 "bool"
  fi
fi
