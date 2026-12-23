#!/usr/bin/env bash
# Reference NPD custom-plugin script for DCGMHealthError=True (L1 deterministic watch).
# Compatible with docs/integrations/npd-rules-example.yaml:
#   /opt/nodehealth-plugins/check_dcgm_health.sh --fail-on-nvlink --fail-on-ecc-remap \
#     --fail-on-remap-pending --fail-on-pcie-degraded --check-fabric-manager --check-pcie-acs
#
# Exit codes follow node-problem-detector custom-plugin-monitor conventions:
#   0 = OK (healthy -> NPD sets DCGMHealthError=False)
#   1 = NonOK (unhealthy -> NPD sets DCGMHealthError=True)
set -uo pipefail

FAIL_NVLINK=false
FAIL_ECC_REMAP=false
FAIL_REMAP_PENDING=false
FAIL_PCIE=false
CHECK_FABRIC_MANAGER=false
CHECK_PEERMEM=false
CHECK_PCIE_ACS=false
DCGM_HOST="${DCGM_REMOTE_HOSTENGINE_INFO:-}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --fail-on-nvlink) FAIL_NVLINK=true; shift ;;
    --fail-on-ecc-remap) FAIL_ECC_REMAP=true; shift ;;
    --fail-on-remap-pending) FAIL_REMAP_PENDING=true; shift ;;
    --fail-on-pcie-degraded) FAIL_PCIE=true; shift ;;
    --check-fabric-manager) CHECK_FABRIC_MANAGER=true; shift ;;
    --check-peermem) CHECK_PEERMEM=true; shift ;;
    --check-pcie-acs) CHECK_PCIE_ACS=true; shift ;;
    --host) [[ $# -ge 2 ]] || emit_fail "Missing value for $1"; DCGM_HOST="$2"; shift 2 ;;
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

GPU_COUNT=$(nvidia-smi -L 2>/dev/null | wc -l | tr -d ' ')
if [[ -z "${GPU_COUNT}" || "${GPU_COUNT}" -le 0 ]]; then
  emit_fail "nvidia-smi detected 0 GPUs"
fi

# 1. Optional DCGM health watch check when dcgmi is available and hostengine responds.
if command -v dcgmi >/dev/null 2>&1 && [[ "${DCGM_PLUGIN_SKIP_DCGMI:-false}" != "true" ]]; then
  DCGM_ARGS=(health -c)
  [[ -n "${DCGM_HOST}" ]] && DCGM_ARGS=(health --host "${DCGM_HOST}" -c)
  DCGM_OUT=$(dcgmi "${DCGM_ARGS[@]}" 2>/dev/null || true)
  if grep -qiE "Failure|Critical" <<<"${DCGM_OUT}"; then
    SUMMARY=$(grep -iE "Failure|Critical" <<<"${DCGM_OUT}" | head -n 1 | tr '\n' ' ')
    emit_fail "DCGM health check failed: ${SUMMARY}"
  fi
fi

# 2. Query ECC uncorrectable errors, row remap failures/pending, PCIe link state, and GPU utilization via nvidia-smi.
FAILURES=()
QUERY_FIELDS="index,pcie.link.gen.current,pcie.link.gen.max,pcie.link.width.current,pcie.link.width.max,ecc.errors.uncorrected.volatile.total,remapped_rows.failure"
if [[ "${FAIL_REMAP_PENDING}" == "true" ]]; then
  QUERY_FIELDS="${QUERY_FIELDS},remapped_rows.pending"
fi
if [[ "${FAIL_PCIE}" == "true" ]]; then
  QUERY_FIELDS="${QUERY_FIELDS},utilization.gpu"
fi

CHECKED_GPUS=0
while IFS=',' read -r idx cur_gen max_gen cur_w max_w ecc_unc remap_fail col8 col9; do
  idx=$(tr -d ' ' <<<"${idx}")
  cur_gen=$(tr -d ' ' <<<"${cur_gen}")
  max_gen=$(tr -d ' ' <<<"${max_gen}")
  cur_w=$(tr -d ' ' <<<"${cur_w}")
  max_w=$(tr -d ' ' <<<"${max_w}")
  ecc_unc=$(tr -d ' ' <<<"${ecc_unc}")
  remap_fail=$(tr -d ' ' <<<"${remap_fail}")
  if [[ "${FAIL_REMAP_PENDING}" == "true" ]]; then
    remap_pend=$(tr -d ' ' <<<"${col8:-}")
    gpu_util=$(tr -d ' ' <<<"${col9:-}")
  else
    remap_pend=""
    gpu_util=$(tr -d ' ' <<<"${col8:-}")
  fi
  [[ -n "${idx}" ]] || continue
  CHECKED_GPUS=$((CHECKED_GPUS + 1))

  if [[ "${FAIL_ECC_REMAP}" == "true" ]]; then
    if [[ "${ecc_unc}" =~ ^[0-9]+$ && "${ecc_unc}" -gt 0 ]]; then
      FAILURES+=("gpu${idx}:ecc_uncorrected=${ecc_unc}")
    fi
    if [[ "${remap_fail}" =~ ^[0-9]+$ && "${remap_fail}" -gt 0 ]]; then
      FAILURES+=("gpu${idx}:row_remap_failure=${remap_fail}")
    fi
  fi

  if [[ "${FAIL_REMAP_PENDING}" == "true" ]]; then
    if [[ "${remap_pend}" == "Yes" || "${remap_pend}" == "1" || ( "${remap_pend}" =~ ^[0-9]+$ && "${remap_pend}" -gt 0 ) ]]; then
      FAILURES+=("gpu${idx}:row_remap_pending=${remap_pend}")
    fi
  fi

  if [[ "${FAIL_PCIE}" == "true" ]]; then
    # PCIe dynamic power management (ASPM/P8) downclocks link generation on idle GPUs;
    # only flag pcie_gen degradation when GPU is loaded (util >= 30) or util is unavailable.
    if [[ "${cur_gen}" =~ ^[0-9]+$ && "${max_gen}" =~ ^[0-9]+$ && "${max_gen}" -gt 0 && "${cur_gen}" -lt "${max_gen}" ]]; then
      if [[ ! "${gpu_util}" =~ ^[0-9]+$ || "${gpu_util}" -ge 30 ]]; then
        FAILURES+=("gpu${idx}:pcie_gen=${cur_gen}/${max_gen}")
      fi
    fi
    if [[ "${cur_w}" =~ ^[0-9]+$ && "${max_w}" =~ ^[0-9]+$ && "${max_w}" -gt 0 && "${cur_w}" -lt "${max_w}" ]]; then
      FAILURES+=("gpu${idx}:pcie_width=x${cur_w}/x${max_w}")
    fi
  fi
done < <(nvidia-smi --query-gpu="${QUERY_FIELDS}" --format=csv,noheader,nounits 2>/dev/null)

if (( CHECKED_GPUS == 0 )); then
  emit_fail "nvidia-smi telemetry query returned 0 GPU rows"
fi

# 3. Check NVLink status when requested.
if [[ "${FAIL_NVLINK}" == "true" ]]; then
  NVL_OUT=$(nvidia-smi nvlink --status 2>/dev/null || true)
  if grep -qiE "Link [0-9]+:.*(inactive|down)" <<<"${NVL_OUT}"; then
    INACTIVE_CNT=$(grep -ciE "Link [0-9]+:.*(inactive|down)" <<<"${NVL_OUT}" || echo 1)
    FAILURES+=("nvlink_inactive=${INACTIVE_CNT}")
  fi
fi

# 4. Check NVIDIA Fabric Manager / IMEX daemon health on NVSwitch / MNNVL nodes when present.
if [[ "${CHECK_FABRIC_MANAGER}" == "true" ]]; then
  FM_CHECK_CMD="${DCGM_FABRIC_MANAGER_CHECK_CMD:-}"
  if [[ -n "${FM_CHECK_CMD}" ]]; then
    read -r -a fm_cmd <<< "${FM_CHECK_CMD}"
    if ! "${fm_cmd[@]}" >/dev/null 2>&1; then
      FAILURES+=("fabric_manager=inactive")
    fi
  elif [[ -e /dev/nvidia-nvswitch0 || -e /dev/nvidia-nvswitchctl ]]; then
    if command -v systemctl >/dev/null 2>&1; then
      if systemctl list-unit-files nvidia-fabricmanager.service >/dev/null 2>&1 && \
         ! systemctl is-active --quiet nvidia-fabricmanager.service; then
        FAILURES+=("fabric_manager=inactive")
      fi
      if systemctl list-unit-files nvidia-imex.service >/dev/null 2>&1 && \
         ! systemctl is-active --quiet nvidia-imex.service; then
        FAILURES+=("imex=inactive")
      fi
    fi
  fi
fi

# 5. Optional nvidia_peermem / GPUDirect RDMA kernel module check.
if [[ "${CHECK_PEERMEM}" == "true" ]]; then
  PROC_MODULES="${DCGM_PROC_MODULES:-/proc/modules}"
  if [[ -r "${PROC_MODULES}" ]] && ! grep -qE '^(nvidia_peermem|nv_peer_mem)\b' "${PROC_MODULES}"; then
    FAILURES+=("gpudirect_peermem=missing")
  fi
fi

# 6. Optional PCIe ACS check (ACS enabled on PCIe bridges severely degrades GPUDirect P2P/RDMA).
if [[ "${CHECK_PCIE_ACS}" == "true" ]] && command -v lspci >/dev/null 2>&1; then
  ACS_OUT=$(lspci -vvv 2>/dev/null || true)
  if grep -qE 'ACSCtl:.*\+SrcValid|ACSCtl:.*\+ReqRedir|ACSCtl:.*\+CmpltRedir' <<<"${ACS_OUT}"; then
    FAILURES+=("pcie_acs=enabled")
  fi
fi

if (( ${#FAILURES[@]} > 0 )); then
  JOINED=$(IFS=';'; echo "${FAILURES[*]}")
  emit_fail "GPU health degraded (${JOINED})"
fi

printf 'All %s GPUs passed health checks\n' "${GPU_COUNT}"
exit 0
