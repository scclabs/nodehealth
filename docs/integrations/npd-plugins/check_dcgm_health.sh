#!/usr/bin/env bash
# Reference NPD custom-plugin script for DCGMHealthError=True (L1 deterministic watch).
# Compatible with docs/integrations/npd-rules-example.yaml:
#   /opt/nodehealth-plugins/check_dcgm_health.sh --fail-on-nvlink --fail-on-ecc-remap --fail-on-pcie-degraded
#
# Exit codes follow node-problem-detector custom-plugin-monitor conventions:
#   0 = OK (healthy -> NPD sets DCGMHealthError=False)
#   1 = NonOK (unhealthy -> NPD sets DCGMHealthError=True)
set -uo pipefail

FAIL_NVLINK=false
FAIL_ECC_REMAP=false
FAIL_PCIE=false
DCGM_HOST="${DCGM_REMOTE_HOSTENGINE_INFO:-}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --fail-on-nvlink) FAIL_NVLINK=true; shift ;;
    --fail-on-ecc-remap) FAIL_ECC_REMAP=true; shift ;;
    --fail-on-pcie-degraded) FAIL_PCIE=true; shift ;;
    --host) DCGM_HOST="$2"; shift 2 ;;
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

# 2. Query ECC uncorrectable errors, row remap failures, and PCIe link state via nvidia-smi.
FAILURES=()
while IFS=',' read -r idx cur_gen max_gen cur_w max_w ecc_unc remap_fail; do
  idx=$(tr -d ' ' <<<"${idx}")
  cur_gen=$(tr -d ' ' <<<"${cur_gen}")
  max_gen=$(tr -d ' ' <<<"${max_gen}")
  cur_w=$(tr -d ' ' <<<"${cur_w}")
  max_w=$(tr -d ' ' <<<"${max_w}")
  ecc_unc=$(tr -d ' ' <<<"${ecc_unc}")
  remap_fail=$(tr -d ' ' <<<"${remap_fail}")
  [[ -n "${idx}" ]] || continue

  if [[ "${FAIL_ECC_REMAP}" == "true" ]]; then
    if [[ "${ecc_unc}" =~ ^[0-9]+$ && "${ecc_unc}" -gt 0 ]]; then
      FAILURES+=("gpu${idx}:ecc_uncorrected=${ecc_unc}")
    fi
    if [[ "${remap_fail}" =~ ^[0-9]+$ && "${remap_fail}" -gt 0 ]]; then
      FAILURES+=("gpu${idx}:row_remap_failure=${remap_fail}")
    fi
  fi

  if [[ "${FAIL_PCIE}" == "true" ]]; then
    if [[ "${cur_gen}" =~ ^[0-9]+$ && "${max_gen}" =~ ^[0-9]+$ && "${max_gen}" -gt 0 && "${cur_gen}" -lt "${max_gen}" ]]; then
      FAILURES+=("gpu${idx}:pcie_gen=${cur_gen}/${max_gen}")
    fi
    if [[ "${cur_w}" =~ ^[0-9]+$ && "${max_w}" =~ ^[0-9]+$ && "${max_w}" -gt 0 && "${cur_w}" -lt "${max_w}" ]]; then
      FAILURES+=("gpu${idx}:pcie_width=x${cur_w}/x${max_w}")
    fi
  fi
done < <(nvidia-smi --query-gpu=index,pcie.link.gen.current,pcie.link.gen.max,pcie.link.width.current,pcie.link.width.max,ecc.errors.uncorrected.volatile.total,remapped_rows.failure --format=csv,noheader,nounits 2>/dev/null)

# 3. Check NVLink status when requested.
if [[ "${FAIL_NVLINK}" == "true" ]]; then
  NVL_OUT=$(nvidia-smi nvlink --status 2>/dev/null || true)
  if grep -qiE "Link [0-9]+:.*(inactive|down)" <<<"${NVL_OUT}"; then
    INACTIVE_CNT=$(grep -ciE "Link [0-9]+:.*(inactive|down)" <<<"${NVL_OUT}" || echo 1)
    FAILURES+=("nvlink_inactive=${INACTIVE_CNT}")
  fi
fi

if (( ${#FAILURES[@]} > 0 )); then
  JOINED=$(IFS=';'; echo "${FAILURES[*]}")
  emit_fail "GPU health degraded (${JOINED})"
fi

printf 'All %s GPUs passed health checks\n' "${GPU_COUNT}"
exit 0
