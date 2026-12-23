#!/usr/bin/env bash
# Diagnostic check for GPU row-remap pending status, NVIDIA Fabric Manager/IMEX
# health, and PCIe ACS configuration (emits structured JSON metrics).
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/lib_metrics.sh"

REMAP_PENDING=0
if command -v nvidia-smi >/dev/null 2>&1; then
  OUT=$(nvidia-smi --query-gpu=remapped_rows.pending --format=csv,noheader,nounits 2>/dev/null || true)
  while IFS= read -r val; do
    val=$(tr -d ' ' <<<"${val}")
    if [[ "${val}" == "Yes" || "${val}" == "1" || ( "${val}" =~ ^[0-9]+$ && "${val}" -gt 0 ) ]]; then
      REMAP_PENDING=$((REMAP_PENDING + 1))
    fi
  done <<<"${OUT}"
fi
emit_metric "gpu_remap_pending_count" "${REMAP_PENDING}" "count"

FM_OK=1
if [[ -n "${DIAG_FABRIC_MANAGER_CHECK_CMD:-}" ]]; then
  read -r -a fm_cmd <<< "${DIAG_FABRIC_MANAGER_CHECK_CMD}"
  if ! "${fm_cmd[@]}" >/dev/null 2>&1; then
    FM_OK=0
  fi
elif [[ -e /dev/nvidia-nvswitch0 || -e /dev/nvidia-nvswitchctl ]]; then
  if command -v systemctl >/dev/null 2>&1 && systemctl list-unit-files nvidia-fabricmanager.service >/dev/null 2>&1; then
    systemctl is-active --quiet nvidia-fabricmanager.service || FM_OK=0
  fi
fi
emit_metric "fabric_manager_ok" "${FM_OK}" "bool"

if command -v lspci >/dev/null 2>&1; then
  ACS_OUT=$(lspci -vvv 2>/dev/null || true)
  if grep -q '<access denied>' <<<"${ACS_OUT}" && ! grep -q 'ACSCtl:' <<<"${ACS_OUT}"; then
    log_warn "lspci extended PCI config space requires CAP_SYS_ADMIN; skipping pcie_acs_disabled emission"
  elif grep -qE 'ACSCtl:.*\+SrcValid|ACSCtl:.*\+ReqRedir|ACSCtl:.*\+CmpltRedir' <<<"${ACS_OUT}"; then
    emit_metric "pcie_acs_disabled" 0 "bool"
  else
    emit_metric "pcie_acs_disabled" 1 "bool"
  fi
fi
