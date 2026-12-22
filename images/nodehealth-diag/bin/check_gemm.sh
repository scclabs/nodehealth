#!/usr/bin/env bash
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/lib_metrics.sh"

GEMM_BIN=$(find_tool gemm_sdc_bench || true)
if [[ -z "${GEMM_BIN}" ]]; then
  log_warn "gemm_sdc_bench binary not found"
  emit_metric "gemm_min_tflops" 0 "TFLOPS"
  emit_metric "gemm_skew_pct" 100 "pct"
  emit_metric "gemm_sdc_errors" 1 "count"
  exit 0
fi

"${GEMM_BIN}" "$@"
