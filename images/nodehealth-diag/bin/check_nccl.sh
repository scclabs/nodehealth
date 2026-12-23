#!/usr/bin/env bash
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/lib_metrics.sh"

MODE="allreduce"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) [[ $# -ge 2 ]] || { log_warn "Missing value for $1"; exit 1; }; MODE="$2"; shift 2 ;;
    *) shift ;;
  esac
done

NGPU="${DIAG_GPU_COUNT:-1}"
(( NGPU < 1 )) && NGPU=1

parse_nccl_busbw() {
  local file="$1"
  # Prefer "# Avg bus bandwidth : X" line; fallback to max numeric busbw from table.
  local val
  val=$(awk -F':' '/Avg bus bandwidth/ {gsub(/[[:space:]]+/, "", $2); print $2}' "${file}" | tail -n 1)
  if [[ -n "${val}" ]]; then
    printf '%s\n' "${val}"
    return 0
  fi
  echo "0"
}

run_allreduce() {
  local bin out bw
  bin=$(find_tool all_reduce_perf || true)
  if [[ -z "${bin}" ]]; then
    log_warn "all_reduce_perf binary not found"
    emit_metric "nccl_allreduce_busbw_gbps" 0 "GB/s"
    return 0
  fi
  out="/tmp/nccl_allreduce.log"
  if "${bin}" -b "${NCCL_MIN_BYTES:-8M}" -e "${NCCL_MAX_BYTES:-256M}" -f 2 -g "${NGPU}" -w 5 -n 20 >"${out}" 2>&1; then
    bw=$(parse_nccl_busbw "${out}")
    log_info "nccl all_reduce_perf avg_busbw=${bw} GB/s"
    emit_metric "nccl_allreduce_busbw_gbps" "${bw}" "GB/s"
  else
    log_warn "nccl all_reduce_perf failed: $(tail -n 8 "${out}" 2>/dev/null)"
    emit_metric "nccl_allreduce_busbw_gbps" 0 "GB/s"
  fi
}

run_alltoall() {
  local bin out bw
  bin=$(find_tool alltoall_perf || true)
  if [[ -z "${bin}" ]]; then
    log_warn "alltoall_perf binary not found"
    emit_metric "nccl_alltoall_busbw_gbps" 0 "GB/s"
    return 0
  fi
  out="/tmp/nccl_alltoall.log"
  if "${bin}" -b "${NCCL_ALLTOALL_MIN_BYTES:-8M}" -e "${NCCL_ALLTOALL_MAX_BYTES:-128M}" -f 2 -g "${NGPU}" -w 5 -n 20 >"${out}" 2>&1; then
    bw=$(parse_nccl_busbw "${out}")
    log_info "nccl alltoall_perf avg_busbw=${bw} GB/s"
    emit_metric "nccl_alltoall_busbw_gbps" "${bw}" "GB/s"
  else
    log_warn "nccl alltoall_perf failed: $(tail -n 8 "${out}" 2>/dev/null)"
    emit_metric "nccl_alltoall_busbw_gbps" 0 "GB/s"
  fi
}

run_rdma_loopback() {
  local bin out bw
  bin=$(find_tool all_reduce_perf || true)
  if [[ -z "${bin}" ]]; then
    log_warn "all_reduce_perf binary not found for rdma-loopback"
    emit_metric "nccl_rdma_loopback_busbw_gbps" 0 "GB/s"
    return 0
  fi
  out="/tmp/nccl_rdma_loopback.log"
  if command -v mpirun >/dev/null 2>&1 && [[ "${NGPU}" -gt 1 ]]; then
    if mpirun --allow-run-as-root --oversubscribe -np "${NGPU}" \
        -x NCCL_P2P_DISABLE=1 -x NCCL_SHM_DISABLE=1 -x NCCL_IB_DISABLE=0 \
        "${bin}" -b 8M -e 128M -f 2 -g 1 -w 3 -n 10 >"${out}" 2>&1; then
      bw=$(parse_nccl_busbw "${out}")
      log_info "nccl rdma-loopback avg_busbw=${bw} GB/s"
      emit_metric "nccl_rdma_loopback_busbw_gbps" "${bw}" "GB/s"
      return 0
    fi
  fi
  # Single-process fallback forcing NCCL_P2P_DISABLE=1 NCCL_SHM_DISABLE=1
  if NCCL_P2P_DISABLE=1 NCCL_SHM_DISABLE=1 NCCL_IB_DISABLE=0 \
      "${bin}" -b 8M -e 128M -f 2 -g "${NGPU}" -w 3 -n 10 >"${out}" 2>&1; then
    bw=$(parse_nccl_busbw "${out}")
    log_info "nccl rdma-loopback (single-proc) avg_busbw=${bw} GB/s"
    emit_metric "nccl_rdma_loopback_busbw_gbps" "${bw}" "GB/s"
  else
    log_warn "nccl rdma-loopback failed: $(tail -n 8 "${out}" 2>/dev/null)"
    emit_metric "nccl_rdma_loopback_busbw_gbps" 0 "GB/s"
  fi
}

case "${MODE}" in
  allreduce)
    run_allreduce
    ;;
  deep)
    run_allreduce
    run_alltoall
    ;;
  rdma-loopback)
    run_rdma_loopback
    ;;
  *)
    log_warn "Unknown check_nccl mode=${MODE}"
    exit 1
    ;;
esac
