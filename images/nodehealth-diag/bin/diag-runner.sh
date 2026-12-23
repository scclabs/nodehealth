#!/usr/bin/env bash
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/lib_metrics.sh"

SUITE="${DIAG_SUITE:-gpu-deep-verify}"
INJECT_SDC="${DIAG_INJECT_SDC:-false}"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --suite) [[ $# -ge 2 ]] || { log_warn "Missing value for $1"; exit 1; }; SUITE="$2"; shift 2 ;;
    --inject-sdc) INJECT_SDC="true"; shift ;;
    *) log_warn "Ignoring unknown argument: $1"; shift ;;
  esac
done

mkdir -p /tmp/.nv/ComputeCache /tmp/ompi /tmp/dcgm 2>/dev/null || true

# Fail fast only when the base GPU driver/runtime is completely unavailable.
if [[ "${DIAG_SKIP_GPU_PROBE:-false}" != "true" ]]; then
  if ! nvidia-smi -L >/dev/null 2>&1; then
    log_warn "nvidia-smi failed; GPU runtime unavailable"
    exit 1
  fi
fi

GPU_COUNT="${DIAG_GPU_COUNT:-$(nvidia-smi -L 2>/dev/null | wc -l | tr -d ' ')}"
export DIAG_GPU_COUNT="${GPU_COUNT:-0}"
log_info "Starting NodeHealth diagnostic suite=${SUITE} gpus=${DIAG_GPU_COUNT}"

GEMM_EXTRA_ARGS=()
if [[ "${INJECT_SDC}" == "true" ]]; then
  GEMM_EXTRA_ARGS+=(--inject-sdc)
fi

case "${SUITE}" in
  idle-patrol)
    run_step "dcgm-r2"       75  "${SCRIPT_DIR}/check_dcgm.sh" --level 2
    run_step "nvbandwidth"   45  "${SCRIPT_DIR}/check_nvbandwidth.sh" --mode quick
    run_step "gemm-sdc"      40  "${SCRIPT_DIR}/check_gemm.sh" --duration "${GEMM_DURATION:-15}" --dtype "${GEMM_DTYPE:-bf16}" "${GEMM_EXTRA_ARGS[@]}"
    run_step "nccl-ar"       45  "${SCRIPT_DIR}/check_nccl.sh" --mode allreduce
    run_step "rdma-snapshot" 15  "${SCRIPT_DIR}/check_rdma_perftest.sh" --mode snapshot
    ;;
  gpu-deep-verify)
    run_step "dcgm-r3"       240 "${SCRIPT_DIR}/check_dcgm.sh" --level 3
    run_step "nvbandwidth"   75  "${SCRIPT_DIR}/check_nvbandwidth.sh" --mode full
    run_step "gemm-sdc"      90  "${SCRIPT_DIR}/check_gemm.sh" --duration "${GEMM_DURATION:-45}" --dtype "${GEMM_DTYPE:-bf16}" "${GEMM_EXTRA_ARGS[@]}"
    run_step "nccl-deep"     90  "${SCRIPT_DIR}/check_nccl.sh" --mode deep
    ;;
  rdma-fabric-check)
    run_step "fabric-topo"   20  "${SCRIPT_DIR}/check_fabric_topo.sh"
    run_step "rdma-perftest" 150 "${SCRIPT_DIR}/check_rdma_perftest.sh" --mode "${RDMA_TEST_MODE:-loopback}"
    run_step "nccl-rdma"     90  "${SCRIPT_DIR}/check_nccl.sh" --mode rdma-loopback
    ;;
  slow-node-verify)
    run_step "fabric-topo"   20  "${SCRIPT_DIR}/check_fabric_topo.sh"
    run_step "dcgm-r2"       75  "${SCRIPT_DIR}/check_dcgm.sh" --level 2
    run_step "nvbandwidth"   75  "${SCRIPT_DIR}/check_nvbandwidth.sh" --mode full
    run_step "gemm-sdc"      60  "${SCRIPT_DIR}/check_gemm.sh" --duration "${GEMM_DURATION:-30}" --dtype "${GEMM_DTYPE:-bf16}" "${GEMM_EXTRA_ARGS[@]}"
    run_step "nccl-ar"       45  "${SCRIPT_DIR}/check_nccl.sh" --mode allreduce
    run_step "rdma-perftest" 120 "${SCRIPT_DIR}/check_rdma_perftest.sh" --mode "${RDMA_TEST_MODE:-loopback}"
    run_step "host-stream"   45  "${SCRIPT_DIR}/check_host_stream.sh"
    if [[ -n "${DIAG_STORAGE_PATH:-}" && -d "${DIAG_STORAGE_PATH}" && -w "${DIAG_STORAGE_PATH}" ]]; then
      run_step "storage-fio" 60  "${SCRIPT_DIR}/check_storage_fio.sh" --dir "${DIAG_STORAGE_PATH}"
    fi
    ;;
  onboarding-full-verify)
    run_step "fabric-topo"   20  "${SCRIPT_DIR}/check_fabric_topo.sh"
    run_step "dcgm-r3"       300 "${SCRIPT_DIR}/check_dcgm.sh" --level 3
    run_step "nvbandwidth"   75  "${SCRIPT_DIR}/check_nvbandwidth.sh" --mode full
    run_step "gemm-sdc"      120 "${SCRIPT_DIR}/check_gemm.sh" --duration "${GEMM_DURATION:-60}" --dtype "${GEMM_DTYPE:-bf16}" "${GEMM_EXTRA_ARGS[@]}"
    run_step "nccl-deep"     100 "${SCRIPT_DIR}/check_nccl.sh" --mode deep
    run_step "rdma-perftest" 180 "${SCRIPT_DIR}/check_rdma_perftest.sh" --mode "${RDMA_TEST_MODE:-loopback}"
    run_step "host-stream"   60  "${SCRIPT_DIR}/check_host_stream.sh"
    if [[ -n "${DIAG_STORAGE_PATH:-}" && -d "${DIAG_STORAGE_PATH}" && -w "${DIAG_STORAGE_PATH}" ]]; then
      run_step "storage-fio" 90  "${SCRIPT_DIR}/check_storage_fio.sh" --dir "${DIAG_STORAGE_PATH}"
    fi
    ;;
  rdma-responder)
    exec "${SCRIPT_DIR}/rdma-responder.sh"
    ;;
  *)
    log_warn "Unsupported diagnostic suite=${SUITE}"
    exit 1
    ;;
esac

log_info "Finished NodeHealth diagnostic suite=${SUITE}"
exit 0
