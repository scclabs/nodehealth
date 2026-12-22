#!/usr/bin/env bash
# Stateless cross-node RDMA Responder anchor daemon for NodeHealth L3
# rdma-fabric-check (RDMA_TEST_MODE=responder). Listens on paired bandwidth
# (RDMA_PORT_BASE + i) and latency (RDMA_PORT_BASE + 100 + i) ports per active
# HCA, serving one benchmark session per port at a time and immediately
# re-arming the listener after each completed client session.
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/lib_metrics.sh"

SYSFS_IB="${RDMA_SYSFS_ROOT:-/sys/class/infiniband}"
PORT_BASE="${RDMA_PORT_BASE:-18515}"
RDMA_USE_CUDA="${RDMA_USE_CUDA:-auto}"
RESPONDER_ONCE="${RDMA_RESPONDER_ONCE:-false}"
READY_FILE="${RDMA_RESPONDER_READY_FILE:-/tmp/rdma-responder.ready}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --port-base) PORT_BASE="$2"; shift 2 ;;
    --slots) RDMA_RESPONDER_SLOTS="$2"; shift 2 ;;
    --once) RESPONDER_ONCE="true"; shift ;;
    *) log_warn "Ignoring unknown rdma-responder arg: $1"; shift ;;
  esac
done

BW_BIN=$(find_tool ib_write_bw || true)
LAT_BIN=$(find_tool ib_write_lat || true)
if [[ -z "${BW_BIN}" || -z "${LAT_BIN}" ]]; then
  log_warn "ib_write_bw or ib_write_lat not found"
  exit 1
fi

discover_active_hcas() {
  local -a hcas=()
  local port dev state phys
  if [[ -d "${SYSFS_IB}" ]]; then
    for port in "${SYSFS_IB}"/*/ports/*; do
      [[ -d "${port}" ]] || continue
      dev=$(basename "$(dirname "$(dirname "${port}")")")
      state=$(cat "${port}/state" 2>/dev/null || true)
      phys=$(cat "${port}/phys_state" 2>/dev/null || true)
      if [[ "${state}" == *"ACTIVE"* && "${phys}" == *"LinkUp"* ]]; then
        hcas+=("${dev}")
      fi
    done
  fi
  if (( ${#hcas[@]} > 0 )); then
    IFS=,; echo "${hcas[*]}"
  fi
}

detect_gid_index() {
  local hca="$1"
  if [[ -n "${RDMA_GID_INDEX:-}" ]]; then
    printf '%s\n' "${RDMA_GID_INDEX}"
    return 0
  fi
  local ll
  ll=$(cat "${SYSFS_IB}/${hca}/ports/1/link_layer" 2>/dev/null || true)
  if [[ "${ll}" != "Ethernet" ]]; then
    return 0
  fi
  local gfile idx gtype gval
  for gfile in "${SYSFS_IB}/${hca}/ports/1/gid_attrs/types/"*; do
    [[ -r "${gfile}" ]] || continue
    idx=$(basename "${gfile}")
    gtype=$(cat "${gfile}" 2>/dev/null || true)
    gval=$(cat "${SYSFS_IB}/${hca}/ports/1/gids/${idx}" 2>/dev/null || true)
    if [[ "${gtype}" == *"RoCE v2"* && "${gval}" == 0000:0000:0000:0000:0000:ffff:* ]]; then
      printf '%s\n' "${idx}"
      return 0
    fi
  done
}

HCA_CSV="${RDMA_RESPONDER_HCAS:-$(discover_active_hcas)}"
if [[ -z "${HCA_CSV}" ]]; then
  log_warn "No active RDMA HCAs discovered under ${SYSFS_IB}"
  exit 1
fi
IFS=',' read -r -a HCAS <<< "${HCA_CSV}"

NGPU=0
if [[ "${RDMA_USE_CUDA}" != "false" ]] && command -v nvidia-smi >/dev/null 2>&1; then
  NGPU=$(nvidia-smi -L 2>/dev/null | wc -l | tr -d ' ')
  NGPU="${NGPU:-0}"
fi

SLOTS="${RDMA_RESPONDER_SLOTS:-${#HCAS[@]}}"
if ! [[ "${SLOTS}" =~ ^[0-9]+$ ]] || (( SLOTS < 1 )); then
  SLOTS="${#HCAS[@]}"
fi

declare -a CHILD_PIDS=()
STOPPING=0
cleanup() {
  STOPPING=1
  rm -f "${READY_FILE}" 2>/dev/null || true
  for pid in "${CHILD_PIDS[@]}"; do
    kill "${pid}" 2>/dev/null || true
  done
  wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

supervise_listener() {
  local kind="$1" bin="$2" hca="$3" port="$4" gpu_idx="$5"
  local gid
  gid=$(detect_gid_index "${hca}")
  local -a base_args=(-d "${hca}" -p "${port}" -F)
  [[ -n "${gid}" ]] && base_args+=(-x "${gid}")
  if [[ "${kind}" == "bw" ]]; then
    base_args+=(-q 4 -s 1048576 -D 3 --report_gbits)
  else
    base_args+=(-s 64 -n 1000)
  fi

  local use_cuda="false"
  if [[ "${RDMA_USE_CUDA}" == "strict" || ("${RDMA_USE_CUDA}" == "auto" && "${NGPU}" -gt 0) ]]; then
    use_cuda="true"
  fi

  while [[ "${STOPPING}" -eq 0 ]]; do
    local -a run_args=("${base_args[@]}")
    if [[ "${use_cuda}" == "true" ]]; then
      run_args+=("--use_cuda=${gpu_idx}")
    fi
    log_info "Starting RDMA responder kind=${kind} hca=${hca} port=${port} cuda=${use_cuda} gpu=${gpu_idx}"
    "${bin}" "${run_args[@]}" >/dev/null 2>&1
    local rc=$?
    if [[ "${RESPONDER_ONCE}" == "true" ]]; then
      return "${rc}"
    fi
    if [[ "${rc}" -eq 0 ]]; then
      log_info "Completed RDMA responder session kind=${kind} hca=${hca} port=${port}; re-arming"
      continue
    fi
    if [[ "${use_cuda}" == "true" && "${RDMA_USE_CUDA}" == "auto" ]]; then
      log_warn "Responder GPUDirect RDMA failed on ${hca}:${port} (rc=${rc}); switching slot to host-memory RDMA"
      use_cuda="false"
    else
      log_warn "Responder listener kind=${kind} hca=${hca} port=${port} exited (rc=${rc}); restarting"
    fi
    sleep 1
  done
}

mkdir -p "$(dirname "${READY_FILE}")" 2>/dev/null || true

for ((i = 0; i < SLOTS; i++)); do
  hca="${HCAS[$((i % ${#HCAS[@]}))]}"
  gpu_idx=$(( NGPU > 0 ? i % NGPU : 0 ))
  bw_port=$((PORT_BASE + i))
  lat_port=$((PORT_BASE + 100 + i))

  supervise_listener "bw" "${BW_BIN}" "${hca}" "${bw_port}" "${gpu_idx}" &
  CHILD_PIDS+=($!)
  supervise_listener "lat" "${LAT_BIN}" "${hca}" "${lat_port}" "${gpu_idx}" &
  CHILD_PIDS+=($!)
done

printf 'ready slots=%d port_base=%d\n' "${SLOTS}" "${PORT_BASE}" > "${READY_FILE}"
log_info "RDMA responder ready slots=${SLOTS} port_base=${PORT_BASE} hcas=${HCA_CSV}"

EXIT_CODE=0
for pid in "${CHILD_PIDS[@]}"; do
  wait "${pid}" || EXIT_CODE=$?
done
exit "${EXIT_CODE}"
