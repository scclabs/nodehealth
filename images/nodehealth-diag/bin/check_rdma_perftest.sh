#!/usr/bin/env bash
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/lib_metrics.sh"

MODE="snapshot"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) MODE="$2"; shift 2 ;;
    *) shift ;;
  esac
done

SYSFS_IB="${RDMA_SYSFS_ROOT:-/sys/class/infiniband}"

# Inspect active RDMA ports directly via sysfs (reliable across IB and RoCEv2, no root required).
read_port_health() {
  local active=0 min_rate=999999 dev port state phys rate_num
  local -a active_hcas=()
  if [[ -d "${SYSFS_IB}" ]]; then
    for port in "${SYSFS_IB}"/*/ports/*; do
      [[ -d "${port}" ]] || continue
      dev=$(basename "$(dirname "$(dirname "${port}")")")
      state=$(cat "${port}/state" 2>/dev/null || true)
      phys=$(cat "${port}/phys_state" 2>/dev/null || true)
      rate_num=$(awk '{print $1}' "${port}/rate" 2>/dev/null || echo 0)
      if [[ "${state}" == *"ACTIVE"* && "${phys}" == *"LinkUp"* ]]; then
        active=$((active + 1))
        active_hcas+=("${dev}")
        if awk -v r="${rate_num}" -v m="${min_rate}" 'BEGIN{exit !(r > 0 && r < m)}'; then
          min_rate="${rate_num}"
        fi
      fi
    done
  fi
  (( active == 0 )) && min_rate=0
  local joined=""
  if (( ${#active_hcas[@]} > 0 )); then
    joined=$(IFS=,; echo "${active_hcas[*]}")
  fi
  printf '%s %s %s\n' "${active}" "${min_rate}" "${joined}"
}

sum_rdma_errors() {
  local total=0 f val
  for f in "${SYSFS_IB}"/*/ports/*/counters/symbol_error \
           "${SYSFS_IB}"/*/ports/*/counters/port_rcv_errors \
           "${SYSFS_IB}"/*/ports/*/counters/port_xmit_discards \
           "${SYSFS_IB}"/*/ports/*/counters/link_downed \
           "${SYSFS_IB}"/*/ports/*/counters/VL15_dropped \
           "${SYSFS_IB}"/*/ports/*/hw_counters/out_of_sequence \
           "${SYSFS_IB}"/*/ports/*/hw_counters/packet_seq_err \
           "${SYSFS_IB}"/*/ports/*/hw_counters/rnr_nak_retry_err; do
    [[ -r "${f}" ]] || continue
    val=$(cat "${f}" 2>/dev/null || echo 0)
    [[ "${val}" =~ ^[0-9]+$ ]] && total=$((total + val))
  done
  printf '%s\n' "${total}"
}

# Auto-detect an IPv4 RoCEv2 GID index for a given HCA when RDMA_GID_INDEX is unset.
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
    # Match RoCE v2 IPv4-mapped GID (0000:0000:0000:0000:0000:ffff:xxxx:xxxx)
    if [[ "${gtype}" == *"RoCE v2"* && "${gval}" == 0000:0000:0000:0000:0000:ffff:* ]]; then
      printf '%s\n' "${idx}"
      return 0
    fi
  done
}

read -r ACTIVE_PORTS MIN_RATE DETECTED_HCAS < <(read_port_health)
emit_metric "rdma_active_ports"  "${ACTIVE_PORTS}" "count"
emit_metric "rdma_min_rate_gbps" "${MIN_RATE}"     "Gbps"

if [[ "${MODE}" == "snapshot" ]]; then
  exit 0
fi

BW_BIN=$(find_tool ib_write_bw || true)
LAT_BIN=$(find_tool ib_write_lat || true)
if [[ -z "${BW_BIN}" || -z "${LAT_BIN}" || "${ACTIVE_PORTS}" -eq 0 ]]; then
  log_warn "perftest binaries unavailable or no active RDMA ports (active=${ACTIVE_PORTS})"
  emit_metric "rdma_min_bw_gbps"    0 "Gbps"
  emit_metric "rdma_max_lat_us"     9999 "us"
  emit_metric "rdma_max_lat_p99_us" 9999 "us"
  emit_metric "rdma_err_delta"      0 "count"
  exit 0
fi

ERR_BEFORE=$(sum_rdma_errors)
HCA_LIST="${RDMA_HCAS:-${DETECTED_HCAS}}"
IFS=',' read -r -a HCAS <<< "${HCA_LIST}"

RDMA_USE_CUDA="${RDMA_USE_CUDA:-auto}"
RDMA_PORT_BASE="${RDMA_PORT_BASE:-18515}"
RDMA_LAT_STAT="${RDMA_LAT_STAT:-avg}"
MIN_BW_GBPS=999999
MAX_LAT_US=0
MAX_LAT_P99_US=0
RUN_PAIRS=0
NGPU="${DIAG_GPU_COUNT:-0}"

run_bw_lat_once() {
  local srv_hca="$1" srv_gpu="$2" cli_hca="$3" cli_gpu="$4" port="$5" peer_host="$6" use_cuda="$7"
  local gid_cli gid_srv
  gid_cli=$(detect_gid_index "${cli_hca}")
  gid_srv=""
  [[ -n "${srv_hca}" ]] && gid_srv=$(detect_gid_index "${srv_hca}")

  local -a srv_extra=() cli_extra=()
  [[ -n "${gid_srv}" ]] && srv_extra+=(-x "${gid_srv}")
  [[ -n "${gid_cli}" ]] && cli_extra+=(-x "${gid_cli}")
  if [[ "${use_cuda}" == "true" && "${NGPU}" -gt 0 ]]; then
    [[ -n "${srv_hca}" ]] && srv_extra+=("--use_cuda=${srv_gpu}")
    cli_extra+=("--use_cuda=${cli_gpu}")
  fi

  local srv_pid="" bw_out="/tmp/bw_${cli_hca}_${port}.json" lat_out="/tmp/lat_${cli_hca}_${port}.json"
  rm -f "${bw_out}" "${lat_out}"

  if [[ "${peer_host}" == "127.0.0.1" ]]; then
    "${BW_BIN}" -d "${srv_hca}" -p "${port}" "${srv_extra[@]}" \
      -q 4 -s 1048576 -D 3 --report_gbits >/dev/null 2>&1 &
    srv_pid=$!
    sleep 1
  fi

  local bw=0
  if "${BW_BIN}" -d "${cli_hca}" -p "${port}" "${cli_extra[@]}" \
      -q 4 -s 1048576 -D 3 --report_gbits --out_json --out_json_file="${bw_out}" "${peer_host}" >/dev/null 2>&1; then
    bw=$(jq -r '.results.BW_average // 0' "${bw_out}" 2>/dev/null || echo 0)
  fi
  if [[ -n "${srv_pid}" ]]; then
    kill "${srv_pid}" 2>/dev/null || true
    wait "${srv_pid}" 2>/dev/null || true
  fi

  if ! awk -v b="${bw}" 'BEGIN{exit !(b > 0)}'; then
    return 1
  fi

  srv_pid=""
  if [[ "${peer_host}" == "127.0.0.1" ]]; then
    "${LAT_BIN}" -d "${srv_hca}" -p "$((port + 100))" "${srv_extra[@]}" \
      -s 64 -n 1000 >/dev/null 2>&1 &
    srv_pid=$!
    sleep 1
  fi

  local lat_avg=9999 lat_p99=9999
  if "${LAT_BIN}" -d "${cli_hca}" -p "$((port + 100))" "${cli_extra[@]}" \
      -s 64 -n 1000 --out_json --out_json_file="${lat_out}" "${peer_host}" >/dev/null 2>&1; then
    lat_avg=$(jq -r '.results.t_avg // 9999' "${lat_out}" 2>/dev/null || echo 9999)
    lat_p99=$(jq -r '.results.percentile_99 // .results["99%_percentile"] // .results.t_avg // 9999' "${lat_out}" 2>/dev/null || echo "${lat_avg}")
  fi
  if [[ -n "${srv_pid}" ]]; then
    kill "${srv_pid}" 2>/dev/null || true
    wait "${srv_pid}" 2>/dev/null || true
  fi

  local lat_selected="${lat_avg}"
  if [[ "${RDMA_LAT_STAT}" == "p99" ]]; then
    lat_selected="${lat_p99}"
  fi

  log_info "perftest cli_hca=${cli_hca} srv_hca=${srv_hca:-responder} cuda=${use_cuda} bw=${bw}Gbps lat_avg=${lat_avg}us lat_p99=${lat_p99}us"
  MIN_BW_GBPS=$(awk -v a="${MIN_BW_GBPS}" -v b="${bw}" 'BEGIN{print (b<a)?b:a}')
  MAX_LAT_US=$(awk -v a="${MAX_LAT_US}" -v b="${lat_selected}" 'BEGIN{print (b>a)?b:a}')
  MAX_LAT_P99_US=$(awk -v a="${MAX_LAT_P99_US}" -v b="${lat_p99}" 'BEGIN{print (b>a)?b:a}')
  RUN_PAIRS=$((RUN_PAIRS + 1))
  return 0
}

run_pair() {
  local srv_hca="$1" srv_gpu="$2" cli_hca="$3" cli_gpu="$4" port="$5" peer_host="$6"
  if [[ "${RDMA_USE_CUDA}" == "strict" ]]; then
    run_bw_lat_once "${srv_hca}" "${srv_gpu}" "${cli_hca}" "${cli_gpu}" "${port}" "${peer_host}" "true" || {
      MIN_BW_GBPS=0
      MAX_LAT_US=9999
      MAX_LAT_P99_US=9999
      RUN_PAIRS=$((RUN_PAIRS + 1))
    }
  elif [[ "${RDMA_USE_CUDA}" == "auto" && "${NGPU}" -gt 0 ]]; then
    if ! run_bw_lat_once "${srv_hca}" "${srv_gpu}" "${cli_hca}" "${cli_gpu}" "${port}" "${peer_host}" "true"; then
      log_warn "GPUDirect RDMA (--use_cuda) unavailable for ${cli_hca}; falling back to host-memory RDMA"
      run_bw_lat_once "${srv_hca}" "${srv_gpu}" "${cli_hca}" "${cli_gpu}" "${port}" "${peer_host}" "false" || {
        MIN_BW_GBPS=0
        MAX_LAT_US=9999
        MAX_LAT_P99_US=9999
        RUN_PAIRS=$((RUN_PAIRS + 1))
      }
    fi
  else
    run_bw_lat_once "${srv_hca}" "${srv_gpu}" "${cli_hca}" "${cli_gpu}" "${port}" "${peer_host}" "false" || {
      MIN_BW_GBPS=0
      MAX_LAT_US=9999
      MAX_LAT_P99_US=9999
      RUN_PAIRS=$((RUN_PAIRS + 1))
    }
  fi
}

if [[ "${MODE}" == "loopback" ]]; then
  if (( ${#HCAS[@]} == 1 )) && [[ "${RDMA_ALLOW_SELF_LOOPBACK:-true}" == "true" ]]; then
    run_pair "${HCAS[0]}" 0 "${HCAS[0]}" 0 "${RDMA_PORT_BASE}" "127.0.0.1"
  else
    for ((i = 0; i + 1 < ${#HCAS[@]}; i += 2)); do
      local_gpu_a=$(( NGPU > 0 ? i % NGPU : 0 ))
      local_gpu_b=$(( NGPU > 0 ? (i + 1) % NGPU : 0 ))
      run_pair "${HCAS[$i]}" "${local_gpu_a}" "${HCAS[$((i + 1))]}" "${local_gpu_b}" "$((RDMA_PORT_BASE + i))" "127.0.0.1"
    done
  fi
elif [[ "${MODE}" == "responder" && -n "${RDMA_RESPONDER_HOST:-}" ]]; then
  for ((i = 0; i < ${#HCAS[@]}; i++)); do
    local_gpu=$(( NGPU > 0 ? i % NGPU : 0 ))
    run_pair "" "" "${HCAS[$i]}" "${local_gpu}" "$((RDMA_PORT_BASE + i))" "${RDMA_RESPONDER_HOST}"
  done
fi

if (( RUN_PAIRS == 0 )); then
  MIN_BW_GBPS=0
  MAX_LAT_US=9999
  MAX_LAT_P99_US=9999
fi

ERR_AFTER=$(sum_rdma_errors)
ERR_DELTA=$(( ERR_AFTER >= ERR_BEFORE ? ERR_AFTER - ERR_BEFORE : 0 ))

emit_metric "rdma_min_bw_gbps"    "${MIN_BW_GBPS}"    "Gbps"
emit_metric "rdma_max_lat_us"     "${MAX_LAT_US}"     "us"
emit_metric "rdma_max_lat_p99_us" "${MAX_LAT_P99_US}" "us"
emit_metric "rdma_err_delta"      "${ERR_DELTA}"      "count"
