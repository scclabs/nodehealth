#!/usr/bin/env bash
# Offline unit test for nodehealth-diag scripts using mocked benchmark binaries.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP_TEST="$(mktemp -d)"
trap 'rm -rf "${TMP_TEST}"' EXIT

MOCK_BIN="${TMP_TEST}/mockbin"
MOCK_SYSFS="${TMP_TEST}/infiniband"
MOCK_STORAGE="${TMP_TEST}/storage"
mkdir -p "${MOCK_BIN}" "${MOCK_STORAGE}"
mkdir -p "${MOCK_SYSFS}/mlx5_0/ports/1/counters" "${MOCK_SYSFS}/mlx5_0/ports/1/hw_counters"
mkdir -p "${MOCK_SYSFS}/mlx5_1/ports/1/counters" "${MOCK_SYSFS}/mlx5_1/ports/1/hw_counters"

for dev in mlx5_0 mlx5_1; do
  echo "4: ACTIVE" > "${MOCK_SYSFS}/${dev}/ports/1/state"
  echo "5: LinkUp" > "${MOCK_SYSFS}/${dev}/ports/1/phys_state"
  echo "400 Gb/sec (4X NDR)" > "${MOCK_SYSFS}/${dev}/ports/1/rate"
  echo "InfiniBand" > "${MOCK_SYSFS}/${dev}/ports/1/link_layer"
  echo "0" > "${MOCK_SYSFS}/${dev}/ports/1/counters/symbol_error"
  echo "0" > "${MOCK_SYSFS}/${dev}/ports/1/counters/port_rcv_errors"
done

cat > "${MOCK_BIN}/nvidia-smi" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == "-L" ]]; then
  printf 'GPU 0: NVIDIA H100 (UUID: GPU-0)\nGPU 1: NVIDIA H100 (UUID: GPU-1)\n'
  exit 0
fi
if [[ "$*" == *"remapped_rows.pending"* ]]; then
  if [[ "${MOCK_REMAP_PENDING:-false}" == "true" ]]; then
    printf 'Yes\nNo\n'
  else
    printf 'No\nNo\n'
  fi
  exit 0
fi
printf '0, 5, 16, 0, 0\n1, 5, 16, 0, 0\n'
EOF

cat > "${MOCK_BIN}/lspci" <<'EOF'
#!/usr/bin/env bash
if [[ "${MOCK_ACS_ENABLED:-false}" == "true" ]]; then
  printf '00:01.0 PCI bridge\n\tACSCtl:\t+SrcValid -TransBlk +ReqRedir -CmpltRedir\n'
else
  printf '00:01.0 PCI bridge\n\tACSCtl:\t-SrcValid -TransBlk -ReqRedir -CmpltRedir\n'
fi
EOF

cat > "${MOCK_BIN}/nvbandwidth" <<'EOF'
#!/usr/bin/env bash
# Enforce space-separated -t args (nvbandwidth v0.7 rejects comma-separated names).
for arg in "$@"; do
  if [[ "$arg" == *,* ]]; then
    echo '{"nvbandwidth":{"testcases":[{"name":"'"$arg"'","status":"ERROR"}]}}'
    exit 0
  fi
done
cat <<'JSON'
{
  "nvbandwidth": {
    "version": "v0.7",
    "testcases": [
      {"name": "device_local_copy", "status": "Passed", "bandwidth_matrix": [["2950.1", "2890.5"]]},
      {"name": "host_to_device_memcpy_ce", "status": "Passed", "bandwidth_matrix": [["54.2", "51.8"]]},
      {"name": "device_to_host_memcpy_ce", "status": "Passed", "bandwidth_matrix": [["53.1", "52.4"]]},
      {"name": "device_to_device_memcpy_read_ce", "status": "Passed", "bandwidth_matrix": [["0.0", "380.2"], ["375.6", "0.0"]]}
    ]
  }
}
JSON
EOF

cat > "${MOCK_BIN}/gemm_sdc_bench" <<'EOF'
#!/usr/bin/env bash
sdc=0
for arg in "$@"; do
  [[ "$arg" == "--inject-sdc" ]] && sdc=1
done
printf '{"metric":{"name":"gemm_min_tflops","value":710.5,"unit":"TFLOPS"}}\n'
printf '{"metric":{"name":"gemm_skew_pct","value":1.2,"unit":"pct"}}\n'
printf '{"metric":{"name":"gemm_sdc_errors","value":%d,"unit":"count"}}\n' "$sdc"
printf '{"metric":{"name":"gpu_max_temp_c","value":72.0,"unit":"C"}}\n'
printf '{"metric":{"name":"gpu_thermal_throttle_count","value":0,"unit":"count"}}\n'
EOF

cat > "${MOCK_BIN}/all_reduce_perf" <<'EOF'
#!/usr/bin/env bash
printf '# Avg bus bandwidth    : 355.42\n'
EOF

cat > "${MOCK_BIN}/alltoall_perf" <<'EOF'
#!/usr/bin/env bash
printf '# Avg bus bandwidth    : 322.18\n'
EOF

cat > "${MOCK_BIN}/ib_write_lat" <<'EOF'
#!/usr/bin/env bash
if [[ -n "${MOCK_RESPONDER_LOG:-}" ]]; then
  printf 'lat %s\n' "$*" >> "${MOCK_RESPONDER_LOG}"
fi
out=""
for arg in "$@"; do
  case "$arg" in
    --out_json_file=*) out="${arg#*=}" ;;
  esac
done
if [[ -n "$out" ]]; then
  printf '{"results":{"t_avg":2.35,"percentile_99":4.12}}\n' > "$out"
fi
EOF

cat > "${MOCK_BIN}/ib_write_bw" <<'EOF'
#!/usr/bin/env bash
if [[ -n "${MOCK_RESPONDER_LOG:-}" ]]; then
  printf 'bw %s\n' "$*" >> "${MOCK_RESPONDER_LOG}"
fi
out=""
for arg in "$@"; do
  case "$arg" in
    --out_json_file=*) out="${arg#*=}" ;;
  esac
done
if [[ -n "$out" ]]; then
  printf '{"results":{"BW_average":378.4}}\n' > "$out"
fi
EOF

cat > "${MOCK_BIN}/stream_omp" <<'EOF'
#!/usr/bin/env bash
printf 'Triad:          215400.0     0.0110     0.0109     0.0112\n'
EOF

cat > "${MOCK_BIN}/fio" <<'EOF'
#!/usr/bin/env bash
case "$*" in
  *--name=seqwrite*)
    for arg in "$@"; do
      case "$arg" in --filename=*) touch "${arg#*=}" ;; esac
    done
    printf '{"jobs":[{"write":{"bw_bytes":2450000000}}]}\n'
    ;;
  *--name=randread*)
    printf '{"jobs":[{"read":{"clat_ns":{"percentile":{"99.000000":1450000}}}}]}\n'
    ;;
esac
EOF

chmod +x "${MOCK_BIN}"/*
bash -n "${ROOT_DIR}"/bin/*.sh

OUT_FILE="${TMP_TEST}/onboarding.stdout"
PATH="${MOCK_BIN}:${PATH}" \
  DCGM_MODE=nvidia-smi-fallback \
  RDMA_SYSFS_ROOT="${MOCK_SYSFS}" \
  STREAM_PER_NUMA=false \
  DIAG_STORAGE_PATH="${MOCK_STORAGE}" \
  "${ROOT_DIR}/bin/diag-runner.sh" --suite onboarding-full-verify >"${OUT_FILE}"

# Verify every single line on stdout is valid NodeHealth JSON metric marker
while IFS= read -r line; do
  [[ -n "${line}" ]] || continue
  jq -e '.metric.name and (.metric.value | type == "number")' <<<"${line}" >/dev/null
done < "${OUT_FILE}"

# Verify expected metrics are present
for m in gpu_remap_pending_count fabric_manager_ok pcie_acs_disabled \
         dcgm_diag_pass hbm_min_bw_gbps pcie_h2d_min_bw_gbps pcie_d2h_min_bw_gbps p2p_min_bw_gbps \
         gemm_min_tflops gemm_skew_pct gemm_sdc_errors gpu_max_temp_c gpu_thermal_throttle_count \
         nccl_allreduce_busbw_gbps nccl_alltoall_busbw_gbps \
         rdma_active_ports rdma_min_rate_gbps rdma_min_bw_gbps rdma_max_lat_us rdma_max_lat_p99_us rdma_err_delta \
         host_mem_bw_gbps storage_seq_write_mbps storage_randread_p99_ms; do
  grep -q "\"name\":\"${m}\"" "${OUT_FILE}" || { echo "Missing metric: ${m}" >&2; cat "${OUT_FILE}" >&2; exit 1; }
done

# Verify check_fabric_topo.sh detects pending row remaps and enabled PCIe ACS
TOPO_OUT="${TMP_TEST}/fabric_topo.stdout"
PATH="${MOCK_BIN}:${PATH}" MOCK_REMAP_PENDING=true MOCK_ACS_ENABLED=true DIAG_FABRIC_MANAGER_CHECK_CMD="false" \
  "${ROOT_DIR}/bin/check_fabric_topo.sh" >"${TOPO_OUT}"
grep -q '"name":"gpu_remap_pending_count","value":1' "${TOPO_OUT}" || { echo "Expected gpu_remap_pending_count=1" >&2; cat "${TOPO_OUT}" >&2; exit 1; }
grep -q '"name":"fabric_manager_ok","value":0' "${TOPO_OUT}" || { echo "Expected fabric_manager_ok=0" >&2; cat "${TOPO_OUT}" >&2; exit 1; }
grep -q '"name":"pcie_acs_disabled","value":0' "${TOPO_OUT}" || { echo "Expected pcie_acs_disabled=0" >&2; cat "${TOPO_OUT}" >&2; exit 1; }

# Verify RDMA_LAT_STAT=p99 selects percentile_99 for rdma_max_lat_us
P99_OUT="${TMP_TEST}/rdma_p99.stdout"
PATH="${MOCK_BIN}:${PATH}" \
  RDMA_SYSFS_ROOT="${MOCK_SYSFS}" \
  RDMA_LAT_STAT=p99 \
  "${ROOT_DIR}/bin/check_rdma_perftest.sh" --mode loopback >"${P99_OUT}"
grep -q '"name":"rdma_max_lat_us","value":4.12' "${P99_OUT}" || { echo "Expected P99 value 4.12 for rdma_max_lat_us" >&2; cat "${P99_OUT}" >&2; exit 1; }
grep -q '"name":"rdma_max_lat_p99_us","value":4.12' "${P99_OUT}" || { echo "Expected rdma_max_lat_p99_us=4.12" >&2; cat "${P99_OUT}" >&2; exit 1; }

# Verify rdma-responder.sh discovers active HCAs and binds paired bw/lat ports
RESP_LOG="${TMP_TEST}/responder.log"
RESP_READY="${TMP_TEST}/responder.ready"
PATH="${MOCK_BIN}:${PATH}" \
  RDMA_SYSFS_ROOT="${MOCK_SYSFS}" \
  RDMA_RESPONDER_ONCE=true \
  RDMA_RESPONDER_READY_FILE="${RESP_READY}" \
  MOCK_RESPONDER_LOG="${RESP_LOG}" \
  "${ROOT_DIR}/bin/rdma-responder.sh" --port-base 18515 --slots 2
grep -q 'bw -d mlx5_0 -p 18515' "${RESP_LOG}" || { echo "Missing responder bw slot 0" >&2; cat "${RESP_LOG}" >&2; exit 1; }
grep -q 'lat -d mlx5_0 -p 18615' "${RESP_LOG}" || { echo "Missing responder lat slot 0" >&2; cat "${RESP_LOG}" >&2; exit 1; }
grep -q 'bw -d mlx5_1 -p 18516' "${RESP_LOG}" || { echo "Missing responder bw slot 1" >&2; cat "${RESP_LOG}" >&2; exit 1; }
grep -q 'lat -d mlx5_1 -p 18616' "${RESP_LOG}" || { echo "Missing responder lat slot 1" >&2; cat "${RESP_LOG}" >&2; exit 1; }

# Verify slow-node-verify suite emits all comprehensive slow-node metrics
SLOW_OUT="${TMP_TEST}/slow_node.stdout"
PATH="${MOCK_BIN}:${PATH}" \
  DCGM_MODE=nvidia-smi-fallback \
  RDMA_SYSFS_ROOT="${MOCK_SYSFS}" \
  STREAM_PER_NUMA=false \
  DIAG_STORAGE_PATH="${MOCK_STORAGE}" \
  "${ROOT_DIR}/bin/diag-runner.sh" --suite slow-node-verify >"${SLOW_OUT}"

for m in dcgm_diag_pass hbm_min_bw_gbps pcie_h2d_min_bw_gbps p2p_min_bw_gbps \
         gemm_min_tflops gemm_skew_pct gemm_sdc_errors gpu_max_temp_c gpu_thermal_throttle_count \
         nccl_allreduce_busbw_gbps rdma_active_ports rdma_min_rate_gbps rdma_min_bw_gbps \
         rdma_max_lat_p99_us rdma_err_delta host_mem_bw_gbps storage_randread_p99_ms; do
  grep -q "\"name\":\"${m}\"" "${SLOW_OUT}" || { echo "slow-node-verify missing metric: ${m}" >&2; cat "${SLOW_OUT}" >&2; exit 1; }
done

echo "All nodehealth-diag script contract tests passed ($(wc -l < "${OUT_FILE}" | tr -d ' ') metrics emitted)"

# Regression: emit_metric rejects backslash escapes and leading-zero JSON numbers.
BAD_METRIC_OUT=$(bash -c 'source "'"${ROOT_DIR}"'/bin/lib_metrics.sh"; emit_metric bad_esc "\\61" u; emit_metric bad_zero "01" u; emit_metric ok_num "0.5" u' 2>/dev/null)
if grep -q 'bad_esc\|bad_zero' <<<"${BAD_METRIC_OUT}"; then
  echo "emit_metric accepted invalid numeric value: ${BAD_METRIC_OUT}" >&2
  exit 1
fi
grep -q '"name":"ok_num","value":0.5' <<<"${BAD_METRIC_OUT}" || { echo "emit_metric dropped valid 0.5" >&2; exit 1; }

# Regression: DCGM_MODE=strict fails closed when dcgmi is missing.
STRICT_OUT=$(PATH="${MOCK_BIN}:/usr/bin:/bin" DCGM_MODE=strict "${ROOT_DIR}/bin/check_dcgm.sh" 2>/dev/null)
grep -q '"name":"dcgm_diag_pass","value":0' <<<"${STRICT_OUT}" || { echo "expected DCGM_MODE=strict without dcgmi to emit 0, got: ${STRICT_OUT}" >&2; exit 1; }

# Regression: read_rdma_port_health emits 0 (not 999999) when ACTIVE port has invalid rate.
BAD_SYSFS="${TMP_TEST}/bad_ib"
mkdir -p "${BAD_SYSFS}/mlx5_0/ports/1"
echo "4: ACTIVE" > "${BAD_SYSFS}/mlx5_0/ports/1/state"
echo "5: LinkUp" > "${BAD_SYSFS}/mlx5_0/ports/1/phys_state"
echo "Invalid" > "${BAD_SYSFS}/mlx5_0/ports/1/rate"
BAD_RATE=$(bash -c 'source "'"${ROOT_DIR}"'/bin/lib_metrics.sh"; read_rdma_port_health "'"${BAD_SYSFS}"'"')
[[ "${BAD_RATE}" == "1 0 mlx5_0" ]] || { echo "expected invalid rate -> 0, got: ${BAD_RATE}" >&2; exit 1; }
