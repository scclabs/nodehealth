#!/usr/bin/env bash
# Offline contract tests for reference NPD custom plugins.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

chmod +x "${ROOT_DIR}"/*.sh
bash -n "${ROOT_DIR}"/*.sh

MOCK_BIN="${TMP_DIR}/bin"
mkdir -p "${MOCK_BIN}"

# --- 1. check_dcgm_health.sh ---
cat > "${MOCK_BIN}/nvidia-smi" <<'EOF'
#!/usr/bin/env bash
case "${1:-}" in
  -L)
    printf 'GPU 0: NVIDIA H100 (UUID: GPU-0)\nGPU 1: NVIDIA H100 (UUID: GPU-1)\n'
    ;;
  nvlink)
    if [[ "${2:-}" == "-e" ]]; then
      printf 'GPU 0:\n\tLink 0: Replay Errors: %s\n\tLink 0: CRC Data Errors: 0\n' "${MOCK_NVLINK_ERR:-0}"
    elif [[ "${MOCK_NVLINK_DOWN:-false}" == "true" ]]; then
      printf 'GPU 0:\n\tLink 0: inactive\n'
    else
      printf 'GPU 0:\n\tLink 0: 25 GB/s\n'
    fi
    ;;
  *)
    if [[ "$*" == *"query-compute-apps"* ]]; then
      if [[ "${MOCK_ZOMBIE_PID:-}" != "" ]]; then
        printf '%s, 4096\n' "${MOCK_ZOMBIE_PID}"
      fi
    elif [[ "$*" == *"clocks.current.sm"* ]]; then
      if [[ "${MOCK_THROTTLE_THERMAL:-false}" == "true" ]]; then
        printf '0, 90, 1800, 1980, 88, Active, Not Active, Not Active\n'
      elif [[ "${MOCK_CLOCK_DROP_LOADED:-false}" == "true" ]]; then
        printf '0, 85, 1100, 1980, 70, Not Active, Not Active, Not Active\n'
      elif [[ "${MOCK_CLOCK_IDLE:-false}" == "true" ]]; then
        printf '0, 5, 210, 1980, 35, Not Active, Not Active, Not Active\n'
      else
        printf '0, 92, 1850, 1980, 72, Not Active, Not Active, Not Active\n1, 90, 1840, 1980, 71, Not Active, Not Active, Not Active\n'
      fi
    elif [[ "${MOCK_ECC_FAIL:-false}" == "true" ]]; then
      printf '0, 5, 5, 16, 16, 2, 0, 0\n'
    elif [[ "${MOCK_REMAP_PENDING:-false}" == "true" ]]; then
      printf '0, 5, 5, 16, 16, 0, 0, Yes\n'
    elif [[ "${MOCK_PCIE_DEGRADED:-false}" == "true" ]]; then
      printf '0, 3, 5, 8, 16, 0, 0, 0\n'
    else
      printf '0, 5, 5, 16, 16, 0, 0, 0\n1, 5, 5, 16, 16, 0, 0, 0\n'
    fi
    ;;
esac
EOF
chmod +x "${MOCK_BIN}/nvidia-smi"

cat > "${MOCK_BIN}/lspci" <<'EOF'
#!/usr/bin/env bash
if [[ "${MOCK_ACS_ENABLED:-false}" == "true" ]]; then
  printf '00:01.0 PCI bridge\n\tACSCtl:\t+SrcValid -TransBlk +ReqRedir -CmpltRedir\n'
else
  printf '00:01.0 PCI bridge\n\tACSCtl:\t-SrcValid -TransBlk -ReqRedir -CmpltRedir\n'
fi
EOF
chmod +x "${MOCK_BIN}/lspci"

OUT=$(PATH="${MOCK_BIN}:${PATH}" DCGM_PLUGIN_SKIP_DCGMI=true \
  "${ROOT_DIR}/check_dcgm_health.sh" --fail-on-nvlink --fail-on-ecc-remap --fail-on-remap-pending --fail-on-pcie-degraded --check-pcie-acs)
(( ${#OUT} <= 256 ))

if PATH="${MOCK_BIN}:${PATH}" DCGM_PLUGIN_SKIP_DCGMI=true MOCK_ECC_FAIL=true \
  "${ROOT_DIR}/check_dcgm_health.sh" --fail-on-ecc-remap >/dev/null; then
  echo "expected check_dcgm_health.sh to fail on ECC errors" >&2
  exit 1
fi
if PATH="${MOCK_BIN}:${PATH}" DCGM_PLUGIN_SKIP_DCGMI=true MOCK_REMAP_PENDING=true \
  "${ROOT_DIR}/check_dcgm_health.sh" --fail-on-remap-pending >/dev/null; then
  echo "expected check_dcgm_health.sh to fail on row remap pending" >&2
  exit 1
fi
if PATH="${MOCK_BIN}:${PATH}" DCGM_PLUGIN_SKIP_DCGMI=true MOCK_ACS_ENABLED=true \
  "${ROOT_DIR}/check_dcgm_health.sh" --check-pcie-acs >/dev/null; then
  echo "expected check_dcgm_health.sh to fail when PCIe ACS is enabled" >&2
  exit 1
fi
if PATH="${MOCK_BIN}:${PATH}" DCGM_PLUGIN_SKIP_DCGMI=true DCGM_FABRIC_MANAGER_CHECK_CMD="false" \
  "${ROOT_DIR}/check_dcgm_health.sh" --check-fabric-manager >/dev/null; then
  echo "expected check_dcgm_health.sh to fail when fabric manager is inactive" >&2
  exit 1
fi
if PATH="${MOCK_BIN}:${PATH}" DCGM_PLUGIN_SKIP_DCGMI=true MOCK_PCIE_DEGRADED=true \
  "${ROOT_DIR}/check_dcgm_health.sh" --fail-on-pcie-degraded >/dev/null; then
  echo "expected check_dcgm_health.sh to fail on PCIe degradation" >&2
  exit 1
fi
if PATH="${MOCK_BIN}:${PATH}" DCGM_PLUGIN_SKIP_DCGMI=true MOCK_NVLINK_DOWN=true \
  "${ROOT_DIR}/check_dcgm_health.sh" --fail-on-nvlink >/dev/null; then
  echo "expected check_dcgm_health.sh to fail on inactive NVLink" >&2
  exit 1
fi

# --- 1b. check_gpu_zombie.sh ---
MOCK_PROC="${TMP_DIR}/proc"
mkdir -p "${MOCK_PROC}/1001" "${MOCK_PROC}/1002"
printf '1001 (python3) R 1 1 1 0\n' > "${MOCK_PROC}/1001/stat"
printf '1002 (python3) D 1 1 1 0\n' > "${MOCK_PROC}/1002/stat"
OUT=$(PATH="${MOCK_BIN}:${PATH}" MOCK_ZOMBIE_PID=1001 "${ROOT_DIR}/check_gpu_zombie.sh" --proc-root "${MOCK_PROC}" --min-mem-mib 512)
(( ${#OUT} <= 256 ))
if PATH="${MOCK_BIN}:${PATH}" MOCK_ZOMBIE_PID=1002 "${ROOT_DIR}/check_gpu_zombie.sh" --proc-root "${MOCK_PROC}" --min-mem-mib 512 >/dev/null; then
  echo "expected check_gpu_zombie.sh to fail on D-state GPU memory holder" >&2
  exit 1
fi
if PATH="${MOCK_BIN}:${PATH}" MOCK_ZOMBIE_PID=9999 "${ROOT_DIR}/check_gpu_zombie.sh" --proc-root "${MOCK_PROC}" --min-mem-mib 512 >/dev/null; then
  echo "expected check_gpu_zombie.sh to fail on missing /proc GPU memory holder" >&2
  exit 1
fi

# --- 2. check_gpu_throttled.sh ---
NVL_STATE="${TMP_DIR}/gpu_nvlink.state"
# Healthy loaded GPUs pass.
OUT=$(PATH="${MOCK_BIN}:${PATH}" "${ROOT_DIR}/check_gpu_throttled.sh" --state-file "${NVL_STATE}")
(( ${#OUT} <= 256 ))

# Idle power-saving clocks must NOT false-positive.
PATH="${MOCK_BIN}:${PATH}" MOCK_CLOCK_IDLE=true \
  "${ROOT_DIR}/check_gpu_throttled.sh" --state-file "${NVL_STATE}" >/dev/null

# Active thermal slowdown fails.
if PATH="${MOCK_BIN}:${PATH}" MOCK_THROTTLE_THERMAL=true \
  "${ROOT_DIR}/check_gpu_throttled.sh" --state-file "${NVL_STATE}" >/dev/null; then
  echo "expected check_gpu_throttled.sh to fail on thermal slowdown" >&2
  exit 1
fi

# Loaded SM clock drop below ratio fails.
if PATH="${MOCK_BIN}:${PATH}" MOCK_CLOCK_DROP_LOADED=true \
  "${ROOT_DIR}/check_gpu_throttled.sh" --state-file "${NVL_STATE}" --min-sm-clock-ratio 0.75 >/dev/null; then
  echo "expected check_gpu_throttled.sh to fail on loaded SM clock drop" >&2
  exit 1
fi

# NVLink error surge above delta fails, while counter reset does not false-positive.
PATH="${MOCK_BIN}:${PATH}" MOCK_NVLINK_ERR=1000 "${ROOT_DIR}/check_gpu_throttled.sh" --state-file "${NVL_STATE}.nvl" --max-nvlink-err-delta 50 >/dev/null
PATH="${MOCK_BIN}:${PATH}" MOCK_NVLINK_ERR=1010 "${ROOT_DIR}/check_gpu_throttled.sh" --state-file "${NVL_STATE}.nvl" --max-nvlink-err-delta 50 >/dev/null
if PATH="${MOCK_BIN}:${PATH}" MOCK_NVLINK_ERR=1090 "${ROOT_DIR}/check_gpu_throttled.sh" --state-file "${NVL_STATE}.nvl" --max-nvlink-err-delta 50 >/dev/null; then
  echo "expected check_gpu_throttled.sh to fail on NVLink error delta > 50" >&2
  exit 1
fi
# Counter reset (1090 -> 0) resets baseline cleanly.
PATH="${MOCK_BIN}:${PATH}" MOCK_NVLINK_ERR=0 "${ROOT_DIR}/check_gpu_throttled.sh" --state-file "${NVL_STATE}.nvl" --max-nvlink-err-delta 50 >/dev/null

# --- 3. check_rdma_degraded.sh (delta mode + RoCE + legacy mode) ---
MOCK_IB="${TMP_DIR}/infiniband"
RDMA_STATE="${TMP_DIR}/rdma.state"
mkdir -p "${MOCK_IB}/mlx5_0/ports/1/counters" "${MOCK_IB}/mlx5_0/ports/1/hw_counters"
echo "4: ACTIVE" > "${MOCK_IB}/mlx5_0/ports/1/state"
echo "5: LinkUp" > "${MOCK_IB}/mlx5_0/ports/1/phys_state"
echo "400 Gb/sec (4X NDR)" > "${MOCK_IB}/mlx5_0/ports/1/rate"
echo "50000" > "${MOCK_IB}/mlx5_0/ports/1/counters/symbol_error"
echo "0" > "${MOCK_IB}/mlx5_0/ports/1/counters/port_rcv_errors"
echo "0" > "${MOCK_IB}/mlx5_0/ports/1/hw_counters/packet_seq_err"

# First delta run establishes baseline on a long-lived node (50000 historical errors) without false positive.
OUT=$("${ROOT_DIR}/check_rdma_degraded.sh" --sysfs-root "${MOCK_IB}" --state-file "${RDMA_STATE}" --min-rate-gbps 200 --max-error-delta 10)
(( ${#OUT} <= 256 ))
# Zero delta on second run stays healthy despite high cumulative counter.
"${ROOT_DIR}/check_rdma_degraded.sh" --sysfs-root "${MOCK_IB}" --state-file "${RDMA_STATE}" --min-rate-gbps 200 --max-error-delta 10 >/dev/null

# Surging link error delta fails.
echo "50025" > "${MOCK_IB}/mlx5_0/ports/1/counters/symbol_error"
if "${ROOT_DIR}/check_rdma_degraded.sh" --sysfs-root "${MOCK_IB}" --state-file "${RDMA_STATE}" --min-rate-gbps 200 --max-error-delta 10 >/dev/null; then
  echo "expected check_rdma_degraded.sh to fail on link error delta > 10" >&2
  exit 1
fi

# Surging RoCE packet_seq_err delta fails.
echo "80" > "${MOCK_IB}/mlx5_0/ports/1/hw_counters/packet_seq_err"
if "${ROOT_DIR}/check_rdma_degraded.sh" --sysfs-root "${MOCK_IB}" --state-file "${RDMA_STATE}" --min-rate-gbps 200 --max-error-delta 10 --max-roce-err-delta 50 >/dev/null; then
  echo "expected check_rdma_degraded.sh to fail on RoCE error delta > 50" >&2
  exit 1
fi

# Degraded link rate fails immediately.
echo "100 Gb/sec (2X EDR)" > "${MOCK_IB}/mlx5_0/ports/1/rate"
if "${ROOT_DIR}/check_rdma_degraded.sh" --sysfs-root "${MOCK_IB}" --state-file "${RDMA_STATE}" --min-rate-gbps 200 >/dev/null; then
  echo "expected check_rdma_degraded.sh to fail on degraded rate" >&2
  exit 1
fi

# Legacy absolute mode still works when --state-file "" is passed.
echo "400 Gb/sec (4X NDR)" > "${MOCK_IB}/mlx5_0/ports/1/rate"
if "${ROOT_DIR}/check_rdma_degraded.sh" --sysfs-root "${MOCK_IB}" --state-file "" --min-rate-gbps 200 --max-symbol-errors 100 >/dev/null; then
  echo "expected legacy check_rdma_degraded.sh to fail on cumulative errors > 100" >&2
  exit 1
fi

# --- 4. check_storage_mount.sh (liveness + latency probe) ---
MOCK_MNT="${TMP_DIR}/shared"
mkdir -p "${MOCK_MNT}"
MOCK_PROC_MOUNTS="${TMP_DIR}/proc_mounts"
printf 'storage:/export %s nfs4 rw 0 0\n' "${MOCK_MNT}" > "${MOCK_PROC_MOUNTS}"

OUT=$(STORAGE_PROC_MOUNTS="${MOCK_PROC_MOUNTS}" "${ROOT_DIR}/check_storage_mount.sh" "${MOCK_MNT}")
(( ${#OUT} <= 256 ))

OUT=$(STORAGE_PROC_MOUNTS="${MOCK_PROC_MOUNTS}" "${ROOT_DIR}/check_storage_mount.sh" --latency-probe --max-latency-ms 2000 "${MOCK_MNT}")
(( ${#OUT} <= 256 ))

if STORAGE_PROC_MOUNTS="${MOCK_PROC_MOUNTS}" MOCK_STORAGE_PROBE_DELAY_MS=120 \
  "${ROOT_DIR}/check_storage_mount.sh" --latency-probe --max-latency-ms 50 "${MOCK_MNT}" >/dev/null; then
  echo "expected check_storage_mount.sh --latency-probe to fail when latency exceeds threshold" >&2
  exit 1
fi

if STORAGE_PROC_MOUNTS="${MOCK_PROC_MOUNTS}" "${ROOT_DIR}/check_storage_mount.sh" "${TMP_DIR}/unmounted" >/dev/null; then
  echo "expected check_storage_mount.sh to fail on unmounted path" >&2
  exit 1
fi

echo "All NPD custom plugin contract tests passed"

# Regression: check_rdma_degraded.sh rejects non-numeric sysfs rate (awk string compare bug).
echo "Invalid" > "${MOCK_IB}/mlx5_0/ports/1/rate"
if "${ROOT_DIR}/check_rdma_degraded.sh" --sysfs-root "${MOCK_IB}" --state-file "" --min-rate-gbps 200 >/dev/null; then
  echo "expected check_rdma_degraded.sh to fail on non-numeric rate" >&2
  exit 1
fi

# Regression: check_gpu_zombie.sh parses <comm> containing ") " via $NF.
mkdir -p "${MOCK_PROC}/1003"
printf '1003 (my) app) D 1 1 1 0\n' > "${MOCK_PROC}/1003/stat"
if PATH="${MOCK_BIN}:${PATH}" MOCK_ZOMBIE_PID=1003 "${ROOT_DIR}/check_gpu_zombie.sh" --proc-root "${MOCK_PROC}" --min-mem-mib 512 >/dev/null; then
  echo "expected check_gpu_zombie.sh to detect D-state when comm contains ') '" >&2
  exit 1
fi

# Regression: check_dcgm_health.sh ignores idle PCIe Gen1 power-saving downclocking (util < 30).
cat > "${MOCK_BIN}/nvidia-smi-idle-gen1" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == "-L" ]]; then
  printf 'GPU 0: NVIDIA H100 (UUID: GPU-0)\n'
else
  printf '0, 1, 5, 16, 16, 0, 0, 5\n'
fi
EOF
chmod +x "${MOCK_BIN}/nvidia-smi-idle-gen1"
IDLE_BIN="${TMP_DIR}/idlebin"
mkdir -p "${IDLE_BIN}"
ln -sf "${MOCK_BIN}/nvidia-smi-idle-gen1" "${IDLE_BIN}/nvidia-smi"
PATH="${IDLE_BIN}:${PATH}" DCGM_PLUGIN_SKIP_DCGMI=true "${ROOT_DIR}/check_dcgm_health.sh" --fail-on-pcie-degraded >/dev/null
