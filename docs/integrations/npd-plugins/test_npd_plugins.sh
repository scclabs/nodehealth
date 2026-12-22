#!/usr/bin/env bash
# Offline contract tests for reference NPD custom plugins.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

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
    if [[ "${MOCK_NVLINK_DOWN:-false}" == "true" ]]; then
      printf 'GPU 0:\n\tLink 0: inactive\n'
    else
      printf 'GPU 0:\n\tLink 0: 25 GB/s\n'
    fi
    ;;
  *)
    if [[ "${MOCK_ECC_FAIL:-false}" == "true" ]]; then
      printf '0, 5, 5, 16, 16, 2, 0\n'
    elif [[ "${MOCK_PCIE_DEGRADED:-false}" == "true" ]]; then
      printf '0, 3, 5, 8, 16, 0, 0\n'
    else
      printf '0, 5, 5, 16, 16, 0, 0\n1, 5, 5, 16, 16, 0, 0\n'
    fi
    ;;
esac
EOF
chmod +x "${MOCK_BIN}/nvidia-smi"

OUT=$(PATH="${MOCK_BIN}:${PATH}" DCGM_PLUGIN_SKIP_DCGMI=true \
  "${ROOT_DIR}/check_dcgm_health.sh" --fail-on-nvlink --fail-on-ecc-remap --fail-on-pcie-degraded)
(( ${#OUT} <= 256 ))

if PATH="${MOCK_BIN}:${PATH}" DCGM_PLUGIN_SKIP_DCGMI=true MOCK_ECC_FAIL=true \
  "${ROOT_DIR}/check_dcgm_health.sh" --fail-on-ecc-remap >/dev/null; then
  echo "expected check_dcgm_health.sh to fail on ECC errors" >&2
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

# --- 2. check_rdma_degraded.sh ---
MOCK_IB="${TMP_DIR}/infiniband"
mkdir -p "${MOCK_IB}/mlx5_0/ports/1/counters"
echo "4: ACTIVE" > "${MOCK_IB}/mlx5_0/ports/1/state"
echo "5: LinkUp" > "${MOCK_IB}/mlx5_0/ports/1/phys_state"
echo "400 Gb/sec (4X NDR)" > "${MOCK_IB}/mlx5_0/ports/1/rate"
echo "0" > "${MOCK_IB}/mlx5_0/ports/1/counters/symbol_error"
echo "0" > "${MOCK_IB}/mlx5_0/ports/1/counters/port_rcv_errors"

OUT=$("${ROOT_DIR}/check_rdma_degraded.sh" --sysfs-root "${MOCK_IB}" --min-rate-gbps 200 --max-symbol-errors 100)
(( ${#OUT} <= 256 ))

echo "100 Gb/sec (2X EDR)" > "${MOCK_IB}/mlx5_0/ports/1/rate"
if "${ROOT_DIR}/check_rdma_degraded.sh" --sysfs-root "${MOCK_IB}" --min-rate-gbps 200 --max-symbol-errors 100 >/dev/null; then
  echo "expected check_rdma_degraded.sh to fail on degraded rate" >&2
  exit 1
fi
echo "400 Gb/sec (4X NDR)" > "${MOCK_IB}/mlx5_0/ports/1/rate"
echo "150" > "${MOCK_IB}/mlx5_0/ports/1/counters/symbol_error"
if "${ROOT_DIR}/check_rdma_degraded.sh" --sysfs-root "${MOCK_IB}" --min-rate-gbps 200 --max-symbol-errors 100 >/dev/null; then
  echo "expected check_rdma_degraded.sh to fail on surging symbol errors" >&2
  exit 1
fi

# --- 3. check_storage_mount.sh ---
MOCK_MNT="${TMP_DIR}/shared"
mkdir -p "${MOCK_MNT}"
MOCK_PROC_MOUNTS="${TMP_DIR}/proc_mounts"
printf 'storage:/export %s nfs4 rw 0 0\n' "${MOCK_MNT}" > "${MOCK_PROC_MOUNTS}"

OUT=$(STORAGE_PROC_MOUNTS="${MOCK_PROC_MOUNTS}" "${ROOT_DIR}/check_storage_mount.sh" "${MOCK_MNT}")
(( ${#OUT} <= 256 ))

if STORAGE_PROC_MOUNTS="${MOCK_PROC_MOUNTS}" "${ROOT_DIR}/check_storage_mount.sh" "${TMP_DIR}/unmounted" >/dev/null; then
  echo "expected check_storage_mount.sh to fail on unmounted path" >&2
  exit 1
fi

echo "All NPD custom plugin contract tests passed"
