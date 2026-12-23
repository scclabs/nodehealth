#!/usr/bin/env bash
# Reference NPD custom-plugin script for GPUZombieProcess=True (L1 soft watch).
# Detects uninterruptible-sleep (D-state) or zombie (Z-state) compute processes
# holding substantial GPU HBM memory that can cause immediate OOM / Device busy
# errors for newly scheduled workloads.
#
# Exit codes follow node-problem-detector custom-plugin-monitor conventions:
#   0 = OK (healthy -> NPD sets GPUZombieProcess=False)
#   1 = NonOK (unhealthy -> NPD sets GPUZombieProcess=True)
set -uo pipefail

MIN_MEM_MIB=512
PROC_ROOT="${GPU_ZOMBIE_PROC_ROOT:-/proc}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --min-mem-mib) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; MIN_MEM_MIB="$2"; shift 2 ;;
    --proc-root) [[ $# -ge 2 ]] || { printf 'Missing value for %s\n' "$1"; exit 1; }; PROC_ROOT="$2"; shift 2 ;;
    *) shift ;;
  esac
done

emit_fail() {
  printf '%s\n' "$*" | cut -c1-240
  exit 1
}

if ! command -v nvidia-smi >/dev/null 2>&1; then
  printf 'nvidia-smi unavailable; skipping zombie GPU check\n'
  exit 0
fi

OUT=$(nvidia-smi --query-compute-apps=pid,used_gpu_memory --format=csv,noheader,nounits 2>/dev/null || true)
if [[ -z "${OUT}" ]]; then
  printf 'No active GPU compute processes\n'
  exit 0
fi

ZOMBIES=()
while IFS=',' read -r pid mem; do
  pid=$(tr -d ' ' <<<"${pid}")
  mem=$(tr -d ' ' <<<"${mem}")
  [[ "${pid}" =~ ^[0-9]+$ ]] || continue
  [[ "${mem}" =~ ^[0-9]+$ ]] || mem=0
  if (( mem < MIN_MEM_MIB )); then
    continue
  fi
  stat_file="${PROC_ROOT}/${pid}/stat"
  if [[ ! -r "${stat_file}" ]]; then
    # Process disappeared from /proc while still pinned in NVRM/GPU memory.
    ZOMBIES+=("pid=${pid}:missing_proc(${mem}MiB)")
    continue
  fi
  # /proc/<pid>/stat format: "<pid> (<comm>) <state> ..."; split on the LAST ") " via $NF
  # so process names containing ") " do not corrupt state parsing.
  state=$(awk -F') ' '{print substr($NF, 1, 1)}' "${stat_file}" 2>/dev/null || true)
  if [[ "${state}" == "D" || "${state}" == "Z" ]]; then
    ZOMBIES+=("pid=${pid}:state=${state}(${mem}MiB)")
  fi
done <<<"${OUT}"

if (( ${#ZOMBIES[@]} > 0 )); then
  JOINED=$(IFS=';'; echo "${ZOMBIES[*]}")
  emit_fail "GPU zombie memory holders detected (${JOINED})"
fi

printf 'No zombie GPU memory holders detected (threshold=%sMiB)\n' "${MIN_MEM_MIB}"
exit 0
