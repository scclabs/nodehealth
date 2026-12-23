#!/usr/bin/env bash
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/lib_metrics.sh"

TARGET_DIR="${DIAG_STORAGE_PATH:-}"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dir) [[ $# -ge 2 ]] || { log_warn "Missing value for $1"; exit 1; }; TARGET_DIR="$2"; shift 2 ;;
    *) shift ;;
  esac
done

if [[ -z "${TARGET_DIR}" || ! -d "${TARGET_DIR}" || ! -w "${TARGET_DIR}" ]]; then
  log_warn "Storage test directory unavailable or unwritable: ${TARGET_DIR:-<empty>}"
  emit_metric "storage_seq_write_mbps" 0 "MB/s"
  emit_metric "storage_randread_p99_ms" 9999 "ms"
  exit 0
fi

FIO_BIN=$(find_tool fio || true)
if [[ -z "${FIO_BIN}" ]]; then
  log_warn "fio binary not found"
  emit_metric "storage_seq_write_mbps" 0 "MB/s"
  emit_metric "storage_randread_p99_ms" 9999 "ms"
  exit 0
fi

HOST_TAG=$(hostname 2>/dev/null | tr -cd 'a-zA-Z0-9._-' | cut -c1-32)
TEST_FILE=$(mktemp "${TARGET_DIR}/.nodehealth-fio-${HOST_TAG:-node}-XXXXXX")
cleanup() {
  rm -f "${TEST_FILE}" /tmp/fio_seqwrite.json /tmp/fio_seqwrite.err /tmp/fio_randread.json /tmp/fio_randread.err 2>/dev/null || true
}
trap cleanup EXIT

FIO_SIZE="${FIO_SIZE:-256M}"
FIO_DIRECT="${FIO_DIRECT:-1}"

SEQ_MBPS=0
if "${FIO_BIN}" --name=seqwrite --filename="${TEST_FILE}" --rw=write --bs=1M \
    --iodepth=16 --numjobs=1 --size="${FIO_SIZE}" --direct="${FIO_DIRECT}" \
    --end_fsync=1 --output-format=json >/tmp/fio_seqwrite.json 2>/tmp/fio_seqwrite.err; then
  # fio reports bw_bytes in bytes/sec; convert to MB/s (1e6 bytes/s).
  SEQ_MBPS=$(jq -r '[.jobs[].write.bw_bytes] | add // 0 | . / 1000000' /tmp/fio_seqwrite.json 2>/dev/null || echo 0)
else
  log_warn "fio seqwrite failed: $(tail -n 3 /tmp/fio_seqwrite.err 2>/dev/null)"
fi

P99_MS=9999
if [[ -f "${TEST_FILE}" ]] && "${FIO_BIN}" --name=randread --filename="${TEST_FILE}" --rw=randread --bs=4k \
    --iodepth=32 --numjobs=1 --runtime="${FIO_RANDREAD_RUNTIME:-10}" --time_based \
    --direct="${FIO_DIRECT}" --output-format=json >/tmp/fio_randread.json 2>/tmp/fio_randread.err; then
  P99_MS=$(jq -r '[.jobs[].read.clat_ns.percentile["99.000000"] // 9999000000] | max / 1000000' /tmp/fio_randread.json 2>/dev/null || echo 9999)
else
  log_warn "fio randread failed: $(tail -n 3 /tmp/fio_randread.err 2>/dev/null)"
fi

log_info "fio dir=${TARGET_DIR} seq_write=${SEQ_MBPS} MB/s randread_p99=${P99_MS} ms"
emit_metric "storage_seq_write_mbps"  "${SEQ_MBPS}" "MB/s"
emit_metric "storage_randread_p99_ms" "${P99_MS}"   "ms"
