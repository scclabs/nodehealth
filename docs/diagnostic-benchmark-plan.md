# GPU/RDMA 节点健康多维基准诊断落地执行方案

> **适用版本**：NodeHealth `v0.5.0+`（API `nodehealth.scclabs.dev/v1alpha1`）
> **架构定位**：在现有 `nccl-tests` 基础上，围绕 `DCGM`、`nvbandwidth`、多卡 `BF16/FP8 GEMM + SDC`、`perftest (GPUDirect RDMA)`、`nccl-tests` 扩展子项、`STREAM` 与 `fio` 构建分层、量化、零特权优先的 L3 主动健康诊断体系。
> **核心原则**：**零控制器侵入即可完成主体上线**（Phase 1–3 全部通过独立诊断镜像 + JSON Marker 协议 + `NodeHealthPolicy` 落地），严守最小权限沙箱、`QuarantineBudget` 熔断红线与 Shadow Mode 阈值标定流程，杜绝误杀健康节点。

---

## 1. 背景、盲区分析与总体架构

### 1.1 单一 `nccl-tests` 的健康覆盖盲区

| 故障类型 | 单机 `all_reduce_perf` 现状 | 本方案补齐手段 |
| --- | --- | --- |
| **算力降频 / 慢卡（Straggler）** | 计算负载极轻，无法拉满 TDP，难以暴露散热/供电降频 | 满载多卡 `BF16/FP8 GEMM` 压测，取最慢单卡算力 `gemm_min_tflops` 与卡间偏差 `gemm_skew_pct` |
| **静默数据损坏（SDC）** | 不校验矩阵乘数值正确性，无法捕获“无 Xid 但算错数”的坏卡 | 固定随机种子重复矩阵乘 + 确定性张量校验（`gemm_sdc_errors == 0`） |
| **HBM 退化 / PCIe 降速 / 单条 NVLink 降级** | `all_reduce` 走 NVLink 平均值，掩盖 PCIe 掉速（Gen5→Gen3/x8）与单条链路异常 | `nvbandwidth -j` 分项测 HBM、H2D/D2H PCIe、D2D P2P 矩阵并取全卡 `min` |
| **底层硬件暗伤（ECC/Row Remap/InfoROM/NVLink 误码）** | 无法感知硬件诊断寄存器与显存坏块 | `dcgmi diag -r 2`（巡检）/ `-r 3`（深检与验收） |
| **RDMA 网卡/光模块/GPUDirect 通路** | 单机 `nccl-tests` 默认走 NVLink/SHM，完全绕过 IB/RoCE HCA | `perftest`（`ib_write_bw`/`ib_write_lat --use_cuda`）+ 压测前后硬件误码/重传计数差值 + 强制走 HCA 的 `nccl-tests` |
| **MoE/EP 全互联尾部慢链路** | `all_reduce` 对局部点对点慢链路不敏感 | 补齐 `alltoall_perf` 集合通信基准 |
| **主机内存掉通道 / NUMA 异常 / 存储卡顿** | 完全未覆盖 | 上线/维修复检叠加 `STREAM`（按 NUMA 取 `min`）与 `fio`（顺序写带宽 + 随机读 P99 延迟） |

### 1.2 与 NodeHealth 控制器的集成架构

```mermaid
flowchart TB
    subgraph Triggers["触发源（L1 / L2 / 运维）"]
        T1["IdlePatrol CronJob<br/>action: Patrol, reason: IdlePatrol"]
        T2["训练/推理事件桥接或上报<br/>PreflightHardwareFault / SuspectedHardwareOrCommFault"]
        T3["通信故障上报<br/>PreflightCommFault / NCCLTimeout"]
        T4["上线/维修复检<br/>action: Verify, OnboardingVerify / PostRepairVerify"]
    end

    subgraph Controller["NodeHealth 控制器（现有能力，零代码改动）"]
        Router["NodeHealthPolicy 策略路由<br/>按 matchReasons 匹配 DiagnosticProfile"]
        Job["单节点独占 batch/v1 Job<br/>NodeAffinity 排队 + 最小权限沙箱"]
        Eval["diagnostic_eval.go<br/>解析 JSON Marker 并评估 metricRules"]
        Budget["QuarantineBudget 熔断校验<br/>失败升级 node-unhealthy / 通过清污点"]
    end

    subgraph DiagImage["独立诊断镜像 nodehealth-diag（本方案核心交付）"]
        Runner["diag-runner.sh<br/>Collect-All + 子项超时隔离 + Exit-0"]
        S1["Suite: idle-patrol (2-3 min)"]
        S2["Suite: gpu-deep-verify (5-8 min)"]
        S3["Suite: rdma-fabric-check (3-5 min)"]
        S4["Suite: onboarding-full-verify (12-20 min)"]
    end

    T1 & T2 & T3 & T4 --> Router --> Job --> Runner
    Runner --> S1 & S2 & S3 & S4
    S1 & S2 & S3 & S4 -->|"stdout 单行 JSON Marker"| Eval --> Budget
```

### 1.3 必须严格遵守的控制器硬契约

对照当前仓库实现，方案设计严格受以下硬边界约束：

1. **退出码与日志指标采集契约**（见 `internal/nodehealth/diagnostic_job.go`）：
   - 当 Job 退出码非 0（`JobFailed`）时，控制器直接判定 `DiagnosticFailed` 并**跳过 Pod 日志指标解析**（`NodeReport.status.metrics` 为空）。
   - **落地要求**：诊断编排器必须采用 **Collect-All, Emit-JSON, Exit-0** 策略——各子测试独立带 `timeout` 执行；子项失败时发射明确失败指标（如 `dcgm_diag_pass=0`、`rdma_min_bw_gbps=0`）并继续完成其余子项，最后 `exit 0` 交由控制器按 `metricRules` 精确判定并完整回写全部指标与失败明细；仅在环境致命损坏（无法拉起任何测试/参数非法）时 `exit 1`。
2. **指标数量与字段上限**（见 `internal/nodehealth/measure.go` 与 `api/v1alpha1/nodehealthpolicy_types.go`）：
   - 单次诊断日志最多保留最后 **`64`** 条 JSON Marker（`maxParsedMetrics = 64`）；
   - 单个 `DiagnosticProfile.metricRules` 最多 **`16`** 条（CRD `MaxItems=16`）；
   - 指标 `name` ≤ 64 字符、`unit` ≤ 32 字符、`value` 必须为有限十进制数（严禁 `NaN`/`Inf`），运算符仅支持 `gte` / `lte` / `eq`。
3. **无 Shell 直连模式**（见 `internal/nodehealth/diagnostic_job_builder.go`）：
   - `DiagnosticProfile` 同时配置 `command` 与 `args`（或 `command` 多元素）时，控制器直接执行而不包裹 `/bin/sh -c`，避免 Shell 注入风险。
4. **安全沙箱与资源天花板**（见 `cmd/config.go`、`charts/nodehealth/values.yaml`、`internal/nodehealth/policy_compile.go`）：
   - 诊断容器默认 `readOnlyRootFilesystem: true`、`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`，仅 `/tmp`（默认 `256Mi`）和可选 `/dev/shm` 可写；
   - **关键调优项**：控制器默认 `diagnosticCPULimit: "2"`、`diagnosticMemoryLimit: "2Gi"` 远不足以支撑 8 卡多进程压测（OpenMPI / PyTorch / nvbandwidth / STREAM 会 OOM 或严重 CPU 限流），部署前必须显式调高 Helm 默认限额与上限天花板。

---

## 2. 分层套件矩阵与标准化指标契约

### 2.1 四套标准化诊断套件（Suite）

| Suite / Profile 名 | 对应 Action 与 `matchReasons` | 目标耗时 | 包含子测试 | 规则数（≤16） | 资源与权限需求 |
| --- | --- | --- | --- | --- | --- |
| **`idle-patrol`** | `Patrol`: `IdlePatrol` | **2–3 min** | `dcgmi diag -r 2` + `nvbandwidth`(快速集) + 20s BF16 GEMM/SDC + `nccl all_reduce` + RDMA 端口/误码快照 | **9 条** | 8 GPU, 8 HCA, `8C/16Gi`, `shm 8Gi`, `allowIPCLock: true`, 低优先级 + `pendingTimeoutSeconds: 90` |
| **`gpu-deep-verify`**（默认） | `Report`/`Verify`: `PreflightHardwareFault`, `SuspectedHardwareOrCommFault`, `ScheduledVerify` | **5–8 min** | `dcgmi diag -r 3`(无 EUD) + `nvbandwidth`(全量含 P2P) + 60s 满载 BF16/FP8 GEMM+SDC+温控 + `nccl all_reduce` + `nccl alltoall` | **11 条** | 8 GPU, `16C/32Gi`, `shm 8Gi`, `tmp 1Gi` |
| **`rdma-fabric-check`** | `Report`/`Verify`: `PreflightCommFault`, `NCCLTimeout` | **3–5 min** | 压测前计数器快照 + 端口速率校验 + `perftest` (`ib_write_bw` & `ib_write_lat --use_cuda`) + 强制走 HCA 的 `nccl all_reduce` + 压测后误码/丢包增量 | **6 条** | 8 GPU, 8 HCA, `16C/32Gi`, `shm 8Gi`, `allowIPCLock: true`, `hostNetwork: true` |
| **`onboarding-full-verify`** | `Verify`/`Report`: `OnboardingVerify`, `PostRepairVerify`, `PreflightStorageFault` | **12–20 min** | `gpu-deep-verify` 全部 + `rdma-fabric-check` 关键项 + `STREAM`(按 NUMA 测) + `fio`(可选存储路径) | **14 条** | 8 GPU, 8 HCA, `32C/64Gi`, `shm 16Gi`, `tmp 2Gi`, `allowIPCLock: true`, `hostNetwork: true` |

### 2.2 统一 JSON Marker 指标契约与机型基线参考

> **聚合原则**：多卡/多端口/多 NUMA 指标**严禁只取平均值**，吞吐/算力一律取 `min`（暴露单卡/单口慢板），延迟/温度/偏差/错误数一律取 `max` 或 `sum`。
> **阈值说明**：下表数值为常见标称参考初始值，**正式上线前必须通过第 6 节的 Shadow Mode 基线采集流程按实际集群实测分布重新标定**。

| 指标名 (`name`) | 单位 (`unit`) | 比较符 | 采集来源与聚合口径 | 8×H100 SXM + 8×400Gb 参考阈值 | 8×A100 SXM + 8×200Gb 参考阈值 |
| --- | --- | --- | --- | --- | --- |
| `dcgm_diag_pass` | `bool` | `eq` | `dcgmi diag -r 2/3 -j` 全子项 Pass/Skip 则 `1`，任一 Fail 则 `0` | `1` | `1` |
| `hbm_min_bw_gbps` | `GB/s` | `gte` | `nvbandwidth -t device_local_copy` 全卡最小值 | `2600` | `1450` |
| `pcie_h2d_min_bw_gbps` | `GB/s` | `gte` | `nvbandwidth -t host_to_device_memcpy_ce` 全卡最小值 | `45` (Gen5 x16) | `22` (Gen4 x16) |
| `pcie_d2h_min_bw_gbps` | `GB/s` | `gte` | `nvbandwidth -t device_to_host_memcpy_ce` 全卡最小值 | `45` (Gen5 x16) | `22` (Gen4 x16) |
| `p2p_min_bw_gbps` | `GB/s` | `gte` | `nvbandwidth -t device_to_device_memcpy_read_ce` 非对角矩阵最小值 | `340` (NVLink4) | `220` (NVLink3) |
| `gemm_min_tflops` | `TFLOPS` | `gte` | 8 卡并发 BF16 GEMM 稳态阶段最慢单卡算力 | `650` | `240` |
| `gemm_skew_pct` | `pct` | `lte` | `(max_tflops - min_tflops) / max_tflops * 100` | `8` | `8` |
| `gemm_sdc_errors` | `count` | `eq` | 确定性种子重复矩阵乘输出不一致次数总和 | `0` | `0` |
| `gpu_max_temp_c` | `C` | `lte` | 满载 GEMM 期间 NVML 采样的全卡最高温度 | `83` | `82` |
| `gpu_thermal_throttle_count` | `count` | `eq` | 满载期间触发硬件温控降频（`hw_thermal_slowdown`）的 GPU 数 | `0` | `0` |
| `nccl_allreduce_busbw_gbps` | `GB/s` | `gte` | `all_reduce_perf -b 8M -e 512M -f 2 -g 8` 最大/平均 busbw | `330` | `200` |
| `nccl_alltoall_busbw_gbps` | `GB/s` | `gte` | `alltoall_perf -b 8M -e 256M -f 2 -g 8` 峰值 busbw | `300` | `180` |
| `nccl_rdma_loopback_busbw_gbps` | `GB/s` | `gte` | `NCCL_P2P_DISABLE=1 NCCL_SHM_DISABLE=1 all_reduce_perf` | `160` | `85` |
| `rdma_active_ports` | `count` | `gte` | `ibstat` 处于 `Active` 且 `LinkUp` 的端口数 | `8` | `8` |
| `rdma_min_rate_gbps` | `Gbps` | `gte` | 所有 Active 端口协商速率最小值 | `400` | `200` |
| `rdma_min_bw_gbps` | `Gbps` | `gte` | `ib_write_bw --use_cuda` 全部待测 HCA 最小值（换算 Gbps） | `340` | `170` |
| `rdma_max_lat_us` | `us` | `lte` | `ib_write_lat --use_cuda` 全部待测 HCA 平均/P99 延迟最大值 | `6.0` | `8.0` |
| `rdma_err_delta` | `count` | `lte` | 压测前后 `symbol_error + rcv_errors + xmit_discards + link_downed + roce_retrans` 增量总和 | `0` | `0` |
| `host_mem_bw_gbps` | `GB/s` | `gte` | `STREAM Triad` 按 NUMA 节点分别测试取最小值 | `160` | `110` |
| `storage_seq_write_mbps` | `MB/s` | `gte` | `fio` 顺序写带宽（仅当目标挂载目录存在且可写时） | 按存储机型标定 | 按存储机型标定 |
| `storage_randread_p99_ms` | `ms` | `lte` | `fio` 4K 随机读 P99 延迟（仅当目标挂载目录存在且可写时） | 按存储机型标定 | 按存储机型标定 |

---

## 3. 诊断镜像工程蓝图（`images/nodehealth-diag`）

建议在独立镜像仓或本仓库的 `images/nodehealth-diag/`（保持与 Go 模块解耦）维护诊断镜像构建工程：

```text
images/nodehealth-diag/
├── Dockerfile
├── Makefile
└── bin/
    ├── diag-runner.sh            # 统一入口（无 Shell 直连，按 --suite 分发）
    ├── lib_metrics.sh            # JSON Marker 发射器、有限浮点校验、超时封装
    ├── check_dcgm.sh             # dcgmi diag -r 2/3（支持宿主机 hostengine 或嵌入式）
    ├── check_nvbandwidth.sh      # nvbandwidth -j 解析与 HBM/PCIe/P2P 最小值提取
    ├── check_gemm_sdc.py         # 多卡并发 BF16/FP8 GEMM + 卡间偏差 + SDC + NVML 温控监控
    ├── check_nccl.sh             # all_reduce / alltoall / RDMA loopback 封装
    ├── check_rdma_perftest.sh    # ibstat + 计数器前后差值 + ib_write_bw/lat (--use_cuda)
    ├── check_host_stream.sh      # STREAM 按 NUMA 逐节点测取最小值
    └── check_storage_fio.sh      # fio 顺序写 + 4K 随机读 P99（可选路径）
```

### 3.1 多阶段 `Dockerfile`（关键避坑：原生 CUDA C++ GEMM+SDC 与源码编译 `perftest --enable-cuda`）

> **实战避坑**：
> 1. Ubuntu/Debian 官方源里的 `perftest` 包**默认未编译 CUDA 支持**，必须在 builder 阶段结合 `LDFLAGS="-L/usr/local/cuda/lib64/stubs"` 从源码开启 `CUDA_H_PATH` 编译；
> 2. 相比拉取 ~4GB PyTorch Wheel，本仓库落地实现（见 `images/nodehealth-diag/src/gemm_sdc_bench.cu`）改用 **原生 CUDA C++（`cublasGemmEx` + 原地 bit-exact 比对 kernel + NVML C API）**，二进制体积 `<1MB`、零 Python 启动开销、支持 `sm_80;89;90;120` 并内置 `--inject-sdc` 故障注入开关；
> 3. 所有运行时缓存（`CUDA_CACHE_PATH`、`TMPDIR`、`OMPI_MCA_orte_tmpdir_base`）强制重定向至 `/tmp`，100% 兼容 `readOnlyRootFilesystem: true`。
>
> 完整可构建代码与脚本测试见 `images/nodehealth-diag/`（含 `Dockerfile`、`src/gemm_sdc_bench.cu`、`bin/*.sh` 与离线契约测试 `test_scripts.sh`）。

```dockerfile
# syntax=docker/dockerfile:1.7
ARG CUDA_IMAGE=nvcr.io/nvidia/cuda:12.6.3-devel-ubuntu22.04
ARG RUNTIME_IMAGE=nvcr.io/nvidia/cuda:12.6.3-runtime-ubuntu22.04

# ---------- Stage 1: 编译 nccl-tests / nvbandwidth / perftest(CUDA) / STREAM ----------
FROM ${CUDA_IMAGE} AS builder
ARG DEBIAN_FRONTEND=noninteractive
ARG NCCL_TESTS_REF=v2.13.11
ARG NVBANDWIDTH_REF=v0.7
ARG PERFTEST_REF=24.10.0-0.51

RUN apt-get update && apt-get install -y --no-install-recommends \
    git cmake ninja-build build-essential autoconf automake libtool pkg-config \
    libopenmpi-dev openmpi-bin libnccl2 libnccl-dev \
    libibverbs-dev librdmacm-dev libibumad-dev libpci-dev libboost-program-options-dev \
    ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# 1. nccl-tests (含 all_reduce_perf / alltoall_perf / sendrecv_perf)
RUN git clone --depth 1 --branch ${NCCL_TESTS_REF} https://github.com/NVIDIA/nccl-tests.git \
    && make -C nccl-tests -j"$(nproc)" MPI=1 MPI_HOME=/usr/lib/x86_64-linux-gnu/openmpi CUDA_HOME=/usr/local/cuda \
    && mkdir -p /out/bin \
    && cp nccl-tests/build/all_reduce_perf nccl-tests/build/alltoall_perf nccl-tests/build/sendrecv_perf /out/bin/

# 2. nvbandwidth
RUN git clone --depth 1 --branch ${NVBANDWIDTH_REF} https://github.com/NVIDIA/nvbandwidth.git \
    && cmake -S nvbandwidth -B nvbandwidth/build -G Ninja \
       -DCMAKE_BUILD_TYPE=Release \
       -DCMAKE_CUDA_ARCHITECTURES="80;89;90" \
    && cmake --build nvbandwidth/build -j"$(nproc)" \
    && cp nvbandwidth/build/nvbandwidth /out/bin/

# 3. perftest（显式开启 CUDA GPUDirect RDMA 支持）
RUN git clone --depth 1 --branch ${PERFTEST_REF} https://github.com/linux-rdma/perftest.git \
    && cd perftest && ./autogen.sh \
    && ./configure --prefix=/out CUDA_H_PATH=/usr/local/cuda/include/cuda.h \
    && make -j"$(nproc)" && make install

# 4. STREAM（100M 元素，远超 L3 Cache，开启 OpenMP）
RUN curl -fsSL https://www.cs.virginia.edu/stream/FTP/Code/stream.c -o stream.c \
    && gcc -O3 -fopenmp -mcmodel=large -DSTREAM_ARRAY_SIZE=100000000 -DNTIMES=10 stream.c -o /out/bin/stream_omp

# ---------- Stage 2: 精简生产运行时镜像 ----------
FROM ${RUNTIME_IMAGE}
ARG DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 python3-pip jq bc numactl fio ethtool pciutils iproute2 \
    openmpi-bin libopenmpi3 libnccl2 \
    ibverbs-utils infiniband-diags rdma-core libibverbs1 librdmacm1 libibumad3 libpci3 \
    datacenter-gpu-manager \
    && rm -rf /var/lib/apt/lists/*

# 安装最小化 PyTorch（CUDA 12.6）与 pynvml，仅用于多卡 GEMM + SDC + 温度/降频采集
RUN pip3 install --no-cache-dir \
    --index-url https://download.pytorch.org/whl/cu126 \
    torch==2.6.0 \
    && pip3 install --no-cache-dir nvidia-ml-py==12.570.86

COPY --from=builder /out/bin/ /opt/diag/tools/
COPY bin/ /opt/diag/bin/
RUN chmod 0755 /opt/diag/bin/* /opt/diag/tools/*

# 适配 readOnlyRootFilesystem: true，所有缓存与临时目录强制指向 /tmp
ENV PATH="/opt/diag/bin:/opt/diag/tools:${PATH}" \
    TMPDIR="/tmp" \
    CUDA_CACHE_PATH="/tmp/.nv/ComputeCache" \
    TORCH_HOME="/tmp/.torch" \
    PYTHONPYCACHEPREFIX="/tmp/.pycache" \
    OMPI_MCA_orte_tmpdir_base="/tmp/ompi" \
    OMPI_ALLOW_RUN_AS_ROOT=1 \
    OMPI_ALLOW_RUN_AS_ROOT_CONFIRM=1

WORKDIR /tmp
ENTRYPOINT ["/opt/diag/bin/diag-runner.sh"]
```

---

### 3.2 核心脚本实现规范

#### (1) 统一指标发射库 `bin/lib_metrics.sh`

```bash
#!/usr/bin/env bash
set -uo pipefail

log_info() {
  printf '[%s] [INFO] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

log_warn() {
  printf '[%s] [WARN] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

# 严格按 nodehealth measure.go 规范输出单行 JSON Marker，拒绝 NaN/Inf/空值
emit_metric() {
  local name="$1"
  local value="$2"
  local unit="${3:-}"
  if ! awk -v v="$value" 'BEGIN {
    if (v ~ /^-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?$/) exit 0;
    exit 1;
  }'; then
    log_warn "Skip invalid numeric metric name=${name} raw_value=${value}"
    return 0
  fi
  jq -cn --arg name "$name" --argjson val "$value" --arg unit "$unit" \
    '{metric:{name:$name,value:$val,unit:$unit}}'
}

# 带超时执行子步骤，永不中止主流程（落实 Collect-All, Exit-0 契约）
run_step() {
  local step_name="$1"
  local step_timeout="$2"
  shift 2
  log_info "Starting step=${step_name} timeout=${step_timeout}s"
  if timeout --kill-after=15s "${step_timeout}s" "$@"; then
    log_info "Completed step=${step_name}"
  else
    local rc=$?
    log_warn "Step failed step=${step_name} exit_code=${rc} (continuing remaining checks)"
  fi
}
```

#### (2) 统一入口 `bin/diag-runner.sh`

```bash
#!/usr/bin/env bash
set -uo pipefail
source /opt/diag/bin/lib_metrics.sh

SUITE="${DIAG_SUITE:-gpu-deep-verify}"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --suite) SUITE="$2"; shift 2 ;;
    *) log_warn "Unknown arg: $1"; shift ;;
  esac
done

mkdir -p /tmp/.nv/ComputeCache /tmp/.torch /tmp/.pycache /tmp/ompi 2>/dev/null || true

# 基础环境探活：若连 GPU 驱动都不可用，直接 fail-fast（exit 1）
if ! nvidia-smi -L >/dev/null 2>&1; then
  log_warn "nvidia-smi failed; GPU runtime unavailable"
  exit 1
fi

GPU_COUNT="${DIAG_GPU_COUNT:-$(nvidia-smi -L | wc -l | tr -d ' ')}"
export DIAG_GPU_COUNT="${GPU_COUNT}"
log_info "NodeHealth diagnostic suite=${SUITE} gpus=${GPU_COUNT}"

case "${SUITE}" in
  idle-patrol)
    run_step "dcgm-r2"       75  /opt/diag/bin/check_dcgm.sh --level 2
    run_step "nvbandwidth"   35  /opt/diag/bin/check_nvbandwidth.sh --mode quick
    run_step "gemm-sdc"      35  python3 /opt/diag/bin/check_gemm_sdc.py --duration 20 --dtype bf16
    run_step "nccl-ar"       40  /opt/diag/bin/check_nccl.sh --mode allreduce
    run_step "rdma-snapshot" 15  /opt/diag/bin/check_rdma_perftest.sh --mode snapshot
    ;;
  gpu-deep-verify)
    run_step "dcgm-r3"       240 /opt/diag/bin/check_dcgm.sh --level 3
    run_step "nvbandwidth"   60  /opt/diag/bin/check_nvbandwidth.sh --mode full
    run_step "gemm-sdc"      90  python3 /opt/diag/bin/check_gemm_sdc.py --duration 60 --dtype bf16
    run_step "nccl-full"     90  /opt/diag/bin/check_nccl.sh --mode deep
    ;;
  rdma-fabric-check)
    run_step "rdma-perftest" 150 /opt/diag/bin/check_rdma_perftest.sh --mode "${RDMA_TEST_MODE:-loopback}"
    run_step "nccl-rdma"     75  /opt/diag/bin/check_nccl.sh --mode rdma-loopback
    ;;
  onboarding-full-verify)
    run_step "dcgm-r3"       300 /opt/diag/bin/check_dcgm.sh --level 3
    run_step "nvbandwidth"   75  /opt/diag/bin/check_nvbandwidth.sh --mode full
    run_step "gemm-sdc"      120 python3 /opt/diag/bin/check_gemm_sdc.py --duration 90 --dtype bf16
    run_step "nccl-full"     100 /opt/diag/bin/check_nccl.sh --mode deep
    run_step "rdma-perftest" 180 /opt/diag/bin/check_rdma_perftest.sh --mode "${RDMA_TEST_MODE:-loopback}"
    run_step "host-stream"   60  /opt/diag/bin/check_host_stream.sh
    if [[ -n "${DIAG_STORAGE_PATH:-}" && -w "${DIAG_STORAGE_PATH}" ]]; then
      run_step "storage-fio" 90  /opt/diag/bin/check_storage_fio.sh --dir "${DIAG_STORAGE_PATH}"
    fi
    ;;
  *)
    log_warn "Unsupported suite=${SUITE}"
    exit 1
    ;;
esac

# 始终 exit 0，由 NodeHealth 控制器基于全部已发射 JSON Marker 与 metricRules 做最终裁决
exit 0
```

#### (3) 多卡并发 GEMM 算力 + 卡间偏差 + SDC + 温控降频 `bin/check_gemm_sdc.py`

> 采用多进程（每张 GPU 一个独立进程，规避 GIL 与单进程 CUDA Stream 排队干扰），用固定随机种子生成确定性矩阵并持续运行指定秒数：既拉满 8 卡 TDP 暴露散热/电源问题，又将每轮输出矩阵与第 1 轮黄金参考（Golden Reference）做逐元素精确比对，**0 容忍捕获静默数据损坏（SDC）**。

```python
#!/usr/bin/env python3
import argparse
import json
import math
import multiprocessing as mp
import time
import pynvml
import torch


def emit(name: str, value: float, unit: str = "") -> None:
    if not math.isfinite(value):
        return
    print(json.dumps({"metric": {"name": name, "value": round(value, 3), "unit": unit}}), flush=True)


def worker(gpu_id: int, duration: int, size: int, dtype_name: str, barrier, out_q) -> None:
    torch.cuda.set_device(gpu_id)
    dtype = torch.bfloat16 if dtype_name == "bf16" else torch.float16
    gen = torch.Generator(device=f"cuda:{gpu_id}").manual_seed(20260101 + gpu_id)
    a = torch.randn((size, size), device=f"cuda:{gpu_id}", dtype=dtype, generator=gen)
    b = torch.randn((size, size), device=f"cuda:{gpu_id}", dtype=dtype, generator=gen)

    # 预热 + 生成 Golden 参考指纹（在同卡确定性算法下，相同输入必须得到完全一致的有限输出）
    torch.backends.cuda.matmul.allow_tf32 = False
    golden = torch.matmul(a, b)
    torch.cuda.synchronize(gpu_id)
    golden_finite = bool(torch.isfinite(golden).all().item())
    golden_sum = golden.float().sum().item()

    barrier.wait()  # 8 卡同时发力，最大化瞬时整机功耗以暴露散热与供电异常
    start = time.perf_counter()
    iters = 0
    sdc_errors = 0 if golden_finite else 1
    while True:
        c = torch.matmul(a, b)
        iters += 1
        # 每 10 轮做一次确定性 SDC 校验（轻量但覆盖全矩阵）
        if iters % 10 == 0:
            if not torch.equal(c, golden) or c.float().sum().item() != golden_sum:
                sdc_errors += 1
        torch.cuda.synchronize(gpu_id)
        if time.perf_counter() - start >= duration:
            break

    elapsed = time.perf_counter() - start
    flops = 2.0 * (size ** 3) * iters
    tflops = flops / elapsed / 1e12
    out_q.put((gpu_id, tflops, sdc_errors))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=int, default=30)
    ap.add_argument("--size", type=int, default=8192)
    ap.add_argument("--dtype", choices=["bf16", "fp16"], default="bf16")
    args = ap.parse_args()

    ngpu = torch.cuda.device_count()
    if ngpu <= 0:
        emit("gemm_min_tflops", 0.0, "TFLOPS")
        emit("gemm_sdc_errors", 1, "count")
        return

    pynvml.nvmlInit()
    handles = [pynvml.nvmlDeviceGetHandleByIndex(i) for i in range(ngpu)]
    ctx = mp.get_context("spawn")
    barrier = ctx.Barrier(ngpu)
    out_q = ctx.Queue()
    procs = [
        ctx.Process(target=worker, args=(i, args.duration, args.size, args.dtype, barrier, out_q))
        for i in range(ngpu)
    ]
    for p in procs:
        p.start()

    max_temp = 0.0
    throttled_gpus = set()
    thermal_mask = (
        pynvml.nvmlClocksThrottleReasonHwThermalSlowdown
        | pynvml.nvmlClocksThrottleReasonSwThermalSlowdown
        | pynvml.nvmlClocksThrottleReasonHwPowerBrakeSlowdown
    )
    while any(p.is_alive() for p in procs):
        for idx, h in enumerate(handles):
            t = pynvml.nvmlDeviceGetTemperature(h, pynvml.NVML_TEMPERATURE_GPU)
            if t > max_temp:
                max_temp = float(t)
            reasons = pynvml.nvmlDeviceGetCurrentClocksThrottleReasons(h)
            if reasons & thermal_mask:
                throttled_gpus.add(idx)
        time.sleep(1.0)

    for p in procs:
        p.join()
    pynvml.nvmlShutdown()

    results = []
    while not out_q.empty():
        results.append(out_q.get())

    if len(results) != ngpu:
        emit("gemm_min_tflops", 0.0, "TFLOPS")
        emit("gemm_skew_pct", 100.0, "pct")
        emit("gemm_sdc_errors", 1, "count")
        return

    tflops_list = [r[1] for r in results]
    total_sdc = sum(r[2] for r in results)
    min_tf, max_tf = min(tflops_list), max(tflops_list)
    skew_pct = ((max_tf - min_tf) / max_tf * 100.0) if max_tf > 0 else 100.0

    emit("gemm_min_tflops", min_tf, "TFLOPS")
    emit("gemm_skew_pct", skew_pct, "pct")
    emit("gemm_sdc_errors", total_sdc, "count")
    emit("gpu_max_temp_c", max_temp, "C")
    emit("gpu_thermal_throttle_count", len(throttled_gpus), "count")


if __name__ == "__main__":
    main()
```

#### (4) `nvbandwidth` 封装 `bin/check_nvbandwidth.sh`

```bash
#!/usr/bin/env bash
set -uo pipefail
source /opt/diag/bin/lib_metrics.sh

MODE="quick"
[[ "${1:-}" == "--mode" ]] && MODE="${2:-quick}"

OUT="/tmp/nvbandwidth.json"
TESTS=(device_local_copy host_to_device_memcpy_ce device_to_host_memcpy_ce)
if [[ "${MODE}" == "full" ]]; then
  TESTS+=(device_to_device_memcpy_read_ce)
fi

if ! nvbandwidth -j -t "${TESTS[@]}" > "${OUT}" 2>/tmp/nvbandwidth.err; then
  log_warn "nvbandwidth failed: $(tail -n 5 /tmp/nvbandwidth.err)"
  emit_metric "hbm_min_bw_gbps" 0 "GB/s"
  emit_metric "pcie_h2d_min_bw_gbps" 0 "GB/s"
  emit_metric "pcie_d2h_min_bw_gbps" 0 "GB/s"
  [[ "${MODE}" == "full" ]] && emit_metric "p2p_min_bw_gbps" 0 "GB/s"
  exit 0
fi

# 从 JSON 中提取各用例全卡/非对角矩阵的最小实测值（兼容 nvbandwidth v0.7 顶层包装）
extract_min() {
  local test_name="$1"
  jq -r --arg t "$test_name" '
    (.nvbandwidth.testcases // .testcases // [])[]
    | select(.name == $t and (.status // "Passed") == "Passed")
    | ([.bandwidth_matrix[][] | (tonumber? // 0) | select(. > 0)] | min) // 0
  ' "${OUT}" 2>/dev/null | head -n 1 || echo "0"
}

emit_metric "hbm_min_bw_gbps"      "$(extract_min device_local_copy)"         "GB/s"
emit_metric "pcie_h2d_min_bw_gbps" "$(extract_min host_to_device_memcpy_ce)"  "GB/s"
emit_metric "pcie_d2h_min_bw_gbps" "$(extract_min device_to_host_memcpy_ce)"  "GB/s"
if [[ "${MODE}" == "full" ]]; then
  emit_metric "p2p_min_bw_gbps" "$(extract_min device_to_device_memcpy_read_ce)" "GB/s"
fi
```

#### (5) `dcgmi diag` 封装 `bin/check_dcgm.sh`

> **非特权沙箱适配**：支持两种模式——① 优先连接宿主机/集群已部署的 `nv-hostengine`（通过 `DCGM_REMOTE_HOSTENGINE_INFO`，例如 `127.0.0.1:5555` 配合 `hostNetwork` 或 Node 本地 Service）；② 若未配置远程地址，则在容器内拉起本地 `nv-hostengine -n`（监听 `/tmp` Socket/本地端口），且 `-r 3` 默认排除需内核特权的 `eud` 子项（`--parameters` / `-r "memory,diagnostic,targeted_stress,targeted_power,pcie,nvbandwidth"`）。

```bash
#!/usr/bin/env bash
set -uo pipefail
source /opt/diag/bin/lib_metrics.sh

LEVEL="2"
[[ "${1:-}" == "--level" ]] && LEVEL="${2:-2}"

HOST_ARGS=()
LOCAL_PID=""
if [[ -n "${DCGM_REMOTE_HOSTENGINE_INFO:-}" ]]; then
  HOST_ARGS=(--host "${DCGM_REMOTE_HOSTENGINE_INFO}")
else
  nv-hostengine --port 5556 --home-dir /tmp/dcgm >/tmp/dcgm-hostengine.log 2>&1 &
  LOCAL_PID=$!
  trap '[[ -n "${LOCAL_PID}" ]] && kill "${LOCAL_PID}" 2>/dev/null || true' EXIT
  sleep 2
  HOST_ARGS=(--host "127.0.0.1:5556")
fi

# Level 3 在非特权沙箱中显式指定非 EUD 深度子项，避免权限不足导致误报
DIAG_SPEC="${LEVEL}"
if [[ "${LEVEL}" == "3" && "${DCGM_ENABLE_EUD:-false}" != "true" ]]; then
  DIAG_SPEC="software,memory,pcie,diagnostic,targeted_stress,targeted_power"
fi

OUT="/tmp/dcgm_diag.json"
if dcgmi diag "${HOST_ARGS[@]}" -r "${DIAG_SPEC}" -j > "${OUT}" 2>/tmp/dcgm_diag.err; then
  FAILED_CNT=$(jq '[.. | objects | select(has("status")) | .status | select(. == "Fail")] | length' "${OUT}" 2>/dev/null || echo "1")
  if [[ "${FAILED_CNT}" == "0" ]]; then
    emit_metric "dcgm_diag_pass" 1 "bool"
  else
    log_warn "DCGM reported ${FAILED_CNT} failed checks"
    emit_metric "dcgm_diag_pass" 0 "bool"
  fi
else
  log_warn "dcgmi diag exited non-zero: $(tail -n 5 /tmp/dcgm_diag.err)"
  emit_metric "dcgm_diag_pass" 0 "bool"
fi
```

#### (6) RDMA 端口状态 + 误码增量 + `perftest`（GPUDirect RDMA）`bin/check_rdma_perftest.sh`

支持三种运行模式（通过环境变量 `RDMA_TEST_MODE` 切换）：
- **`snapshot`**（用于 `idle-patrol`）：零流量快速校验所有 HCA Active 端口数与最低协商速率；
- **`loopback`**（默认，单节点 Job 开箱即用）：将本机 8 块 HCA 两两配对（如 `mlx5_0 <-> mlx5_1`、`mlx5_2 <-> mlx5_3` 等，分别绑定对应亲和 GPU），在单 Pod 内启 Server+Client 跑 `ib_write_bw --use_cuda` 和 `ib_write_lat --use_cuda`，流量经 HCA→光模块→ToR 交换机折返；
- **`responder`**（跨节点真实 Fabric 压测）：连接同 Rail/Pod 拓扑域常驻的轻量 Responder 锚点服务（`RDMA_RESPONDER_HOST`），验证跨机架/Leaf-Spine 路径。

```bash
#!/usr/bin/env bash
set -uo pipefail
source /opt/diag/bin/lib_metrics.sh

MODE="snapshot"
[[ "${1:-}" == "--mode" ]] && MODE="${2:-snapshot}"

# 1. 解析 ibstat 活跃端口数与最低协商速率（Gbps）
read_port_health() {
  local active=0 min_rate=999999 cur_state="" cur_phys="" cur_rate=0
  while IFS= read -r line; do
    case "$line" in
      *"State:"*)          cur_state=$(awk -F': ' '{print $2}' <<<"$line") ;;
      *"Physical state:"*) cur_phys=$(awk -F': ' '{print $2}' <<<"$line") ;;
      *"Rate:"*)
        cur_rate=$(awk '{print $2}' <<<"$line")
        if [[ "${cur_state}" == "Active" && "${cur_phys}" == "LinkUp" ]]; then
          active=$((active + 1))
          (( cur_rate < min_rate )) && min_rate="${cur_rate}"
        fi
        ;;
    esac
  done < <(ibstat 2>/dev/null)
  (( active == 0 )) && min_rate=0
  printf '%s %s\n' "${active}" "${min_rate}"
}

# 2. 汇总所有 HCA sysfs 误码/丢包计数器（兼容 IB 与 RoCEv2，无特权只读）
sum_rdma_errors() {
  local total=0 f val
  for f in /sys/class/infiniband/*/ports/*/counters/{symbol_error,port_rcv_errors,port_xmit_discards,link_downed,VL15_dropped} \
           /sys/class/infiniband/*/ports/*/hw_counters/{out_of_sequence,packet_seq_err,rnr_nak_retry_err,np_cnp_sent}; do
    [[ -r "$f" ]] || continue
    val=$(cat "$f" 2>/dev/null || echo 0)
    [[ "$val" =~ ^[0-9]+$ ]] && total=$((total + val))
  done
  printf '%s\n' "${total}"
}

read -r ACTIVE_PORTS MIN_RATE < <(read_port_health)
emit_metric "rdma_active_ports"  "${ACTIVE_PORTS}" "count"
emit_metric "rdma_min_rate_gbps" "${MIN_RATE}"     "Gbps"

if [[ "${MODE}" == "snapshot" ]]; then
  exit 0
fi

ERR_BEFORE=$(sum_rdma_errors)

# 读取待测 HCA 列表（默认过滤出全部 Active 的 mlx5_* HCA；若 HCA 与 GPU 亲和顺序非 1:1，可通过 RDMA_HCAS 按 GPU0..7 顺序显式排列）
IFS=',' read -r -a HCAS <<< "${RDMA_HCAS:-$(ibstat -l | tr '\n' ',' | sed 's/,$//')}"
GID_ARG=()
[[ -n "${RDMA_GID_INDEX:-}" ]] && GID_ARG=(-x "${RDMA_GID_INDEX}")

MIN_BW_GBPS=999999
MAX_LAT_US=0
RUN_PAIRS=0

run_pair() {
  local srv_hca="$1" srv_gpu="$2" cli_hca="$3" cli_gpu="$4" port="$5" peer_host="$6"
  local srv_pid="" bw_out="/tmp/bw_${cli_hca}.json" lat_out="/tmp/lat_${cli_hca}.json"

  if [[ "${peer_host}" == "127.0.0.1" ]]; then
    ib_write_bw -d "${srv_hca}" --use_cuda="${srv_gpu}" -p "${port}" "${GID_ARG[@]}" \
      -q 4 -s 1048576 -D 5 --report_gbits >/dev/null 2>&1 &
    srv_pid=$!
    sleep 1
  fi

  if ib_write_bw -d "${cli_hca}" --use_cuda="${cli_gpu}" -p "${port}" "${GID_ARG[@]}" \
       -q 4 -s 1048576 -D 5 --report_gbits --out_json --out_json_file="${bw_out}" "${peer_host}" >/dev/null 2>&1; then
    bw=$(jq -r '.results.BW_average // 0' "${bw_out}" 2>/dev/null || echo 0)
  else
    bw=0
  fi
  [[ -n "${srv_pid}" ]] && wait "${srv_pid}" 2>/dev/null || true

  srv_pid=""
  if [[ "${peer_host}" == "127.0.0.1" ]]; then
    ib_write_lat -d "${srv_hca}" --use_cuda="${srv_gpu}" -p "$((port + 100))" "${GID_ARG[@]}" \
      -s 64 -n 2000 >/dev/null 2>&1 &
    srv_pid=$!
    sleep 1
  fi
  if ib_write_lat -d "${cli_hca}" --use_cuda="${cli_gpu}" -p "$((port + 100))" "${GID_ARG[@]}" \
       -s 64 -n 2000 --out_json --out_json_file="${lat_out}" "${peer_host}" >/dev/null 2>&1; then
    lat=$(jq -r '.results.t_avg // 9999' "${lat_out}" 2>/dev/null || echo 9999)
  else
    lat=9999
  fi
  [[ -n "${srv_pid}" ]] && wait "${srv_pid}" 2>/dev/null || true

  MIN_BW_GBPS=$(awk -v a="${MIN_BW_GBPS}" -v b="${bw}" 'BEGIN{print (b<a)?b:a}')
  MAX_LAT_US=$(awk -v a="${MAX_LAT_US}" -v b="${lat}" 'BEGIN{print (b>a)?b:a}')
  RUN_PAIRS=$((RUN_PAIRS + 1))
}

if [[ "${MODE}" == "loopback" ]]; then
  for ((i = 0; i + 1 < ${#HCAS[@]}; i += 2)); do
    run_pair "${HCAS[$i]}" "$i" "${HCAS[$((i + 1))]}" "$((i + 1))" "$((18515 + i))" "127.0.0.1"
  done
elif [[ "${MODE}" == "responder" && -n "${RDMA_RESPONDER_HOST:-}" ]]; then
  for ((i = 0; i < ${#HCAS[@]}; i++)); do
    run_pair "" "" "${HCAS[$i]}" "$i" "$((18515 + i))" "${RDMA_RESPONDER_HOST}"
  done
fi

(( RUN_PAIRS == 0 )) && MIN_BW_GBPS=0 && MAX_LAT_US=9999
ERR_AFTER=$(sum_rdma_errors)
ERR_DELTA=$(( ERR_AFTER >= ERR_BEFORE ? ERR_AFTER - ERR_BEFORE : 0 ))

emit_metric "rdma_min_bw_gbps" "${MIN_BW_GBPS}" "Gbps"
emit_metric "rdma_max_lat_us"  "${MAX_LAT_US}"  "us"
emit_metric "rdma_err_delta"   "${ERR_DELTA}"   "count"
```

#### (7) `nccl-tests` / `STREAM` / `fio` 关键封装要点

- **`bin/check_nccl.sh`**：
  - `allreduce`：`all_reduce_perf -b 8M -e 512M -f 2 -g "${DIAG_GPU_COUNT}" -w 5 -n 20`，提取 `# Avg bus bandwidth` 或最大包尺寸 `busbw` 发射 `nccl_allreduce_busbw_gbps`；
  - `deep`：在 `allreduce` 基础上追加 `alltoall_perf -b 8M -e 256M -f 2 -g "${DIAG_GPU_COUNT}" -w 5 -n 20`，发射 `nccl_alltoall_busbw_gbps`；
  - `rdma-loopback`：通过 `mpirun --allow-run-as-root -np "${DIAG_GPU_COUNT}" -x NCCL_P2P_DISABLE=1 -x NCCL_SHM_DISABLE=1 all_reduce_perf -b 8M -e 256M -f 2 -g 1`，发射 `nccl_rdma_loopback_busbw_gbps`。
- **`bin/check_host_stream.sh`**：
  - 通过 `numactl --hardware` 枚举本机在线 NUMA 节点，逐节点执行 `OMP_NUM_THREADS=<node_cores> numactl --cpunodebind=${n} --membind=${n} stream_omp`，提取 `Triad:` MB/s 换算为 GB/s，取所有 NUMA 节点的**最小值**发射 `host_mem_bw_gbps`（防止单 Socket/单通道内存掉线被全局合计值掩盖）。
- **`bin/check_storage_fio.sh`**：
  - 在目标目录下创建唯一临时文件测试后 `trap` 彻底清理：`fio --name=seqwrite --rw=write --bs=1M --iodepth=16 --numjobs=4 --size=1G --direct=1 --output-format=json`（发射 `storage_seq_write_mbps`）与 `fio --name=randread --rw=randread --bs=4k --iodepth=32 --numjobs=4 --runtime=15 --time_based --direct=1 --output-format=json`（提取 `clat_ns.percentile["99.000000"] / 1e6` 发射 `storage_randread_p99_ms`）。

---

## 4. Helm 控制器调优与生产 `NodeHealthPolicy` 配置

### 4.1 NodeHealth Helm 必须同步调整的护栏参数

对照 `charts/nodehealth/values.yaml` 与 `cmd/config.go`，上线多维基准前需确保控制器安全天花板与网络隔离策略匹配：

```yaml
# helm-values-prod-gpu.yaml
controller:
  poolSelector: "node-role.kubernetes.io/gpu=true"
  # 严格限制诊断镜像仓库前缀（边界安全匹配）
  allowedDiagnosticImagePrefixes: "registry.example.com/scclabs/nodehealth-diag"
  diagnosticRuntimeClassName: "nvidia"

  # 放宽资源上限天花板以支持 8xGPU 压测与 STREAM/nccl（否则 Policy 编译会被 SecurityPolicyError 拒绝）
  diagnosticCPULimit: "8"
  diagnosticMemoryLimit: "16Gi"
  diagnosticMaxCPULimit: "32"
  diagnosticMaxMemoryLimit: "64Gi"
  diagnosticMaxTmpSizeLimit: "2Gi"
  diagnosticMaxShmSize: "16Gi"

  # 按需开启 RDMA perftest 所需能力
  diagnosticAllowIPCLock: true
  diagnosticHostNetwork: true

  # 推荐开启上线自动预检与跨命名空间防刷
  enableAutoVerify: true
  requireDistinctNamespaces: true

# 若启用 NetworkPolicy 且 RDMA 需要连集群 Responder 锚点（或远程 DCGM hostengine），需放行精准 Egress
networkPolicy:
  enabled: true
  diagnosticPodIsolation:
    enabled: true
    egress:
      - to:
          - namespaceSelector:
              matchLabels:
                kubernetes.io/metadata.name: nodehealth-system
            podSelector:
              matchLabels:
                app.kubernetes.io/name: nodehealth-rdma-responder
        ports:
          - protocol: TCP
            port: 18515
            endPort: 18650
```

### 4.2 生产 `NodeHealthPolicy` 完整配置示例（8×H100 + RDMA）

> 所有 Profile 均满足 CRD 校验：`metricRules <= 16`、无 Shell 直连模式（同时提供 `command` 与 `args`）、超时合理分级。首次上线阶段请先置 `spec.dryRun: true` 完成基线采集。

```yaml
apiVersion: nodehealth.scclabs.dev/v1alpha1
kind: NodeHealthPolicy
metadata:
  name: gpu-h100-rdma-pool
spec:
  priority: 100
  # Phase 2 灰度标定期间先设 true，标定完成并评审通过后改为 false
  dryRun: true
  nodeSelector:
    matchLabels:
      nvidia.com/gpu.product: NVIDIA-H100-80GB
  unhealthyConditions:
    - GPUXidError=True
    - RDMALinkDown=True
    - GPUHealthy=False
    - RDMADegraded=True
    - StorageMountUnhealthy=True
  conditionHoldDuration: 30s
  budget:
    maxUnhealthyPercent: 5
    minAllowed: 1
  aggregation:
    minDistinctTasks: 2
    window: 30m
    requireDistinctNamespaces: true
  cooldown:
    diagnosticCooldown: 30m
    flappingWindow: 24h
    maxDiagnosticsPerWindow: 3
  diagnostics:
    defaultProfile: gpu-deep-verify
    profiles:
      # 1. 空闲池快速体检（2-3 min，低优先级不抢占，繁忙 90s 自动让出）
      - name: idle-patrol
        matchReasons:
          - IdlePatrol
        image: registry.example.com/scclabs/nodehealth-diag:v1.0.0
        command: ["/opt/diag/bin/diag-runner.sh"]
        args: ["--suite", "idle-patrol"]
        gpuCount: 8
        cpuLimit: "8"
        memoryLimit: "16Gi"
        shmSize: "8Gi"
        tmpSizeLimit: "1Gi"
        extraResources:
          rdma/hca: "8"
        allowIPCLock: true
        priorityClassName: nodehealth-patrol-low
        pendingTimeoutSeconds: 90
        timeoutSeconds: 240
        metricRules:
          - name: dcgm_diag_pass
            operator: eq
            threshold: "1"
          - name: hbm_min_bw_gbps
            operator: gte
            threshold: "2600"
          - name: pcie_h2d_min_bw_gbps
            operator: gte
            threshold: "45"
          - name: gemm_min_tflops
            operator: gte
            threshold: "650"
          - name: gemm_skew_pct
            operator: lte
            threshold: "8"
          - name: gemm_sdc_errors
            operator: eq
            threshold: "0"
          - name: nccl_allreduce_busbw_gbps
            operator: gte
            threshold: "330"
          - name: rdma_active_ports
            operator: gte
            threshold: "8"
          - name: rdma_min_rate_gbps
            operator: gte
            threshold: "400"

      # 2. 硬件/算力/疑难故障深检（5-8 min，作为默认兜底 Profile）
      - name: gpu-deep-verify
        matchReasons:
          - PreflightHardwareFault
          - SuspectedHardwareOrCommFault
          - ScheduledVerify
        image: registry.example.com/scclabs/nodehealth-diag:v1.0.0
        command: ["/opt/diag/bin/diag-runner.sh"]
        args: ["--suite", "gpu-deep-verify"]
        gpuCount: 8
        cpuLimit: "16"
        memoryLimit: "32Gi"
        shmSize: "8Gi"
        tmpSizeLimit: "1Gi"
        timeoutSeconds: 600
        metricRules:
          - name: dcgm_diag_pass
            operator: eq
            threshold: "1"
          - name: hbm_min_bw_gbps
            operator: gte
            threshold: "2600"
          - name: pcie_h2d_min_bw_gbps
            operator: gte
            threshold: "45"
          - name: pcie_d2h_min_bw_gbps
            operator: gte
            threshold: "45"
          - name: p2p_min_bw_gbps
            operator: gte
            threshold: "340"
          - name: gemm_min_tflops
            operator: gte
            threshold: "650"
          - name: gemm_skew_pct
            operator: lte
            threshold: "8"
          - name: gemm_sdc_errors
            operator: eq
            threshold: "0"
          - name: gpu_max_temp_c
            operator: lte
            threshold: "83"
          - name: nccl_allreduce_busbw_gbps
            operator: gte
            threshold: "330"
          - name: nccl_alltoall_busbw_gbps
            operator: gte
            threshold: "300"

      # 3. RDMA / 集合通信专项压测（3-5 min）
      - name: rdma-fabric-check
        matchReasons:
          - PreflightCommFault
          - NCCLTimeout
        image: registry.example.com/scclabs/nodehealth-diag:v1.0.0
        command: ["/opt/diag/bin/diag-runner.sh"]
        args: ["--suite", "rdma-fabric-check"]
        gpuCount: 8
        cpuLimit: "16"
        memoryLimit: "32Gi"
        shmSize: "8Gi"
        extraResources:
          rdma/hca: "8"
        allowIPCLock: true
        hostNetwork: true
        env:
          RDMA_TEST_MODE: "loopback"
          NCCL_IB_DISABLE: "0"
          NCCL_DEBUG: "WARN"
        timeoutSeconds: 360
        metricRules:
          - name: rdma_active_ports
            operator: gte
            threshold: "8"
          - name: rdma_min_rate_gbps
            operator: gte
            threshold: "400"
          - name: rdma_min_bw_gbps
            operator: gte
            threshold: "340"
          - name: rdma_max_lat_us
            operator: lte
            threshold: "6.0"
          - name: rdma_err_delta
            operator: lte
            threshold: "0"
          - name: nccl_rdma_loopback_busbw_gbps
            operator: gte
            threshold: "160"

      # 4. 新机上线 / 维修返厂全量验收（12-20 min）
      - name: onboarding-full-verify
        matchReasons:
          - OnboardingVerify
          - PostRepairVerify
          - PreflightStorageFault
        image: registry.example.com/scclabs/nodehealth-diag:v1.0.0
        command: ["/opt/diag/bin/diag-runner.sh"]
        args: ["--suite", "onboarding-full-verify"]
        gpuCount: 8
        cpuLimit: "32"
        memoryLimit: "64Gi"
        shmSize: "16Gi"
        tmpSizeLimit: "2Gi"
        extraResources:
          rdma/hca: "8"
        allowIPCLock: true
        hostNetwork: true
        env:
          RDMA_TEST_MODE: "loopback"
        timeoutSeconds: 1500
        metricRules:
          - name: dcgm_diag_pass
            operator: eq
            threshold: "1"
          - name: hbm_min_bw_gbps
            operator: gte
            threshold: "2600"
          - name: pcie_h2d_min_bw_gbps
            operator: gte
            threshold: "45"
          - name: pcie_d2h_min_bw_gbps
            operator: gte
            threshold: "45"
          - name: p2p_min_bw_gbps
            operator: gte
            threshold: "340"
          - name: gemm_min_tflops
            operator: gte
            threshold: "650"
          - name: gemm_skew_pct
            operator: lte
            threshold: "8"
          - name: gemm_sdc_errors
            operator: eq
            threshold: "0"
          - name: gpu_thermal_throttle_count
            operator: eq
            threshold: "0"
          - name: nccl_allreduce_busbw_gbps
            operator: gte
            threshold: "330"
          - name: nccl_alltoall_busbw_gbps
            operator: gte
            threshold: "300"
          - name: rdma_min_bw_gbps
            operator: gte
            threshold: "340"
          - name: rdma_err_delta
            operator: lte
            threshold: "0"
          - name: host_mem_bw_gbps
            operator: gte
            threshold: "160"
```

---

## 5. 跨节点 RDMA 压测演进方案（可选锚点模式）

机内双 HCA 回环（`RDMA_TEST_MODE=loopback`）无需任何额外组件，已经可以覆盖 **HCA 硬件、PCIe Switch、GPUDirect、本端光模块与接入交换机端口**。当需要进一步验证 **跨机架 / Leaf-Spine 拥塞、PFC/ECN 配置及 RoCE 跨跳丢包** 时，推荐部署轻量无状态的 **RDMA Responder 锚点**（无需改造 `nodehealth` 单节点 Job 架构）：

1. 在每个独立的物理拓扑域（如每个 SU / Leaf 交换机群）挑选 1 台专用节点或低负载运维节点，部署轻量 Responder Pod（携带相同 RDMA 镜像，以 `ib_write_bw -F --run_infinitely` / `ib_write_lat -F --run_infinitely` 监听端口 `18515..18650`）；
2. 在对应拓扑域的 `NodeHealthPolicy` 中将 `RDMA_TEST_MODE` 设为 `"responder"`、`RDMA_RESPONDER_HOST` 设为该拓扑域 Responder 的固定 IP/Headless Service，并在 `networkPolicy.diagnosticPodIsolation.egress` 精准放行该端口段；
3. 为防止多台待检节点同时压爆单台锚点，Responder 侧采用简单串行令牌或端口分片，同时借助 `idle-patrol` CronJob 的并发限流（每批 ≤5%，封顶 10 台）控制并发流量。

---

## 6. 分阶段实施路线图与验收标准

### Phase 1（Week 1）：镜像构建与单机沙箱验证

- [ ] 创建 `images/nodehealth-diag/` 工程，完成 `Dockerfile` 与 8 个检测脚本编写并构建固定版本镜像（严禁 `:latest`）。
- [ ] 在 1 台真实 GPU/RDMA 测试节点（或开发集群 `bz1-dev1` 对应节点）以与 `nodehealth` 完全一致的容器安全上下文运行冒烟测试：
  - `readOnlyRootFilesystem: true`、`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`（RDMA 仅加 `IPC_LOCK`）、`/tmp` 限额 `1Gi`、`/dev/shm` `8Gi`。
- [ ] **验收标准**：
  - 4 套 Suite 均在目标耗时内以 `exit 0` 正常结束，无只读文件系统写报错、无 OOMKilled；
  - 所有输出的 JSON 行均可通过 `nodehealth.ParseAllDiagnosticMetrics` 单元测试校验（零 NaN/Inf/截断异常，总数 ≤ 64）。

### Phase 2（Week 2）：Shadow Mode 基线采集与阈值标定（零误杀阶段）

- [ ] 更新 Helm Values（放开资源上限、镜像前缀白名单、`diagnosticAllowIPCLock`、`diagnosticHostNetwork`），部署含 4 套 Profile 的 `NodeHealthPolicy`（保持 `spec.dryRun: false` 仅针对 `action: Verify` 测试池，或先用独立脚本对 **20–50 台已确认健康的同机型空闲节点** 手动发起一轮诊断采集基线）。
- [ ] 导出全量实测指标分布：
  ```bash
  kubectl get nodereports -o json | jq -r '
    .items[] | select(.status.metrics != null)
    | .spec.nodeName as $n
    | .status.metrics[] | [$n, .name, .value, .unit] | @tsv'
  ```
- [ ] **科学阈值标定公式**（按每类 GPU/网卡机型单独计算，不跨代混用）：
  - **带宽 / 算力类（`gte`）**：$\text{Threshold} = \min(\text{P05} \times 0.92,\ \text{P01} \times 0.95)$；
  - **延迟类（`lte`）**：$\text{Threshold} = \max(\text{P95} \times 1.25,\ \text{P99} \times 1.15)$；
  - **温度类（`lte`）**：取硬件规格书降频阈值减 `3~5℃`；
  - **确定性错误类（`eq`）**：`dcgm_diag_pass == 1`、`gemm_sdc_errors == 0`、`gpu_thermal_throttle_count == 0`、`rdma_err_delta == 0`。
- [ ] **验收标准**：使用标定后的 `metricRules` 回放全部健康基线样本，误报率 `< 0.5%`（理想为 `0%`）。

### Phase 3（Week 3）：故障注入演练与小流量池灰度

- [ ] 在隔离测试节点执行 **8 类故障注入验收矩阵**，确认每类灰故障均被对应 Profile 捕获并触发 `ConfirmedUnhealthy`（同时 `NodeReport.status.metrics` 完整记录精确失败项）：

| 编号 | 注入场景 | 预期触发 Suite | 预期命中的失败规则 |
| --- | --- | --- | --- |
| **E1** | 单卡锁频降算力（`nvidia-smi -lgc` 限制单张 GPU 频率至 60%） | `idle-patrol` / `gpu-deep-verify` | `gemm_min_tflops` + `gemm_skew_pct` |
| **E2** | 单卡压低功耗墙（`nvidia-smi -pl` 模拟供电异常） | `gpu-deep-verify` | `gemm_min_tflops` / `gpu_thermal_throttle_count` |
| **E3** | 注入单卡 SDC 模拟（测试开关翻转 1 bit） | `idle-patrol` / `gpu-deep-verify` | `gemm_sdc_errors` (`== 0`) |
| **E4** | 禁用单条 NVLink 或构造 PCIe 降速环境 | `gpu-deep-verify` | `p2p_min_bw_gbps` / `pcie_h2d_min_bw_gbps` |
| **E5** | 关闭单个 IB/RoCE 端口（模拟单口断链） | `idle-patrol` / `rdma-fabric-check` | `rdma_active_ports` / `rdma_min_bw_gbps` |
| **E6** | 注入 RoCE/IB 限速或误码模拟 | `rdma-fabric-check` | `rdma_min_bw_gbps` / `rdma_err_delta` |
| **E7** | 低优先级 `Patrol` 排队期间节点被正式训练占用 | `idle-patrol` | 90s 后自动删除 Job 收口为 `Cleared(NodeBusy)`，不打任何污点 |
| **E8** | 同池批量注入超 `QuarantineBudget`（>5%）故障 | 任意 | 触发熔断 `BlockedByBudget`，严禁超预算隔离 |

- [ ] 选取 1 个非核心业务池将 `NodeHealthPolicy.spec.dryRun` 切换为 `false`，配合 `docs/integrations/idle-patrol-cronjob-example.yaml` 稳定运行 7 天，观察 Grafana 面板（诊断时长、通过率、误隔离数、Flapping 计数）后推广至全集群。

### Phase 4（按需排期）：NodeHealth 控制器可选增强项

以下 3 项增强**非上线阻塞项**，可在 Phase 3 稳定运行后按实际诉求排入下一版本迭代（如 `v0.6.0`）：

1. **Job 失败时 Best-Effort 日志采集**（改动范围：`internal/nodehealth/diagnostic_job.go`）：当诊断 Job 超时（`DeadlineExceeded`）或容器非 0 退出时，仍尝试读取容器日志解析已完成的 JSON Marker 写入 `NodeReport.status.metrics`，提升故障现场可观测性。
2. **受控只读/白名单存储挂载支持**（改动范围：`api/v1alpha1/nodehealthpolicy_types.go`、`internal/nodehealth/policy_compile.go`、`diagnostic_job_builder.go` + `make manifests generate`）：若需在 L3 诊断中对共享并行文件系统或本地 NVMe 挂载点跑 `fio`，可为控制器增加 `--allowed-diagnostic-hostpath-prefixes` 白名单并在 `DiagnosticProfile` 暴露受控 `storageTestPath` 字段（严禁开放任意 `hostPath` 挂载以守住安全基线）。
3. **内置多维基准指标快捷解析与 Dashboard 扩展**（改动范围：`charts/nodehealth/dashboards/`、`docs/observability.md`）：在现有 Grafana Dashboard 中增加按池/Profile 维度的诊断失败原因分布与平均诊断耗时面板。
