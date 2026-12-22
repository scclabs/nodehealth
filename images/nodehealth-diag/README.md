# `nodehealth-diag` 多维基准诊断镜像

面向 NodeHealth L3 主动诊断与巡检的零特权基准压测镜像，遵循 **Collect-All, Emit-JSON, Exit-0** 契约：每个子测试独立带超时运行，输出标准 NodeHealth JSON Marker 行（`{"metric":{"name":"...","value":...,"unit":"..."}}`），由控制器结合 `NodeHealthPolicy.spec.diagnostics.profiles[*].metricRules` 统一裁决。

## 内置工具

- **`dcgmi`**（`DCGM_MODE=auto|strict|nvidia-smi-fallback`）：数据中心 GPU 执行 `dcgmi diag -r 2/3`；`auto` 模式在消费级 SKU 上自动回退 `nvidia-smi` 健康校验。
- **`nvbandwidth`**：采集全卡最小 HBM 带宽、PCIe H2D/D2H 带宽与 D2D P2P 矩阵带宽。
- **`gemm_sdc_bench`**：轻量原生 CUDA C++（零 Python/PyTorch 依赖），8 卡并发 `cublasGemmEx`（BF16/FP16）与 `cublasLtMatmul`（FP8 E4M3 Tensor Core，`SM89+` 原生支持且旧架构支持自动回退 BF16）拉满 TDP，同时执行 GPU 原地 bit-exact 静默数据损坏（SDC）校验与 NVML 温度/降频采集。
- **`nccl-tests`**：`all_reduce_perf`、`alltoall_perf` 与强制走 HCA 的 `rdma-loopback` 压测。
- **`perftest`（CUDA GPUDirect RDMA）**：`ib_write_bw`、`ib_write_lat`（`--use_cuda`，同时输出平均与 P99 延迟 `rdma_max_lat_us` / `rdma_max_lat_p99_us`）与压测前后 sysfs 误码/丢包计数器差值校验，支持 `snapshot` / 机内双 HCA `loopback` / 集群锚点 `responder` 三模式，并内置无状态服务端守护脚本 `rdma-responder.sh`（配合 [docs/integrations/rdma-responder-example.yaml](../../docs/integrations/rdma-responder-example.yaml) 部署）。
- **`stream_omp`**：按 NUMA 节点分别测量主机内存 Triad 带宽并取最小值。
- **`fio`**：当挂载白名单 `storageTestPath`（`DIAG_STORAGE_PATH`）时测量顺序写带宽与 4K 随机读 P99 延迟。

## 套件（`--suite`）

| Suite | 典型用途 |
| --- | --- |
| `idle-patrol` | 低优先级空闲池巡检（2–3 分钟） |
| `gpu-deep-verify` | GPU 算力、显存、PCIe/NVLink 与集合通信深检（5–8 分钟） |
| `rdma-fabric-check` | RDMA 端口速率、带宽/延迟、误码增量与强制走 HCA 的 NCCL 检查（3–5 分钟） |
| `onboarding-full-verify` | 新机上线 / 维修返厂全量验收（含 `STREAM` 与可选 `fio`） |
| `rdma-responder` | 启动无状态跨节点 RDMA Responder 锚点服务（等价执行 `/opt/diag/bin/rdma-responder.sh`） |

## 构建示例

```bash
cd images/nodehealth-diag
make push DIAG_IMG=registry.example.com/scclabs/nodehealth-diag:v1.0.0
```
