# NodeHealth

Kubernetes 集群级 GPU/RDMA 节点故障隔离、灰故障交叉聚合与主动压测自愈算子（API Group：`nodehealth.scclabs.dev/v1alpha1`），支持可选内置 `node-problem-detector`（NPD）Subchart 规则集。

## 核心能力

| 层级 | 输入信号 | 处理机制 | 输出动作 |
| --- | --- | --- | --- |
| **L1 确定性快路** | NPD / DCGM `NodeCondition`（默认 `GPUXidError=True,RDMALinkDown=True,GPUHealthy=False`） | 经 `QuarantineBudget`（默认池内上限 `5%`）熔断校验 | 直接施加永久污点 `scclabs.dev/node-unhealthy:NoSchedule` |
| **L2 疑似聚合层** | 工作负载算子（如 `trainjob`）或用户提交的 `Suspected` `NodeReport` | 时间窗（默认 `30m`）内满 `minDistinctTasks`（默认 `2`）个不同任务交叉上报 | 施加临时污点 `scclabs.dev/node-suspected:NoSchedule`（仅拦新调度，不杀在途任务） |
| **L3 主动压测层** | 达聚合阈值的节点 | 通过 `NodeAffinity` 排队等待本机 GPU 空闲后运行独占诊断 `Job`（如 `nccl-tests`）并校验 `minMetricValue` | 通过则移除临时污点恢复调度（`Cleared`）；失败则升级为 `scclabs.dev/node-unhealthy` |

## 快速安装

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --version 0.2.0 \
  --namespace nodehealth-system --create-namespace \
  --set controller.poolSelector="node-role.kubernetes.io/gpu=true" \
  --set npd.enabled=true
```

若集群已部署独立 NPD 或 GPU Operator，保持默认 `npd.enabled=false` 即可。

## 监控指标

默认在 `:8443` 暴露受 `TokenReview` / `SubjectAccessReview` 保护的 HTTPS Prometheus 指标：
- `nodehealth_quarantined_nodes{state="unhealthy|suspected"}`
- `nodehealth_reports{phase}`
- `nodehealth_budget_blocks_total`
- `nodehealth_diagnostics_total{verdict="cleared|confirmed_unhealthy"}`

## 许可

Apache-2.0，详见 [LICENSE](LICENSE)。
