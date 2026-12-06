# NodeHealth

Kubernetes 集群级 GPU/RDMA 节点故障隔离、灰故障交叉聚合与主动压测自愈算子（API Group：`nodehealth.scclabs.dev/v1alpha1`），支持可选内置 `node-problem-detector`（NPD）Subchart 规则集。

## 核心能力

| 层级 | 输入信号 | 处理机制 | 输出动作 |
| --- | --- | --- | --- |
| **L1 确定性快路** | NPD / DCGM `NodeCondition`（默认 `GPUXidError=True,RDMALinkDown=True,GPUHealthy=False`） | 经 `QuarantineBudget`（默认池内上限 `5%`，保底 `1` 台）熔断校验 | 直接施加永久污点 `scclabs.dev/node-unhealthy:NoSchedule` |
| **L2 疑似聚合层** | 工作负载算子或用户提交的 `Suspected` `NodeReport` | 时间窗（默认 `30m`）内满 `minDistinctTasks`（默认 `2`）个不同 `taskRef` 交叉上报 | 施加临时污点 `scclabs.dev/node-suspected:NoSchedule`（仅拦新调度，不杀在途任务） |
| **L3 主动压测层** | 达聚合阈值的节点（或未跳过诊断的 `Confirmed` 上报） | 通过 `NodeAffinity` 排队等待本机 GPU 空闲后运行独占诊断 `Job`（如 `nccl-tests`）并校验 `minMetricValue` | 通过则移除临时污点恢复调度（`Cleared`）；失败则升级为 `scclabs.dev/node-unhealthy` |

## 快速安装

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --version 0.2.0 \
  --namespace nodehealth-system --create-namespace \
  --set controller.poolSelector="node-role.kubernetes.io/gpu=true" \
  --set npd.enabled=true
```

若集群已部署独立 NPD 或 GPU Operator，保持默认 `npd.enabled=false` 即可。

## `NodeReport` CRD

`NodeReport` 为集群级资源（`scope: Cluster`，简称 `nr`），关键 `spec` 字段创建后受 CRD CEL 校验不可变（防跨节点篡改与事后提权）：

- `spec.nodeName`（必填，DNS-1123 子域名，≤253 字符）：目标节点名称。
- `spec.reason`（必填，≤128 字符）：故障分类标识（如 `NCCLTimeout`、`SlowNode`）。
- `spec.severity`（可选，默认 `Suspected`，枚举 `Suspected` / `Confirmed`）：`Suspected` 需经多任务聚合与诊断压测；`Confirmed` 可选配置 `skipDiagnostic: true` 直接封锁。
- `spec.taskRef`（可选，≤253 字符）：受影响工作负载标识（如 `namespace/traintask`），空值统一折叠计为单一来源，防止匿名刷票绕过 `minDistinctTasks` 阈值。
- `spec.source` / `spec.evidence` / `spec.skipDiagnostic`：来源标签、诊断证据（≤2048 字符）及是否跳过压测。

## 关键配置与安全机制

- **最小权限 RBAC**：`ClusterRole` 仅包含 `nodes`（`get;list;watch;patch`）、`events`（`create;patch`）与 `nodereports`（`get;list;watch;update;patch` + `status`/`finalizers`）；诊断 `batch/jobs`、`pods`、`pods/log` 与选举 `leases` 严格收敛为部署命名空间内的 `Role`。
- **爆炸半径熔断与控制面保护**：`PoolTracker` 通过 Informer 维护 O(1) 节点池与隔离计数，并在 `Patch` 前写入并发互斥的乐观预留，消除 Informer 传播延迟导致的并发超额封锁；默认拒绝隔离带有 `node-role.kubernetes.io/control-plane` 或 `node-role.kubernetes.io/master` 标签的节点（可通过 `--allow-control-plane` / `controller.allowControlPlane` 覆盖），并严格校验 `poolSelector`。
- **诊断 Pod 沙箱隔离**：诊断 `Job` 默认关闭 `automountServiceAccountToken`，启用 `seccompProfile: RuntimeDefault`、`allowPrivilegeEscalation: false` 与 `capabilities.drop: ["ALL"]`，仅通过 `NodeAffinity` 调度至目标节点。
- **大规模缓存与事件裁剪**：节点缓存裁剪 `Images`、`VolumesAttached`、`Addresses`、`NodeInfo`、`ManagedFields` 及 `last-applied-configuration`；`NodeConditionReconciler` 与 `NodeReportReconciler` 均配备事件 Predicate 过滤稳态心跳与自身状态回环更新，并支持 `--max-concurrent-reconciles`、`--kube-api-qps`、`--kube-api-burst` 调优。

## 监控指标

Helm Chart 默认在 `:8443` 暴露受 `TokenReview` / `SubjectAccessReview` 保护的 HTTPS Prometheus 指标（二进制直接运行时 `--metrics-bind-address` 默认为 `0`）：

- `nodehealth_quarantined_nodes{state="unhealthy|suspected"}`
- `nodehealth_reports{phase="Pending|BlockedByBudget|Diagnosing|Cleared|ConfirmedUnhealthy"}`
- `nodehealth_budget_blocks_total`
- `nodehealth_diagnostics_total{verdict="cleared|confirmed_unhealthy"}`

## 许可

Apache-2.0，详见 [LICENSE](LICENSE)。
