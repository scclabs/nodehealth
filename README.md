# NodeHealth

Kubernetes 集群级 GPU/RDMA 节点故障隔离、灰故障交叉聚合与主动压测自愈算子（API Group：`nodehealth.scclabs.dev/v1alpha1`）。通过标准 Kubernetes `NodeCondition` / `Taint` / `NodeReport` / Webhook 协议与 NPD、DCGM、告警系统及外部调度器完全解耦。

## 核心能力

| 层级 | 输入信号 | 处理机制 | 输出动作 |
| --- | --- | --- | --- |
| **L1 确定性快路** | NPD / DCGM `NodeCondition`（默认 `GPUXidError=True,RDMALinkDown=True,GPUHealthy=False`） | 经 `QuarantineBudget`（默认池内上限 `5%`，保底 `1` 台）熔断校验 | 直接施加永久污点 `scclabs.dev/node-unhealthy:NoSchedule` |
| **L2 疑似聚合层** | 工作负载算子或用户提交的 `Suspected` `NodeReport` | 时间窗（默认 `30m`）内满 `minDistinctTasks`（默认 `2`）个不同 `taskRef` 交叉上报 | 施加临时污点 `scclabs.dev/node-suspected:NoSchedule`（仅拦新调度，不杀在途任务） |
| **L3 主动压测层** | 达聚合阈值的节点（或未跳过诊断的 `Confirmed` 上报） | 通过 `NodeAffinity` 排队等待本机 GPU 空闲后运行独占诊断 `Job`（如 `nccl-tests`）并校验 `minMetricValue` | 通过则移除临时污点恢复调度（`Cleared`）；失败则升级为 `scclabs.dev/node-unhealthy` |

## 快速安装

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --version 0.3.0 \
  --namespace nodehealth-system --create-namespace \
  --set controller.poolSelector="node-role.kubernetes.io/gpu=true"
```

若需配合 `node-problem-detector`（NPD）上报 GPU Xid / RDMA 断链等内核事件，请独立部署官方 NPD Chart 并参考 [docs/integrations/npd-rules-example.yaml](docs/integrations/npd-rules-example.yaml) 加载自定义规则。

## `NodeReport` CRD

`NodeReport` 为集群级资源（`scope: Cluster`，简称 `nr`），关键 `spec` 字段创建后受 CRD CEL 校验不可变（防跨节点篡改与事后提权）：

- `spec.nodeName`（必填，DNS-1123 子域名，≤253 字符）：目标节点名称。
- `spec.reason`（必填，≤128 字符）：故障分类标识（如 `NCCLTimeout`、`SlowNode`）。
- `spec.severity`（可选，默认 `Suspected`，枚举 `Suspected` / `Confirmed`）：`Suspected` 需经多任务聚合与诊断压测；`Confirmed` 可选配置 `skipDiagnostic: true` 直接封锁。
- `spec.taskRef`（可选，≤253 字符）：受影响工作负载标识（如 `namespace/traintask`），空值统一折叠计为单一来源，防止匿名刷票绕过 `minDistinctTasks` 阈值。
- `spec.source` / `spec.evidence` / `spec.skipDiagnostic`：来源标签、诊断证据（≤2048 字符）及是否跳过压测。
- `spec.action`（可选，默认 `Report`，枚举 `Report` / `Verify`）：`Verify` 用于对已带 `scclabs.dev/node-unhealthy` 的维修节点执行复检压测，仅当 L1 条件恢复且诊断通过后才移除永久污点放行节点；CRD CEL 强制禁止 `action: Verify` 与 `skipDiagnostic: true` 组合绕过压测。
- **终态 TTL 自动回收（GC）**：通过 `--report-ttl`（`controller.reportTTL`，默认 `72h`，`0` 关闭）自动清理已进入终态且无 Finalizer 的 `NodeReport`。

## `NodeHealthPolicy` CRD

`NodeHealthPolicy` 为集群级多节点池策略资源（`scope: Cluster`，简称 `nhp`），用于异构 GPU/RDMA 集群按 `nodeSelector` 与 `priority` 划分独立节点池：

- 为每个节点池独立配置 `QuarantineBudget`（`maxUnhealthyPercent` / `maxUnhealthyMin`）、L1 `unhealthyConditions` 与 L2 聚合参数。
- 支持按故障原因分级配置诊断套件（镜像、命令/无 Shell 直连参数 `args`、GPU 数量、SHM/RDMA 资源与指标阈值），未命中任何策略时自动回退全局 CLI/Helm 默认配置。

## 关键配置与安全机制

- **最小权限 RBAC**：`ClusterRole` 仅包含 `nodes`（`get;list;watch;patch`）、`events`（`create;patch`）、`nodereports`（含 `delete` 用于 TTL GC）与 `nodehealthpolicies`（只读）；开启 `controller.drain.enabled=true` 时才按需授予集群级 `pods` / `pods/eviction` 权限；诊断 `batch/jobs`、`pods`、`pods/log` 与选举 `leases` 严格收敛为部署命名空间内的 `Role`。
- **爆炸半径熔断与控制面保护**：`PoolTracker` 通过 Informer 维护 O(1) 节点池与隔离计数，并在 `Patch` 前写入并发互斥的乐观预留，消除 Informer 传播延迟导致的并发超额封锁；默认拒绝隔离带有 `node-role.kubernetes.io/control-plane` 或 `node-role.kubernetes.io/master` 标签的节点（可通过 `--allow-control-plane` / `controller.allowControlPlane` 覆盖），并严格校验 `poolSelector`。
- **Dry-Run 演练模式**：启用 `--dry-run`（`controller.dryRun=true`）后完整执行规则匹配、聚合与预算校验，但不修改 Node 污点、不创建诊断 `Job`，仅输出事件、日志与带 `dry_run="true"` 标签的指标。
- **运维逃生舱与隔离溯源注解**：节点打上 `nodehealth.scclabs.dev/exempt: "true"` 可豁免自动隔离；隔离时自动写入 `quarantine-reason`、`quarantine-source` 与 `quarantined-at` 注解，解封时自动清理。
- **防抖动与震荡保护**：支持 L1 条件持续保持时长（`--condition-hold-duration` / `controller.conditionHoldDuration`）、诊断通过后冷却期（`--diagnostic-cooldown` / `controller.diagnosticCooldown`）以及时间窗内诊断频次熔断（`--flapping-window`、`--max-diagnostics-per-window`）。
- **诊断 Job 硬件压测增强与沙箱隔离**：诊断 `Job` 默认关闭 `automountServiceAccountToken`，启用 `seccompProfile: RuntimeDefault`、`allowPrivilegeEscalation: false` 与 `capabilities.drop: ["ALL"]`，仅通过 `NodeAffinity` 调度至目标节点；支持通过 `--diagnostic-cpu-limit`（`controller.diagnosticCPULimit`，默认 `"2"`）与 `--diagnostic-memory-limit`（`controller.diagnosticMemoryLimit`，默认 `"2Gi"`）设置默认 CPU/内存上限（防止异常诊断镜像 OOM 拖垮宿主），`timeoutSeconds` 受 CRD 校验上限 `86400` 秒限制；支持通过 `--allowed-diagnostic-image-prefixes`（`controller.allowedDiagnosticImagePrefixes`）限制允许的诊断镜像前缀白名单、通过 `--diagnostic-accelerator-resource`（`controller.diagnosticAcceleratorResource`，默认 `nvidia.com/gpu`）适配不同厂商加速器、在 `DiagnosticProfile.args` 中配置无 Shell 直连执行模式（消除 `/bin/sh -c` 注入面），并按需配置 `/dev/shm`（`diagnosticShmSize`）、RDMA 扩展资源（`diagnosticExtraResources`）、`IPC_LOCK`（`diagnosticAllowIPCLock`）、`hostNetwork`（`diagnosticHostNetwork`）、私有镜像拉取凭据（`diagnosticImagePullSecrets`）及多指标/`gte`/`lte` 阈值校验（`diagnosticMetricOperator`）。
- **可选安全驱逐（Safe Drain）**：默认关闭（`controller.drain.enabled=false`）；启用后仅对确诊 `scclabs.dev/node-unhealthy` 节点通过 Eviction API 尊重 PDB 执行并发受控排空（支持 `maxConcurrentDrains`、`timeout`、`skipNamespaces`），严禁驱逐 `node-suspected` 节点。
- **外部告警 Webhook 通知与 SSRF 防护**：配置 `controller.webhook.url` 后异步非阻塞推送隔离、熔断、诊断、驱逐与震荡事件（支持 `clusterName`、事件过滤 `events`、`timeout` 及通过 Secret 只读挂载的 HMAC 签名密钥 `secretName`/`secretKey`，默认强制 HTTPS 并阻断私网/回环/元数据 IP，内网部署可按需通过 `--webhook-allow-private-ips` / `controller.webhook.allowPrivateIPs` 放行）。
- **网络隔离（NetworkPolicy）与安全指标采集**：支持启用 `networkPolicy.enabled=true` 将控制器入站收敛至健康检查 `:8081` 与指标端口、出站收敛至 DNS / API Server（`networkPolicy.apiServerPorts`，默认 `[443, 6443]`）/ Webhook 端口与 CIDR（`networkPolicy.webhookPorts` 默认 `[443]`、`networkPolicy.webhookCIDRs` 为空时按端口放行集群内 Webhook）；`metrics.serviceMonitor.tlsConfig` 支持配置 `caFile`/`serverName` 进行完整 TLS 校验。
- **大规模缓存与事件裁剪**：节点缓存裁剪 `Images`、`VolumesAttached`、`Addresses`、`NodeInfo`、`ManagedFields` 及 `last-applied-configuration`；`NodeConditionReconciler` 与 `NodeReportReconciler` 均配备事件 Predicate 过滤稳态心跳与自身状态回环更新，并支持 `--max-concurrent-reconciles`、`--kube-api-qps`、`--kube-api-burst` 调优。

## 监控指标与可观测性

Helm Chart 默认在 `:8443` 暴露受 `TokenReview` / `SubjectAccessReview` 保护的 HTTPS Prometheus 指标（二进制直接运行时 `--metrics-bind-address` 默认为 `0`），并内置可选的 `ServiceMonitor`（`metrics.serviceMonitor.enabled`）、`PrometheusRule`（`metrics.prometheusRule.enabled`）与 `PodDisruptionBudget`（`podDisruptionBudget.enabled`）模板：

- `nodehealth_quarantined_nodes{state="unhealthy|suspected"}`
- `nodehealth_reports{phase="Pending|BlockedByBudget|Diagnosing|Cleared|ConfirmedUnhealthy"}`
- `nodehealth_pool_nodes_total` / `nodehealth_budget_limit`
- `nodehealth_budget_blocks_total`
- `nodehealth_quarantine_actions_total{layer,action,reason,dry_run}`
- `nodehealth_diagnostics_total{verdict="cleared|confirmed_unhealthy"}`
- `nodehealth_diagnostic_duration_seconds{verdict}`
- `nodehealth_reports_gc_total{phase}`
- `nodehealth_node_flapping_total`
- `nodehealth_drains_total{result}` / `nodehealth_drain_evictions_total{result}`
- `nodehealth_webhook_events_total{event,result}` / `nodehealth_webhook_dropped_total{event}`

## 许可

Apache-2.0，详见 [LICENSE](LICENSE)。
