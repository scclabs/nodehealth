# NodeHealth Helm Chart

本目录包含 NodeHealth 控制器的 Helm Chart，用于部署控制器 `Deployment`、`NodeReport` / `NodeHealthPolicy` CRD、最小权限 RBAC 以及可选的 `nodehealth-straggler` 慢节点检测器、Failover Mutating Webhook、`ServiceMonitor`、`PrometheusRule`、Grafana Dashboard、`PodDisruptionBudget` 和 `NetworkPolicy`。

> 如需完整的分阶段上线教程（环境自检、节点池策略与阈值标定、NPD/慢节点/热备补位集成及常见排障），请先阅读 **[部署指南](../../docs/deployment.md)**。

## 前置条件

- Kubernetes `1.28+`（支持 CRD CEL 校验规则）
- Helm `3.12+`（支持 OCI Registry）
- 若启用 L3 多维硬件压测（`nodehealth-diag`），请先确认集群 GPU 节点标签（`kubectl get nodes --show-labels`）及是否需要 `RuntimeClass`（`kubectl get runtimeclass`）

## 安装与升级

### 1. 快速演练安装（Dry-Run 推荐首次使用）

仅评估规则并输出日志、Event 与指标，**不打污点、不建诊断 Job、不驱逐 Pod**：

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system --create-namespace \
  --set controller.dryRun=true \
  --set controller.poolSelector="node-role.kubernetes.io/gpu=true" \
  --set controller.conditionHoldDuration="30s"
```

### 2. 生产 GPU/RDMA 集群安装（使用预置 Values 模板）

仓库已提供与 [docs/integrations/policy-gpu-rdma-example.yaml](../../docs/integrations/policy-gpu-rdma-example.yaml) 对齐的生产配置模板（含双副本高可用、PDB、L3 多维压测资源天花板与白名单）：

```bash
# 按需修改模板中的 controller.poolSelector、controller.clusterName 与镜像前缀后执行
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system --create-namespace \
  -f docs/integrations/values-gpu-production-example.yaml
```

> **重要提示**：使用 8 卡多维压测策略时，必须通过 Helm 放宽 `controller.diagnosticMaxCPULimit`、`controller.diagnosticMaxMemoryLimit`、`controller.diagnosticAllowIPCLock`、`controller.diagnosticHostNetwork` 等全局安全天花板（上方生产模板已预设），否则 `NodeHealthPolicy` 编译将触发 `SecurityPolicyError`。

### 3. 本地源码安装与离线部署

```bash
helm upgrade --install nodehealth ./charts/nodehealth \
  --namespace nodehealth-system --create-namespace \
  -f docs/integrations/values-quickstart-dryrun-example.yaml
```

### 4. 升级后检查与安全卸载

```bash
# 验证控制器就绪与策略状态
kubectl -n nodehealth-system rollout status deployment/nodehealth-nodehealth
kubectl get nodehealthpolicies

# 卸载 Release（CRD 默认受 crds.keep=true 保护，避免误删现存 NodeReport / NodeHealthPolicy 资源）
helm uninstall nodehealth --namespace nodehealth-system
```

若需配合 `node-problem-detector`（NPD）上报 GPU Xid / RDMA 断链等内核事件，请独立部署官方 NPD Chart 并参考 [docs/integrations/npd-rules-example.yaml](../../docs/integrations/npd-rules-example.yaml) 加载自定义规则（完整步骤见 [部署指南](../../docs/deployment.md#51-接入-l1-内核与硬件信号node-problem-detector)）。

## 配置参数参考

### 镜像、部署与基础资源

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `image.repository` | `ghcr.io/scclabs/nodehealth` | 控制器镜像仓库 |
| `image.tag` | `""` | 镜像标签（留空时使用 Chart 的 `appVersion`） |
| `image.pullPolicy` | `IfNotPresent` | 镜像拉取策略 |
| `imagePullSecrets` | `[]` | 拉取私有控制器镜像所需的 `ImagePullSecrets` |
| `replicaCount` | `1` | 控制器副本数 |
| `leaderElection` | `true` | 是否启用选主（多副本高可用必需） |
| `leaderElectionID` | `"nodehealth.scclabs.dev"` | 选主 `Lease` 锁名称 |
| `priorityClassName` | `""` | 控制器 Pod 优先级类名 |
| `podAnnotations` | `{}` | 附加到控制器 Pod 的注解 |
| `podLabels` | `{}` | 附加到控制器 Pod 的标签 |
| `serviceAccount.create` | `true` | 是否创建 `ServiceAccount` |
| `serviceAccount.name` | `nodehealth` | `ServiceAccount` 名称 |
| `rbac.create` | `true` | 是否创建最小权限 RBAC 资源 |
| `crds.install` | `true` | 是否随 Chart 安装 CRD |
| `crds.keep` | `true` | 卸载 Chart 时保留 CRD（`helm.sh/resource-policy: keep`） |
| `resources` | `requests: 50m/64Mi`, `limits: 300m/192Mi` | 控制器容器资源请求与上限 |
| `nodeSelector` | `{}` | 控制器节点选择器（生产建议调度到控制面节点） |
| `affinity` | `{}` | 控制器 Pod 亲和性 / 反亲和性规则 |
| `topologySpreadConstraints` | `[]` | 控制器多副本拓扑分布约束 |
| `tolerations` | 容忍 `node-role.kubernetes.io/control-plane:NoSchedule` | 控制器容忍度 |

### 监控指标、高可用与网络隔离

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `metrics.enabled` | `true` | 是否暴露 Prometheus 指标端口 |
| `metrics.secure` | `true` | 是否启用 HTTPS 与 `TokenReview`/`SubjectAccessReview` 鉴权 |
| `metrics.port` | `8443` | 指标监听端口 |
| `metrics.tls.secretName` | `""` | 可选指标服务端 TLS 证书 Secret 名称（启用后挂载至 `/etc/nodehealth/metrics-certs` 并传入 `--metrics-cert-dir`） |
| `metrics.tls.certName` | `"tls.crt"` | 指标 TLS 证书文件名 |
| `metrics.tls.keyName` | `"tls.key"` | 指标 TLS 私钥文件名 |
| `metrics.serviceMonitor.enabled` | `false` | 是否创建 Prometheus Operator `ServiceMonitor` |
| `metrics.serviceMonitor.interval` | `"30s"` | 抓取间隔 |
| `metrics.serviceMonitor.scrapeTimeout` | `"10s"` | 抓取超时 |
| `metrics.serviceMonitor.scheme` | `""` | 覆盖抓取协议（留空时随 `metrics.secure` 自动选择 `https`/`http`） |
| `metrics.serviceMonitor.bearerTokenFile` | `""` | 覆盖抓取 Bearer Token 文件路径 |
| `metrics.serviceMonitor.additionalLabels` | `{}` | 附加到 `ServiceMonitor` 的标签 |
| `metrics.serviceMonitor.tlsConfig` | `{}` | 生产环境自定义 TLS 校验（建议设置 `caFile` 与 `serverName`） |
| `metrics.prometheusRule.enabled` | `false` | 是否创建内置告警规则 `PrometheusRule`（其中 `NodeHealthStragglerPromQueryFailing` 与 `NodeHealthSlowNodeSpike` 的 straggler 项依赖 `stragglerDetector.enabled=true`；未启用时对应序列不存在，这两条规则处于无数据而非误告警） |
| `metrics.prometheusRule.additionalLabels` | `{}` | 附加到 `PrometheusRule` 的标签 |
| `metrics.grafanaDashboard.enabled` | `false` | 是否渲染 Grafana Dashboard `ConfigMap` |
| `metrics.grafanaDashboard.labels` | `{grafana_dashboard: "1"}` | Dashboard `ConfigMap` 标签 |
| `metrics.grafanaDashboard.annotations` | `{}` | Dashboard `ConfigMap` 注解 |
| `podDisruptionBudget.enabled` | `false` | 是否创建 `PodDisruptionBudget` |
| `podDisruptionBudget.minAvailable` | `1` | 最小可用副本数（也可在自定义 values 中改设 `maxUnavailable`） |
| `networkPolicy.enabled` | `false` | 是否创建 `NetworkPolicy` 收敛入站/出站流量 |
| `networkPolicy.dnsNamespace` | `"kube-system"` | 允许控制器 DNS 出站（TCP/UDP 53）的目标命名空间 |
| `networkPolicy.apiServerPorts` | `[443, 6443]` | 允许控制器访问 Kubernetes API Server 的出站 TCP 端口 |
| `networkPolicy.apiServerCIDRs` | `[]` | 可选 Kubernetes API Server 出站 CIDR 白名单 |
| `networkPolicy.metricsIngressFrom` | `[]` | 可选指标端口入站来源选择器（如 Prometheus / vmagent 命名空间） |
| `networkPolicy.webhookIngressFrom` | `[]` | 可选内置 Failover 准入 Webhook 端口（`9443`）入站来源选择器（留空不限制来源，生产建议收敛至 API Server / 控制面网段） |
| `networkPolicy.webhookPorts` | `[443]` | 允许控制器访问 Webhook 的出站 TCP 端口 |
| `networkPolicy.webhookCIDRs` | `[]` | 允许访问的外部 Webhook CIDR 列表（为空时按端口放行集群内 Webhook） |
| `networkPolicy.diagnosticPodIsolation.enabled` | `true` | 开启 `networkPolicy.enabled` 时是否为诊断 Job Pod 创建独立默认拒绝入站/出站的 `NetworkPolicy` |
| `networkPolicy.diagnosticPodIsolation.ingress` | `[]` | 可选诊断 Job Pod 额外放行的入站规则列表（如非 `hostNetwork` `GoldenPeer` 对端连接场景） |
| `networkPolicy.diagnosticPodIsolation.egress` | `[]` | 可选诊断 Job Pod 额外放行的出站规则列表（默认空，完全阻断内网与 `169.254.169.254` 云元数据访问） |

### 控制器核心与 L1 / L2 策略

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `controller.shardSelector` | `""` | 可选 Node 标签分片选择器（在 Informer 源头实现水平分片） |
| `controller.shardID` | `0` | 确定性哈希水平分片编号（`0 <= shardID < shardCount`） |
| `controller.shardCount` | `1` | 确定性哈希水平分片总数（`1` 关闭；`>1` 启用多主 Active-Active 分片，自动按 `<leaderElectionID>-shard-<id>` 隔离选主锁） |
| `controller.unhealthyConditions` | `"GPUXidError=True,RDMALinkDown=True,GPUHealthy=False"` | 触发 L1 确定性隔离的 `NodeCondition` 规则 |
| `controller.unhealthyTaintKey` | `"scclabs.dev/node-unhealthy"` | 确诊故障节点污点键（`NoSchedule`） |
| `controller.suspectedTaintKey` | `"scclabs.dev/node-suspected"` | 疑似故障节点临时污点键（`NoSchedule`） |
| `controller.poolSelector` | `""` | 默认节点池标签选择器（如 `node-role.kubernetes.io/gpu=true`） |
| `controller.maxUnhealthyPercent` | `5` | 池内同时隔离节点比例上限（`0`-`100`） |
| `controller.maxUnhealthyMin` | `1` | 小节点池隔离保底台数 |
| `controller.maxSuspectedPercent` | `-1` | 可选疑似节点（`scclabs.dev/node-suspected`）比例子上限（`0`-`100`，`-1` 关闭子上限并与确诊节点共享总额度；启用后将剩余池预算预留给 L1/确诊故障） |
| `controller.maxSuspectedMin` | `0` | 启用 `maxSuspectedPercent >= 0` 时的疑似节点保底台数（`maxSuspectedPercent=0` 时为精确固定台数封顶；始终被总预算上限钳位） |
| `controller.autoClearHealthy` | `false` | L1 故障条件全部恢复后是否自动移除永久污点 |
| `controller.enableAutoVerify` | `false` | 是否为带永久污点且标注 `nodehealth.scclabs.dev/auto-verify=true` 的节点自动发起上线验收 `Verify` 报告 |
| `controller.allowControlPlane` | `false` | 是否允许隔离控制面节点（默认禁用） |
| `controller.dryRun` | `false` | 演练模式：仅评估与记录，不修改节点污点或创建诊断 `Job` |
| `controller.reportTTL` | `"72h"` | 终态 `NodeReport` 自动 GC TTL（`"0"` 关闭） |
| `controller.conditionHoldDuration` | `"0s"` | L1 条件持续异常多久后才触发隔离 |
| `controller.diagnosticCooldown` | `"0s"` | 诊断通过后再次自动诊断的冷却时间 |
| `controller.flappingWindow` | `"24h"` | 诊断震荡统计时间窗 |
| `controller.maxDiagnosticsPerWindow` | `0` | 震荡时间窗内单节点最大自动诊断次数（`0` 关闭） |
| `controller.minDistinctTasks` | `2` | L2 聚合所需不同 `taskRef` 最小数量 |
| `controller.aggregationWindow` | `"30m"` | L2 聚合滑动时间窗 |
| `controller.requireDistinctNamespaces` | `false` | 多租户防刷：为 `true` 时，携带 `evidence-source=tenant-pod` 或事件桥接生成的 `Suspected` 报告按 `taskRef` 命名空间前缀去重计数 |
| `controller.trustedReportSources` | `""` | 默认可信基础设施 `NodeReport.spec.source` 白名单（逗号分隔，如 `"nodehealth-l1-condition,nodehealth-straggler"`）；命中且非租户/事件桥接来源的 `Suspected` 报告单条即可触发 L2 疑似封锁并跳过 `minDistinctTasks` |
| `controller.clusterName` | `""` | Webhook 载荷中的集群标识 |
| `controller.maxConcurrentReconciles` | `4` | 每个控制器的最大并发协调数 |
| `controller.kubeAPIQPS` | `50` | 访问 API Server 的客户端 QPS 上限 |
| `controller.kubeAPIBurst` | `100` | 访问 API Server 的客户端 Burst 上限 |

### L3 主动诊断 Job 配置

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `controller.diagnosticImage` | `""` | 默认诊断压测镜像 |
| `controller.diagnosticCommand` | `""` | 诊断命令（为空时默认 `all_reduce_perf -b 8M -e 256M -f 2 -g 1`） |
| `controller.diagnosticGPUCount` | `0` | 诊断 `Job` 请求的加速器数量（`0` 表示不申请加速器） |
| `controller.diagnosticAcceleratorResource` | `"nvidia.com/gpu"` | 加速器设备插件资源名（如 `amd.com/gpu`） |
| `controller.diagnosticRuntimeClassName` | `""` | 可选诊断 Pod `runtimeClassName`（如 `"nvidia"`，在 GPU 运行时非节点默认运行时必需） |
| `controller.allowedDiagnosticImagePrefixes` | `""` | 允许的诊断镜像前缀白名单（逗号分隔） |
| `controller.allowedDiagnosticHostPathPrefixes` | `""` | 允许 `DiagnosticProfile.storageTestPath` 挂载的宿主机目录前缀白名单（逗号分隔，留空默认完全禁止） |
| `controller.diagnosticStartTimeoutSeconds` | `1800` | 诊断 `Job` 排队等待容器启动的最大秒数（`0`–`86400`，`0` 关闭独立排队超时）；超时未启动保持疑似并转人工，不得判为确诊 |
| `controller.diagnosticImagePullGraceSeconds` | `60` | 诊断 Pod 调度后容忍 `ErrImagePull`/`ImagePullBackOff`/`RegistryUnavailable` 重试的宽限秒数（`0`–`3600`，`0` 立即失败转人工） |
| `controller.diagnosticTimeoutSeconds` | `300` | 诊断 `Job` 容器启动后的执行超时秒数（上限 `86400`） |
| `controller.diagnosticCPULimit` | `"2"` | 诊断容器默认 CPU 上限（`"0"` 或空关闭） |
| `controller.diagnosticMemoryLimit` | `"2Gi"` | 诊断容器默认内存上限（`"0"` 或空关闭） |
| `controller.diagnosticMaxCPULimit` | `"16"` | 跨所有 `NodeHealthPolicy` 的诊断容器 CPU 硬上限天花板（`"0"` 关闭上限；开启时禁止策略设 `"0"` 绕过） |
| `controller.diagnosticMaxMemoryLimit` | `"32Gi"` | 跨所有 `NodeHealthPolicy` 的诊断容器内存硬上限天花板（`"0"` 关闭上限；开启时禁止策略设 `"0"` 绕过） |
| `controller.diagnosticMaxTmpSizeLimit` | `"2Gi"` | 跨所有 `NodeHealthPolicy` 的诊断容器 `/tmp` 卷容量硬上限天花板（`"0"` 关闭上限） |
| `controller.diagnosticMaxShmSize` | `"16Gi"` | 跨所有 `NodeHealthPolicy` 的诊断容器 `/dev/shm` 容量硬上限天花板（`"0"` 关闭上限） |
| `controller.diagnosticShmSize` | `""` | 可选 `/dev/shm` 内存盘大小（如 `"4Gi"`） |
| `controller.diagnosticExtraResources` | `""` | 附加扩展资源（逗号分隔 `k=v`，如 `rdma/rdma_shared_device_a=1`） |
| `controller.diagnosticAllowIPCLock` | `false` | 是否为 RDMA/InfiniBand 压测授予 `IPC_LOCK` 能力 |
| `controller.diagnosticHostNetwork` | `false` | 是否为诊断 Pod 启用 `hostNetwork` |
| `controller.diagnosticRunAsNonRoot` | `false` | 是否强制要求诊断 Pod 以非 root 运行（开启时同时作为 `NodeHealthPolicy` 的安全上限） |
| `controller.diagnosticRunAsUser` | `0` | 启用 `diagnosticRunAsNonRoot` 时可选指定诊断 Pod 的非零数字 UID |
| `controller.diagnosticImagePullSecrets` | `""` | 私有诊断镜像拉取凭据 Secret 名称（逗号分隔） |
| `controller.diagnosticMetricOperator` | `"gte"` | 指标阈值比较操作符：`gte`（`>=`）或 `lte`（`<=`） |
| `controller.extraTolerationKeys` | `"nvidia.com/gpu"` | 诊断 `Job` 额外容忍的污点键（逗号分隔） |
| `controller.minMetricValue` | `0` | 诊断通过的指标阈值（`0` 跳过阈值校验） |

### 安全驱逐（Safe Drain）与 Webhook 通知

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `controller.drain.enabled` | `false` | 是否启用安全驱逐（仅作用于 `node-unhealthy` 节点） |
| `controller.drain.maxConcurrentDrains` | `2` | 并发驱逐节点上限 |
| `controller.drain.timeout` | `"30m"` | 单节点驱逐超时时间（超时不强杀 Pod） |
| `controller.drain.preDrainGracePeriod` | `"0s"` | 可选驱逐前宽限时长（`"0s"` 关闭）；开启后先置 `PreDrainWait` 并发出 `NodeDrainPending` 通知训练作业执行紧急 Checkpoint |
| `controller.drain.skipNamespaces` | `"kube-system,nodehealth-system"` | 驱逐时跳过的命名空间列表 |
| `controller.remediation.enabled` | `false` | 是否启用解耦式分级自愈编排控制器（作为全局安全上限，开启后才允许策略启用 `spec.remediation.enabled=true`） |
| `controller.eventBridge.enabled` | `true` | 是否启用 `SuspectedNodeFault` K8s Warning Event 桥接器（自动翻译为 `Suspected` `NodeReport`；关闭时不授予 `events.k8s.io/events` 的 `get/list/watch` 权限） |
| `controller.eventBridge.allowedControllers` | `"training,training-enhancer"` | 允许接入的 Event `reportingController` 白名单（逗号分隔，默认仅 `training` 与 `training-enhancer`，留空不限制） |
| `controller.eventBridge.allowedKinds` | `""` | 可选允许接入的 Event `regarding.kind` 白名单（逗号分隔，如 `"TrainTask,Pod"`，留空不限制） |
| `controller.eventBridge.allowedNamespaces` | `""` | 可选允许接入的 Event / `regarding` 命名空间白名单（逗号分隔，留空不限制） |
| `controller.eventBridge.maxAge` | `"30m"` | 事件桥接器接纳的历史 Event 最大年龄（`"0"` 关闭时间过滤） |
| `controller.failover.enabled` | `false` | 是否启用 Workload 级备机定向补位控制器（开启时额外授予集群范围 `pods` 只读权限） |
| `controller.failover.standbyTaintKey` | `"scclabs.dev/standby"` | 热备节点待命污点键（`NoSchedule`） |
| `controller.failover.reservedTaintKey` | `"scclabs.dev/reserved-for"` | 定向留机给故障 Workload 的污点键（`NoSchedule`） |
| `controller.failover.reservationTTL` | `"10m"` | 未认领定向备机租约的自动回池超时时间 |
| `controller.failover.victimRetentionWindow` | `"10m"` | Pod 异常退出/删除后在内存中保留主 Workload 身份的滑动窗口 |
| `controller.failover.targetResources` | `"nvidia.com/gpu,amd.com/gpu,huawei.com/Ascend910"` | 触发备机追踪与 Webhook 容忍注入的目标资源名（逗号分隔，`"*"` 表示全部非系统业务 Pod） |
| `controller.failover.stableOwnerLabels` | `"training.scclabs.dev/task,jobset.sigs.k8s.io/jobset-name,leaderworkerset.sigs.k8s.io/name,ray.io/cluster,training.kubeflow.org/job-name"` | 优先于 `ownerReferences` 推导稳定 Workload 身份的标签键列表 |
| `controller.failover.matchNodeLabels` | `"nvidia.com/gpu.product"` | 故障节点与替补备机必须严格匹配的机型标签键列表 |
| `controller.failover.topologyLabels` | `"topology.kubernetes.io/zone"` | 备机选址匹配的拓扑域标签键列表 |
| `controller.failover.allowCrossTopologyFallback` | `false` | 同拓扑无可用备机时是否允许跨拓扑降级选备机 |
| `controller.failover.standbyTargetPerTopology` | `0` | 默认每个机型+拓扑域在 `Verify` 验收通过后自动回填的目标热备节点数（`0` 关闭自动回填） |
| `controller.failover.minWorkloadPriority` | `""` | 可选触发备机定向留机的最小 Pod 优先级（留空不限制，防止低优实验任务耗尽稀缺热备池） |
| `controller.failover.webhook.enabled` | `false` | 是否启用内置 `admissionregistration.k8s.io/v1` Pod Mutating Webhook（`failurePolicy: Ignore`、`reinvocationPolicy: IfNeeded`） |
| `controller.failover.webhook.port` | `9443` | 内置 Pod Mutating Webhook 监听端口 |
| `controller.failover.webhook.timeoutSeconds` | `2` | Webhook 准入回调超时秒数 |
| `controller.failover.webhook.certDir` | `"/tmp/k8s-webhook-server/serving-certs"` | Webhook TLS 证书挂载目录 |
| `controller.failover.webhook.certName` | `"tls.crt"` | Webhook TLS 证书文件名 |
| `controller.failover.webhook.keyName` | `"tls.key"` | Webhook TLS 私钥文件名 |
| `controller.failover.webhook.secretName` | `""` | 可选自定义 Webhook TLS Secret 名称（留空时自动生成） |
| `controller.failover.webhook.caBundle` | `""` | 使用外部自定义 Webhook TLS Secret 时可选注入的 Base64 PEM CA Bundle（留空时自动尝试读取外部 Secret 的 `ca.crt`） |
| `controller.failover.webhook.certManager.enabled` | `false` | 是否使用 `cert-manager` 签发并自动注入 Webhook CA（关闭且 `secretName` 留空时由 Helm `genCA` 生成自签证书） |
| `controller.failover.webhook.certManager.issuerRef.name` | `"selfsigned-cluster-issuer"` | `cert-manager` Issuer / ClusterIssuer 名称 |
| `controller.failover.webhook.certManager.issuerRef.kind` | `"ClusterIssuer"` | `cert-manager` Issuer 类型 |
| `controller.webhook.url` | `""` | 外部告警 Webhook URL（默认要求 `https://`；与 `urlSecretName` 互斥） |
| `controller.webhook.urlSecretName` | `""` | 可选保存 Webhook URL 的 Secret 名称（只读挂载并支持热轮换，避免飞书/企微/钉钉/Slack 机器人 Token 暴露于容器启动参数；与 `url` 互斥） |
| `controller.webhook.urlSecretKey` | `"url"` | `urlSecretName` Secret 中保存 Webhook URL 的键名 |
| `controller.webhook.format` | `"generic"` | Webhook 报文格式适配器：`generic`（标准 JSON）、`feishu`（飞书交互卡片）、`dingtalk`（钉钉 Markdown）、`wecom`（企业微信 Markdown）或 `slack`（Slack / Mattermost 附件）；另提供独立外部 Adapter 示例，见 [docs/integrations/webhook-adapter](../../docs/integrations/webhook-adapter/README.md) |
| `controller.webhook.allowHTTP` | `false` | 是否放行明文 `http://` Webhook |
| `controller.webhook.allowPrivateIPs` | `false` | 是否放行私网/回环/CGNAT IP（链路本地、广播、NAT64 与多云元数据 IP 始终阻断） |
| `controller.webhook.allowProxy` | `false` | 是否允许 Webhook 出站请求读取 `HTTP_PROXY`/`HTTPS_PROXY` 环境变量代理（默认关闭以防绕过拨号层 SSRF IP 校验） |
| `controller.webhook.secretName` | `""` | 签名密钥 Secret 名称（只读挂载并支持热轮换：`generic`/`wecom`/`slack` 生成 `X-NodeHealth-Signature` 头，`feishu` 自动注入卡片 `timestamp`+`sign`，`dingtalk` 自动追加 URL `timestamp`+`sign`）。注意企业微信官方群机器人以 URL 中 `key` 鉴权、不校验该头，`wecom` 模式下该签名仅对自建网关有意义 |
| `controller.webhook.secretKey` | `"secret"` | Secret 中保存签名密钥的键名 |
| `controller.webhook.authHeaderSecretName` | `""` | 可选 `Authorization` 请求头 Secret 名称（只读挂载，支持热轮换） |
| `controller.webhook.authHeaderSecretKey` | `"authorization"` | Secret 中保存 `Authorization` 值的键名 |
| `controller.webhook.events` | `""` | 订阅事件列表（默认含隔离/熔断/诊断失败/诊断未执行转人工/驱逐/驱逐超时/恢复/震荡/备机耗尽事件）；未知事件名会在启动时校验报错 |
| `controller.webhook.timeout` | `"5s"` | 单次 Webhook 请求超时 |
| `controller.webhook.maxAttempts` | `3` | 单个事件最大投递次数（含首次），耗尽后丢弃并计入 `nodehealth_webhook_events_total{result="failed"}` |
| `controller.webhook.initialBackoff` | `"1s"` | 首次失败后的重试退避，后续每次翻倍 |
| `controller.webhook.maxBackoff` | `"30s"` | 重试退避上限，同时作为服务端 `Retry-After` 延迟的上限（必须 ≥ `initialBackoff`） |
| `controller.webhook.circuitFailureThreshold` | `5` | 连续失败事件数达到该值后打开熔断器 |
| `controller.webhook.circuitCooldown` | `"30s"` | 熔断器打开后等待多久允许一次半开探测 |
| `controller.webhook.queueSize` | `256` | 异步投递队列容量，队列满时丢弃并计入 `nodehealth_webhook_dropped_total` |

### 运行期慢节点侦测组件（`nodehealth-straggler`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `stragglerDetector.enabled` | `false` | 是否部署独立运行期慢节点同侪离群检测器 `Deployment`（最小只读 RBAC，不含 `nodes: patch` 权限） |
| `stragglerDetector.dryRun` | `true` | 演练模式：仅评估并输出日志与指标，不创建 `Suspected` `NodeReport`（建议先演练 1–2 周校准阈值） |
| `stragglerDetector.replicaCount` | `1` | 慢节点检测器副本数 |
| `stragglerDetector.leaderElection` | `true` | 是否为慢节点检测器启用选主 |
| `stragglerDetector.leaderElectionID` | `"nodehealth-straggler.scclabs.dev"` | 慢节点检测器选主 `Lease` 锁名称 |
| `stragglerDetector.serviceAccountName` | `"nodehealth-straggler"` | 慢节点检测器独立 `ServiceAccount` 名称 |
| `stragglerDetector.prometheusURL` | `""` | Prometheus / VictoriaMetrics 基础地址（启用时必填，如 `http://vmsingle.mon.svc:8428`） |
| `stragglerDetector.prometheusTimeout` | `"15s"` | 单次 PromQL 查询 HTTP 超时 |
| `stragglerDetector.prometheusCAFile` | `""` | 可选 Prometheus TLS CA 证书路径 |
| `stragglerDetector.prometheusCASecretName` | `""` | 可选 Prometheus TLS CA 证书 Secret 名称（只读挂载至容器并自动注入 `--prometheus-ca-file`） |
| `stragglerDetector.prometheusCAKey` | `"ca.crt"` | `prometheusCASecretName` 中 CA 证书键名 |
| `stragglerDetector.prometheusBearerTokenFile` | `""` | 可选 Prometheus 请求 Bearer Token 文件路径 |
| `stragglerDetector.prometheusBearerTokenSecretName` | `""` | 可选 Prometheus Bearer Token Secret 名称（只读挂载至容器并自动注入 `--prometheus-bearer-token-file`） |
| `stragglerDetector.prometheusBearerTokenKey` | `"token"` | `prometheusBearerTokenSecretName` 中 Token 键名 |
| `stragglerDetector.prometheusInsecureSkipVerify` | `false` | 是否跳过 Prometheus TLS 证书校验（仅集群内部自签测试使用） |
| `stragglerDetector.promNodeLabel` | `"Hostname"` | DCGM 指标中标识 Kubernetes 节点名的主标签键 |
| `stragglerDetector.promRDMANodeLabel` | `"instance"` | RDMA 指标中标识节点名或 `IP:port` 的主标签键 |
| `stragglerDetector.evalInterval` | `"60s"` | 同侪离群评估周期 |
| `stragglerDetector.minPeerNodes` | `4` | 执行同侪比较所需的同一作业角色最小节点数 |
| `stragglerDetector.minWorkloadAge` | `"10m"` | 纳入同侪比较前 Pod 需持续运行的最小启动预热时间 |
| `stragglerDetector.minPeerMedianGPUUtil` | `30` | 同侪中位 GPU 利用率（%）低于该值时跳过本轮评估（过滤 Checkpoint / 空闲窗口） |
| `stragglerDetector.consecutiveBreaches` | `5` | 同一节点需连续命中离群判定多少个周期后才提交 `Suspected` `NodeReport` |
| `stragglerDetector.maxReportsPerEval` | `4` | 单轮评估最多创建的 `NodeReport` 数量上限 |
| `stragglerDetector.reportCooldown` | `"30m"` | 节点上次诊断放行（`last-cleared-at`）后再次提交慢节点报告的冷却时长 |
| `stragglerDetector.smClockRatio` | `0.80` | 节点最慢单卡 SM 频率低于同侪中位数该比例时判定为频率离群 |
| `stragglerDetector.intraNodeSMSkewRatio` | `0.80` | 活跃高负载节点本机最慢卡/最快卡 SM 频率比低于该比例时判定为单卡偏斜（覆盖 1–3 节点小作业；`0` 关闭） |
| `stragglerDetector.rdmaBWRatio` | `0.60` | 节点 RDMA 吞吐低于同侪中位数该比例时判定为带宽离群 |
| `stragglerDetector.rdmaMinPeerGbps` | `10` | 触发 RDMA 带宽离群判定所需的同侪中位最小吞吐（Gbps） |
| `stragglerDetector.rdmaErrPerSec` | `20` | 触发局域 RDMA 错误飙升判定的最小错误速率（/s） |
| `stragglerDetector.gpuUtilRatio` | `0.50` | 高负载同侪中节点 GPU 利用率低于同侪中位数该比例时判定为利用率卡顿 |
| `stragglerDetector.gpuUtilMinPeerPct` | `70` | 触发 GPU 利用率卡顿判定所需的同侪中位最小 GPU 利用率（%） |
| `stragglerDetector.tensorActiveRatio` | `0.50` | 节点 Tensor Core 活跃度低于同侪中位数该比例时判定为算力空转/通信卡死离群 |
| `stragglerDetector.tensorActiveMinPeer` | `0.20` | 触发 Tensor 活跃度离群判定所需的同侪中位最小活跃度（`0`–`1`） |
| `stragglerDetector.madZScore` | `3.5` | 鲁棒 MAD Z-Score 最小离群阈值 |
| `stragglerDetector.roleLabels` | `"training.scclabs.dev/role,jobset.sigs.k8s.io/replicatedjob-name,ray.io/node-type"` | 区分同一作业内异构角色的 Pod 标签键列表（逗号分隔） |
| `stragglerDetector.gpuModelLabel` | `"nvidia.com/gpu.product"` | 区分异构 GPU 机型的节点标签键 |
| `stragglerDetector.metricsPort` | `8080` | 慢节点检测器暴露 Prometheus 指标的 HTTP 端口 |
| `stragglerDetector.prometheusNamespace` | `"mon"` | 开启 `networkPolicy.enabled` 时允许访问监控后端的目标命名空间（留空不限制目标命名空间） |
| `stragglerDetector.prometheusPorts` | `[8428, 9090]` | 开启 `networkPolicy.enabled` 时允许访问监控后端的出站 TCP 端口列表 |
| `stragglerDetector.resources` | `requests: 25m/48Mi`, `limits: 200m/128Mi` | 慢节点检测器容器资源请求与上限 |

## 相关文档

- [部署指南](../../docs/deployment.md)
- [CRD 接口参考](../../docs/crd-reference.md)
- [配置与运维指南](../../docs/configuration.md)
- [安全与隔离架构](../../docs/security.md)
- [监控指标与可观测性](../../docs/observability.md)
