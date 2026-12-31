# 配置与运维指南

本文档说明 NodeHealth 的日常运维机制、L1 分级防护、多维诊断压测、安全驱逐（Safe Drain）、备机定向补位（Standby Failover）、运行期慢节点侦测、解耦式分级自愈编排、外部告警 Webhook 及大规模集群性能调优。分步安装与上线流程见 [部署指南](deployment.md)，完整 Helm 参数列表见 [charts/nodehealth/README.md](../charts/nodehealth/README.md)。

---

## Dry-Run 演练模式

在首次上线或调整 `unhealthyConditions`、`maxUnhealthyPercent`、`minMetricValue` 等规则时，可开启演练模式：

- CLI：`--dry-run=true`（全局最高强制演练开关，不可被单个 `NodeHealthPolicy` 覆盖为 `false`）
- Helm：`controller.dryRun=true`
- 单池灰度演练：在全局 `dryRun=false` 时，可在指定 `NodeHealthPolicy.spec.dryRun=true` 单独对该节点池开启 Shadow Mode 观察。

开启后，控制器完整执行规则匹配、L2 聚合与 `QuarantineBudget` 校验，但**不修改 Node 污点、不创建诊断 `Job`、不执行安全驱逐（Safe Drain）**，仅输出 Kubernetes Event、结构化日志与带 `dry_run="true"` 标签的 Prometheus 指标，便于灰度评估规则命中率。

---

## 运维逃生舱与隔离溯源注解

NodeHealth 通过 `nodehealth.scclabs.dev/*` 节点与 Pod 注解提供免隔离逃生舱与状态溯源：

| 注解键 | 作用对象 | 说明 |
| --- | --- | --- |
| `nodehealth.scclabs.dev/exempt: "true"` | Node | 运维逃生舱：豁免 L1/L2/L3 自动隔离与安全驱逐 |
| `nodehealth.scclabs.dev/auto-verify: "true"` | Node | 上线自动预检标记：开启 `--enable-auto-verify` 后，对携带永久污点且无活跃 L1 故障的节点自动触发 `action: Verify` 验收压测，触发后自动清理该注解 |
| `nodehealth.scclabs.dev/quarantine-reason` | Node | 隔离时自动写入的故障原因，解封时自动清理 |
| `nodehealth.scclabs.dev/quarantine-source` | Node | 隔离时自动写入的触发层级或来源报告，解封时自动清理 |
| `nodehealth.scclabs.dev/quarantined-at` | Node | 隔离生效的 RFC3339 时间戳，解封时自动清理 |
| `nodehealth.scclabs.dev/manual-intervention-reason` | Node | 压测未能运行（排队超时、镜像拉取失败、容器启动错误等）时写入的人工介入原因；保持 `scclabs.dev/node-suspected` 污点并阻断重复拉起必败诊断 `Job`，解封/升级确诊/`retry` 时自动清理 |
| `nodehealth.scclabs.dev/last-cleared-at` | Node | 最近一次诊断通过（`Cleared`）的 RFC3339 时间戳（用于冷却期判定） |
| `nodehealth.scclabs.dev/last-patrolled-at` | Node | 最近一次空闲巡检（`action: Patrol`）通过的 RFC3339 时间戳（不写入 `diag-history`，避免触发震荡保护） |
| `nodehealth.scclabs.dev/diag-history` | Node | 震荡时间窗内近期诊断通过时间戳列表（逗号分隔） |
| `nodehealth.scclabs.dev/evidence-source` | NodeReport | 事件桥接器从上游 Event 透传的证据来源标识（如 `tenant-pod`），供审计与多租户跨命名空间聚合策略使用 |
| `nodehealth.scclabs.dev/drain-state` | Node | 安全驱逐状态：`PreDrainWait` / `Draining` / `Drained` / `Timeout`（移除永久污点后自动清理） |
| `nodehealth.scclabs.dev/drain-started-at` | Node | 安全驱逐开始的 RFC3339 时间戳 |
| `nodehealth.scclabs.dev/drain-pending-at` | Node | Pre-Drain 紧急 Checkpoint 宽限窗口开始的 RFC3339 时间戳 |
| `nodehealth.scclabs.dev/drain-evict-after` | Node | Pre-Drain 宽限窗口截止、开始执行 Pod Eviction 的 RFC3339 时间戳 |
| `nodehealth.scclabs.dev/skip-pre-drain: "true"` | Node | 跳过 Pre-Drain 宽限窗口立即执行安全驱逐 |
| `nodehealth.scclabs.dev/remediation-action` | Node | 解耦式分级自愈请求的动作：`GPUReset` / `RestartRuntime` / `NodeReboot` |
| `nodehealth.scclabs.dev/remediation-state` | Node | 自愈状态机状态：`Requested` / `InProgress` / `Succeeded` / `Failed` / `Verifying` / `Exhausted` |
| `nodehealth.scclabs.dev/remediation-step` | Node | 当前自愈阶梯从 0 开始的步骤索引 |
| `nodehealth.scclabs.dev/remediation-requested-at` | Node | 当前自愈步骤下发的 RFC3339 时间戳 |
| `nodehealth.scclabs.dev/remediation-history` | Node | 防循环窗口内历史自愈尝试时间戳列表（逗号分隔，解封保留用于 24h 防重复重启） |
| `nodehealth.scclabs.dev/remediation-verify-report` | Node | 自愈后自动创建的 `action: Verify` `NodeReport` 名称 |
| `nodehealth.scclabs.dev/repair-required: "true"` | Node | 自动自愈阶梯已耗尽且验证仍失败，需要人工硬件检修/RMA |
| `nodehealth.scclabs.dev/no-drain: "true"` | Pod | 安全驱逐时跳过该 Pod |
| `nodehealth.scclabs.dev/failover-victim` | Node / NodeReport | 备机定向补位记录的故障主 Workload 身份短哈希，防 Pod 快速退出或重启后丢失（仅在 `--enable-failover=true` 时写入） |
| `nodehealth.scclabs.dev/failover-victim-priority` | Node | 备机定向补位记录的故障主 Workload 优先级快照，用于热备抢占/优先级门槛校验（仅在 `--enable-failover=true` 时写入，解封时自动清理） |
| `nodehealth.scclabs.dev/failover-allocated` | Node | 故障节点的备机分配幂等结果（`<faultToken>:<spareNode\|none>`），解封时自动清理 |
| `nodehealth.scclabs.dev/reserved-until` | Node | 备机定向留机租约截止 RFC3339 时间戳，超时自动归还热备池 |
| `nodehealth.scclabs.dev/reserved-at` | Node | 备机定向留机开始 RFC3339 时间戳（用于观测认领延迟） |
| `nodehealth.scclabs.dev/reserved-for-bad-node` | Node | 定向留机关联的触发故障节点与令牌（`<badNode>/<faultToken>`），保障崩溃恢复不重复留机 |
| `scclabs.dev/failover-eligible: "false"` | Pod / Job / JobSet（Label） | 显式声明退出备机定向补位与 Webhook 容忍注入 |

---

## L1 分级条件规则、容量漂移守卫与拓扑域关联熔断

在基础 `unhealthyConditions` 之外，`NodeHealthPolicy` 还提供三项面向大规模 AI GPU/RDMA 集群的 L1 增强防护：

- **硬/软条件分级（`spec.conditionRules`）**：为不同 `NodeCondition` 分别指定动作与独立 `holdDuration`：
  - `action: QuarantineUnhealthy`（硬故障，如致命 Xid `48/64/69/74/79/95/119/120/140/149`、RDMA 断链、主机 MCE/PCIe AER）：经域关联与 `QuarantineBudget` 校验后立即施加 `scclabs.dev/node-unhealthy`；
  - `action: QuarantineSuspected`（亚健康劣化，如可重置 Xid `63/92/94`、`GPUThrottled`、`RDMADegraded`、`StorageSlowIO`、`GPUZombieProcess`）：施加更长防抖并自动生成可信 `Suspected` `NodeReport`（`source: nodehealth-l1-condition`），走非破坏性 L2 疑似隔离与 L3 压测复核，绝不直接中断在途训练任务；
  - 同一策略中 `QuarantineUnhealthy` 规则始终优先于 `QuarantineSuspected` 裁决，确保硬故障绝不被慢节点长防抖阻塞。
- **GPU / RDMA 容量漂移守卫（`spec.expectedAllocatable`）**：监控 `Ready` 节点的 `status.allocatable` 扩展设备资源（如 8 卡节点掉成 7 卡或 HCA 数量不足），持续低于基线超过 `holdDuration`（默认 `2m`）后按配置执行 `QuarantineUnhealthy` 或 `QuarantineSuspected`（原因 `CapacityDeficit`），防止半残节点持续承接分布式任务。
- **拓扑域关联故障熔断（`spec.budget.domainCorrelation`）**：按 `topologyLabels`（如 ToR 交换机、机柜 Rack、SuperPOD SU）维护内存滑窗，当 `window` 内同拓扑域爆发 `>= minAffectedNodes`（或达到 `maxDomainPercent`）台同类故障时，判定疑似公共设施故障，自动暂停同域后续级联隔离并去重发送 `DomainFaultDetected` Event 与 Webhook，保护全池配额与热备池不被刷空。

---

## 防抖动与震荡保护

为降低瞬时抖动误报并避免问题节点在“隔离 → 诊断通过 → 再次上报”之间反复震荡消耗算力，控制器提供三项保护参数（支持全局配置及 `NodeHealthPolicy` 按池覆盖）：

- **L1 条件持续保持时长**：`--condition-hold-duration`（`controller.conditionHoldDuration`，默认 `0s`）。要求异常 `NodeCondition` 持续保持超过该时长后才施加永久污点。
- **诊断通过后冷却期**：`--diagnostic-cooldown`（`controller.diagnosticCooldown`，默认 `0s`）。节点诊断通过（`Cleared`）后，在冷却期内不再对新的疑似报告重复拉起自动诊断。
- **诊断频次熔断（Flapping Protection）**：`--flapping-window`（`controller.flappingWindow`，默认 `24h`）与 `--max-diagnostics-per-window`（`controller.maxDiagnosticsPerWindow`，默认 `0` 关闭）。当单节点在时间窗内自动诊断通过次数达到上限时停止自动诊断并递增 `nodehealth_node_flapping_total` 指标，等待人工介入排查。

---

## L3 主动诊断 Job 硬件压测配置

当节点触发 L3 诊断时，控制器在 `--diagnostic-namespace`（Helm 部署下为 Release 所在命名空间）内创建独占诊断 `batch/v1 Job`，仅通过 `NodeAffinity` 调度至目标节点，排队等待在途任务自然结束并释放加速器后再执行压测。

### 硬件与资源适配

- **多厂商加速器与运行时适配**：通过 `--diagnostic-accelerator-resource`（`controller.diagnosticAcceleratorResource`，默认 `nvidia.com/gpu`）指定设备插件资源名（例如 `amd.com/gpu`），配合 `--diagnostic-gpu-count`（`controller.diagnosticGPUCount`）声明申请数量；若 GPU 容器运行时非节点默认运行时，可通过 `--diagnostic-runtime-class-name`（`controller.diagnosticRuntimeClassName`，如 `nvidia`）或 `DiagnosticProfile.runtimeClassName` 指定 `RuntimeClass`。
- **默认 `/tmp` 可写卷、资源限额与硬天花板**：在保持 `readOnlyRootFilesystem: true`、`enableServiceLinks: false`、`shareProcessNamespace: false` 的前提下，诊断容器默认挂载有界 `/tmp` `EmptyDir`（`256Mi`，可在 `DiagnosticProfile.tmpSizeLimit` 覆盖或设 `"0"` 关闭），避免 `dcgmi` / CUDA JIT / OpenMPI 等工具因只读根文件系统崩溃；通过 `--diagnostic-cpu-limit`（默认 `"2"`）与 `--diagnostic-memory-limit`（默认 `"2Gi"`）设置默认限额，并通过 `--diagnostic-max-cpu-limit` / `--diagnostic-max-memory-limit` / `--diagnostic-max-tmp-size-limit` / `--diagnostic-max-shm-size` 与 `--diagnostic-run-as-non-root` 约束策略上限。
- **环境变量与多指标规则**：可在 `NodeHealthPolicy` 的 `DiagnosticProfile.env` 中声明纯字面量环境变量（如 `NCCL_IB_HCA`、`NCCL_DEBUG`、`UCX_NET_DEVICES`），并通过 `metricRules` 定义多指标联合校验（支持 `gte`、`lte`、`eq` 及 `required` 约束）。
- **双阶段超时、未运行转人工与低优先级巡检让出**：通过 `--diagnostic-start-timeout-seconds`（默认 `1800`）与 `--diagnostic-image-pull-grace-seconds`（默认 `60`）（可在 `DiagnosticProfile.startTimeoutSeconds` / `imagePullGraceSeconds` 按池覆盖）将排队/拉镜像阶段与容器启动后的执行超时 `--diagnostic-timeout-seconds`（默认 `300`，上限 `86400`）解耦。当压测因排队超时、不可调度、镜像拉取失败（`ErrImagePull`/`ImagePullBackOff`/`InvalidImageName`）、容器启动配置错误（`CreateContainerConfigError`/`StartError`）或未运行即失败时，控制器**严格保持节点原隔离态（`Report` 保持 `scclabs.dev/node-suspected`、写入 `manual-intervention-reason` 注解防重试风暴，`Verify` 保持 `node-unhealthy`，`Patrol` 保持无污点），将报告收口为 `Inconclusive` 并发出 `DiagnosticInconclusive` Event/Webhook/指标告警转人工，绝不误判为确诊**；针对 `action: Patrol` 正常占卡让出，仍可通过 `priorityClassName` 与 `pendingTimeoutSeconds`（`0`–`3600` 秒）优雅让出为 `Cleared(NodeBusy)`。
- **多卡 NCCL 与 RDMA 增强**：按需开启 `/dev/shm` 内存盘（`diagnosticShmSize`）、RDMA 扩展资源（`diagnosticExtraResources`，逗号分隔 `k=v`）、`IPC_LOCK` 能力（`diagnosticAllowIPCLock`）、`hostNetwork`（`diagnosticHostNetwork`）与私有镜像拉取凭据（`diagnosticImagePullSecrets`）。
- **无 Shell 直连执行**：在 `NodeHealthPolicy` 的 `DiagnosticProfile.args` 中直接声明参数列表（或提供多元素 `command`），控制器将直接执行命令而不包裹 `/bin/sh -c`，消除 Shell 注入面。
- **多维基准诊断镜像与 `GoldenPeer` 联机压测**：推荐直接配合 [images/nodehealth-diag](../images/nodehealth-diag/README.md)（`ghcr.io/scclabs/nodehealth-diag`）按 `matchReasons` 路由五套标准化基准（`idle-patrol`、`gpu-deep-verify`、`rdma-fabric-check`、`slow-node-verify`、`onboarding-full-verify`），统一遵循 **Collect-All, Emit-JSON, Exit-0** 契约（子项独立超时、全量输出指标交由 `metricRules` 精确判定）。若启用了 Standby Failover，可在 `DiagnosticProfile` 设置 `peerMode: GoldenPeer` 自动借用一台健康空闲同机型热备节点作为跨节点 RDMA 压测对端（绝不向对端打故障污点；无可用热备时按 `peerFallbackMode` 回退本地 `loopback` 或转 `Inconclusive`）。阈值标定流程见 [部署指南](deployment.md#43-shadow-mode-阈值标定避免误杀健康节点)。
- **白名单存储压测目录**：如需在 L3 诊断中对本地 NVMe 或共享存储运行 `fio` 等基准测试，可通过 `--allowed-diagnostic-hostpath-prefixes`（`controller.allowedDiagnosticHostPathPrefixes`，默认空即禁用）配置允许挂载的宿主机目录前缀，并在 `DiagnosticProfile.storageTestPath` 指定具体路径（按 `HostPathDirectory` 挂载并自动注入 `DIAG_STORAGE_PATH`）。

### 指标输出格式与阈值校验

诊断容器退出成功后，控制器从 Pod 日志按时间顺序提取全部指标写入 `NodeReport.status.metrics`，并将最后一项写入主指标 `NodeReport.status.metric`（当诊断 `Job` 失败或超时时，控制器亦会以 Best-Effort 方式采集已输出的部分指标写入 `NodeReport.status.metrics` 并在 Webhook 的 `metrics` 数组与 `metric` 字段中透传，便于定位故障现场），支持三种日志格式：

1. **JSON Marker**（单行 JSON，推荐用于自定义压测脚本与多指标输出）：
   ```json
   {"metric":{"name":"rdma-bw","value":182.4,"unit":"GB/s"}}
   ```
2. **`nccl-tests` 标准汇总行**：
   ```text
   # Avg bus bandwidth    : 185.62
   ```
3. **`STREAM` 主机内存 Triad 汇总行**（自动换算为 `host_mem_bw_gbps` / `GB/s`）：
   ```text
   Triad:          215400.0     0.0110     0.0109     0.0112
   ```

当配置了 `--min-metric-value`（或 `DiagnosticProfile.minMetricValue`）时，控制器按 `--diagnostic-metric-operator`（`controller.diagnosticMetricOperator`，默认 `gte`）执行阈值判定：

- `gte`：要求实测值 `>=` 阈值（适用于带宽、吞吐、算力）。
- `lte`：要求实测值 `<=` 阈值（适用于延迟、丢包率、错误计数）。

---

## 可选安全驱逐（Safe Drain）

Safe Drain 默认关闭（`--enable-drain=false` / `controller.drain.enabled=false`）。启用后：

- **严格分层红线**：仅对确诊带有 `scclabs.dev/node-unhealthy` 永久污点的节点执行驱逐，**严禁驱逐**仅带 `scclabs.dev/node-suspected` 污点的节点。
- **Pre-Drain Checkpoint 宽限协同**：配置 `--drain-pre-grace-period`（或策略 `spec.drain.preDrainGracePeriod`）后，驱逐前先置 `drain-state: PreDrainWait` 并发出 `NodeDrainPending` Event 与 Webhook，为训练作业预留紧急 Checkpoint 时间；业务 Pod 提前退出则直接完成 `Drained`，到达 `drain-evict-after` 仍有残留再进入标准 Eviction（节点带 `nodehealth.scclabs.dev/skip-pre-drain: "true"` 可跳过等待）。
- **尊重 PDB、保护诊断 Pod 且不强杀**：通过 Kubernetes `policy/v1` Eviction API 排空业务 Pod，无条件跳过带 `nodehealth.scclabs.dev/managed-by=nodehealth-controller` 标签的诊断 Pod，并自动跳过 Mirror Pod、DaemonSet Pod、标记 `nodehealth.scclabs.dev/no-drain: "true"` 的 Pod 及 `skipNamespaces` 中的 Pod；达到超时后标记 `nodehealth.scclabs.dev/drain-state: Timeout` 并发出 `NodeDrainTimeout` 告警而不强制删除 Pod。
- **每池差异化覆盖**：在全局开启 `--enable-drain=true` 后，可通过 `NodeHealthPolicy.spec.drain` 按池开关自动驱逐或覆写 `timeout` / `skipNamespaces`。
- **并发受控**：通过 `--max-concurrent-drains`（默认 `2`）、`--drain-timeout`（默认 `30m`）与 `--drain-skip-namespaces`（默认 `kube-system,nodehealth-system`）控制排空节奏。
- **零全集群 Pod 缓存开销**：按需使用 `FieldSelector`（`spec.nodeName`）直接查询目标故障节点上的 Pod，不维护全集群 Pod Informer Cache。

---

## 备机定向补位（Standby Failover）

Standby Failover（`controller.failover.enabled=true`）面向按任务计费的共享 GPU 集群，通过 4 个标准 Kubernetes 原语实现跨 Workload 零侵入定向热备补位：

| 原语 | 键与格式 | 作用 |
| --- | --- | --- |
| **热备污点** | `scclabs.dev/standby=true:NoSchedule` | 拦截普通业务调度，放行 DaemonSet 与 `Patrol`/`Verify` 保活体检 |
| **定向留机污点** | `scclabs.dev/reserved-for=<id>:NoSchedule` | 节点确诊 `node-unhealthy` 后从同机型+同拓扑 `standby` 原子切换而来，仅放行受损 Workload `<id>` |
| **租约截止注解** | `nodehealth.scclabs.dev/reserved-until` | 定向留机租约超时时间（默认 `10m`），未认领到期自动归还 `standby` 池 |
| **准入容忍注入** | Pod Toleration `scclabs.dev/reserved-for=<id>:NoSchedule` | 开启 `controller.failover.webhook.enabled=true` 后由内置 Mutating Webhook（`failurePolicy: Ignore`）透明注入 |

关键行为与运维要点：

- **仅对确诊故障分配**：严禁在 `node-suspected` 阶段分配热备机，避免租户误报刷空热备池；可通过 `failover.minWorkloadPriority` 设定优先级门槛，避免低优实验任务占用稀缺热备。
- **自动回池**：原故障节点维修并通过 `action: Verify` 后，若同机型 + 同拓扑热备数低于 `standbyTargetPerTopology`，摘除 `node-unhealthy` 时自动原子打回 `scclabs.dev/standby=true:NoSchedule`。
- **工作负载退出补位**：对不希望参与热备补位的 Pod / Job / JobSet 添加标签 `scclabs.dev/failover-eligible: "false"`。

---

## 运行期慢节点侦测（`nodehealth-straggler`）

`nodehealth-straggler` 是同仓构建的独立可选只读组件（不含 `nodes: patch` 权限），用于识别单机硬件告警全绿、但在运行期明显拖慢整作业的隐性慢节点：

- **双路径侦测**：① 对运行满 `minWorkloadAge`（默认 `10m`）且规模 `>= minPeerNodes`（默认 `4`）的同作业同角色同机型节点执行 Median + MAD 横向离群比较（覆盖最慢卡 `sm_clock`、`rdma_bw`、`rdma_err`、`gpu_util` 与 `tensor_active`），自动跳过低负载/Checkpoint 期并内置多数派反毒化与连续 `consecutiveBreaches` 周期防抖；② 对所有高负载活跃 GPU 节点（含 1–3 节点小作业与推理节点）检测单机卡间 SM 频率偏斜（`intraNodeSMSkewRatio`，默认 `0.80`）。
- **与 L2/L3 闭环联动**：仅提交标准 `Suspected` `NodeReport`（`source: nodehealth-straggler`, `reason: SlowNode`）；配合 `trustedReportSources` / `NodeHealthPolicy.spec.aggregation.trustedSources` 跳过多任务计数，直接经 `maxSuspectedPercent` 熔断进入 `slow-node-verify` 专项压测。

---

## 解耦式分级自愈编排（Tiered Remediation）

当全局开启 `controller.remediation.enabled=true` 且策略启用 `spec.remediation.enabled=true` 时，控制器仅对确诊 `scclabs.dev/node-unhealthy` 节点按阶梯（`GPUReset` → `RestartRuntime` → `NodeReboot`）通过标准节点注解编排外部自愈 Agent，主控制器本身保持零特权、零新增 RBAC：

1. 控制器（默认等待 `drain-state == Drained` 后）写入 `remediation-action`、`remediation-state: Requested`、`remediation-step`、`remediation-requested-at` 并发出 `NodeRemediationRequested` Webhook。
2. 外部节点自愈 Agent 监听并认领执行，更新 `remediation-state` 为 `InProgress`，完成后置为 `Succeeded` 或 `Failed`。
3. 状态为 `Succeeded` 且节点 Ready + L1 硬故障恢复后，控制器自动创建 `action: Verify` 验收报告（置为 `Verifying`）；若单步失败、超时或验收未通过，则推进至下一阶梯。
4. 阶梯全部耗尽或达到 `window` 内 `maxAttemptsPerWindow` 防循环上限后，置 `remediation-state: Exhausted` 并打上 `nodehealth.scclabs.dev/repair-required: "true"`，同时发射 `NodeRepairRequired` Webhook 通知人工 RMA 检修。

---

## 外部告警 Webhook 通知

配置 `--webhook-url`（`controller.webhook.url`）或 `--webhook-url-file`（`controller.webhook.urlSecretName`，推荐用于隐藏 IM 机器人 URL 中的 Token）后，控制器以异步非阻塞有界队列（支持指数退避重试、连续失败熔断与停机有界队列排空）向外部系统推送告警通知：

- **内置多平台格式适配器（`--webhook-format` / `controller.webhook.format`）**：
  - `generic`（默认）：推送标准 `EventPayload` JSON（含 `cluster`、`policy`、`node`、`layer`、`reason`、`report`、`metric`、`metrics`、`message`），便于对接企业告警网关、工单系统或 CMDB；
  - `feishu`：原生直推飞书 / Lark 群自定义机器人彩色交互卡片，配置 `secretName` 时自动按飞书规范注入 `timestamp` + `sign`，并校验响应 `code == 0`（频控码自动退避重试）；
  - `dingtalk`：原生直推钉钉群自定义机器人 Markdown 消息，配置 `secretName` 时自动在请求 Query 追加毫秒级 `timestamp` + `sign`，并校验 `errcode == 0`；
  - `wecom`：原生直推企业微信群机器人 Markdown 消息（内置 UTF-8 字节安全截断确保不超过 `4096` 字节限制），并校验 `errcode == 0`；
  - `slack`：原生直推 Slack / Mattermost Incoming Webhook 分级配色附件消息。
- **默认订阅事件**：`NodeQuarantined`、`QuarantineBlockedByBudget`、`DomainFaultDetected`、`DiagnosticFailed`、`DiagnosticInconclusive`、`NodeDrainPending`、`NodeDrained`、`NodeDrainTimeout`、`NodeRecovered`（涵盖 L1 条件自愈、L3 `Verify` 复检通过及 L3 疑似压测通过解除 `node-suspected` 污点）、`NodeFlappingDetected`、`StandbyUnavailable`、`NodeRemediationRequested`、`NodeRepairRequired`（可通过 `controller.webhook.events` 自定义过滤，另可选订阅 `NodeSuspected`）；未知事件名会在启动校验阶段直接报错，不会静默忽略。
- **重试与熔断参数**：`--webhook-max-attempts`（默认 `3`，单个事件最大投递次数）、`--webhook-initial-backoff`（默认 `1s`，每次失败翻倍）、`--webhook-max-backoff`（默认 `30s`，同时作为服务端 `Retry-After` 延迟的上限）、`--webhook-circuit-failure-threshold`（默认 `5`）、`--webhook-circuit-cooldown`（默认 `30s`）、`--webhook-queue-size`（默认 `256`），对应 Helm 值 `controller.webhook.*`。面对企业微信/飞书/钉钉的分钟级频控，可通过调大 `maxAttempts`、`initialBackoff` 与 `maxBackoff` 让重试窗口覆盖限流周期（例如 `maxAttempts=5`、`initialBackoff=2s`、`maxBackoff=30s`）；控制器停止时正在退避等待的事件会被转入停机排空队列再尝试一次，不会直接丢弃（语义为至少一次，取消瞬间可能重复投递）。
- **请求头与鉴权**：`Content-Type: application/json`、`X-NodeHealth-Event: <event>`；在 `generic`/`wecom`/`slack` 模式下配置签名密钥时附加 `X-NodeHealth-Signature: sha256=<hex>`（注意企业微信官方群机器人仅以 URL 中的 `key` 鉴权、不校验该头，`wecom` 模式下的签名仅对自建网关或 `webhook-adapter` 有意义）；配置 `--webhook-auth-header-file`（`controller.webhook.authHeaderSecretName`）时热加载并附加 `Authorization` 请求头。
- **外部 Adapter（可选）**：若需要在控制器之外统一做多渠道路由、按目标去重或跨副本聚合，可使用仓库内置的独立 Adapter 示例（企业微信/飞书，含 Kubernetes 清单与部署步骤），见 [docs/integrations/webhook-adapter](integrations/webhook-adapter/README.md)。

Webhook 的 HTTPS 强制校验与 SSRF IP 阻断机制见 [安全与隔离架构](security.md#webhook-ssrf-防护与凭据安全)。

---

## 外部组件集成（NPD 与 `SuspectedNodeFault` 事件桥接）

NodeHealth 与 `node-problem-detector`（NPD）、DCGM、训练/推理工作负载算子、告警系统及外部调度器完全解耦，不内嵌任何外部 Chart 或组件：

- **L1 内核事件（NPD / DCGM）**：独立部署官方 NPD Chart，并参考 [docs/integrations/npd-rules-example.yaml](integrations/npd-rules-example.yaml)（以及 [docs/integrations/npd-plugins/](integrations/npd-plugins/) 中的参考自定义插件脚本）加载 GPU Xid / RDMA 断链与降级 / 存储挂载监控规则；任意可写入标准 `NodeCondition` 的检测器只需将条件名与状态写入 `--unhealthy-conditions`（或 `NodeHealthPolicy.spec.unhealthyConditions`）即可接入 L1 快路。
- **L2 疑似故障事件桥接（`SuspectedNodeFault`）**：默认开启（`--enable-event-bridge=true` / `controller.eventBridge.enabled=true`），使用服务端 `FieldSelector`（`reason=SuspectedNodeFault`）仅监听匹配的 `events.k8s.io/v1` Warning Event，自动将其归一化翻译为 `severity: Suspected`、`action: Report` 的 `NodeReport` 进入 L2 交叉聚合与 L3 压测闭环：
  - **节点识别**：优先读取 `related`（`kind: Node`），其次兼容直接挂载在节点上的 `regarding`（`kind: Node`，此时不提取 `taskRef` 防止绕过 `minDistinctTasks`）。
  - **字段提取与证据溯源**：`taskRef` 自动取 `event.namespace/regarding.name`（强制校验 `regarding.namespace` 为空或与 `event.namespace` 一致，防止跨命名空间伪造），`source` 取 `reportingController`；若 Event 携带 `nodehealth.scclabs.dev/evidence-source`、`evidence-source`（或兼容别名 `training.scclabs.dev/evidence-source`）注解，自动透传至 `NodeReport` 的 `nodehealth.scclabs.dev/evidence-source` 注解；若 `note` 采用 `node=<n> source=<s> reason=<r> ...: <detail>` 结构化前缀，自动提取 `reason=<r>` 作为 `NodeReport.spec.reason`（便于配合 `DiagnosticProfile.matchReasons` 路由压测），否则回退为 `SuspectedNodeFault`。
  - **多租户防刷与跨命名空间聚合**：通过 `--require-distinct-namespaces`（Helm：`controller.requireDistinctNamespaces`）或在 `NodeHealthPolicy.spec.aggregation.requireDistinctNamespaces: true` 开启跨命名空间去重计数；启用后，携带 `evidence-source=tenant-pod` 或由事件桥接生成的 `Suspected` 报告按 `taskRef` 命名空间前缀去重，防止单一租户在同一命名空间内批量提交失败任务触发 L2 临时隔离。
  - **去重与防护**：按 Event UID 生成确定性报告名并在同节点同 `taskRef` 存在活跃报告时自动去重；跳过不存在、控制面、豁免、池外及已确诊不健康节点；支持 `--event-bridge-allowed-controllers`（默认 `training,training-enhancer`，留空不限制）、`--event-bridge-allowed-kinds`、`--event-bridge-allowed-namespaces` 白名单与 `--event-bridge-max-age`（默认 `30m`）过滤。
- **周期复检、空闲巡检、跨节点 RDMA 锚点与多 Profile 样板**：参考 [docs/integrations/scheduled-verify-cronjob-example.yaml](integrations/scheduled-verify-cronjob-example.yaml) 定期复检已隔离节点、参考 [docs/integrations/idle-patrol-cronjob-example.yaml](integrations/idle-patrol-cronjob-example.yaml) 对健康空闲 GPU 池周期执行 `action: Patrol` 体检、参考 [docs/integrations/rdma-responder-example.yaml](integrations/rdma-responder-example.yaml) 部署跨机架 RDMA Responder 锚点，以及参考 [docs/integrations/policy-gpu-rdma-example.yaml](integrations/policy-gpu-rdma-example.yaml) 配置多 Profile 生产策略。

---

## 运维插件（`kubectl-nodehealth`）

通过 `make build-cli` 可构建轻量零常驻的 `kubectl` 插件 `bin/kubectl-nodehealth`（支持 Flag 与位置参数自由混排、分页大集群扫描、JSON 输出以及热备/定向留机状态展示；`retry` 默认校验节点带有疑似污点或人工介入注解，防止误隔离健康节点，可按需传 `--force`）：

```bash
kubectl nodehealth status
kubectl nodehealth status -l node-role.kubernetes.io/gpu=true -o json
kubectl nodehealth verify gpu-node-01 --watch
kubectl nodehealth patrol gpu-node-02 --reason IdlePatrol --watch
kubectl nodehealth retry gpu-node-01 --watch
kubectl nodehealth exempt gpu-node-01
kubectl nodehealth report gpu-node-01 --reason NCCLTimeout --task-ref ml/job-a
```

---

## 大规模缓存裁剪与性能调优

控制器针对大规模集群（万级至十万级节点）内置了多层内存与锁争用优化：

- **节点、报告与 Pod 缓存裁剪**：Informer Transform 自动裁剪 Node 的 `Images`、`VolumesAttached`、`VolumesInUse`、`Addresses`、`Capacity`、标准 `Allocatable` 资源（保留扩展设备资源如 `nvidia.com/gpu`、`rdma/hca` 以支撑 `expectedAllocatable` 容量漂移检测）、`NodeInfo`、`ManagedFields`、`last-applied-configuration`、高频噪声标签 `nvidia.com/gfd.timestamp` 及非 `nodehealth.scclabs.dev/` 注解；启用 `--shard-count > 1` 时，非本分片 `Node`、`NodeReport`、`Event` 与 Failover `Pod` 在缓存层即被剥离为空骨架（大幅降低单副本堆内存）；未开启 Failover 时 Pod 缓存严格收敛至诊断命名空间内带 `nodehealth.scclabs.dev/managed-by` 标签的诊断 Pod，开启 Failover 时业务 Pod 裁剪为 ~300B 超精简骨架。
- **GFD 噪声免疫、倒排选择器索引、O(S) 备机索引与零拷贝重索引**：`PolicyStore` 在不可变快照中预编译 `watchedLabelKeys`、`watchedConditions` 与等值标签倒排索引（多池匹配冷热路径均逼近 O(1)），通过 64 分片值类型 `ownerCache` 消除 `sync.Map` 装箱开销，并以 Informer Store 零拷贝迭代 + `reindexMu` 线性化执行 `Reindex`，避免策略变更时的全量 `NodeList` DeepCopy 风暴与并发污点丢失；`FailoverNodeIndex` 以锁外心跳剪枝 + O(S) 内存分桶索引与 O(1) 崩溃幂等表取代全集群 `NodeList` 扫描，`StandbyFailoverReconciler` 注册 Pod `spec.nodeName` Field Indexer 与零噪声 `PodPredicate` 消除全集群 Pod 扫描，同时通过 Node 删除监听与惰性 TTL 淘汰确保 `NodeVictimTracker` 零内存泄漏；`NodeReportReconciler` 为 `NodeReport`（`spec.nodeName`）、诊断 `Job`（`NodeLabel`）与诊断 `Pod`（`job-name`）均建立 Informer Field Indexer 实现 O(1) 关联检索，并在 Pod 缓存滞后时自动回退 `APIReader` 防止误判。
- **并发、水平分片、退避限流与抖动 GC**：可按集群规模调整 `--max-concurrent-reconciles`（默认 `4`）、`--kube-api-qps`（默认 `50`）、`--kube-api-burst`（默认 `100`）；所有控制器均内置指数退避 `RateLimiter`（`100ms` ~ `5m`），终态 `NodeReport` GC 叠加 0–5% 确定性哈希抖动防止集中打满 etcd；超十万至百万节点场景可配置 `--shard-selector`（按拓扑标签分片）或 `--shard-id` / `--shard-count`（基于 FNV-1a 的确定性多主水平分片，自动隔离选主锁、按分片统计 `ReportTracker` 指标并由 Shard 0 独占写回 `NodeHealthPolicy.status` 避免并发覆盖）。

## 相关文档

- [部署指南](deployment.md)
- [CRD 接口参考](crd-reference.md)
- [安全与隔离架构](security.md)
- [监控指标与可观测性](observability.md)
- [Helm Chart 部署与参数参考](../charts/nodehealth/README.md)
