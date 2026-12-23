# CRD 接口参考

NodeHealth 在 API Group `nodehealth.scclabs.dev/v1alpha1` 下提供两个集群级（`scope: Cluster`）自定义资源：`NodeReport` 与 `NodeHealthPolicy`。

---

## `NodeReport`（简称 `nr`）

`NodeReport` 用于由工作负载算子、外部检测组件或运维人员提交疑似/确诊节点故障，或对硬件维修后的节点发起复检放行。

### `spec` 字段

`NodeReport.spec` 创建后受 CRD CEL 规则校验不可变（`self == oldSelf`），防止跨节点篡改与事后提权。

| 字段 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `nodeName` | `string` | 是 | — | 目标节点名称，必须满足 DNS-1123 子域名格式（≤253 字符） |
| `reason` | `string` | 是 | — | 机器可读的故障分类标识（≤128 字符，如 `NCCLTimeout`、`SlowNode`） |
| `severity` | `string` | 否 | `Suspected` | 枚举 `Suspected` / `Confirmed`：`Suspected` 需经多任务聚合与诊断压测；`Confirmed` 可配合 `skipDiagnostic: true` 直接封锁 |
| `taskRef` | `string` | 否 | `""` | 受影响工作负载标识（≤253 字符，如 `namespace/traintask`）；空值统一折叠计为单一来源，防止匿名刷票绕过 `minDistinctTasks` 阈值 |
| `source` | `string` | 否 | `""` | 上报来源标签（≤128 字符，如 `user`、`trainjob`、`npd`、`dcgm`） |
| `evidence` | `string` | 否 | `""` | 可选诊断证据（≤2048 字符，如报错日志片段或 Xid 信息） |
| `action` | `string` | 否 | `Report` | 枚举 `Report` / `Verify` / `Patrol`：`Report` 提交故障；`Verify` 对已带 `scclabs.dev/node-unhealthy` 污点的维修节点执行复检压测；`Patrol` 对健康空闲节点执行无污点主动巡检 |
| `skipDiagnostic` | `bool` | 否 | `false` | `severity: Confirmed` 时跳过主动诊断并直接施加永久污点；CRD CEL 强制禁止 `action: Verify` 或 `action: Patrol` 与 `skipDiagnostic: true`、`taskRef` 非空或 `severity: Confirmed` 组合，同时禁止 `severity: Suspected` 搭配 `skipDiagnostic: true` |

### `status` 字段与生命周期

| 字段 | 说明 |
| --- | --- |
| `phase` | 生命周期阶段：`Pending`、`BlockedByBudget`、`Diagnosing`、`Cleared`（终态）、`ConfirmedUnhealthy`（终态）、`Inconclusive`（终态：压测未能运行，保持原隔离态并转人工） |
| `message` | 当前阶段或最终判决的可读说明 |
| `distinctTasks` | 聚合时间窗内上报同一节点的不同 `taskRef` 计数 |
| `diagnosticJob` | 关联的诊断 `batch/v1 Job` 引用（`namespace/name`） |
| `diagnosticStartedAt` | 诊断容器首次被观测到实际启动运行的时间戳，用于区分“压测未能运行”与“压测执行期失败/超时” |
| `metric` | **Deprecated（`v1beta1` 计划移除）**：诊断 `Job` 输出的主指标（`metrics` 的最后一项），包含 `name`、`value`、`unit` |
| `metrics` | 诊断 `Job` 按时间顺序解析出的全部指标列表 |
| `completedAt` | 进入终态（`Cleared` / `ConfirmedUnhealthy` / `Inconclusive`）的时间戳 |
| `observedGeneration` | 控制器最近一次协调处理的 `metadata.generation` |
| `conditions` | 标准 Kubernetes `Condition` 列表 |

### 维修后复检流程（`action: Verify`）

当带 `scclabs.dev/node-unhealthy` 永久污点的节点完成硬件维修后，可提交 `action: Verify` 的 `NodeReport`：

1. 控制器先校验节点上的 L1 确定性异常 `NodeCondition` 已全部恢复；若仍存在异常条件，拒绝放行并维持永久污点。
2. 通过 `NodeAffinity` 调度独占诊断 `Job` 执行复检压测（CRD CEL 禁止通过 `skipDiagnostic: true` 绕过）。
3. 仅当诊断成功且指标满足阈值时，控制器才移除 `scclabs.dev/node-unhealthy` 永久污点及隔离溯源注解，并将报告置为 `Cleared`。

### 空闲节点主动巡检流程（`action: Patrol`）

针对健康算力池中的空闲 GPU/RDMA 节点，可通过外部 CronJob（见 [docs/integrations/idle-patrol-cronjob-example.yaml](integrations/idle-patrol-cronjob-example.yaml)）或 `kubectl nodehealth patrol` 提交 `action: Patrol` 的 `NodeReport`：

1. **前置跳过**：若节点已带隔离污点（`AlreadyQuarantined`）、命中活跃 L1 异常条件（`UnhealthyConditionActive`）、已豁免/池外、或距上次 `last-patrolled-at` / `last-cleared-at` 仍在冷却期内（`InCooldown`），报告直接以 `Cleared` 结束。
2. **零污点启动与繁忙让出**：控制器**不施加 `scclabs.dev/node-suspected` 污点**，直接按匹配 `DiagnosticProfile`（建议设置低优先级 `priorityClassName` 与 `pendingTimeoutSeconds`）下发诊断 `Job`。若 `Job` 在 `pendingTimeoutSeconds` 内仍处于 `Pending`（被正式训练任务占卡），控制器删除该 `Job` 并以 `Cleared(NodeBusy)` 优雅让出。
3. **防震荡写回与熔断隔离**：巡检通过仅更新独立节点注解 `nodehealth.scclabs.dev/last-patrolled-at`（**不写入 `diag-history`**，不触发震荡保护），终态为 `Cleared(PatrolPassed)`；巡检失败（`Job` 失败或指标不达标）必须先通过 `QuarantineBudget`（5% 熔断）校验，预算允许时施加 `scclabs.dev/node-unhealthy` 永久污点并置为 `ConfirmedUnhealthy`，触发预算上限时转 `BlockedByBudget` 等待重试。

### 终态 TTL 自动回收（GC）

通过 `--report-ttl`（Helm：`controller.reportTTL`，默认 `72h`，设为 `0` 关闭），控制器自动删除已进入终态（`Cleared` / `ConfirmedUnhealthy` / `Inconclusive`）且无 Finalizer 的过期 `NodeReport`，防止长期运行导致 etcd 与 Informer 缓存膨胀。

### 使用示例

上报疑似节点故障（L2 聚合 + L3 压测）：

```yaml
apiVersion: nodehealth.scclabs.dev/v1alpha1
kind: NodeReport
metadata:
  name: nccl-timeout-gpu-node-01-job-a
spec:
  nodeName: gpu-node-01
  severity: Suspected
  reason: NCCLTimeout
  source: trainjob
  taskRef: ml-prod/llm-pretrain-a
  evidence: "NCCL WARN Call to connect returned Connection timed out"
```

维修后发起复检放行：

```yaml
apiVersion: nodehealth.scclabs.dev/v1alpha1
kind: NodeReport
metadata:
  name: verify-gpu-node-01
spec:
  nodeName: gpu-node-01
  action: Verify
  reason: PostRepairVerify
  source: ops
```

对健康空闲节点发起低侵入巡检：

```yaml
apiVersion: nodehealth.scclabs.dev/v1alpha1
kind: NodeReport
metadata:
  name: patrol-gpu-node-02
spec:
  nodeName: gpu-node-02
  action: Patrol
  reason: IdlePatrol
  source: idle-patrol-cronjob
```

---

## `NodeHealthPolicy`（简称 `nhp`）

`NodeHealthPolicy` 用于在异构 GPU/RDMA 集群中按 `nodeSelector` 与 `priority` 划分独立节点池，为每个节点池单独配置熔断预算、L1 检测条件、L2 聚合参数、防抖震荡保护与分级诊断套件。

### 路由与回退规则

- 当一个节点同时命中多个 `NodeHealthPolicy` 时，`spec.priority`（范围 `-10000` ~ `10000`，默认 `0`）数值更高者生效；优先级相同时按策略名称字典序决胜。
- 未命中任何 `NodeHealthPolicy` 的节点自动回退至全局 CLI / Helm 默认配置（见 [charts/nodehealth/README.md](../charts/nodehealth/README.md)）。
- 每个节点池的 `QuarantineBudget` 相互独立计算与熔断。

### `spec` 字段

| 字段 | 说明 |
| --- | --- |
| `priority` | 策略优先级（`-10000` ~ `10000`，默认 `0`） |
| `nodeSelector` | 标准 `LabelSelector`，匹配该节点池纳管的节点 |
| `unhealthyConditions` | 覆盖 L1 确定性异常 `NodeCondition` 列表（最多 32 项，如 `GPUXidError=True`，等价于 `action: QuarantineUnhealthy`） |
| `conditionRules` | 结构化 L1 分级条件规则列表（最多 32 项 `ConditionPolicyRule`，按 `type` 唯一且不可与 `unhealthyConditions` 重复）；支持为慢节点/性能退化条件配置 `action: QuarantineSuspected`（不杀在途任务、自动生成可信 `NodeReport` 走 L2+L3 复核）以及单条规则独立 `holdDuration` |
| `conditionHoldDuration` | L1 异常条件持续保持时长，避免瞬时抖动误隔离 |
| `autoClearHealthy` | L1 条件全部恢复后是否自动清除永久污点 |
| `dryRun` | 单池灰度演练开关（为 `true` 时该池仅记录事件/指标不打污点也不建诊断 `Job`；全局 `--dry-run=true` 始终优先不可被覆盖为 `false`） |
| `drain` | 单池安全驱逐覆盖：`enabled`（开启需受全局 `--enable-drain=true` 安全上限保护）、`timeout`、`preDrainGracePeriod`（驱逐前紧急 Checkpoint 宽限时长）、`skipNamespaces` |
| `budget` | 独立 `QuarantineBudget`：`maxUnhealthyPercent`（`0`-`100`，`0` 表示严格 `0%`，配合 `minAllowed: 0` 可冻结自动隔离）、`minAllowed`（`>=0`），可选疑似子上限 `maxSuspectedPercent`（`0`-`100`）与 `maxSuspectedMin`（`>=0`），以及可选拓扑域关联熔断 `domainCorrelation` |
| `expectedAllocatable` | 可选 GPU/RDMA 容量漂移守卫：要求 `Ready` 节点的 `status.allocatable` 满足 `resources` 最小数量基线（如 `{"nvidia.com/gpu": "8"}`，仅支持含 `/` 的扩展设备资源），持续低于基线超过 `holdDuration`（默认 `2m`）后按 `action`（`QuarantineUnhealthy` 默认 \| `QuarantineSuspected`）处置 |
| `remediation` | 可选解耦式分级自愈编排配置（开启需受全局 `--enable-remediation=true` 安全上限保护）：`enabled`、`steps`（有序 `action` 与 `timeout`）、`matchReasons`、`requireDrained`、`maxConcurrent`、`maxAttemptsPerWindow`、`window`、`triggerVerifyAfterRemediation` |
| `failover` | 可选节点池级备机补位与修好回池配置：`standbyTargetPerTopology`（修好自动回填目标备机数）与 `minWorkloadPriority`（抢占备机的最小 Workload Pod 优先级门槛） |
| `aggregation` | L2 聚合参数：`minDistinctTasks`（`>=1`）、`window`（必须 `> 0`）、`requireDistinctNamespaces`（可选布尔值，默认 `false`；为 `true` 时，携带 `evidence-source=tenant-pod` 或事件桥接生成的报告按 `taskRef` 命名空间前缀去重计数）与 `trustedSources`（最多 16 项可信基础设施 `NodeReport.spec.source` 白名单，如 `nodehealth-l1-condition`、`nodehealth-straggler`；命中且未携带租户/事件桥接标记的 `Suspected` 报告单条即触发 L2 疑似封锁并跳过 `minDistinctTasks`） |
| `cooldown` | 防震荡参数：`diagnosticCooldown`（`>=0`）、`flappingWindow`（`>=0`）、`maxDiagnosticsPerWindow`（`>=0`） |
| `diagnostics` | 诊断套件配置：`defaultProfile`（CRD CEL 准入校验必须存在于 `profiles` 中）与 `profiles`（最多 32 个 `DiagnosticProfile`，`name` 全局唯一） |

### `ConditionPolicyRule` 字段

| 字段 | 说明 |
| --- | --- |
| `type` | Kubernetes `NodeCondition.Type`（必填，1–128 字符，如 `GPUThrottled`、`RDMADegraded`、`StorageSlowIO`），同策略内不可重复 |
| `unhealthyStatus` | 触发动作的 `NodeCondition.Status`，枚举 `True` / `False` / `Unknown`（默认 `True`） |
| `action` | 命中后的分级处置动作，枚举 `QuarantineUnhealthy`（直接施加 `node-unhealthy` 永久污点，默认）或 `QuarantineSuspected`（不直接封杀在途任务，生成可信 `Suspected` `NodeReport` 交由 L2 疑似隔离与 L3 主动诊断复核） |
| `holdDuration` | 可选单条规则持续异常保持时长；留空时回退至 `spec.conditionHoldDuration` |
| `reportReason` | 可选 `action: QuarantineSuspected` 自动生成 `NodeReport.spec.reason` 的值（留空默认取 `type`，便于路由到 `DiagnosticProfile.matchReasons`） |

### `DiagnosticProfile` 字段

| 字段 | 说明 |
| --- | --- |
| `name` | 诊断套件名称（必填，≤63 字符，同策略内唯一） |
| `matchReasons` | 匹配 `NodeReport.spec.reason` 的列表（最多 32 项）；未命中时回退至 `defaultProfile` |
| `image` | 诊断容器镜像（必填，受全局 `--allowed-diagnostic-image-prefixes` 白名单约束） |
| `command` | 覆盖容器入口命令（最多 16 项） |
| `args` | 无 Shell 直连执行参数（最多 32 项）；设置 `args` 或多元素 `command` 时直接执行，不经过 `/bin/sh -c` |
| `gpuCount` | 请求的加速器设备数量 |
| `acceleratorResource` | 覆盖该套件请求的加速器设备插件资源名（如 `nvidia.com/gpu`、`amd.com/gpu`、`huawei.com/Ascend910`） |
| `runtimeClassName` | 覆盖诊断 Pod 的 `runtimeClassName`（如 `nvidia`）；留空继承全局 `--diagnostic-runtime-class-name` |
| `cpuLimit` | 覆盖诊断容器 CPU 上限（如 `"4"`）；留空继承全局 `--diagnostic-cpu-limit`，受 `--diagnostic-max-cpu-limit` 硬天花板约束（开启天花板时禁止设 `"0"` 绕过） |
| `memoryLimit` | 覆盖诊断容器内存上限（如 `"16Gi"`）；留空继承全局 `--diagnostic-memory-limit`，受 `--diagnostic-max-memory-limit` 硬天花板约束（开启天花板时禁止设 `"0"` 绕过） |
| `tmpSizeLimit` | 可写 `/tmp` `EmptyDir` 卷容量上限（默认 `"256Mi"`，`"0"` 禁用 `/tmp` 挂载），受 `--diagnostic-max-tmp-size-limit` 硬天花板约束 |
| `shmSize` | `/dev/shm` 内存盘上限（如 `4Gi`），受 `--diagnostic-max-shm-size` 硬天花板约束 |
| `storageTestPath` | 可选宿主机存储压测目录（规范非根绝对路径，按 `HostPathDirectory` 挂载并自动注入 `DIAG_STORAGE_PATH` 环境变量）；必须命中全局 `--allowed-diagnostic-hostpath-prefixes` 白名单（默认空即禁用） |
| `env` | 注入诊断容器的纯字面量环境变量映射（最多 32 项，如 `NCCL_IB_HCA`、`NCCL_DEBUG`） |
| `extraResources` | 附加扩展资源映射（最多 16 项，如 `rdma/rdma_shared_device_a: "1"`；若指定 `cpu`/`memory` 同样受全局天花板约束） |
| `allowIPCLock` | 是否授予 `IPC_LOCK` 能力（RDMA/InfiniBand 压测按需开启，受全局上限约束） |
| `hostNetwork` | 是否启用 `hostNetwork`（RDMA/InfiniBand 压测按需开启，受全局上限约束） |
| `runAsNonRoot` | 可选布尔值：为 `true` 时强制诊断 Pod 非 root 运行；当控制器开启 `--diagnostic-run-as-non-root=true` 时，策略不可将其设为 `false` |
| `imagePullSecrets` | 私有镜像拉取 Secret 名称列表（最多 16 项，单项 ≤253 字符） |
| `priorityClassName` | 可选诊断 Pod `PriorityClass` 名称（≤253 字符，需满足 DNS-1123 子域名格式；空闲巡检建议设为低优先级无抢占类如 `nodehealth-patrol-low`） |
| `pendingTimeoutSeconds` | 可选 `action: Patrol` 诊断 `Job` 处于 `Pending` 态的最大等待秒数（`0` ~ `3600`，`0` 关闭）；超时未调度说明节点被正式任务占用，自动删除 `Job` 并收口为 `Cleared(NodeBusy)` |
| `startTimeoutSeconds` | 可选诊断 `Job` 从创建到容器启动运行前的最大排队等待秒数（`0` ~ `86400`，留空继承全局 `--diagnostic-start-timeout-seconds`，`0` 关闭独立排队超时）；超时未运行保持疑似并收口为 `Inconclusive`，绝不判为确诊 |
| `imagePullGraceSeconds` | 可选诊断 Pod 调度后容忍 `ErrImagePull`/`ImagePullBackOff`/`RegistryUnavailable` 重试的宽限秒数（`0` ~ `3600`，留空继承全局 `--diagnostic-image-pull-grace-seconds`，`0` 立即失败转人工） |
| `timeoutSeconds` | 诊断容器启动后的执行超时秒数（`0` ~ `86400` 秒）；`Job.spec.activeDeadlineSeconds` 自动按 `min(timeoutSeconds + 排队预算, 86400)` 兜底 |
| `metricRules` | 结构化多指标联合阈值规则列表（最多 16 条，每条含 `name`、`operator`（`gte` / `lte` / `eq`）、`threshold`、`required`）；非空时优先生效 |
| `minMetricValue` | **Deprecated（`v1beta1` 计划收口至 `metricRules`）**：单指标阈值（字符串形式的十进制数） |
| `metricOperator` | **Deprecated（`v1beta1` 计划收口至 `metricRules`）**：单指标阈值比较方向 `gte` 或 `lte` |
| `peerMode` | 可选诊断对端模式：`SingleNode`（默认，仅在目标节点运行）或 `GoldenPeer`（从热备池临时借用一台健康空闲同机型 Standby 节点作为 RDMA/Fabric 联机压测对端） |
| `peerFallbackMode` | 当 `peerMode: GoldenPeer` 但无可用健康 Standby 节点时的回退策略：`FallbackLocal`（默认，自动回退至单机本地压测）或 `Inconclusive`（结束为 `Inconclusive(NoGoldenPeerAvailable)` 转人工） |
| `peerPort` | `GoldenPeer` 模式下对端 Responder 监听的起始 TCP 端口（`0`–`65535`，默认 `18515`） |

#### `domainCorrelation`（拓扑域关联故障熔断配置）

| 字段 | 说明 |
| --- | --- |
| `topologyLabels` | 标识共享故障域的 Node 标签键列表（1–4 项，如 `network.scclabs.dev/tor`、`topology.kubernetes.io/rack`、`nvidia.com/superpod-su`） |
| `window` | 滑窗突发关联统计窗口（默认 `2m`） |
| `minAffectedNodes` | 窗口内同域同类故障触发域熔断的最小独立节点数（`2`–`1000`，默认 `3`） |
| `maxDomainPercent` | 可选同域受影响节点占比触发阈值（`0`–`100`，`0` 关闭；需至少 2 台节点同时受影响才生效） |
| `cooldown` | 域级熔断触发后的抑制冷却时长（默认 `10m`） |

#### `expectedAllocatable`（GPU / RDMA 容量漂移守卫）

| 字段 | 说明 |
| --- | --- |
| `resources` | 必填最小可分配扩展资源映射（1–8 项，如 `{"nvidia.com/gpu": "8", "rdma/hca": "8"}`） |
| `action` | 持续缺卡后的动作：`QuarantineUnhealthy`（默认）或 `QuarantineSuspected` |
| `holdDuration` | 缺卡在 `Ready` 节点上需持续多久才触发隔离（默认 `2m`） |

#### `remediation`（解耦式分级自愈编排）

| 字段 | 说明 |
| --- | --- |
| `enabled` | 是否启用分级自愈编排（受全局 `--enable-remediation=true` 安全上限约束） |
| `steps` | 有序自愈阶梯（最多 4 步，每步含 `action` 枚举 `GPUReset` / `RestartRuntime` / `NodeReboot` 与单步 `timeout` 默认 `10m`） |
| `matchReasons` | 可选限制触发自愈的故障原因白名单（留空允许任意确诊隔离原因） |
| `requireDrained` | 下发自愈请求前是否必须等待 `drain-state == Drained`（开启 Drain 时默认 `true`） |
| `maxConcurrent` | 该池允许同时自愈的最大节点数（`1`–`100`，默认 `1`） |
| `maxAttemptsPerWindow` | 单节点在 `window` 内允许的最大自愈尝试次数（`1`–`10`，默认 `2`），超限即标 `repair-required=true` |
| `window` | 单节点自愈防循环滑动窗口（默认 `24h`） |
| `triggerVerifyAfterRemediation` | 外部 Agent 将自愈状态置为 `Succeeded` 且节点恢复后，是否自动创建 `action: Verify` 复检报告（默认 `true`） |

#### `failover`（备机补位配置）

| 字段 | 说明 |
| --- | --- |
| `standbyTargetPerTopology` | 节点经 `Verify` 验收通过摘除永久污点后，同机型+同拓扑域维持的目标热备节点数（含在途 `reserved` 节点，`0`~`100`，`0` 关闭自动回填） |
| `minWorkloadPriority` | 可选最小 Workload Pod `priority` 门槛：低于该优先级的故障作业不抢占稀缺热备节点 |

### `status` 字段

| 字段 | 说明 |
| --- | --- |
| `poolNodes` | 当前由该策略纳管的节点总数 |
| `quarantinedNodes` | 当前节点池内处于隔离状态的节点数 |
| `unhealthyNodes` | 当前节点池内带有永久故障污点（`scclabs.dev/node-unhealthy`）的节点数 |
| `suspectedNodes` | 当前节点池内带有临时疑似污点（`scclabs.dev/node-suspected`）的节点数 |
| `budgetLimit` | 当前池内允许同时隔离的最大节点数 |
| `suspectedBudgetLimit` | 当前池内允许同时处于疑似隔离状态的有效最大节点数（未配置疑似子上限时等于 `budgetLimit`） |
| `observedGeneration` | 最近一次协调处理的 `metadata.generation` |
| `conditions` | 标准 Kubernetes `Condition` 列表 |

### 使用示例

```yaml
apiVersion: nodehealth.scclabs.dev/v1alpha1
kind: NodeHealthPolicy
metadata:
  name: gpu-h100-pool
spec:
  priority: 100
  nodeSelector:
    matchLabels:
      node-pool: h100
  unhealthyConditions:
    - GPUXidError=True
    - RDMALinkDown=True
    - GPUHealthy=False
  conditionHoldDuration: 30s
  budget:
    maxUnhealthyPercent: 10
    minAllowed: 1
    maxSuspectedPercent: 5
    maxSuspectedMin: 0
  aggregation:
    minDistinctTasks: 2
    window: 30m
  cooldown:
    diagnosticCooldown: 1h
    flappingWindow: 24h
    maxDiagnosticsPerWindow: 3
  diagnostics:
    defaultProfile: nccl-allreduce
    profiles:
      - name: nccl-allreduce
        matchReasons:
          - NCCLTimeout
          - SlowNode
        image: registry.example.com/nodehealth/nccl-tests:latest
        command:
          - /usr/local/bin/all_reduce_perf
        args:
          - "-b"
          - "8M"
          - "-e"
          - "256M"
          - "-f"
          - "2"
          - "-g"
          - "8"
        gpuCount: 8
        shmSize: 4Gi
        extraResources:
          rdma/rdma_shared_device_a: "1"
        # 需控制器开启 --diagnostic-allow-ipc-lock=true（Helm: controller.diagnosticAllowIPCLock=true），否则策略编译会报 SecurityPolicyError
        allowIPCLock: true
        # 需控制器开启 --diagnostic-host-network=true（Helm: controller.diagnosticHostNetwork=true），否则策略编译会报 SecurityPolicyError
        hostNetwork: true
        timeoutSeconds: 600
        metricRules:
          - name: avg-bus-bandwidth
            operator: gte
            threshold: "150"
            required: true
```

## 相关文档

- [部署指南](deployment.md)
- [配置与运维指南](configuration.md)
- [安全与隔离架构](security.md)
- [Helm Chart 部署与参数参考](../charts/nodehealth/README.md)
