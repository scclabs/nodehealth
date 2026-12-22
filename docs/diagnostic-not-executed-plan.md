# L3 压测未能运行保护落地方案（保持疑似、告警转人工、不得判为确诊）

> **目标规则**：压测未能运行（排队超时、镜像拉取失败、容器配置/启动失败、准入拒绝等）→ **保持疑似，告警转人工，不得判为确诊**。
> **适用基线**：`origin/main`（`e3a3c30`，Chart/App `v0.5.0`），API Group `nodehealth.scclabs.dev/v1alpha1`。
> **红线约束**：严守 `AGENTS.md` 双污点分层与 `QuarantineBudget` 熔断红线；严禁手工编辑自动生成文件；零新增 Go 第三方依赖；零新增 RBAC 权限；100k 节点规模零性能回归。

---

## 1. 现状根因分析

当前 L3 诊断链路在“压测未能运行”场景下存在 4 处结构性缺口，导致故障节点被直接**误判为确诊（`ConfirmedUnhealthy`）并升级为永久污点 `scclabs.dev/node-unhealthy`**（若开启 Safe Drain 还会进一步驱逐业务 Pod）：

| 编号 | 现状代码位置 | 根因说明 | 导致的错误后果 |
| --- | --- | --- | --- |
| **G1** | `internal/nodehealth/diagnostic_job_builder.go:190-214` | 诊断 `Job` 仅设置单一 `ActiveDeadlineSeconds`（默认 `300s`），在 K8s 中从 Job 启动计时，**涵盖 Pod 排队等待释放 GPU 与拉取镜像时间** | 存量训练任务尚未结束，或拉取大镜像超过 5 分钟，K8s 直接触发 `JobFailed (DeadlineExceeded)` |
| **G2** | `internal/nodehealth/diagnostic_job.go:166-194,485-503` | `jobOutcome(job)` 仅判断 `JobFailed` 或 `Status.Failed > 0`，不区分 `DeadlineExceeded`、镜像/启动失败与压测容器实际运行后失败 | 任何 `JobFailed` 均无条件调用 `r.escalateNode(...)` 升级为 `scclabs.dev/node-unhealthy` |
| **G3** | `internal/nodehealth/cache.go:162-176` | `TransformPodForCache` 将 `pod.Status` 裁剪为仅剩 `Phase`，丢弃了 `Reason`、`Conditions` 与 `ContainerStatuses` | 控制器无法感知 `ErrImagePull`、`ImagePullBackOff`、`CreateContainerConfigError`、`StartError`、`Unschedulable`、`Evicted` 等未运行状态 |
| **G4** | `api/v1alpha1/nodereport_types.go:46-56`、`internal/notify/webhook.go:86-93`、`charts/nodehealth/templates/prometheusrule.yaml` | 缺少“诊断未得出结论需人工介入”的终态 `Phase`、节点防重入标记、Webhook 事件与即时告警规则 | 即使不升级确诊，也缺乏明确的转人工闭环、防重复建 Job 守卫与秒级告警通道 |

---

## 2. 核心设计原则

1. **Fail-Safe（正向运行举证）**：仅当存在**诊断容器曾实际启动运行**的正向证据（`report.Status.DiagnosticStartedAt != nil`，或诊断 Pod 容器 `State.Terminated` 具备非零 `StartedAt` 且非 `StartError`/`ContainerCannotRun`）且执行失败/运行超时/指标不达标时，才允许升级为 `ConfirmedUnhealthy`。无法证明压测曾运行的所有异常，一律归为 `Inconclusive`。
2. **双阶段超时解耦**：将“排队等待存量任务释放资源的时间（`startTimeoutSeconds`）”与“压测容器实际运行时间（`timeoutSeconds`）”彻底拆离，同时对镜像拉取失败提供独立短宽限期（`imagePullGraceSeconds`），实现既保护长时存量任务，又能快速发现基础设施故障。
3. **零权限与零依赖扩张**：复用现有 `diagnosticNamespace` 下已授予的 `pods: get;list;watch` 与 `jobs: delete` RBAC 权限，以及已按 `ManagedByLabel` 精准过滤的诊断 Pod Informer Cache，不引入任何新依赖或全集群 Pod Watch。
4. **向后兼容与操作闭环**：
   - `Patrol` 的既有 `pendingTimeoutSeconds`（正常占卡让出 `Cleared(NodeBusy)`）语义 100% 保留；
   - 保持疑似后自动防重入（避免后续上报死循环建必败 Job 与刷屏告警），同时提供零摩擦的人工恢复/复测路径。

---

## 3. 状态机与处置行为矩阵

### 3.1 `NodeReportPhase` 扩展

在 `api/v1alpha1/nodereport_types.go` 中新增终态 `ReportPhaseInconclusive`：

```go
// +kubebuilder:validation:Enum=Pending;BlockedByBudget;Diagnosing;Cleared;ConfirmedUnhealthy;Inconclusive
type NodeReportPhase string

const (
	ReportPhasePending            NodeReportPhase = "Pending"
	ReportPhaseBlockedByBudget    NodeReportPhase = "BlockedByBudget"
	ReportPhaseDiagnosing         NodeReportPhase = "Diagnosing"
	ReportPhaseCleared            NodeReportPhase = "Cleared"
	ReportPhaseConfirmedUnhealthy NodeReportPhase = "ConfirmedUnhealthy"
	ReportPhaseInconclusive       NodeReportPhase = "Inconclusive"
)

func (p NodeReportPhase) IsTerminal() bool {
	return p == ReportPhaseCleared ||
		p == ReportPhaseConfirmedUnhealthy ||
		p == ReportPhaseInconclusive
}
```

**为何选择终态 `Inconclusive` 而非非终态？**
- 终态会移除 Finalizer，避免报告被删除或 `ReportTTL` 过期 GC 时误触发 `cleanupActiveReportOnDeletion` 摘掉 `scclabs.dev/node-suspected` 污点；
- `kubectl nodehealth verify/patrol --watch` 遇到终态可立即退出并报错提示人工介入，不会阻塞直至 `--timeout`；
- 节点侧通过受控注解 `nodehealth.scclabs.dev/manual-intervention-reason` 承载“等待人工处理”状态，运维只需处理节点本身（修复后重试或直接解封/隔离），无需手动逐条清理历史 `NodeReport`。

### 3.2 完整状态流转图

```mermaid
flowchart TD
    D["Diagnosing (Job 已创建)"] --> A{"容器是否进入 Running?"}

    A -->|"否: 立即致命错误<br/>(InvalidImageName / CreateContainerConfigError /<br/>StartError / ContainerCannotRun / Evicted)"| INC["删除 Job -> Phase=Inconclusive<br/>Ready=False + Event + Webhook + Metric"]
    A -->|"否: 镜像拉取失败<br/>(ErrImagePull / ImagePullBackOff / RegistryUnavailable)<br/>超过 imagePullGraceSeconds"| INC
    A -->|"否: Patrol 正常排队<br/>超过 pendingTimeoutSeconds"| BUSY["删除 Job -> Phase=Cleared (NodeBusy)<br/>不打污点、不告警"]
    A -->|"否: Report/Verify 排队超过 startTimeoutSeconds<br/>或 Job DeadlineExceeded 且无运行证据"| INC
    A -->|"是: 持久化 Status.DiagnosticStartedAt"| RUN["压测运行中"]

    RUN -->|"容器退出 0 + 指标通过"| CLR["Phase=Cleared<br/>按 Action 解封或记录巡检通过"]
    RUN -->|"容器非零退出 / 运行超 timeoutSeconds / 指标不达标"| FAIL["Phase=ConfirmedUnhealthy<br/>经 QuarantineBudget 升级 node-unhealthy"]

    INC --> ACT{"按 Action 处置节点污点"}
    ACT -->|"Action=Report"| KEEP_SUSP["保持 scclabs.dev/node-suspected<br/>写入 manual-intervention-reason 注解<br/>结算同节点兄弟报告为 Inconclusive<br/>严禁升级 node-unhealthy"]
    ACT -->|"Action=Verify"| KEEP_UNH["保持 scclabs.dev/node-unhealthy<br/>不解封、不写 manual-intervention 注解"]
    ACT -->|"Action=Patrol"| KEEP_CLEAN["保持无污点（健康节点不隔离）<br/>严禁调用 escalatePatrolFailure"]
```

### 3.3 全场景处置行为矩阵

| `Action` | 进入 L3 前节点污点 | 压测未能运行原因 | 节点污点变化 | 节点注解变化 | `NodeReport.Status.Phase` | 结算兄弟报告 | 告警通知（Event / Webhook / Metric） |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `Report`（`Suspected`） | `node-suspected` | 排队超时 / 镜像拉取失败 / 容器启动失败 / 准入拒绝 / Job 创建被拒 | **保持 `node-suspected`**（绝不升级 `node-unhealthy`） | 写入 `manual-intervention-reason=<Reason>` | `Inconclusive`（`Ready=False`） | **是**（同节点活跃故障报告统一结算为 `Inconclusive`） | Warning Event + Webhook `DiagnosticInconclusive` + `verdict="inconclusive"` |
| `Report`（`Confirmed`, `skipDiagnostic=false`） | `node-suspected` | 同上 | **保持 `node-suspected`**（绝不跳过诊断升级） | 写入 `manual-intervention-reason=<Reason>` | `Inconclusive`（`Ready=False`） | **是** | 同上 |
| `Verify` | `node-unhealthy` | 同上 | **保持 `node-unhealthy`**（不解封） | 不变 | `Inconclusive`（`Ready=False`） | 否 | 同上 |
| `Patrol` | 无污点 | 正常排队超 `pendingTimeoutSeconds`（无镜像/启动异常） | 保持无污点 | 不变 | `Cleared`（`Reason=NodeBusy`） | 否 | 仅计 `patrol_busy`（既有逻辑不变） |
| `Patrol` | 无污点 | 镜像拉取失败 / 容器启动失败 / 未配 `pendingTimeoutSeconds` 却排队超时 | **保持无污点**（绝不打 `unhealthy` 或 `suspected`） | 不变 | `Inconclusive`（`Ready=False`） | 否 | Warning Event + Webhook `DiagnosticInconclusive` + `verdict="inconclusive"` |

---

## 4. 关键技术细节设计

### 4.1 故障分类标准与原因码（新建 `internal/nodehealth/diagnostic_failure.go`）

将所有 Pod / Container / Job 状态判断收敛为无副作用纯函数，便于完整单测覆盖：

| Condition Reason | 指标 `reason` 标签值 | 触发条件（Pod / Container / Job） | 判定时机 |
| --- | --- | --- | --- |
| `DiagnosticImagePullFailed` | `image_pull_failed` | 诊断容器（或 InitContainer）`State.Waiting.Reason` 为 `InvalidImageName`（**立即触发**），或为 `ErrImagePull` / `ImagePullBackOff` / `RegistryUnavailable` 且自 `PodScheduled=True`（回退 `Pod.CreationTimestamp`）起超过 `imagePullGraceSeconds`（默认 `60s`）；或 Job 已失败时观测到上述原因且容器从未启动 | Active 期快速失败 & Job Failed 兜底 |
| `DiagnosticContainerStartFailed` | `container_start_failed` | 容器 `State.Waiting.Reason` 为 `CreateContainerConfigError`、`CreateContainerError`、`PreCreateHookError`、`RunContainerError`、`PostStartHookError`；或 `State.Terminated.Reason` 为 `StartError`、`ContainerCannotRun`；或 `State.Terminated != nil && StartedAt.IsZero()` | Active 期快速失败 & Job Failed 兜底 |
| `DiagnosticUnschedulable` | `unschedulable` | 未启动前达到 `startTimeoutSeconds`（或 Job `DeadlineExceeded` 且无运行证据），且 Pod 存在 `PodScheduled=False` 且 `Reason == "Unschedulable"`（Message 透传调度器原因，如资源不足、RuntimeClass 缺失、污点不匹配等） | 达到 `startTimeoutSeconds` / `DeadlineExceeded` |
| `DiagnosticPendingTimeout` | `pending_timeout` | 非 `Patrol` 繁忙让出场景下，未启动前达到 `startTimeoutSeconds`（或 Job `DeadlineExceeded` 且无运行证据），且 Pod 处于 `Pending`（例如持续排队等待节点释放 GPU 或容器镜像准备超限） | 达到 `startTimeoutSeconds` / `DeadlineExceeded` |
| `DiagnosticJobCreateRejected` | `job_create_rejected` | `r.Create(ctx, desired)` 返回确定性拒绝错误（`apierrors.IsForbidden`、`apierrors.IsInvalid`、`apierrors.IsRequestEntityTooLarge`），例如命名空间 `ResourceQuota` / `LimitRange` / PSA 拦截 | 创建 Job 阶段 |
| `DiagnosticNotExecuted` | `not_executed` | 兜底分类：Job 已失败，但既无 `report.Status.DiagnosticStartedAt` 记录，又未在任何 Pod 中找到正向运行证据（如 Pod 被 `Evicted`/`Preempted`/`UnexpectedAdmissionError`/`NodeAffinity` 终止、或 Pod 列表为空） | Job Failed 兜底 |

**正向运行证据判定函数 `hasDiagnosticExecutionEvidence(report, pods)`**：
1. 若 `report.Status.DiagnosticStartedAt != nil && !report.Status.DiagnosticStartedAt.IsZero()`：返回 `true`（仅当 Pod 非 `Evicted`/`UnexpectedAdmissionError` 等未启动失败态）；
2. 遍历诊断 Job 关联的全部 Pods，检查名为 `diagnostic` 的容器状态：
   - 若 `cs.State.Running != nil`：返回 `true`（提取 `StartedAt`）；
   - 若 `cs.State.Terminated != nil` 且 `!cs.State.Terminated.StartedAt.IsZero()` 且 `cs.State.Terminated.Reason` 不在 `{"StartError", "ContainerCannotRun"}` 中：返回 `true`；
3. 其余一律返回 `false`（走 `Inconclusive` 兜底）。

### 4.2 双阶段超时与 `ActiveDeadlineSeconds` 计算

新增 2 个诊断参数（支持全局 CLI/Helm 默认配置及 `NodeHealthPolicy.spec.diagnostics.profiles[*]` 按池覆盖）：

| 参数 | CRD 字段（`DiagnosticProfile`） | CLI Flag | Helm Value | 默认值 | 校验范围 | 语义 |
| --- | --- | --- | --- | --- | --- | --- |
| 排队启动超时 | `startTimeoutSeconds` | `--diagnostic-start-timeout-seconds` | `controller.diagnosticStartTimeoutSeconds` | `1800`（30m） | `0`–`86400` | Job 创建到诊断容器实际启动运行的最大等待秒数（`0` 表示不额外放宽排队时间，由 `timeoutSeconds` 兜底） |
| 镜像拉取宽限 | `imagePullGraceSeconds` | `--diagnostic-image-pull-grace-seconds` | `controller.diagnosticImagePullGraceSeconds` | `60`（1m） | `0`–`3600` | 容忍 `ErrImagePull`/`ImagePullBackOff`/`RegistryUnavailable` 瞬时抖动的宽限秒数（从 `PodScheduled=True` 起算；`0` 表示观测到即快速失败） |

**`Job.Spec.ActiveDeadlineSeconds` 渲染规则**（`internal/nodehealth/diagnostic_job_builder.go`）：
- `execTimeout := prof.TimeoutSeconds`（`<=0` 时回退 `300s`）
- `queueBudget := prof.StartTimeoutSeconds`
- 若 `report.Spec.Action == ActionPatrol && prof.PendingTimeoutSeconds > 0`：
  - `queueBudget = prof.PendingTimeoutSeconds`
- `jobDeadline := min(execTimeout + queueBudget, 86400)`（作为 K8s 侧最终安全网，防止控制器宕机时 Job 永久悬挂）。

**控制器双阶段运行超时执行**（`internal/nodehealth/diagnostic_job.go`）：
1. **启动前阶段（`report.Status.DiagnosticStartedAt == nil`）**：
   - 先检查镜像拉取失败 / 容器启动失败（受 `imagePullGraceSeconds` 控制）；
   - 再检查排队超时：
     - `Patrol` 且 `PendingTimeoutSeconds > 0` → 超时删除 Job 并 `Cleared(NodeBusy)`；
     - 其他情况且 `StartTimeoutSeconds > 0` → 超时删除 Job 并 `Inconclusive(DiagnosticPendingTimeout / DiagnosticUnschedulable)`；
   - `RequeueAfter` 取 `min(diagPollRequeue, remainingToNextDeadline)`，确保准时触发。
2. **运行阶段（`report.Status.DiagnosticStartedAt != nil`）**：
   - 仅当 `now.Sub(DiagnosticStartedAt) >= execTimeout` 时，判定压测运行中卡死（如 GPU Hang），删除 Job 并走 `ConfirmedUnhealthy(DiagnosticExecutionTimeout)`（`Patrol` 走 `escalatePatrolFailure`）。

### 4.3 诊断 Pod 缓存裁剪与精确 Watch（零全集群开销）

1. **`TransformPodForCache` 扩展**（`internal/nodehealth/cache.go:162-176`）：
   - 保持 `Pod.Spec` 仅留 `NodeName`（清空容器 Spec、Env、Volumes 等重字段）；
   - 保留 `ObjectMeta` 中 `Name`、`Namespace`、`CreationTimestamp`、`DeletionTimestamp`、`Labels`、`Annotations`（仅需 `NodeNameAnnotation` 与已有字段）；
   - 紧凑保留 `Pod.Status`：
     - `Phase`、`Reason`、`Message`（截断至 ≤512 字节防异常膨胀）
     - `Conditions`：仅保留 `Type == PodScheduled || Type == Initialized` 的条目
     - `InitContainerStatuses` & `ContainerStatuses`：仅保留 `{Name, Started, State}`（清空 `Image`、`ImageID`、`ContainerID`、`LastTerminationState`、`Resources`、`VolumeMounts` 等大字段；`Waiting.Message` / `Terminated.Message` 截断至 ≤512 字节）。
   - **内存核算**：单诊断 Pod 增量 ~400B；即使千台节点并发诊断，总内存增量 < 0.5 MiB。

2. **Pod 模板注解补充**（`internal/nodehealth/diagnostic_job_builder.go:216`）：
   - 在 `Job.Spec.Template.ObjectMeta.Annotations` 中一并写入 `NodeNameAnnotation: report.Spec.NodeName`（当前只写在了 Job 的 Annotations 上），方便 Pod Watch O(1) 提取完整未截断节点名。

3. **新增诊断 Pod Watch 与精准 Predicate**（`internal/nodehealth/report_controller.go`）：
   - 在 `SetupWithManager` 增加：
     ```go
     Watches(&corev1.Pod{},
         handler.EnqueueRequestsFromMapFunc(r.mapDiagnosticPodToReports),
         builder.WithPredicates(DiagnosticPodPredicate()))
     ```
   - `DiagnosticPodPredicate()` 仅在以下状态跃迁时放行，避免无关事件抖动：
     - `Pod.Status.Phase` 变化（例如 `Pending -> Running` 立即持久化 `DiagnosticStartedAt`，杜绝 30s 轮询窗口漏记）；
     - 诊断/初始化容器的 `State.Waiting.Reason` 或 `State.Terminated.Reason` 变化；
     - `PodScheduled` Condition 状态或 `Reason` 变化。
   - `mapDiagnosticPodToReports`：按 `Shard.OwnsNode` 过滤，使用 `NodeNameIndexField` O(1) 定位 `DiagnosticJob == diagNS+"/"+pod.Labels["job-name"]` 的非终态 `NodeReport`。

4. **Job 失败时的 `APIReader` 终态直读兜底**：
   - 新增 `listDiagnosticPodsForJobFresh(ctx, ns, jobName)`：当 `Job` 已进入 `Failed` 终态时，若缓存返回空列表，或缓存中所有 Pod 仍停留在非终态（`Pending`/`Running`），回退 `r.APIReader.List` 读取最新 Pod 状态，彻底消除 Pod Informer 缓存滞后导致的误分类。

### 4.4 保持疑似防重入守卫与人工恢复闭环

1. **节点人工介入注解**（`internal/nodehealth/rules.go`）：
   - 新增注解常量：
     ```go
     ManualInterventionAnnotation = DefaultAnnotationPrefix + "manual-intervention-reason"
     ```
   - 新增辅助函数：`NeedsManualIntervention(node)`、`ManualInterventionReason(node)`、`SetManualInterventionAnnotation(node, reason)`、`ClearManualInterventionAnnotation(node)`。
   - 纳入 `ClearQuarantineAnnotations(node)` 自动清理列表；在 `escalateNode(...)` 与 L1 `reconcileUnhealthy(...)` 升级永久污点时一并调用 `ClearManualInterventionAnnotation(node)`。
   - 因为使用 `DefaultAnnotationPrefix`（`nodehealth.scclabs.dev/`），**自动被 `TransformNodeForCache` 保留**，无需修改节点缓存过滤规则。

2. **防重入守卫**（避免保持疑似后不断新建必败 Job 刷屏告警）：
   - **`NodeReportReconciler.reconcileFaultReport`**（检查 `HasTaint(node, unhealthyKey)` 之后）：
     - 若 `HasTaint(node, r.suspectedKey()) && NeedsManualIntervention(node)`：
       - 若 `severity == SeverityConfirmed && report.Spec.SkipDiagnostic`：**放行**（允许运维或高可信源直接确诊隔离，同时清除人工介入注解）；
       - 否则：直接调用 `finishReport(..., ReportPhaseInconclusive, "ManualInterventionRequired", msg, now, false)`（不创建 Job、不重复发 Webhook 告警，保持 `suspected` 污点）。
   - **`EventBridgeReconciler.checkNodeEligibility`**：
     - 增加 `SuspectedTaintKey string` 字段（`cmd/main.go` 接线）；
     - 若 `HasTaint(node, suspectedKey) && NeedsManualIntervention(node)`：跳过桥接，记录 `nodehealth_event_bridge_events_total{result="skipped",reason="manual_intervention"}`，避免无用 `NodeReport` 污染 etcd。
   - **`countDistinctTasks` 聚合过滤**（`internal/nodehealth/report_aggregation.go:428`）：
     - 将 `item.Status.Phase == nhv1alpha1.ReportPhaseInconclusive` 纳入跳过条件（与 `ReportPhaseCleared` 一致），避免节点经人工解封恢复后，30 分钟内的历史 `Inconclusive` 报告污染新一轮故障聚合计数。

3. **人工恢复的 3 条标准路径**：
   - **修复基础设施后重跑压测**：执行 `kubectl nodehealth retry <node>`（清除 `manual-intervention-reason` 注解并提交 `Severity: Confirmed, SkipDiagnostic: false` 的复测 `NodeReport`，绕过 L2 多任务聚合直接进入 L3 压测，同时仍保持 `suspected` 污点、必须压测通过才放行）。
   - **人工确认节点健康直接放行**：移除 `scclabs.dev/node-suspected` 污点（`kubectl taint node <n> scclabs.dev/node-suspected:NoSchedule-`）；即使未手动删除 `manual-intervention-reason` 注解，因守卫同时校验 `HasTaint(node, suspectedKey)`，节点立刻解除阻断并在下次清理时自动擦除残余注解。
   - **人工确认硬件故障升级隔离**：执行 `kubectl nodehealth report <node> --severity Confirmed --skip-diagnostic --reason <reason>` 或直接打上 `scclabs.dev/node-unhealthy=true:NoSchedule` 污点。

### 4.5 可观测性、Webhook 与告警规则对齐

1. **Prometheus 指标**（`internal/metrics/metrics.go` & `internal/nodehealth/tracker.go`）：
   - `ReportTracker`：`phaseIndex` 与 `phaseCounts` 扩展为 `[6]atomic.Int64`，纳入 `ReportPhaseInconclusive`；
   - `allReportPhases` 加入 `ReportPhaseInconclusive`（`nodehealth_reports{phase="Inconclusive"}`）；
   - `nodehealth_diagnostics_total` 新增 `verdict="inconclusive"`；
   - 新增 CounterVec `nodehealth_diagnostic_inconclusive_total{reason}`，标签值严格收敛为 6 个固定枚举常量（`pending_timeout`、`image_pull_failed`、`container_start_failed`、`unschedulable`、`job_create_rejected`、`not_executed`），零高基数风险，并同步注册到 `RegisteredMetricNames()`。

2. **Webhook 通知**（`internal/notify/webhook.go`）：
   - 新增标准事件 `EventDiagnosticInconclusive = "DiagnosticInconclusive"`；
   - 加入 `DefaultEvents()`，确保已启用 Webhook 的集群开箱即收到“压测未能运行转人工”告警；
   - Payload 中 `Layer="L3"`、`Reason=<报告原故障原因>`、`Message` 明确包含失败分类与 Pod/容器诊断细节（如镜像拉取报错、不可调度原因等）。

3. **PrometheusRule 内置告警**（`charts/nodehealth/templates/prometheusrule.yaml`）：
   - 新增 `NodeHealthDiagnosticInconclusive`（`severity: warning`）：
     ```yaml
     - alert: NodeHealthDiagnosticInconclusive
       expr: increase(nodehealth_diagnostics_total{verdict="inconclusive"}[15m]) > 0
       for: 1m
       labels:
         severity: warning
       annotations:
         summary: NodeHealth diagnostic failed to run and requires manual intervention
         description: One or more diagnostic Jobs failed to start (e.g. queue timeout or image pull failure) in the last 15 minutes. Nodes remain suspected and were not escalated to unhealthy.
     ```
   - `Grafana Dashboard`（`charts/nodehealth/dashboards/nodehealth-overview.json`）补充 `Inconclusive` 原因分布趋势面板（`nodehealth_diagnostic_inconclusive_total`）。

---

## 5. 逐文件改造清单

| 模块 | 文件路径 | 改造内容摘要 |
| --- | --- | --- |
| **API / CRD** | `api/v1alpha1/nodereport_types.go` | 新增 `ReportPhaseInconclusive`、`IsTerminal()` 更新、`NodeReportStatus.DiagnosticStartedAt *metav1.Time` |
| **API / CRD** | `api/v1alpha1/nodehealthpolicy_types.go` | `DiagnosticProfile` 新增 `StartTimeoutSeconds`（`0..86400`）与 `ImagePullGraceSeconds`（`0..3600`） |
| **自动生成** | 执行 `make manifests generate` | 同步生成 `config/crd/bases/*.yaml`、`charts/nodehealth/templates/crd.yaml`、`api/v1alpha1/zz_generated.deepcopy.go`（**严禁手改**） |
| **策略编译** | `internal/nodehealth/policy_types.go`<br>`internal/nodehealth/policy_compile.go` | `DiagnosticProfileConfig` 透传并校验 `StartTimeoutSeconds`、`ImagePullGraceSeconds`（含默认回退） |
| **注解与规则** | `internal/nodehealth/rules.go` | 新增 `ManualInterventionAnnotation` 及读写/清理 helper，纳入 `ClearQuarantineAnnotations` |
| **缓存裁剪** | `internal/nodehealth/cache.go` | 扩展 `TransformPodForCache` 紧凑保留 `Status.Reason`/`Message`、`PodScheduled`/`Initialized` Conditions 及精简 `ContainerStatuses`/`InitContainerStatuses` |
| **故障分类器** | `internal/nodehealth/diagnostic_failure.go`（**新增**） | 实现 `diagnosticNotExecutedClassification`、`inspectActiveDiagnosticPods`、`classifyFailedDiagnosticJob`、`hasDiagnosticExecutionEvidence` 等纯函数 |
| **Job 构建** | `internal/nodehealth/diagnostic_job_builder.go` | `ActiveDeadlineSeconds` 双阶段求和计算；Pod Template 补充 `NodeNameAnnotation` |
| **诊断协调** | `internal/nodehealth/diagnostic_job.go` | Active 期持久化 `DiagnosticStartedAt`、镜像/配置快速失败检测、排队超时与运行超时分离；Job Failed 期 Fail-Safe 分类；`finishDiagnosticInconclusive` 统一处理（删 Job、保持污点、写人工介入注解、发 Event/Webhook/Metric、结算兄弟报告）；`createDiagnosticJob` 确定性 API 拒绝转 `Inconclusive` |
| **Pod 直读兜底** | `internal/nodehealth/diagnostic_eval.go` | 新增 `listDiagnosticPodsForJobFresh`，在 Job 已失败且缓存无 Pod 或 Pod 非终态时回退 `APIReader.List` |
| **主控制器** | `internal/nodehealth/report_controller.go`<br>`internal/nodehealth/report_aggregation.go`<br>`internal/nodehealth/node_controller.go`<br>`internal/nodehealth/event_bridge_controller.go` | 接入 `DiagnosticPodPredicate` Pod Watch；`reconcileFaultReport` 与 `EventBridgeReconciler` 接入 `NeedsManualIntervention` 防重入守卫；`finishReport` 支持 `Inconclusive` 的 `Ready=False`；`countDistinctTasks` 跳过 `Inconclusive`；`escalateNode` 与 L1 清理人工介入注解 |
| **状态追踪与指标** | `internal/nodehealth/tracker.go`<br>`internal/metrics/metrics.go` | `ReportTracker` 扩容至 6 个 Phase；`metrics` 注册 `DiagnosticInconclusiveTotal` 及 `ReportPhaseInconclusive` |
| **通知** | `internal/notify/webhook.go` | 新增 `EventDiagnosticInconclusive` 并加入 `DefaultEvents()` |
| **入口与配置** | `cmd/config.go`<br>`cmd/main.go` | 新增 `--diagnostic-start-timeout-seconds`（默认 `1800`）与 `--diagnostic-image-pull-grace-seconds`（默认 `60`）及校验；接线 `EventBridgeReconciler.SuspectedTaintKey` |
| **运维 CLI** | `cmd/kubectl-nodehealth/main.go` | `status` 输出增加 `MANUAL_INTERVENTION`；新增 `retry <node>` 子命令一键清除人工介入标记并重触发诊断压测 |
| **Helm Chart** | `charts/nodehealth/values.yaml`<br>`charts/nodehealth/values.schema.json`<br>`charts/nodehealth/templates/deployment.yaml`<br>`charts/nodehealth/templates/prometheusrule.yaml`<br>`charts/nodehealth/dashboards/nodehealth-overview.json`<br>`charts/nodehealth/README.md` | 同步新增 Helm 参数、严格 Schema、Deployment args、告警规则 `NodeHealthDiagnosticInconclusive`、Dashboard 面板与参数文档 |
| **文档** | `docs/crd-reference.md`<br>`docs/configuration.md`<br>`docs/observability.md`<br>`README.md` | 补齐新增 CRD 字段、双阶段超时与人工介入闭环说明、新增指标/告警/事件文档（确保通过 `flags_contract_test.go` 全量双向契约校验） |

---

## 6. 分阶段实施顺序

1. **Phase 1：数据契约与纯逻辑底座**
   - 修改 `api/v1alpha1/{nodereport_types.go,nodehealthpolicy_types.go}` 并运行 `make manifests generate`；
   - 实现 `rules.go` 人工介入注解、`cache.go` Pod 紧凑裁剪、`policy_types.go`/`policy_compile.go` 编译校验，以及新增 `diagnostic_failure.go` 纯分类模块 + 完整表驱动单测。
2. **Phase 2：控制器与可观测性接线**
   - 改造 `diagnostic_job_builder.go`、`diagnostic_job.go`、`diagnostic_eval.go`、`report_controller.go`、`report_aggregation.go`、`node_controller.go`、`event_bridge_controller.go`；
   - 更新 `tracker.go`、`metrics.go`、`notify/webhook.go`、`cmd/config.go`、`cmd/main.go`。
3. **Phase 3：运维工具、Helm Chart 与文档契约同步**
   - 增强 `cmd/kubectl-nodehealth/main.go`（`status` + `retry`）；
   - 更新 `charts/nodehealth/*` 与 `docs/*`，跑通 `cmd/flags_contract_test.go` 与 `make helm-lint`。
4. **Phase 4：全场景测试矩阵与开发集群实测**
   - 更新既有 3 处“模拟压测真失败”的测试夹具，补充完整单测与 `envtest` 集成测试；
   - 部署至开发集群 `bz1-dev1` 执行真实 kubelet 故障注入验收。

---

## 7. 测试与验收计划

### 7.1 既有测试兼容性同步（预计 3 处）

因引入严格的“正向运行证据”Fail-Safe 校验，既有单测中仅设置 `job.Status.Failed = 1` 而未构造已运行 Pod 的“压测真失败”夹具需补全真实的 `PodFailed + Terminated{ExitCode: 1, Reason: "Error", StartedAt: non-zero}` Pod 对象：
- `internal/nodehealth/patrol_and_antabuse_test.go`（`TestPatrolFailWithinBudgetAppliesUnhealthyTaint` 及预算阻塞恢复用例）
- `internal/nodehealth/features_test.go`（`featCompletedJob` / Webhook `DiagnosticFailed` 用例）
- `test/contract/e2e_fault_injection_test.go`（`completeDiagnosticJob` 辅助函数）

### 7.2 新增核心测试用例矩阵

| 测试层次 | 用例名称 / 场景 | 核心断言 |
| --- | --- | --- |
| **单元测试（分类器）** | `TestClassifyDiagnosticFailureMatrix` | 覆盖 `InvalidImageName`、`ErrImagePull`（宽限期内继续等 vs 超宽限期转 `Inconclusive`）、`ImagePullBackOff`、`CreateContainerConfigError`、`StartError`/`ContainerCannotRun`、`Evicted`、`Unschedulable`、`DeadlineExceeded`（无启动证据 vs 已有 `DiagnosticStartedAt`）、真实 `ExitCode=1`（`StartedAt` 非零） |
| **单元测试（Report 主链路）** | `TestReportImagePullFailureKeepsSuspectedAndAlerts` | 删除 Job；保留 `scclabs.dev/node-suspected`；**绝不打 `scclabs.dev/node-unhealthy`**；写入 `manual-intervention-reason=DiagnosticImagePullFailed`；Report 及兄弟 Report 结算为 `Inconclusive (Ready=False)`；发出 `DiagnosticInconclusive` Event 与 Webhook；递增 `verdict="inconclusive"` 与 `reason="image_pull_failed"` |
| **单元测试（排队超时）** | `TestReportPendingTimeoutKeepsSuspected` | `startTimeoutSeconds=60`、`timeoutSeconds=300`；Pod 持续 `Pending` 超过 60s（含 `Unschedulable` 与普通排队两种子场景）→ 删除 Job、保持 `suspected`、不升级 `unhealthy`、`Phase=Inconclusive` |
| **单元测试（运行期超时）** | `TestReportExecutionTimeoutEscalatesUnhealthy` | Pod 进入 `Running` 记录 `DiagnosticStartedAt` 后挂起超过 `timeoutSeconds` → 判定真实压测失败，升级 `scclabs.dev/node-unhealthy`、`Phase=ConfirmedUnhealthy` |
| **单元测试（防重入与恢复）** | `TestManualInterventionGuardAndRecoveryPaths` | ① `suspected + manual-intervention` 状态下新 `Suspected` Report 与 `SuspectedNodeFault` Event 被拦截不重建 Job；② `Confirmed + skipDiagnostic=true` 可穿透升级并清除注解；③ 手动移除 `suspected` 污点后守卫自动失效；④ `kubectl nodehealth retry` 清注解并成功重跑诊断 |
| **单元测试（Verify / Patrol）** | `TestVerifyAndPatrolInconclusiveHandling` | ① `Verify` 拉镜像失败：保持 `unhealthy`、`Phase=Inconclusive`、`--watch` 立即报错退出；② `Patrol` 正常排队超 `pendingTimeoutSeconds` 仍为 `Cleared(NodeBusy)`；③ `Patrol` 拉镜像失败：保持无污点、`Phase=Inconclusive`、告警转人工、绝不升级 `unhealthy` |
| **单元测试（缓存与契约）** | `TestTransformPodForCachePreservesDiagnosticFailureFields` + `cmd/flags_contract_test.go` | 验证裁剪后 `PodScheduled` 与 `ContainerStatuses.State` 保留且大字段被清空；验证 CLI/Helm/Schema/CRD/Docs/Metrics/PrometheusRule 双向契约全绿 |
| **集成测试（`envtest`）** | `test/contract/e2e_fault_injection_test.go` 新增 E2E | 真实 APIServer 下验证 Pod Watch 秒级感知 `Running`（记录 `DiagnosticStartedAt`）与 `ImagePullBackOff` 快速转 `Inconclusive`，以及 `DeadlineExceeded` 且 Pod 已被删时的 Fail-Safe 保持疑似 |

### 7.3 开发集群 `bz1-dev1` 实测验收场景

在开发集群 `bz1-dev1` 部署验证以下 4 个真实 kubelet 场景：
1. **镜像拉取失败**：配置不存在的诊断镜像（如 `registry.invalid/nonexistent:v0`）触发 L2→L3，确认约 `imagePullGraceSeconds` 后 Job 被清理、节点保留 `scclabs.dev/node-suspected`（无 `node-unhealthy`）、`NodeReport` 变为 `Inconclusive(DiagnosticImagePullFailed)`、收到 Webhook 与 Prometheus 指标更新；
2. **排队超时**：在目标节点预先调度占位 Pod 耗尽诊断请求的资源，设短 `startTimeoutSeconds`（如 `30`），确认排队 30s 后 Job 被删除、节点保持 `suspected`、不判确诊、转 `Inconclusive(DiagnosticUnschedulable/DiagnosticPendingTimeout)`；
3. **人工修复后复测闭环**：修正诊断镜像后执行 `kubectl nodehealth retry <node>`，确认压测成功运行后自动清除 `suspected` 污点与 `manual-intervention-reason` 注解；
4. **真实压测失败对照组**：诊断容器实际启动后执行 `exit 1`，确认按预期升级为 `scclabs.dev/node-unhealthy` 且 `NodeReport` 终结为 `ConfirmedUnhealthy`。

### 7.4 提交前强制校验门禁

```bash
make manifests generate fmt vet
make lint
make test
make helm-lint
make test-contract
```
