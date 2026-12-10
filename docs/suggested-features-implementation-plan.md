# NodeHealth 常见功能演进实施方案

## 1. 背景与现状分析

### 1.1 当前已具备的核心能力

`nodehealth`（API Group：`nodehealth.scclabs.dev/v1alpha1`）当前已实现面向大规模 GPU/RDMA 集群的三层健康隔离与主动诊断闭环：

- **L1 确定性快路（`internal/nodehealth/node_controller.go`）**：监听 NPD/DCGM 写入的 `NodeCondition`（默认 `GPUXidError=True,RDMALinkDown=True,GPUHealthy=False`），经 `QuarantineBudget` 校验后直接施加 `scclabs.dev/node-unhealthy:NoSchedule`。
- **L2 疑似聚合层（`internal/nodehealth/report_controller.go`）**：对 `Suspected` 级别 `NodeReport` 按时间窗（`30m`）和不同 `taskRef` 数（默认 `2`）进行交叉聚合，达阈值后施加临时污点 `scclabs.dev/node-suspected:NoSchedule`（不驱逐在途任务）。
- **L3 主动压测层（`internal/nodehealth/report_controller.go`、`measure.go`）**：通过 `NodeAffinity` 排队调度独占诊断 `Job`（支持 JSON marker 和 `nccl-tests` 日志解析），按 `minMetricValue` 判定恢复（`Cleared`）或升级永久隔离（`ConfirmedUnhealthy`）。
- **规模与安全基座（`tracker.go`、`cache.go`、`rules.go`）**：基于 `PoolTracker` / `ReportTracker` 的 O(1) 内存索引与乐观预留熔断、控制面保护、10k 节点级 Informer 裁剪、CEL 不可变校验、最小权限 RBAC 及诊断 Pod 沙箱隔离。

### 1.2 生产落地中的常见能力缺口

对照大规模 AI 训推集群（GPU + RoCE/InfiniBand）日常运维与同类节点自愈系统（如 NVIDIA NVSentinel、Draino、云厂商节点修复算子）的常见实践，当前项目存在以下高频缺口：

1. **资源生命周期管理缺失**：终态 `NodeReport` 无自动 GC/TTL 机制，长期运行会导致 etcd 与 Informer 缓存膨胀。
2. **上线验证与可观测性不足**：缺少 `--dry-run` 观测模式；Helm Chart 缺少 `ServiceMonitor`、`PrometheusRule`、`PodDisruptionBudget`；缺少诊断耗时与按故障原因维度的细分指标。
3. **真实 GPU/RDMA 压测适配受限**：当前诊断 `Job` 无法配置 `/dev/shm`（多卡 NCCL 易触发 Bus Error/OOM）、RDMA 扩展资源（如 `rdma/rdma_shared_device_a`）及多指标/延迟上限校验。
4. **运维闭环与逃生舱不足**：缺少节点豁免/维护标记、隔离原因溯源注解，以及节点硬件维修后“复检通过再自动解封（Verify-before-Uncordon）”的标准化流程。
5. **抖动与震荡保护缺失**：L1 瞬时条件抖动会直接触发永久污点；L2/L3 反复“隔离→通过→再上报”缺少冷却期与震荡熔断。
6. **异构多池策略受限**：当前全部策略通过单一全局 CLI Flag 配置，难以同时管理 H100/A100/L40S 等异构 GPU 池（不同池需独立熔断预算、不同诊断镜像、GPU 数量和带宽阈值）。
7. **确诊故障节点无可选安全驱逐能力**：对于长期运行的推理服务或僵死训练任务，确诊 `node-unhealthy` 后仍需人工或外部脚本执行 `kubectl drain`。
8. **外部运维联动能力缺失**：隔离与熔断事件仅停留在 K8s Event/Metrics，缺少 Webhook 通知或与工单/硬件重启系统的标准联动协议。

---

## 2. 功能全景与优先级路线图

| 编号 | 功能模块 | 优先级 | 核心价值 | 主要涉及目录/文件 | 架构红线关注点 |
| --- | --- | --- | --- | --- | --- |
| F1 | 终态 `NodeReport` 自动 TTL 回收（GC） | **P0** | 防止长期运行导致 etcd 与内存膨胀 | `cmd/main.go`, `internal/nodehealth/report_controller.go`, `internal/metrics/`, `charts/` | 仅清理终态且无 Finalizer 的对象 |
| F2 | Dry-Run 演练模式与生产可观测性增强 | **P0** | 安全灰度上线、完善监控告警与高可用清单 | `cmd/main.go`, `internal/nodehealth/`, `internal/metrics/`, `charts/nodehealth/templates/` | Dry-Run 严禁实际修改 Node 污点 |
| F3 | 诊断 Job 硬件压测增强（SHM/RDMA/多指标） | **P0** | 让多卡 NCCL 与 RDMA 诊断在真实集群可用 | `cmd/main.go`, `internal/nodehealth/report_controller.go`, `measure.go`, `charts/` | 保持最小权限沙箱，高危能力显式开关 |
| F4 | 运维逃生舱、隔离溯源与复检再放行 | **P0** | 打通“隔离→维修→复检→上线”完整运维闭环 | `api/v1alpha1/`, `internal/nodehealth/node_controller.go`, `report_controller.go` | 复检不得绕过既有永久污点保护逻辑 |
| F5 | 节点防抖动与震荡保护（Hold & Cooldown） | **P1** | 降低误报率，防止反复隔离压测浪费算力 | `internal/nodehealth/cache.go`, `node_controller.go`, `report_controller.go` | 缓存裁剪需谨慎评估新增字段内存开销 |
| F6 | 多节点池与分级诊断策略（`NodeHealthPolicy` CRD） | **P1** | 支持异构 GPU 池独立熔断预算与按故障选诊断套件 | `api/v1alpha1/`, `internal/nodehealth/tracker.go`, `rules.go`, `charts/` | 每个池严格独立执行 `QuarantineBudget` |
| F7 | 可选安全驱逐编排（Safe Drain） | **P1** | 确诊硬件故障后自动安全排空业务 Pod | `internal/nodehealth/drain_controller.go`, `cmd/main.go`, `charts/` | **仅允许作用于 `node-unhealthy`**，严禁驱逐 `node-suspected` |
| F8 | 外部告警通知与自愈联动（Webhook） | **P2** | 对接飞书/Slack/PagerDuty 及云厂商/BMC 自动维修 | `internal/notify/`, `cmd/main.go`, `charts/` | 异步非阻塞、防 SSRF、凭据通过 Secret 挂载 |

### 推荐迭代节奏

- **Milestone 1（v0.3.0 — 生产可用性加固，P0）**：完成 **F1 + F2 + F3 + F4**。无需引入新 CRD（仅对 `NodeReport` 做向后兼容扩展），改动聚焦、收益最高。
- **Milestone 2（v0.4.0 — 异构规模化与自愈编排，P1）**：完成 **F5 + F6 + F7**。引入 `NodeHealthPolicy` CRD 与可选 `NodeDrainReconciler`。
- **Milestone 3（v0.5.0 — 生态联动，P2）**：完成 **F8**，并视需求补充 `kubectl-nodehealth` 运维插件或 Grafana Dashboard JSON。

---

## 3. 各功能详细实施方案

### F1：终态 `NodeReport` 自动 TTL 回收（GC）

#### 1. 背景与痛点
当前 `NodeReport` 进入终态（`Cleared` / `ConfirmedUnhealthy`）后会记录 `status.completedAt` 并移除 `ReportFinalizer`，但对象本身永久保留。大规模集群中若每天产生数百至数千条上报，长期积累会拖慢 API Server List/Watch 性能并占用控制器内存。

#### 2. 配置与接口设计
- 新增 CLI Flag 与 Helm `values.yaml` 配置：
  - `--report-ttl`（`controller.reportTTL`，默认 `72h`，设为 `0` 表示关闭自动回收）。
  - 区分可选（后续扩展）：保留 `Cleared` 与 `ConfirmedUnhealthy` 不同 TTL，首期统一使用单一 `--report-ttl` 保持简洁。

#### 3. 核心实现设计
- **触发机制（复用 `NodeReportReconciler`，零额外 Goroutine 扫描）**：
  - 在 `internal/nodehealth/report_controller.go` 的 `Reconcile` 中，当 `report.Status.Phase.IsTerminal()` 时：
    1. 先确保 `removeFinalizer` 完成。
    2. 若 `r.ReportTTL <= 0`，直接返回 `ctrl.Result{}, nil`。
    3. 计算基准时间 `baseTime`：优先取 `report.Status.CompletedAt.Time`，若为空回退至 `report.CreationTimestamp.Time`。
    4. 若 `now.Sub(baseTime) >= r.ReportTTL`，调用 `r.Delete(ctx, &report)`（忽略 `NotFound`），递增 `nodehealth_reports_gc_total{phase=...}` 指标，打印日志：
       `logger.Info("Deleted expired terminal NodeReport", "report", report.Name, "node", report.Spec.NodeName, "phase", report.Status.Phase)`。
    5. 否则返回 `ctrl.Result{RequeueAfter: baseTime.Add(r.ReportTTL).Sub(now)}, nil`。
  - **Predicate 调整**：`ReportEventPredicate` 的 `CreateFunc` 在 `r.ReportTTL > 0` 时对终态对象放行一次（用于控制器重启后重新排入 TTL 队列）；`UpdateFunc` 仅在进入终态转换时放行，避免自我循环。
- **RBAC 变更**：
  - 在 `NodeReportReconciler` 的 `+kubebuilder:rbac` 中为 `nodereports` 补充 `delete` 权限，执行 `make manifests generate` 同步到 `config/rbac/role.yaml` 与 `charts/nodehealth/templates/rbac.yaml`。

#### 4. 测试方案
- 单元测试（`internal/nodehealth/nodehealth_test.go`）：使用可注入的 `Now` 函数验证：
  - 未到 TTL 返回精确 `RequeueAfter` 且不删除；
  - 超过 TTL 自动删除终态报告；
  - `ReportTTL == 0` 时永不删除；
  - 非终态报告不受 TTL 影响。

---

### F2：Dry-Run 演练模式与生产可观测性增强

#### 1. 背景与痛点
- 生产集群首次接入或调整 `unhealthyConditions` / `maxUnhealthyPercent` / `minMetricValue` 时，直接开启自动打污点风险高，需要观测模式先评估命中行为。
- 现有指标仅包含 4 个基础指标，缺乏诊断耗时分布、各层隔离动作计数与节点池容量水位；Helm Chart 缺少 `ServiceMonitor`、`PrometheusRule` 与 `PodDisruptionBudget`。

#### 2. 配置与接口设计
- 新增 CLI Flag / Helm 配置：
  - `--dry-run`（`controller.dryRun`，默认 `false`）。
- 新增 Prometheus 指标（`internal/metrics/metrics.go`）：
  - `nodehealth_quarantine_actions_total{layer="L1|L2|L3", action="taint_unhealthy|taint_suspected|clear_taint|escalate", reason, dry_run="true|false"}`（CounterVec）
  - `nodehealth_diagnostic_duration_seconds{verdict="cleared|confirmed_unhealthy"}`（HistogramVec，桶：`[10, 30, 60, 120, 300, 600, 1200]`）
  - `nodehealth_pool_nodes_total`（Gauge，从 `PoolTracker` O(1) 读取）
  - `nodehealth_budget_limit`（Gauge，当前节点池允许隔离上限）
  - `nodehealth_reports_gc_total{phase}`（CounterVec）
- 新增 Helm Chart 可选模板（`charts/nodehealth/templates/`）：
  - `servicemonitor.yaml`（`metrics.serviceMonitor.enabled: false`，支持自定义 `interval`、`labels`、TLS/BearerToken 鉴权配置）
  - `prometheusrule.yaml`（`metrics.prometheusRule.enabled: false`，内置告警规则：熔断器频繁触发、隔离节点数接近预算上限、诊断失败率突增、`NodeReport` 长期卡在 `Diagnosing`）
  - `pdb.yaml`（`podDisruptionBudget.enabled: false`，多副本 Leader Election 场景防误驱逐）

#### 3. 核心实现设计
- **Dry-Run 语义**：
  - L1 `NodeConditionReconciler`：完整执行规则匹配、控制面校验、`QuarantineBudget` 校验，但若 `r.DryRun == true`，**不调用 `r.Patch` 修改 Node**（也不保留乐观预留，即立刻 `ReleaseReservation`），而是记录 `DryRunNodeQuarantine` Warning Event、结构化日志及 `dry_run="true"` 指标。
  - L2/L3 `NodeReportReconciler`：完整执行聚合计数与预算校验；达到隔离阈值时若 `r.DryRun == true`，不施加 `suspected`/`unhealthy` 污点、不创建诊断 `Job`，将 `Status.Message` 标记为 `Dry-run: would quarantine node ...` 并记录 Event/指标。
- **`PoolTracker` 扩展**：新增 `PoolSize() int` 方法，O(1) 返回 `len(t.poolNodes)`，供 `Collector.Collect` 暴露 `nodehealth_pool_nodes_total` 与 `nodehealth_budget_limit`。

#### 4. 测试方案
- 单元测试覆盖 `DryRun=true` 下 L1/L2/L3 均不修改 `Node.Spec.Taints` 且不创建 `batch/v1 Job`，但正确记录指标与 Event。
- `make helm-lint` 与 `helm template` 测试校验 `serviceMonitor`、`prometheusRule`、`pdb` 开关开启与关闭时的渲染正确性。

---

### F3：诊断 Job 硬件压测增强（`/dev/shm`、RDMA 资源与多指标校验）

#### 1. 背景与痛点
当前 `buildDiagnosticJob`（`internal/nodehealth/report_controller.go`）仅申请 `nvidia.com/gpu`，存在三个真实压测瓶颈：
1. 多卡 `nccl-tests`（如 `all_reduce_perf -g 8`）需要较大的 `/dev/shm`（通常 1Gi~16Gi），K8s 默认仅 64Mi，极易触发 `SIGBUS` 假阳性故障。
2. RoCE/InfiniBand 诊断（如 `ib_write_bw`、`nccl-tests` over RDMA）通常需要挂载 RDMA 扩展资源（如 `rdma/rdma_shared_device_a: 1`）并设置 `IPC_LOCK` capability 或主机网络。
3. 当前 `minMetricValue` 仅支持单指标下限判断（`>=`），无法处理延迟/抖动类指标（需要 `<=`）或多指标联合判定（如同时校验带宽和 ECC 错误数）。

#### 2. 配置与接口设计
- 新增诊断 Job 配置项（CLI Flag + Helm `controller.diagnostic.*`）：
  - `--diagnostic-shm-size`（如 `2Gi`，为空时不挂载 `/dev/shm`）
  - `--diagnostic-extra-resources`（逗号分隔 `k=v`，如 `rdma/rdma_shared_device_a=1`）
  - `--diagnostic-allow-ipc-lock`（布尔，默认 `false`；开启后仅在 `capabilities.add` 中增加 `IPC_LOCK`，其余仍 `drop: ["ALL"]`）
  - `--diagnostic-host-network`（布尔，默认 `false`；RDMA/IB 跨网卡诊断场景按需开启）
  - `--diagnostic-image-pull-secrets`（逗号分隔 Secret 名，适配私有镜像仓库）
  - `--diagnostic-metric-operator`（`gte` / `lte`，默认 `gte`）
- `NodeReportStatus` 向后兼容扩展（`api/v1alpha1/nodereport_types.go`）：
  - 保留现有 `Metric *DiagnosticMetric`（兼容旧消费者），新增可选 `Metrics []DiagnosticMetric` 记录诊断输出的全部指标。

#### 3. 核心实现设计
- `buildDiagnosticJob`：
  - 当 `DiagnosticShmSize` 非零时，挂载 `Volume{Name: "dshm", EmptyDir: &EmptyDirVolumeSource{Medium: StorageMediumMemory, SizeLimit: &qty}}` 至 `/dev/shm`。
  - 解析 `DiagnosticExtraResources` 并写入容器 `Resources.Requests` 与 `Resources.Limits`。
  - 默认继续保持 `AutomountServiceAccountToken: false`、`SeccompProfile: RuntimeDefault`、`AllowPrivilegeEscalation: false`、`Capabilities.Drop: ["ALL"]`；仅在显式开启 `--diagnostic-allow-ipc-lock` 时添加 `IPC_LOCK`。
- `measure.go`：
  - 新增 `ParseAllDiagnosticMetrics(output string) []nhv1alpha1.DiagnosticMetric`，保留 `ParseDiagnosticMetric` 返回最后一条指标以保持兼容。
  - 在 `evaluateDiagnosticOutput` 中支持按操作符（`gte` / `lte`）校验目标指标。

#### 4. 测试方案
- 在 `internal/nodehealth/security_perf_test.go` 与 `nodehealth_test.go` 中补充：
  - 默认配置下沙箱安全约束不退化（`Drop: ALL`、`HostNetwork: false`、`AutomountServiceAccountToken: false`）；
  - 开启 SHM/RDMA/`IPC_LOCK` 后 Job PodSpec 正确渲染；
  - `lte`（延迟类阈值）和多指标解析的单元测试。

---

### F4：运维逃生舱、隔离溯源注解与“复检再放行”（Verify-before-Uncordon）

#### 1. 背景与痛点
1. **缺少节点豁免机制**：维护/灰度测试节点只能靠修改标签移出 `poolSelector`，容易误操作且不可审计。
2. **缺少隔离溯源**：节点被打上 `scclabs.dev/node-unhealthy=true` 后，仅看 `Node` 对象无法直接知道是 L1 哪个 Condition 还是 L3 哪个 `NodeReport` 在何时触发的隔离。
3. **维修后缺少复检闭环**：硬件团队修好 GPU/网卡后，直接手动删污点可能将未彻底修复的节点放回生产；而当前 `NodeReportReconciler` 遇到已带 `scclabs.dev/node-unhealthy` 的节点会直接结算为 `ConfirmedUnhealthy` 而不执行诊断。

#### 2. 配置与接口设计
- **标准节点注解协议**（定义于 `internal/nodehealth/rules.go`）：
  - `nodehealth.scclabs.dev/exempt: "true"`：豁免该节点免受 L1/L2/L3 自动隔离（豁免期间记录 Event 并跳过隔离）。
  - `nodehealth.scclabs.dev/quarantine-reason`：记录触发隔离的原因（如 `GPUXidError=True` 或 `NCCLTimeout`）。
  - `nodehealth.scclabs.dev/quarantine-source`：记录来源（如 `L1/condition` 或 `L3/nodereport/<name>`）。
  - `nodehealth.scclabs.dev/quarantined-at`：RFC3339 时间戳。
- **`NodeReport` CRD 向后兼容扩展**（`api/v1alpha1/nodereport_types.go`）：
  - 在 `NodeReportSpec` 新增可选枚举字段：
    - `Action NodeReportAction`（枚举 `Report` / `Verify`，默认 `Report`）。
  - 当 `spec.action == Verify` 时：
    - 专用于对已携带 `scclabs.dev/node-unhealthy` 污点的节点执行主动诊断压测（跳过多任务聚合与预算校验，因为节点已处于隔离态）。
    - **前提检查**：若节点仍存在 L1 确定性异常 `NodeCondition`，拒绝放行并直接以 `ConfirmedUnhealthy`（`Reason: UnhealthyConditionActive`）结束。
    - 运行诊断 `Job` 并校验指标阈值：
      - **通过**：移除 `scclabs.dev/node-unhealthy`（及残留 `scclabs.dev/node-suspected`）与隔离溯源注解，报告置为 `Cleared`。
      - **失败**：保持 `scclabs.dev/node-unhealthy` 污点不变，更新溯源信息，报告置为 `ConfirmedUnhealthy`。

#### 3. 核心实现设计
- **Cache 兼容检查**：`TransformNodeForCache`（`internal/nodehealth/cache.go`）保留了 `ObjectMeta.Annotations`（仅剔除 `last-applied-configuration`），因此节点注解无需破坏缓存裁剪即可读取。
- **L1 & L2/L3 豁免检查**：在 `IsControlPlaneNode` 校验后紧接着校验 `IsExemptNode(&node)`；若豁免则跳过隔离并发送 `NodeQuarantineExempted` Event。
- **溯源注解写入**：在 `NodeConditionReconciler` 打污点、`NodeReportReconciler.ensureSuspectedTaint` 和 `escalateNode` 中同步写入溯源注解；解封时清理对应注解。
- **执行 `make manifests generate`** 更新 CRD Schema 与 Helm 模板。

#### 4. 测试方案
- 单元测试覆盖：
  - 带 `exempt=true` 注解的节点在 L1 异常和 L2/L3 上报下均不被打污点；
  - 隔离时溯源注解完整写入，恢复后清理；
  - `action: Verify` 在 L1 条件仍异常时拒绝解封；在条件正常且诊断通过时移除 `node-unhealthy` 污点；在诊断失败时保留 `node-unhealthy` 污点。
- 契约测试（`test/contract/contract_test.go`）：验证 `action` 字段的枚举与不可变 CEL 规则。

---

### F5：节点防抖动与震荡保护（Hold Duration & Cooldown）

#### 1. 背景与痛点
- L1 网络/驱动短暂抖动（例如 RDMA 链路闪断 5 秒自恢复）会立刻触发永久隔离，造成不必要的算力损失。
- L2/L3 节点在一次诊断通过（`Cleared`）后，可能因为工作负载自身 Bug 反复被举报，导致节点不停进入 `Diagnosing`，长期空耗 GPU。

#### 2. 配置与接口设计
- L1 防抖：
  - `--condition-hold-duration`（默认 `0s` 保持向后兼容；生产建议配置 `30s`~`2m`）：某异常 `NodeCondition` 必须持续保持异常状态达到该时长，才触发永久隔离。
- L2/L3 冷却与震荡保护：
  - `--diagnostic-cooldown`（默认 `0s`；生产建议 `30m`~`2h`）：节点诊断通过（`Cleared`）后，在冷却期内不再重复触发新的诊断 `Job`（新 `Suspected` 报告置为 `Cleared` 且 `Reason: InCooldown`，但 `Confirmed` 报告仍可立即生效）。
  - `--max-diagnostics-per-window` / `--flapping-window`（如 24h 内最多自动诊断 3 次）：超过上限后停止自动诊断，发出高优先级 `NodeFlappingDetected` Warning Event 与指标 `nodehealth_node_flapping_total`，交由人工介入（避免绕过熔断器，不自动永久隔离或通过独立开关控制）。

#### 3. 核心实现设计
- **Cache 裁剪权衡（`internal/nodehealth/cache.go`）**：
  - 当前 `TransformNodeForCache` 裁剪了 `NodeCondition.LastTransitionTime`。为支持精确且重启不丢失的 `conditionHoldDuration`，仅在 `TransformNodeForCache` 中为 `compact` `NodeCondition` 额外保留 `LastTransitionTime`（每条 Condition 增加 24 字节，10k 节点 × 8 Condition 仅增约 ~1.9MB 内存，完全可控）。
  - 若 `now.Sub(cond.LastTransitionTime.Time) < r.ConditionHoldDuration`，返回 `ctrl.Result{RequeueAfter: remaining}` 延迟复核。
- **冷却与震荡状态追踪**：
  - 在 `Node` 上写入轻量注解 `nodehealth.scclabs.dev/last-cleared-at`（RFC3339）与 `nodehealth.scclabs.dev/diag-history`（近期时间戳列表，最多保留 N 条），控制器重启或 Leader 切换后状态不丢失。

#### 4. 测试方案
- 单元测试覆盖：
  - Condition 持续时间不足 `conditionHoldDuration` 时不打污点并正确 Requeue；达到时长后打污点；期间恢复则取消隔离；
  - 冷却期内 `Suspected` 报告跳过压测，冷却期满恢复正常压测，`Confirmed` 报告不受冷却期限制；
  - 达到震荡阈值触发 `NodeFlappingDetected` Event 与指标。
- 基准测试（`internal/nodehealth/scale_bench_test.go`）：确认保留 `LastTransitionTime` 后 10k 节点内存占用仍在预期范围内。

---

### F6：多节点池与分级诊断策略（`NodeHealthPolicy` CRD）

#### 1. 背景与痛点
异构 AI 集群通常同时包含多类 GPU/CPU 节点池（如 H100-IB、A100-RoCE、L40S-PCIe），不同池需要：
1. **独立的爆炸半径预算**：防止 A 池故障挤占 B 池隔离额度，或大池拉高小池的绝对隔离上限。
2. **差异化的诊断套件与阈值**：例如 H100 8 卡跑 `all_reduce_perf -g 8` 阈值 `350 GB/s`，A100 跑 `180 GB/s`，而 `RDMALinkDown` 跑 `ib_write_bw`。

#### 2. CRD 设计（`api/v1alpha1/nodehealthpolicy_types.go`）
新增集群级 CRD `NodeHealthPolicy`（`scope: Cluster`，简称 `nhp`）：

```yaml
apiVersion: nodehealth.scclabs.dev/v1alpha1
kind: NodeHealthPolicy
metadata:
  name: h100-ib-pool
spec:
  priority: 100                        # 多策略匹配时按优先级降序（同优先级按字典序）确定唯一归属池
  nodeSelector:
    matchLabels:
      gpu.scclabs.dev/model: H100-SXM
  unhealthyConditions:
    - "GPUXidError=True"
    - "RDMALinkDown=True"
  budget:
    maxUnhealthyPercent: 5
    minAllowed: 1
  aggregation:
    minDistinctTasks: 2
    window: "30m"
  diagnostics:
    defaultProfile: nccl-allreduce
    profiles:
      - name: nccl-allreduce
        matchReasons: ["NCCLTimeout", "SlowNode"]
        image: ghcr.io/scclabs/nccl-diag:v1
        command: ["all_reduce_perf -b 8M -e 512M -f 2 -g 8"]
        gpuCount: 8
        shmSize: "4Gi"
        extraResources:
          rdma/rdma_shared_device_a: "1"
        timeoutSeconds: 300
        minMetricValue: 350.0
      - name: dcgm-diag
        matchReasons: ["GPUMemoryError", "XidSuspected"]
        image: ghcr.io/scclabs/dcgm-diag:v1
        command: ["dcgmi diag -r 3"]
        gpuCount: 8
        timeoutSeconds: 600
```

#### 3. 核心实现设计
- **多池 `PoolTrackerManager`**：
  - 维护 `map[policyName]*PoolTracker`，每个节点依据 `priority` + 字典序确定唯一归属的 `NodeHealthPolicy`（避免同一节点被多个池重复计数）。
  - 每个池拥有独立的 `QuarantineBudget` 与乐观预留锁，严格守住爆炸半径红线。
  - 若集群中未创建任何 `NodeHealthPolicy`，自动回退到现有 CLI Flags 构造的默认隐式策略，**100% 向后兼容**。
- **按 `spec.reason` 路由诊断 Profile**：
  - `NodeReportReconciler` 根据节点所属 `NodeHealthPolicy` 与 `report.Spec.Reason` 选择对应 `DiagnosticProfile`，未匹配具体 `matchReasons` 时回退 `defaultProfile`。
- **Status 反馈**：`NodeHealthPolicy.Status` 汇报当前匹配的 `PoolNodes`、`QuarantinedNodes`、`BudgetLimit` 与 `Ready` Condition，方便运维 `kubectl get nhp` 一览各池水位。

#### 4. 测试方案
- 单元测试覆盖多池独立预算互不干扰、优先级冲突消解、无 Policy 时回退 CLI 默认配置、按 `reason` 匹配不同诊断 Profile。
- 执行 `make manifests generate` 并补充 CRD 契约测试。

---

### F7：可选安全驱逐编排（Safe Drain，严格限定 `node-unhealthy`）

#### 1. 背景与痛点
对于已确诊硬件故障（携带 `scclabs.dev/node-unhealthy`）的节点，仅打 `NoSchedule` 不会驱逐存量常驻推理 Pod 或卡死的训练 Pod，可能导致业务持续路由到故障 GPU 或长期占着故障节点无法进入维修队列。

#### 2. 设计原则与红线约束
- **严守双污点分层**：`NodeDrainReconciler` **只处理携带 `scclabs.dev/node-unhealthy` 的节点**，绝对不触碰仅带 `scclabs.dev/node-suspected` 的节点。
- **默认关闭**：通过 `--enable-drain=false`（Helm `controller.drain.enabled: false`）默认关闭，按需开启。
- **最小权限隔离**：驱逐所需的 `pods/eviction`（`create`）与跨命名空间 `pods`（`get;list;watch`）权限仅在 Helm `controller.drain.enabled=true` 时条件渲染到 RBAC 中，默认部署不索取全集群 Pod 权限。
- **安全护栏**：
  - 仅使用 Kubernetes `policy/v1` `Eviction` API，原生尊重 `PodDisruptionBudget`（PDB）；
  - 自动跳过：`DaemonSet` 管理的 Pod、静态/Mirror Pod、已完成（`Succeeded`/`Failed`）Pod、系统命名空间（默认 `kube-system`、`nodehealth-system`）以及带有排除注解 `nodehealth.scclabs.dev/no-drain: "true"` 的 Pod；
  - 全局并发驱逐节点数限制（`--max-concurrent-drains`，默认 `2`）；
  - 单节点排空超时保护（`--drain-timeout`，默认 `30m`），超时后停止重试并发出 `NodeDrainTimeout` Warning Event（不强制暴力删除 Pod）。

#### 3. 核心实现设计
- 新增独立控制器 `internal/nodehealth/drain_controller.go`（仅在 `--enable-drain=true` 时注册到 Manager）：
  - 监听带有 `scclabs.dev/node-unhealthy` 污点且非控制面、非豁免、未标记 `nodehealth.scclabs.dev/drain-state=Drained` 的节点。
  - 使用独立 client（或带字段索引 `spec.nodeName` 的轻量 Pod Cache，仅在开启 drain 时启用，且经过 `TransformPodForDrainCache` 裁剪至仅保留 `Name/Namespace/OwnerReferences/Annotations/Status.Phase/Spec.NodeName`）列出目标节点 Pod。
  - 逐个发起 `Eviction`，若遇 PDB 阻塞（HTTP 429）则按退避间隔 `RequeueAfter` 重试；全部业务 Pod 排空后写入注解 `nodehealth.scclabs.dev/drain-state=Drained` 并发送 `NodeDrained` Event。
- 新增指标：`nodehealth_drains_total{result="succeeded|timeout|blocked_by_pdb"}`、`nodehealth_drain_evictions_total{result="evicted|skipped|failed"}`。

#### 4. 测试方案
- 单元测试覆盖：
  - `node-suspected` 节点绝不触发驱逐；
  - 跳过 DaemonSet、MirrorPod、`kube-system` 及带 `no-drain` 注解的 Pod；
  - PDB 阻塞时重试并在超时后标记 `DrainTimeout` 而不暴力删除；
  - 并发排空上限控制生效。

---

### F8：外部告警通知与自愈联动（Webhook / Remediation Hook）

#### 1. 背景与痛点
大规模集群运维通常需要将故障隔离、熔断器触发、诊断失败等事件实时推送到 IM（飞书/企微/Slack）、值班系统（PagerDuty）或自动化硬件修复流水线（重装驱动、BMC 重启、云厂商替换实例）。

#### 2. 配置与接口设计
- 新增 CLI Flag / Helm 配置：
  - `--webhook-url`（仅允许 `https://`，或显式 `--webhook-allow-http` 用于内网集群测试）
  - `--webhook-secret-file`（通过 Secret 挂载，用于 HMAC-SHA256 签名请求头 `X-NodeHealth-Signature`）
  - `--webhook-events`（订阅事件类型，默认 `NodeQuarantined,QuarantineBlockedByBudget,DiagnosticFailed,NodeDrained`）
  - `--webhook-timeout`（默认 `5s`）
- 标准化 JSON Payload：
  ```json
  {
    "version": "v1alpha1",
    "event": "NodeQuarantined",
    "timestamp": "2026-04-01T10:00:00Z",
    "cluster": "prod-gpu-01",
    "node": "gpu-node-042",
    "layer": "L3",
    "reason": "NCCLTimeout",
    "report": "nr-gpu-node-042-abc",
    "metric": { "name": "avg-bus-bandwidth", "value": "82.4", "unit": "GB/s" },
    "message": "Diagnostic metric avg-bus-bandwidth=82.4 GB/s below threshold 200.00; node quarantined"
  }
  ```

#### 3. 核心实现设计
- 新增 `internal/notify/webhook.go`：
  - 采用有界异步队列（如容量 256）+ 后台 Worker 发送，**绝不阻塞 Reconcile 主循环**；队列满时丢弃最旧或新事件并递增 `nodehealth_webhook_dropped_total`。
  - 指数退避重试（最多 3 次）+ 连续失败熔断保护。
  - 严格禁用 HTTP 重定向跟随（防 SSRF 绕过），凭据与签名秘钥仅从文件读取不打印到日志。

#### 4. 测试方案
- 使用 `httptest.Server` 单元测试验证 Payload 格式、HMAC 签名校验、超时重试、队列满非阻塞降级与事件过滤。

---

## 4. 跨功能架构约束与研发红线检查清单

所有上述功能在实现与评审时，必须逐条满足以下红线：

1. **禁止手工修改自动生成文件**：凡涉及 `api/v1alpha1/*_types.go` 或 `+kubebuilder:rbac` 标记的变更（F1、F3、F4、F6、F7），必须通过 `make manifests generate` 重新生成 `config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`charts/nodehealth/templates/crd.yaml`、`charts/nodehealth/templates/rbac.yaml` 及 `zz_generated.deepcopy.go`。
2. **双污点严格分层**：
   - `scclabs.dev/node-suspected` 仅拦截新调度，绝不允许在 F7（Safe Drain）中触发驱逐。
   - 仅 `scclabs.dev/node-unhealthy` 表示确诊硬件故障。
3. **爆炸半径熔断不可绕过**：
   - 所有新增自动打污点路径（含 F6 多池策略）必须经过对应池的 `QuarantineBudget` + 乐观预留校验。
   - F2 的 Dry-Run 仅做校验演练，不得留下孤立的乐观预留。
4. **10k 节点规模性能不退化**：
   - `TransformNodeForCache` 任何新增保留字段（如 F5 的 `LastTransitionTime`）需附带内存评估与 `scale_bench_test.go` 验证。
   - 所有 Prometheus Gauge 指标必须通过 `PoolTracker` / `ReportTracker` 实现 O(1) 采集，严禁在 `Collect` 中全集群 `List`。
5. **最小权限与安全默认关闭**：
   - F3 的 `IPC_LOCK` / `HostNetwork`、F7 的全集群 Pod Eviction RBAC、F8 的 Webhook 均默认关闭，按需显式开启。
6. **日志规范**：
   - 所有新增日志遵循首字母大写、结尾不加句号、明确对象类型、键值对成对平衡。

---

## 5. 推荐落地顺序与验收标准

### 5.1 分阶段实施计划

1. **Phase 1（F1 + F2）**：先补齐终态 GC、Dry-Run、可观测指标与 Helm 生产清单。上线后即可在生产集群开启 `--dry-run=true` 进行零风险观测与基线校准。
2. **Phase 2（F3 + F4）**：完善多卡 NCCL/RDMA 诊断 Job 能力，补齐节点豁免、隔离溯源与 `action: Verify` 复检再放行，形成完整的人机协同运维闭环。
3. **Phase 3（F5 + F6）**：在单池运行稳定后，落地防抖冷却与 `NodeHealthPolicy` 多池异构治理。
4. **Phase 4（F7 + F8）**：按业务团队需求开启可选 Safe Drain 编排与 Webhook 运维联动。

### 5.2 每个 PR 的提交前强制校验

```bash
make manifests generate fmt vet
make lint
make test
make helm-lint
make test-contract
```
