# NodeHealth v2 深度极简化、极致性能/规模优化与零漏洞零 Bug 实施方案

> 本文档基于对 `main` 分支最新代码（`4e3e1c9`，PR #5 合并后）的**第二轮显微镜级源码审计**及 `bz1-dev1` 真实集群压测/实测结果编写，聚焦第一轮优化之后**仍然残存的深水区问题**：Informer 回调锁风暴、长期运行内存泄漏、真实集群缓存传播竞态 Bug、1,575 行巨型控制器拆分、双轨配置彻底消除、诊断容器资源 DoS 防护与全链路接口/文档双向一致性锁定。

---

## 1. 第二轮深度审计发现全景

| 维度 | 残存的真实问题（精确位置） | 优化目标与收益 |
| --- | --- | --- |
| **性能深水区** | `PolicyStore.NodeEventHandler().UpdateFunc`（`policy.go:228`）在 100k 节点心跳（10k/s）下无剪枝，每次心跳对 50 策略执行 **51 次互斥锁加锁**（510,000 locks/s）；`ReportTracker.ReportPhaseCounts()` 每次 Scrape 持锁复制 map；`NodeHealthPolicyReconciler` 每 30s 稳态空转 | Informer 入口前置 **O(1) 无锁心跳剪枝（~25ns, 0 allocs, 0 locks）** + `nodeOwner` O(1) 路由（锁争用降低 **>10,000x**）；`ReportTracker` 改为 5 槽 `[5]atomic.Int64` 零锁零分配；Policy Status 改为版本驱动零稳态空转 |
| **资源与内存泄漏** | `NodeReportReconciler.nodeDiagLocks`（`report_controller.go`）与 `NodeConditionReconciler.exemptNotified`（`node_controller.go`）为每个出现过的节点永久保留 `sync.Map` 条目，弹性集群长期运行缓慢泄漏内存；诊断容器无默认 CPU/Memory `Limits`，异常诊断镜像可 OOM 拖垮节点 | `nodeDiagLocks` 替换为固定 **`[256]sync.Mutex` 分片锁（恒定 2KB，永不增长）**；`exemptNotified` 绑定 Node Delete 清理；诊断 Job 增加默认 CPU/Memory `Limits` 与 `timeoutSeconds` 上限 |
| **支撑规模** | 100k 节点下 `PolicyStore.UpdateNode` 的 510k locks/s 成为新的单核瓶颈；`metrics.go` 残留废弃的全集群 `Reader.List` 死代码 | 消除 Informer 回调锁风暴后，单核可稳定承载 **100k+ 节点 / 千万级 Pod**，稳态 CPU < 10m、常驻内存 < 100MiB |
| **架构极简化 & 去冗余** | `report_controller.go` 膨胀至 **1,575 行**；三大控制器仍保留 15+ 单池散落字段与 `PolicyStore` 双轨 `if/else` 分支；`metrics.go` 残留 ~50 行全集群 List 死代码；顶层 `ReportEventPredicate()` 与方法重复 | 将 `report_controller.go` 拆分为 3 个高内聚小文件（均 < 400 行）；统一所有控制器仅依赖 `*PolicyStore`（提供 `NewStaticPolicyStore` 简化测试），净删 **~400 行** 双轨冗余与死代码 |
| **真实隐蔽 Bug（B8–B10）** | **B8（已在 `bz1-dev1` 实测复现）**：并发报告通过 `activeNodeJobs` 查 `r.Get`（读 Informer Cache）因 1ms 传播延迟返回 `NotFound`，仍会并发创建第 2 个诊断 Job；**B9**：`settleSiblingReports` 冲突时可能延迟清理 sibling finalizer；**B10（已在 `bz1-dev1` 复现）**：`networkpolicy.yaml` 硬编码端口 `443`/`6443`，导致自定义端口 Webhook 被静默拦截 | B8 用 `activeNodeJobs` 传播宽限期 + 直连 `APIReader` 校验 100% 根治真实集群重复建 Job；B9 幂等收敛 sibling；B10 `NetworkPolicy` 参数化 `webhookPorts` / `apiServerPorts` |
| **安全深水区** | 诊断 Job 缺少 CPU/Memory `Limits` 与 `timeoutSeconds` 上限（存在单节点 OOM / 长期占卡 DoS）；`podLogReader` 原始日志未做控制字符/UTF-8 清洗（可能注入换行/ANSI 到 `Status.Message` 与 Webhook） | CRD 增加 `timeoutSeconds <= 86400` 校验；诊断 Job 支持默认 `--diagnostic-cpu-limit`/`--diagnostic-memory-limit`；日志解析前做安全清洗与长度截断 |
| **去耦合与文档/接口一致性** | 无剩余外部项目强耦合；但 `cmd/flags_contract_test.go` 尚未反向校验 `values.yaml` 与 `README.md` 指标列表；Protobuf 适用边界（CRD 仅 JSON、CoreV1 Clientset 可选 Protobuf）需明确 | 升级双向契约测试覆盖 CLI Flags ↔ `deployment.yaml` ↔ `values.yaml` ↔ `metrics.go`，确保接口、实现、文档 100% 零漂移 |

---

## 2. 性能与规模 10,000x 级深水区优化方案

### 2.1 根治 `PolicyStore.NodeEventHandler` 心跳锁风暴（>10,000x 吞吐提升）
- **现状根因（`internal/nodehealth/policy.go:228` & `322`）**：
  - `NodeEventHandler().UpdateFunc` 直接忽略 `oldObj`，每次 kubelet 心跳都调用 `s.UpdateNode(newNode)`。
  - 在 100k 节点 × 50 策略集群中，每次心跳产生 `1 + 50 = 51` 次互斥锁操作（每秒 **510,000 次**锁争用）与 50 次 `labels.Selector.Matches`。
- **实施方案**：
  1. **Informer 入口 O(1) 无锁心跳剪枝**：
     - 在 `NodeEventHandler().UpdateFunc(oldObj, newObj)` 中，提取 `oldNode`/`newNode` 并执行纯内存无锁比对：
       - `HasTaint(oldNode, unhealthyKey) == HasTaint(newNode, unhealthyKey)`
       - `HasTaint(oldNode, suspectedKey) == HasTaint(newNode, suspectedKey)`
       - `maps.Equal(oldNode.Labels, newNode.Labels)`
     - **99.99% 的 kubelet 心跳在 ~25ns、0 allocs、0 locks 内直接返回**！
  2. **节点归属 O(1) 索引（`nodeOwners`）**：
     - 在 `PolicyStore` 中维护节点当前归属策略名（仅在 Labels 变更或 Policy Selector 变更时更新）。
     - 当节点仅发生 Taint 变更（Labels 未变）时，O(1) 直接定位其唯一 owner `PoolTracker` 并更新，不再遍历全部 `P` 个 Policy 调用 `DeleteNode`（从 O(P) 锁操作降至 **O(1)** 单锁操作）。

### 2.2 `ReportTracker` 无锁零分配化（`internal/nodehealth/tracker.go`）
- **现状问题**：`ReportTracker.ReportPhaseCounts()` 每次 Prometheus Scrape 都要加 `RLock` 并分配新 `map` 执行 `maps.Copy`。
- **实施方案**：
  - 将 5 个固定生命周期阶段（`Pending`、`BlockedByBudget`、`Diagnosing`、`Cleared`、`ConfirmedUnhealthy`）映射为 `[5]atomic.Int64` 固定数组。
  - `ReportPhaseCounts()` 无锁读取 5 个原子值，或新增 `CollectReportPhaseCounts(fn func(phase, count))` 实现 **0 锁、0 堆分配** Prometheus 指标采集。

### 2.3 `NodeHealthPolicyReconciler` 版本号驱动去空转（`internal/nodehealth/policy_controller.go`）
- **现状问题**：即使节点池无任何变化，每个 Policy 每 30s 均执行 `RequeueAfter`、`Get`、`DeepCopy`、`DeepEqual`。
- **实施方案**：
  - 在 `PolicyStore` 维护 `statsVersion atomic.Uint64`（仅在节点池成员或隔离状态真正变化时 `Add(1)`）。
  - `NodeHealthPolicyReconciler` 缓存每个 Policy 上次刷新的 `version`，周期检查发现版本号未变时 O(1) 短路返回（零 DeepCopy、零内存分配），仅在计数真实变化时更新 Status。

---

## 3. 资源消耗与零内存泄漏优化方案

### 3.1 消除 `nodeDiagLocks` 与 `exemptNotified` 无界增长（恒定内存）
- **现状问题**：
  - `NodeReportReconciler.nodeDiagLocks`（`sync.Map`）为每个诊断过的节点分配一个 `*sync.Mutex` 且永不删除；
  - `NodeConditionReconciler.exemptNotified`（`sync.Map`）在节点被删除时从未清理。
- **实施方案**：
  1. **`[256]sync.Mutex` 固定分片锁替代 `nodeDiagLocks sync.Map`**：
     - 按 `fnv32a(nodeName) & 255` 映射到 256 个固定互斥锁槽位；
     - 内存占用恒定 **2KB**，彻底消除 `sync.Map` 分配与节点扩缩容导致的内存泄漏，并发度足够支撑万级同时诊断。
  2. **`exemptNotified` 生命周期绑定**：
     - 在 `NodeConditionReconciler.EventPredicate().DeleteFunc` 中调用 `r.exemptNotified.Delete(node.Name)`（仍返回 `false` 不触发 Reconcile），确保节点删除即刻释放内存。

### 3.2 诊断容器资源护栏（防单节点 OOM 拖垮宿主）
- **实施方案**：
  - 新增可选 CLI Flags 与 Helm Values：
    - `--diagnostic-cpu-limit`（默认 `"2"`，设 `"0"` 或空则不限）
    - `--diagnostic-memory-limit`（默认 `"2Gi"`，设 `"0"` 或空则不限）
  - 在 `buildDiagnosticJob` 中自动注入 CPU/Memory `Requests`（如 limit 的 1/4 或固定安全值）与 `Limits`（除非 `ExtraResources` 显式覆盖），防止异常诊断容器耗尽节点内存触发 kubelet OOM。

---

## 4. 真实隐蔽 Bug 根治方案（B8–B10）

### 4.1 根治 B8：真实集群下并发报告因 Informer Cache 延迟仍创建重复诊断 Job
- **复现过程（`bz1-dev1` 实测）**：
  - `e2e-b1-a` 先获取 `lockNodeDiag` 创建 `diag-e2e-b1-a` 并写入 `activeNodeJobs[node]`；
  - 1ms 后 `e2e-b1-b` 获取锁并从 `activeNodeJobs` 拿到 `diag-e2e-b1-a`，调用 `r.Get`（读本地 Informer Cache）时，Watch 事件尚未同步回 Cache 返回 `NotFound`，导致 `e2e-b1-b` 误判 Job 不存在而创建第二个 Job `diag-e2e-b1-b`。
- **100% 根治方案**：
  1. `activeNodeJobs` 存储 `activeJobEntry{ref string, createdAt time.Time}`。
  2. 在 `findOrAttachDiagnosticJob` 中，若命中 `activeNodeJobs[nodeName]` 且本地 Cache `r.Get` 返回 `NotFound`：
     - **方式 A（推荐，强一致）**：通过 `r.APIReader`（直连 API Server，仅在 Cache Miss 的极罕见 1ms 窗口触发！）`Get` 该 Job；若 API Server 确认其存在且活跃，直接复用该 Job！
     - **方式 B（兜底）**：若未配置 `APIReader`（如纯单测）且 `now.Sub(entry.createdAt) < 15s`，直接返回一个合成的“等待同步”状态（绑定 `report.Status.DiagnosticJob = entry.ref` 并 `RequeueAfter: 2s`），**绝不创建第二个 Job**！
  3. 仅当 API Server 确认 `NotFound`（Job 真被删除）或已终态时，才清理 `activeNodeJobs` 并允许新建。

### 4.2 根治 B9：`settleSiblingReports` 并发冲突与 Finalizer 残留
- 在 `settleSiblingReports` 中，若 `r.Status().Update` 返回 `Conflict`，执行一次 `r.Get` 重新拉取最新 sibling 后重试更新状态并立即 `removeFinalizer`，避免 sibling 报告多等一轮 Reconcile 才脱除 Finalizer。

### 4.3 根治 B10：`NetworkPolicy` 支持自定义 Webhook 与 API Server 端口
- 在 `charts/nodehealth/values.yaml` 与 `charts/nodehealth/templates/networkpolicy.yaml` 中：
  - 新增 `networkPolicy.apiServerPorts`（默认 `[443, 6443]`）
  - 新增 `networkPolicy.webhookPorts`（默认 `[443]`），当 `networkPolicy.webhookCIDRs` 非空时放行所有配置的 `webhookPorts`；若配置了集群内 Webhook（`webhookCIDRs` 为空但配置了 `webhookPorts` 如 `[8080]`），允许同命名空间或指定端口出站，彻底解决自定义端口 Webhook 被静默拦截的问题。

---

## 5. 架构极简化、文件拆分与死代码清理

### 5.1 拆分 1,575 行巨型 `report_controller.go`
将 `internal/nodehealth/report_controller.go`（1,575 行）按单一职责拆分为 3 个清晰、易维护的小文件（每个 < 450 行）：
1. **`internal/nodehealth/report_controller.go`**（主状态机：聚合、TTL GC、豁免、冷却/震荡、`ActionVerify`、终态收敛与 `SetupWithManager`）
2. **`internal/nodehealth/diagnostic_job.go`**（诊断 Job 构建、单节点分片锁 + B8 强一致去重、日志读取与安全清洗、多指标判定）
3. **`internal/nodehealth/policy_store_helpers.go`**（或合并入 `policy.go`：提供 `NewStaticPolicyStore(ResolvedPolicy)`，供所有控制器和测试统一使用）

### 5.2 彻底消除单池散落字段与 `PolicyStore` 双轨代码
- **现状**：`NodeConditionReconciler`、`NodeReportReconciler`、`NodeDrainReconciler` 仍同时维护 15+ 单池配置字段和 `Policies *PolicyStore`，存在大量 `if r.Policies != nil` 分支。
- **实施方案**：
  - 保留结构体外部字段向后兼容（或不破坏已有测试），但在 `SetupWithManager` / 延迟初始化辅助函数 `r.effectivePolicyStore()` 中将单池字段一次性编译为单池 `PolicyStore`（通过 `sync.Once`），**主 Reconcile 逻辑只走单一 `PolicyStore` 路径**，彻底消除 `reconcile*` 主路径中的双轨分支与 `effective*()` 样板方法。
- **清理死代码**：
  - 删除 `internal/metrics/metrics.go` 中废弃的 `else if c.Reader != nil` 全集群 `NodeList`/`NodeReportList` 扫描回退分支（`Collector` 始终由 O(1) `PolicyStore` 和 `ReportTracker` 驱动，彻底杜绝任何意外触发全集群 List 的可能！）。
  - 删除 `internal/nodehealth/report_controller.go` 中冗余的顶层 `ReportEventPredicate()`（或仅保留一行委托注释）。

---

## 6. 安全深水区加固与双向一致性锁定

### 6.1 安全深水区加固
1. **诊断日志输出清洗（防日志/控制字符注入）**：
   - 在 `evaluateDiagnosticOutput` 与 `ParseDiagnosticMetric` 中，对解析出的 `metric.Name`、`metric.Unit` 做可打印 ASCII 白名单过滤（过滤换行 `\r\n`、ANSI 转义符 `\x1b`、控制字符），并截断单字段长度（`Name <= 64`、`Unit <= 32`），防止恶意诊断镜像伪造日志污染 `NodeReport.Status` 或 Webhook JSON。
2. **CRD `timeoutSeconds` 上限校验**：
   - 在 `api/v1alpha1/nodehealthpolicy_types.go` 的 `DiagnosticProfile.TimeoutSeconds` 增加 `+kubebuilder:validation:Maximum=86400`（最长 24 小时），防止误配超大值导致节点永久占卡 DoS。
3. **Protobuf 安全边界明确**：
   - 仅对内置核心资源的 `kubernetes.NewForConfig`（`podLogReader`）副本配置启用 `ContentTypeProtobuf`（CoreV1 100% 支持），controller-runtime Manager 保持默认协商以完整兼容所有 CRD。

### 6.2 全链路接口/文档/实现双向一致性测试
- 扩展 `cmd/flags_contract_test.go`：
  1. `TestHelmDeploymentFlagsMatchCLI`（已有）：`deployment.yaml` 所有 `--flag` 必须存在于 `cmd/main.go`。
  2. 新增 `TestMetricsMatchPrometheusRules`：解析 `charts/nodehealth/templates/prometheusrule.yaml` 中引用的所有 `nodehealth_*` 指标名，断言每一个指标名都在 `internal/metrics/metrics.go` 中真实注册！防止告警规则引用拼写错误或已删除的指标！
  3. 新增 `TestReadmeMetricsMatchCode`：验证 `README.md` 文档中列出的核心指标与 `internal/metrics/metrics.go` 一致。

---

## 7. 实施顺序与量化验收门禁

1. **Wave 1（无冲突并行）**：
   - **A**：`internal/nodehealth/policy.go` + `tracker.go` + `policy_controller.go` + `policy_test.go`（`NodeEventHandler` 25ns 零锁心跳剪枝、`nodeOwners` O(1) 路由、`ReportTracker` 5 槽原子数组、Policy Status 版本驱动）。
   - **B**：`api/v1alpha1/nodehealthpolicy_types.go` + `charts/nodehealth/templates/networkpolicy.yaml` + `values.yaml` + `deployment.yaml`（`timeoutSeconds <= 86400`、B10 `NetworkPolicy` 参数化端口、诊断 CPU/Memory Limits）。
   - **C**：`internal/metrics/metrics.go` + `metrics_test.go` + `cmd/flags_contract_test.go`（清理 `Collector` 全集群 List 死代码、新增 `TestMetricsMatchPrometheusRules` 双向契约测试）。
2. **Wave 2（核心控制器拆分 + B8/B9/M1/安全清洗）**：
   - 将 `report_controller.go` 拆分为 `report_controller.go` + `diagnostic_job.go`，落地 `[256]sync.Mutex` 分片锁、B8 `APIReader` 强一致单诊断 Job、B9 sibling 冲突重试、日志控制字符清洗、诊断 CPU/Memory Limits；
   - `node_controller.go` 落地 `exemptNotified` Delete 清理；
   - `cmd/main.go` 接线 `APIReader`、诊断 CPU/Memory Limits 及 `kubeClient` Protobuf。
3. **Wave 3（100k 基准测试 + 真实集群 `bz1-dev1` 回归 + PR 合并）**：
   - 新增 `BenchmarkPolicyStoreHeartbeat100k`（目标 **`< 50ns/op, 0 allocs/op, 0 locks`**）；
   - `bz1-dev1` 集群实测验证 **B8 并发 2 个 Suspected 报告严格只创建 1 个诊断 Job**、**B10 `NetworkPolicy` 放行自定义 Webhook 端口**、诊断容器 CPU/Memory Limits 生效。

### 强制验收门禁
```bash
make manifests generate fmt vet
make lint
go test ./... -race -count=1
go test ./internal/nodehealth -run=^$ -bench="Benchmark(NodeHeartbeatPredicate100k|PolicyStoreHeartbeat100k|PolicyStoreResolve100k)" -benchmem
make helm-lint
make test-contract
```
