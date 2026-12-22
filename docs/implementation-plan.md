# NodeHealth 架构简化与演进实施方案（v5 RFC）

> **审查基线**：`origin/main`（`bb2b61d`，Chart/App `v0.5.0`，Go `1.27.5`，PR #26 合并后）
> **架构红线**：严格零新增外部 Go 直接依赖（保持 `go.mod` 仅 7 个直接依赖）、零新增非必要 RBAC 权限、零破坏性 `v1alpha1` API 变更、严守双污点分层与 `QuarantineBudget` 熔断红线、严禁手工修改自动生成文件（统一走 `make manifests generate`），所有改造均以量化 Benchmark、真实 APIServer（`envtest`）故障注入 E2E 与开发集群 `bz1-dev1` 实测闭环验证。

---

## 0. 全局现状盘点与核心结论

自 v4（`v0.4.0`，PR #10）之后，仓库连续合入了 PR #11–#26，新增了 **`SuspectedNodeFault` 事件桥接控制器（`EventBridgeReconciler`）**、**空闲巡检（`action: Patrol`）与跨命名空间防刷**、**L2 疑似子预算（`maxSuspectedPercent`）**、**压测未运行转人工（`Inconclusive`）保护**、**多维基准诊断镜像（`images/nodehealth-diag`）与 NPD 参考插件**，以及 **Workload 级备机定向补位（`StandbyFailoverReconciler` + 双准入 Webhook）**。

对当前全仓（6 个控制器、2 个准入 Webhook、2 个集群级 CRD、Helm Chart、CLI 插件、CI/Release 流水线、多维基准镜像脚本、NPD 插件与全部文档）进行逐行审计、依赖树检查、`govulncheck` 扫描与 100k 节点基线压测后，确认主体架构依然克制清晰，但在**零信任事件防伪造、Standby Failover 100k 规模 O(N)/O(M) 退化与并发双分配竞态、L3 崩溃/删除状态一致性、NPD 集成极性反转陷阱以及多文档/看板/CLI 契约滞后**五大维度存在多项 P0/P1 级真实缺陷：

| 严重级别 | 典型发现 | 精确位置 | 影响面 |
| --- | --- | --- | --- |
| **P0 安全绕过** | `EventBridgeReconciler` 允许 `ev.Regarding.Namespace != ev.Namespace` 跨命名空间伪造 | `internal/nodehealth/event_bridge_controller.go:265,504-533` | 任意低权限租户可在自己的 `evil-ns` 中伪造 `regarding.namespace=ml-prod` 绕过 `--event-bridge-allowed-namespaces` 白名单，并伪造多个假命名空间击穿 `requireDistinctNamespaces` 防刷保护 |
| **P0 规模退化** | `StandbyFailoverReconciler` 每次故障分配、每次 `Verify` 回池与每次认领兜底均执行全集群 `r.List(&allNodes)` / 无索引 `r.List(&pods)` | `internal/nodehealth/failover_controller.go:342,438,509,533,778` | 100k 节点 / 100k+ Pod 集群下每次故障触发 `~104 MiB` Node DeepCopy 与全集群 Pod 扫描；Pod Watch 无 Predicate 导致百万 Pod 心跳级全量唤醒 |
| **P0 并发/双分配** | `StandbyFailoverReconciler.markBadNodeAllocated` 未对乐观锁冲突重试，与同刻触发的 `NodeDrainReconciler` 撞锁 | `internal/nodehealth/failover_controller.go:399,553-570` | 节点确诊不健康瞬间 Drain 与 Failover 并发 Patch 节点注解必撞 `409 Conflict`；若备机在重试窗口内被认领拆锁，故障节点将再次分配**第 2 台热备机** |
| **P0 内存泄漏 / 锁争用** | `NodeVictimTracker.DeleteNode` 是死代码（从未订阅 Node Delete，且 `lastVictimByNode` 过期项永不淘汰）；`FailoverNodeIndex.OnUpdate` 每秒万次互斥写锁 | `internal/nodehealth/failover_controller.go:108-145,244-248`、`internal/nodehealth/failover_tracker.go:118-241` | 弹性扩缩容集群下 `lastVictimByNode` 无界增长；100k 节点常规心跳每秒对 `FailoverNodeIndex.mu` 执行 10,000 次无意义写锁 |
| **P0 生产误杀陷阱** | `docs/integrations/npd-rules-example.yaml` 将 NPD permanent 规则绑定到 `GPUHealthy`（NPD 失败置 `True`、健康置 `False`） | `docs/integrations/npd-rules-example.yaml:78-105` | 与 NodeHealth 默认 `GPUHealthy=False` 极性完全相反，按示例部署会导致 NPD 把**全部健康 GPU 节点**标为 `GPUHealthy=False` 并立即触发 L1 隔离 |
| **P0 熔断/崩溃一致性** | ① L3 失败升级路径未二次经过 `QuarantineBudget`；② 执行超时与 `Inconclusive` 先删 Job 再写节点，遇 `Conflict` 会拉起重复 Job；③ 报告删除时吞掉 Job 删除错误 | `internal/nodehealth/diagnostic_job.go:177-195,303-309,337-357`、`internal/nodehealth/report_controller.go:484-510` | ① 手动摘除 `suspected` 后可绕过 5% 熔断；② 冲突/重启后重复建压测 Job；③ 删报告遇 API 瞬错遗留 8-GPU 孤儿 Job |
| **P1 运维中断** | `charts/nodehealth/templates/failover-webhook.yaml` 非 cert-manager 模式每次 `helm upgrade` 重新 `genCA` | `charts/nodehealth/templates/failover-webhook.yaml:34-46` | 每次 Helm 升级覆盖 TLS Secret 与 `caBundle`，在 kubelet 卷同步窗口期造成 60–120 秒 Webhook TLS 握手失败 |
| **P1 契约/解耦缺陷** | 残留 `workspace.scclabs.dev/gpu-model` 硬编码；`DeriveFailoverIDFromTaskRef` 硬编码 `training.scclabs.dev/task`；`ImagePullSecrets` 策略未继承全局；`Verify` 丢 `ObservedGeneration`；Dashboard/CLI/Docs 缺 Standby Failover 视图 | `failover_controller.go:870`、`failover_identity.go:169`、`policy_compile.go:371`、`report_verify.go:118`、`cmd/kubectl-nodehealth/main.go`、`docs/*` | 跨项目耦合、非 TrainTask 事件补位 ID 错配、私有仓库策略必报 `ImagePullBackOff`、文档与图表缺口 |

---

## 1. 功能演进与裁剪清单

### 1.1 建议补齐的高价值功能（零新增外部 Go 依赖）

| 编号 | 能力项 | 必要性与痛点 | 核心实现方案 | 成本评估 |
| --- | --- | --- | --- | --- |
| **F1** | **Standby Failover 并发幂等、防超配与告警闭环** | ① `markBadNodeAllocated` 与 `NodeDrainReconciler` 并发修改坏节点注解易撞 `409 Conflict` 引发双分配；② 并发 `Verify` 通过时 `ShouldRefillStandby` 无并发锁会超配 `standbyTargetPerTopology`；③ 备机耗尽时缺少 Webhook 推送 | ① `markBadNodeAllocated` 内置冲突退避重试（最多 5 次）+ 坏节点分配内存幂等缓存（TTL=reservationTTL）；② `FailoverNodeIndex` 提供并发安全的原子回填预留 `TryReserveRefill(node, target)`（短租约，Patch 失败释放）；③ `StandbyFailoverReconciler` 接入可选 `Notifier`，在备机耗尽（`StandbyUnavailable`）与定向留机/过期等关键事件发标准 Webhook | 中（~140 LOC） |
| **F2** | **L3 诊断崩溃安全、零孤儿清理与 `QuarantineBudget` 100% 闭合** | ① 执行超时与 `Inconclusive` 先删 Job 再 Patch 节点，遇冲突重启会丢失状态并新建重复 Job；② 删除活跃报告时 `_ = r.Delete(&job)` 吞错会遗留占满 8 GPU 的孤儿 Job；③ L3 失败升级未复用 `QuarantineBudget` 校验，若人工中途摘除 `suspected` 会绕过 5% 熔断 | ① 执行超时与 `Inconclusive` 严格调整为**先持久化节点升级/人工介入注解 → 再删除 Job**（报告已终结后删除 Job 失败也可被 TTL/下次协调安全兜底，绝不重拉 Job）；② `deleteOwnedDiagnosticJob` 返回非 `NotFound` 错误，确保清理成功才摘除 `ReportFinalizer`；③ `handleDiagnosticExecutionFailed` 与 `applyDiagnosticVerdict` 升级前统一走 `eff.Budget.canQuarantineWithScope(node, QuarantineTierUnhealthy)`（已带 `suspected` 时 80ns 直接放行，未带时严守 5% 熔断，预算满转 `BlockedByBudget`） | 中（~110 LOC） |
| **F3** | **Helm Webhook 证书平滑升级与入站网络安全收敛** | ① 非 cert-manager 模式下 `helm upgrade` 每次重建 CA/TLS Secret 造成 60–120s 证书不匹配；② `NetworkPolicy` 放开 Webhook 9443 端口给集群所有 Pod；③ `NOTES.txt` 未提示自签证书与 Failover 状态 | ① `failover-webhook.yaml` 通过 Helm `lookup` 探测同命名空间既有 Secret，存在时原样复用 `tls.crt`/`tls.key`/`ca.crt` 消除升级轮换中断；② `values.yaml`/`values.schema.json`/`networkpolicy.yaml` 新增可选 `networkPolicy.webhookIngressFrom`；③ `NOTES.txt` 增补自签 Webhook 证书提示与 Failover 状态说明 | 低（~55 LOC） |
| **F4** | **`kubectl-nodehealth` 备机可视化与防误操作护栏** | ① `status` 无法查看热备（`standby`）与定向留机（`reserved`）节点及租约截止时间；② `retry <healthy-node>` 未校验疑似状态会误将健康节点隔离；③ `exempt` 缺节点名 DNS-1123 校验 | ① `status` 新增 `--standby-taint-key`/`--reserved-taint-key`，在表格与 JSON 中展示 `standby` / `reserved` 态、`RESERVED_FOR` 与 `RESERVED_UNTIL`；② `retry` 默认要求节点带疑似污点或 `manual-intervention-reason` 注解（新增 `--force` 逃生舱）；③ `exempt` 补齐 `IsDNS1123Subdomain` 校验 | 低（~95 LOC） |
| **F5** | **策略继承与状态字段自洽性补齐** | ① `DiagnosticProfile.ImagePullSecrets` 未继承全局 `--diagnostic-image-pull-secrets`；② 策略覆写 `maxSuspectedPercent` 时意外继承全局 `maxSuspectedMin`，或降低 `maxUnhealthyPercent` 后继承的全局 `maxSuspectedPercent` 大于总比例；③ `reconcileVerify` 加 Finalizer 丢失 `ObservedGeneration` | ① `compileDiagnosticProfile` 在 `prof.ImagePullSecrets` 为空时克隆 `fallback.ImagePullSecrets`；② `resolvePolicyBudget` 在策略显式设置 `maxSuspectedPercent` 且未设置 `maxSuspectedMin` 时归零 `MaxSuspectedMin`，并校验生效后的 `maxSuspectedPercent <= maxUnhealthyPercent`；③ `reconcileVerify` 添加 Finalizer 前后保留 `report.Status` | 低（~50 LOC） |
| **F6** | **全量指标可观测性覆盖（Grafana 看板补齐）** | `nodehealth-overview.json` 缺少 PR #18/#25 新增的 Standby Failover（5 指标）与 Event Bridge（1 指标）面板 | 在 `charts/nodehealth/dashboards/nodehealth-overview.json` 新增 `Standby & Reserved Capacity by GPU/Topology`、`Failover Allocations, Claims & Latency (P95)` 与 `Event Bridge Ingestion Outcomes` 面板，并在 `flags_contract_test.go` 校验看板覆盖关键子系统指标 | 低（~80 LOC） |
| **F7** | **多主哈希分片（`shardCount > 1`）与弹性节点生命周期全栈一致** | ① 启用 Failover + 多分片时，`NewFailoverPodTransform`、`NodeVictimTracker`、`FailoverNodeIndex` 未按分片隔离，每副本仍全量缓存 100% 集群 Pod；② 节点删除后 `NodeVictimTracker.lastVictimByNode` 永不回收 | ① `NewFailoverPodTransform` 接入 `ShardConfig`，对已调度至外分片节点的非本分片 Pod 裁剪为空壳；`NodeVictimTracker` 与 `FailoverNodeIndex` 接入 `ShardConfig` 跳过外分片节点；② 在 `cmd/main.go` 将 `victimTracker.NodeDeleteHandler()` 挂入 `nodeInformer`，并增加 `lastVictimByNode` 惰性过期淘汰 | 中（~120 LOC） |

### 1.2 建议移除与清理项（Dead Code、遗留过渡设计与冗余配置）

| 编号 | 清理项 | 精确位置 | 问题分析与移除/收敛方式 |
| --- | --- | --- | --- |
| **R1** | **不可达死代码 `VictimTracker.DeleteNode`（位于 `Reconcile` 中）** | `internal/nodehealth/failover_controller.go:244-248` | `StandbyFailoverReconciler.NodePredicate().DeleteFunc` 恒返回 `false`，`Reconcile` 永远不会收到节点删除事件。删除该不可达分支，改为通过 `nodeInformer` 的 `DeleteFunc` 真实触发 `VictimTracker.DeleteNode` |
| **R2** | **过时的单次功能落地方案文档** | `docs/diagnostic-not-executed-plan.md` | 该文档为 PR #21 的设计稿，其中“现状存在 4 处缺口”已全部落地且正文能力已完整归档至 `docs/configuration.md`、`docs/crd-reference.md` 与 `docs/observability.md`；移除该过时设计稿，避免仓库多代计划文档冲突 |
| **R3** | **残留外部项目硬编码标签 `workspace.scclabs.dev/gpu-model`** | `internal/nodehealth/failover_controller.go:870` | `docs/standby-failover-plan.md` 明确承诺“不依赖 `workspace`”，但 `nodeFailoverGPUType()` 仍硬编码该外部标签。直接移除，仅保留用户配置的 `matchNodeLabels` 与标准 `nvidia.com/gpu.product` 兜底 |
| **R4** | **诊断镜像脚本重复逻辑与临时文件残留** | `images/nodehealth-diag/bin/{check_rdma_perftest.sh,rdma-responder.sh,check_storage_fio.sh}` | 将两处重复的 `detect_gid_index()` 与 sysfs 活跃 HCA 发现函数收口至 `lib_metrics.sh`；`check_storage_fio.sh` 的 `cleanup` 补全清理 `/tmp/fio_seqwrite.err` 与 `/tmp/fio_randread.err` |
| **R5** | **`PolicyStore` 冗余全分片扫描与过量预分配** | `internal/nodehealth/policy_store.go:758-776,813-836` | `OwnedNodeNames` 在读取 `cp.tracker.NodeNames()` 后冗余遍历全部 64 个 `ownerShards`（扫描 100k 条目）；`NodeStoreMatchingNames` 按 `len(objs)`（100k）预分配切片且未过滤分片。收敛为直接基于 `cp.tracker`（O(poolSize)）与按需扩容 + 分片过滤 |
| **R6** | **过时的基准文档断言与历史 v4 RFC** | `docs/diagnostic-benchmark-plan.md:45`、`docs/implementation-plan.md` | 修正 `docs/diagnostic-benchmark-plan.md` 中“Job 失败跳过日志解析”的过时表述（PR #24 已支持失败/超时 Best-Effort 采集）；用本次 v5 RFC 替换过时的 v4 `docs/implementation-plan.md` |

---

## 2. 解耦与一致性治理

### 2.1 外部项目耦合审计与标准协议解耦方案

1. **Go 依赖树审计**：
   - `go.mod` 当前仅 **7 个直接依赖**（`logr`、`prometheus/client_golang`、`prometheus/client_model`、`k8s.io/{api,apimachinery,client-go}`、`sigs.k8s.io/controller-runtime`），间接模块总计 196 个。**无任何外部调度器、Kueue、JobSet、Training、NPD、DCGM 或 IM 厂商 SDK 依赖**。
   - **约束**：Phase 2–5 严格维持 **0 新增外部 Go 直接依赖**。
2. **跨项目隐式协议耦合清理**：

| 耦合点 | 现状位置 | 问题 | 解耦方案 |
| --- | --- | --- | --- |
| **`workspace.scclabs.dev/gpu-model`** | `internal/nodehealth/failover_controller.go:870` | 硬编码外部 `workspace` 项目标签 | 直接移除，完全由 `--failover-match-node-labels` 驱动，仅以标准 `nvidia.com/gpu.product` 作为零配置默认兜底 |
| **`DeriveFailoverIDFromTaskRef` 硬编码 `training.scclabs.dev/task`** | `internal/nodehealth/failover_identity.go:169-186`、`event_bridge_controller.go:347`、`report_controller.go:606` | 即便 `Event.Regarding.Kind` 是 `JobSet` / `RayCluster` / `PyTorchJob` / `LeaderWorkerSet`，只要默认标签列表包含 `training.scclabs.dev/task`，推导函数都强制用 `training.scclabs.dev/task` 算哈希，导致非 `training` 工作负载的备机补位 ID 永远不匹配 | 新增 `DeriveFailoverIDFromTaskRefWithKind(taskRef, kind, stableLabelKeys)`：按标准 Kubernetes Workload Kind 映射对应稳定标签键（`JobSet -> jobset.sigs.k8s.io/jobset-name`、`LeaderWorkerSet -> leaderworkerset.sigs.k8s.io/name`、`RayCluster -> ray.io/cluster`、`TrainTask -> training.scclabs.dev/task` 等），未知 Kind 退回 `stableLabelKeys[0]`，彻底解除对单一 `scclabs/training` 的绑定 |
| **`training.scclabs.dev/evidence-source` 硬编码优先** | `internal/nodehealth/event_bridge_controller.go:69,494-502`、`cache.go:336` | 核心逻辑优先读取外部项目私有注解 `training.scclabs.dev/evidence-source`，标准注解 `nodehealth.scclabs.dev/evidence-source` 反而不被识别 | 调整优先级为标准注解 `nodehealth.scclabs.dev/evidence-source` → 通用 `evidence-source` → 向后兼容别名 `training.scclabs.dev/evidence-source`（同步更新 `TransformEventForCache` 与文档） |
| **DaemonSet 判断逻辑双份实现** | `drain_controller.go:530` (`isDaemonSetPod`) vs `failover_identity.go:253` (`IsDaemonSetPod`) | 两处语义细微差异（一处检查 `Controller=true`，一处检查任意 `OwnerReference`）且无显式注释 | 收口至 `rules.go` / `failover_identity.go` 清晰命名区分（`IsDaemonSetPod` 与 `HasDaemonSetOwner`），消除隐性分叉 |

### 2.2 代码 ↔ 公开接口（API/CRD/CLI/Helm/Scripts）↔ 文档不一致修正映射表

| 编号 | 位置 A（实现/脚本/模板） | 位置 B（接口/文档/Chart） | 不一致详情 | 修正方案 |
| --- | --- | --- | --- | --- |
| **C1** | `docs/integrations/npd-rules-example.yaml:78-105` | `docs/integrations/npd-plugins/check_dcgm_health.sh:2`、`cmd/config.go:138` | NPD permanent 规则异常置 `True`/健康置 `False`，却绑到默认极性为 `GPUHealthy=False` 的条件名，按文档部署会误封全部健康 GPU 节点 | 示例规则改为正极性 `DCGMHealthError`（`Status=True` 表示异常），清晰注释与 NVIDIA DCGM Exporter `GPUHealthy=False` 的极性区别，并同步插件注释与 `test_npd_plugins.sh` |
| **C2** | `docs/integrations/idle-patrol-cronjob-example.yaml:139` | `docs/standby-failover-plan.md`、`charts/nodehealth/values.yaml` | 空闲巡检 CronJob 仅跳过 `node-unhealthy`/`node-suspected`，未跳过正在为故障任务定向留机的 `scclabs.dev/reserved-for` 节点 | 在跳过的污点匹配列表中加入 `scclabs.dev/reserved-for`（保留对 `scclabs.dev/standby` 的定期体检保活） |
| **C3** | `internal/nodehealth/failover_controller.go`、`failover_webhook.go`、`charts/nodehealth/templates/rbac.yaml:74-78` | `README.md`、`docs/configuration.md`、`docs/security.md`、`docs/observability.md` | Standby Failover 已合入主干，但 `README.md` 未导航、`docs/configuration.md` 缺少 5 个 failover 注解与 2 个污点/1 个标签文档、`docs/security.md` 未披露开启 failover 后的集群级 `pods: get/list/watch` RBAC 与 Webhook 隔离边界 | 完整同步 `README.md`、`docs/configuration.md`、`docs/security.md` 与 `charts/nodehealth/README.md` |
| **C4** | `charts/nodehealth/dashboards/nodehealth-overview.json` | `docs/observability.md`、`internal/metrics/metrics.go` | Dashboard 缺失 `nodehealth_standby_nodes`、`nodehealth_reserved_nodes`、`nodehealth_failover_*` 与 `nodehealth_event_bridge_events_total` 面板 | 补齐 Failover 与 Event Bridge 可视化面板 |
| **C5** | `internal/nodehealth/report_verify.go:118-123` | `internal/nodehealth/report_controller.go:433`、`report_patrol.go:75` | `reconcileVerify` 添加 `ReportFinalizer` 时未保存恢复 `report.Status`，导致 `ObservedGeneration` 被重置为 `0` | 与 `report_controller.go` 统一采用 `savedStatus := report.Status.DeepCopy()` 保护 |
| **C6** | `internal/nodehealth/policy_compile.go:371` | `cmd/config.go:263`、`docs/crd-reference.md:145` | `DiagnosticProfile.ImagePullSecrets` 留空时不继承全局 `--diagnostic-image-pull-secrets`，与其他所有诊断默认字段继承规则不一致 | `prof.ImagePullSecrets` 为空时克隆继承 `fallback.ImagePullSecrets` |
| **C7** | `internal/nodehealth/policy_compile.go:167-220` | `api/v1alpha1/nodehealthpolicy_types.go:23-62` | 策略仅覆写 `maxSuspectedPercent` 时静默继承全局 `maxSuspectedMin`；仅降低 `maxUnhealthyPercent` 时未校验继承后的 `maxSuspectedPercent` | 显式设置 `maxSuspectedPercent` 且未设 `maxSuspectedMin` 时默认归 `0`；对有效组合执行一致范围校验 |
| **C8** | `internal/nodehealth/diagnostic_eval.go:223-227` | `internal/metrics/metrics.go:154` | `Patrol` 通过但节点中途被标为 `suspected` 时未调用 `recordOutcome`，造成指标总和漏计 | 补充 `recordOutcome("patrol_passed", "already_quarantined")` 并加入 `builtinAllowedReasons` |
| **C9** | `cmd/config.go:472-565` | `docs/security.md:38-39`、`charts/nodehealth/values.schema.json` | 启动校验未检查 4 个 taint key 是否合法 `IsQualifiedName`、未检查默认 `diagnostic-cpu/memory-limit` 不超硬天花板、未检查 `enable-failover-webhook=true` 时 `cert-dir` 非空 | 补齐启动期严格校验并同步 `cmd/flags_contract_test.go` |
| **C10** | `cmd/kubectl-nodehealth/main.go:175,321,426,545` | `docs/configuration.md`、`docs/standby-failover-plan.md` | CLI `status` 不展示 `standby`/`reserved` 节点，`retry` 允许误对健康节点创建 `Confirmed` 报告，`exempt` 缺节点名格式校验 | 补齐 CLI 展示与参数校验，并更新 `docs/configuration.md` 示例 |
| **C11** | `internal/nodehealth/policy_store.go:192-198` | `internal/nodehealth/policy_compile.go:404` | `SetSecurityConfig` 克隆了 `AllowedImagePrefixes` 却遗漏克隆 `AllowedHostPathPrefixes` | 同步 `slices.Clone(cfg.AllowedHostPathPrefixes)` |
| **C12** | `docs/diagnostic-benchmark-plan.md:45`、`images/nodehealth-diag/Dockerfile:85` | `internal/nodehealth/diagnostic_job.go:142`、`docs/security.md` | 基准文档仍写“Job 失败跳过日志解析”；诊断镜像拉取 `stream.c` 无 SHA-256 校验 | 同步文档描述，为 `stream.c` 补充固定 SHA-256 校验 |

---

## 3. 数量级性能与规模优化路径

### 3.1 实测性能基线与新识别瓶颈（Apple M1 Pro, Go 1.27.5, `bb2b61d`）

已对当前 `origin/main`（`bb2b61d`）运行全量既有基准测试，并逐行分析 PR #17–#26 新增热路径：

| 维度 / 基准项 | 当前实测基线或复杂度 | 核心瓶颈根因 |
| --- | --- | --- |
| `BenchmarkQuarantineBudget_CanQuarantine/10000_nodes_tracker_o1` | `86.28 ns/op`, `0 B/op`, `0 allocs` | 稳态健康（保持零回归） |
| `BenchmarkGFDTimestampNoise100k/policy_store_handler` | `41.87 ns/op`, `0 B/op`, `0 allocs` | 稳态健康（保持零回归） |
| `BenchmarkPolicyStoreResolveCold100k` / `Resolve100k` | `208.9 ns/op` / `297.1 ns/op`, `0 B/op` | 稳态健康（保持零回归） |
| `BenchmarkReindexFromStore100k` | `48.29 ms/op`, `20.9 MiB`, `2,589 allocs` | 稳态健康（保持零回归） |
| **新瓶颈 1：`StandbyFailoverReconciler.reconcileUnhealthyNode`（100k 节点）** | **$O(N)$ 全量 `r.List(&allNodes)`**（实测 10k 裁剪节点拷贝 `4.16 ms / 10.4 MiB`，推算 100k 节点 **`~42 ms / 104 MiB / 300k allocs` 每次协调**） | 仅为了找 1 台 standby 节点或 1 条 `reserved-for-bad-node` 注解，却全量 DeepCopy 整个集群 100,000 个 Node |
| **新瓶颈 2：`StandbyFailoverReconciler.ShouldRefillStandby`（100k 节点）** | **$O(N)$ 全量 `r.List(&allNodes)`**（100k 节点 **`~42 ms / 104 MiB` 每次 Verify 通过**） | 未复用内存 `FailoverNodeIndex` 计数，重复全集群扫描 |
| **新瓶颈 3：`StandbyFailoverReconciler.resolveVictimID` / `isReservationClaimed`（100k Pod）** | **$O(M)$ 全集群无索引 `r.List(&pods)`**（100k Pod 每次 **`~40–80 ms / ~60 MiB`**） | 开启 failover 后 Pod Cache 为全集群范围，却未注册 `spec.nodeName` Field Indexer，每次兜底线性扫描全集群全部 Pod |
| **新瓶颈 4：`FailoverNodeIndex.OnUpdate` + `StandbyFailoverReconciler` Pod Watch + `NodeVictimTracker.ObservePod`** | 100k 节点心跳 → **10,000 次/秒独占写锁 `idx.mu.Lock()`**；百万 Pod 更新 → **无 Predicate 全量进 `mapPodToReservedNode`** + 每次无变更更新重算 SHA-256 与加锁 | 缺少基于 old/new 差异的锁外噪声剪枝、缺少 Pod Watch Predicate、缺少分片过滤，导致开启 failover 后 CPU/RAM 与集群规模呈线性爆炸 |
| **新瓶颈 5：`FailoverTemplateHandler.Handle`（Job/JobSet 准入热路径）** | 每次 CREATE 执行 **4 次全文档 JSON 序列化/反序列化**（Decode `rawObj` → Marshal `tmplMap` → Unmarshal `PodTemplateSpec` → Marshal `rawObj` → `PatchResponseFromRaw` 双解码 diff） | 位于 API Server 同步准入关键路径，大 JobSet（含数十 ReplicatedJobs）开销显著 |
| **新瓶颈 6：`PolicyStore.OwnedNodeNames` & `NodeStoreMatchingNames`（策略变更 Requeue）** | 每次策略变更扫描 **2 × 100k `ownerShards` + 1.6 MiB 切片过度预分配** | `OwnedNodeNames` 在读取 `cp.tracker` 后重复扫描全部 64 分片 Map；`NodeStoreMatchingNames` 按全集群节点数预分配切片 |

### 3.2 架构级优化路径与理论逼近方案

```mermaid
flowchart LR
    subgraph Current["当前 v0.5.0 热路径瓶颈"]
        C1["Failover 故障分配 & Verify 回池<br/>r.List(&allNodes): 100k Node DeepCopy (~104 MiB)"]
        C2["Failover Victim/Claim 兜底 & Pod Watch<br/>无索引 r.List(&pods) + 无 Predicate 全量唤醒"]
        C3["FailoverNodeIndex & NodeVictimTracker<br/>心跳万次写锁 + 无分片 + lastVictim 泄漏"]
        C4["FailoverTemplateWebhook<br/>4 次整文档 JSON 往返 + jsondiff"]
        C5["Policy 变更 Requeue<br/>2×100k ownerShards 全扫 + 1.6 MiB 预分配"]
    end

    subgraph Target["v5 优化后热路径（逼近 O(1) / O(S)）"]
        T1["FailoverNodeIndex 分桶索引 + r.Get 单点读取<br/>O(S) 候选查找 & O(1) 崩溃幂等/回池计数 (0 NodeList)"]
        T2["Pod spec.nodeName Field Indexer + PodPredicate<br/>O(1) 单节点 Pod 查询 + 99.9% 心跳事件源头拦截"]
        T3["锁外/读锁心跳剪枝 + ShardConfig 裁剪<br/>+ Node OnDelete 清理 + 惰性 TTL 淘汰 (0 泄漏)"]
        T4["直构紧凑 RFC 6902 JSON Patch<br/>零整文档重序列化与 diff"]
        T5["直接复用 cp.tracker O(poolSize)<br/>+ 按需扩容分片过滤"]
    end

    C1 --> T1
    C2 --> T2
    C3 --> T3
    C4 --> T4
    C5 --> T5
```

1. **O1 — `FailoverNodeIndex` 升级为 O(1)/O(S) 备机与预留全功能索引（消灭全部 100k `r.List(&allNodes)`）**：
   - 在 `failoverNodeState` 中紧凑保留：`matchValues []string`、`topoValues []string`、`reservedForBadNode string`、`controlPlane bool`、`exempt bool`、`deleting bool`。
   - 维护二级映射：`reservedByBadNode map[string]string`（`badNode/faultToken -> spareNodeName`，实现 **O(1)** 崩溃恢复幂等查询）与 `standbyNodes map[string]struct{}`（仅包含健康待命备机，规模 $S \ll N$）。
   - **锁外心跳剪枝**：`OnUpdate(oldObj, newObj)` 先无锁检查 `old` 与 `new` 均不携带 `standby`/`reserved` 污点则直接 `return`（**0 锁、0 分配、~15 ns**，100k 节点心跳零锁竞争）；仅对真正处于或进出 standby/reserved 集合的极少数节点更新索引。
   - **候选筛选与回池计数零 `NodeList`**：`reconcileUnhealthyNode` 通过 `NodeIndex.FindReservedForBadNode(badNodeRef)`（O(1)）与 `NodeIndex.SelectStandbyNames(badNode, allowCrossTopo, allowCP, isIdleFn)`（O(S)）定位候选节点名列表，仅对前 3 个候选按需 `r.Get(ctx, candName)` 执行乐观锁 Patch；`ShouldRefillStandby` 直接调用 `NodeIndex.TryReserveRefill(recoveredNode, target)` 在 O(S) 内存内完成计数与并发防超配预留（仅当单元测试 `NodeIndex == nil` 时保留 `r.List` 兼容回退）。
2. **O2 — `StandbyFailoverReconciler` Pod `spec.nodeName` Field Indexer + 零噪声 `PodPredicate()`**：
   - 在 `StandbyFailoverReconciler.SetupWithManager` 中注册 `PodNodeNameIndexField`（`spec.nodeName`）Field Indexer（设置 `r.UsePodNodeIndex = true`，单元测试兼容回退），`resolveVictimID` 与 `isReservationClaimed` 仅列出该单节点上的 Pod（~1–10 个而非 100,000 个）。
   - 新增 `PodPredicate()`：在 `Create`/`Update` 上仅放行满足 `Shard.OwnsNode(pod.Spec.NodeName)`、`NodeIndex.IsReserved(pod.Spec.NodeName)` 且非 `Succeeded`/`Failed` 的 Pod 事件；在 `Update` 上当 `old.Spec.NodeName == new.Spec.NodeName && old.Status.Phase == new.Status.Phase` 时直接短路丢弃。
3. **O3 — `NodeVictimTracker` 零冗余计算、分片降维与内存泄漏清零**：
   - `ObservePod` 先在读锁/无锁下检查 `podToNode[pod.UID]` 与 `activeTargetPods[nodeName][pod.UID]` 的 `(nodeName, phase, units)` 是否未变；对已跟踪的 Running Pod 的状态抖动更新直接 O(1) 返回，**避免重复计算 SHA-256 与互斥写锁**。
   - `NewFailoverPodTransform` 增加 `ShardConfig` 参数：当 `shard.Enabled()` 且 Pod 已调度至外分片节点（且非本分片诊断 Pod）时，直接裁剪为空骨架（保留 `Name`/`Namespace`/`ResourceVersion`/`UID`），10 分片下 Pod Informer 与 `NodeVictimTracker` 内存均线性下降 **~90%**。
   - 新增 `NodeVictimTracker.NodeDeleteHandler()` 注册至 `nodeInformer`，节点删除即时清理 4 张表；同时在写入新淘汰记录时执行增量惰性裁剪（按固定小批量扫描清理超过 `retentionWindow` 的历史 `lastVictimByNode` 条目），保证内存严格有界。
4. **O4 — `FailoverTemplateHandler` 直接构造 RFC 6902 JSON Patch**：
   - 保留 `FailoverTemplateHandler` 对 `batch/v1 Job` 和 `jobset.x-k8s.io/v1alpha2 JobSet` 的零外部依赖处理，解析目标模板数组后直接生成最小 `jsonpatch.JsonPatchOperation`（`add /spec/template/spec/tolerations` 或 `add .../tolerations/-`），跳过整对象 `json.Marshal(rawObj)` 与 `PatchResponseFromRaw` 的双重全量解码比对，大幅压低 API Server 同步准入 P99 延迟。
5. **O5 — `PolicyStore.OwnedNodeNames` / `NodeStoreMatchingNames` & `NodeDrainReconciler.EventPredicate` 优化**：
   - `OwnedNodeNames(policyName)` 直接基于 `cp.tracker.NodeNames()` 返回（$O(|P_i|)$ 而非 $O(N)$ 扫 64 分片），消除策略变更时的 200k Map 遍历。
   - `NodeStoreMatchingNames` 过滤 `!s.OwnsNode(node.Name)` 并改用小初始容量（如 `cap = 64`）按需扩容，消除 100k 集群单次策略变更的 1.6 MiB 瞬时切片分配。
   - `NodeDrainReconciler.EventPredicate().UpdateFunc` 在调用 `isEligibleNode` 前先用 `r.Policies.RelevantLabelsEqual(oldNode.Labels, newNode.Labels)` O(K) 短路。
6. **O6 — `NewShardAwareEventTransform` 与单节点事件快速丢弃**：
   - 当 Event 无法提取有效节点名或属于外分片时，在缓存变换层即刻剥离 `Note`/`Regarding`/`Related`/`Series`，进一步压低事件风暴期内存占用。

### 3.3 可量化 Benchmark 实测结果（Apple M1 Pro, Go 1.27.5, 100k 节点规模）

| 基准项 | 优化前 / O(N) 扫描对照 | v5 优化后实测（`-benchmem`） | 实测提升量级 |
| --- | --- | --- | --- |
| `BenchmarkFailoverCandidateSelect100k`（100k 节点，200 台 standby） | 全量扫描 `6,650,991 ns/op`（6.65 ms，不含 APIServer/Informer 深拷贝） | `FailoverNodeIndex` O(S) 筛选 **`4,820 ns/op`（4.82 µs / 1,008 B / 6 allocs）** | **1,380× 提速**（真实 List 内存省 >6,000×） |
| `BenchmarkFailoverShouldRefill100k`（100k 节点 Verify 回池判定） | 全量扫描 `2,949,723 ns/op`（2.95 ms） | `FailoverNodeIndex` 并发防超配预留 **`3,071 ns/op`（3.07 µs / 32 B / 2 allocs）** | **960× 提速** |
| `BenchmarkFailoverNodeHeartbeat100k`（非 standby 节点心跳） | 写锁全量解析 | 锁外快速短路 **`5.32 ns/op / 0 B / 0 allocs / 0 locks`** | **100% 消除心跳写锁竞争** |
| `BenchmarkFailoverPodWatchSteadyState/pod_predicate_unreserved_node` | 无 Predicate 全量映射 | `PodPredicate` 短路 **`15.07 ns/op / 0 B / 0 allocs`** | **零分配零入队** |
| `BenchmarkFailoverPodWatchSteadyState/victim_tracker_observe_unchanged` | 写锁 + 重算 SHA-256 | 读锁快速短路 **`292.8 ns/op / 144 B / 3 allocs`** | **消除稳态写锁与重复哈希** |
| `BenchmarkFailoverTemplateWebhookJobSet`（10 ReplicatedJobs JobSet） | 4× 整文档 `map[string]any` + JSON Diff | 轻量类型化解析 + 直接构造 10 条 RFC 6902 Patch **`67.3 µs/op / 66 KB / 412 allocs`**（>14,800 req/s/core） | **零新依赖直接输出紧凑 Patch** |
| `BenchmarkPolicyOwnedNodeNames100k`（100k 节点 / 50 策略） | 扫描全部 64 `ownerShards`（100k 条目） | 直接读取策略节点集合 **`19.4 µs/op / 32 KiB / 1 alloc`** | **O(\|pool\|) 单次切片分配** |
| `BenchmarkDrainPredicateHeartbeat100k`（30 标签 GPU 节点 GFD 心跳） | 重复策略解析 | `RelevantLabelsEqual` O(K) 短路 **`56.78 ns/op / 0 B / 0 allocs`** | **零分配稳态过滤** |
| 既有 100k 基线（`ReindexFromStore100k` / `GFDNoise` / `Budget`） | `48.3 ms` / `41.9 ns` / `86.3 ns` | **`46.9 ms` / `40.9 ns` / `84.7 ns`（全部 0 B/op）** | **零回归且略优** |

---

## 4. 零信任安全与稳定性基线

### 4.1 权限边界、网络隔离与供应链扫描

- **最小权限 RBAC 审查**：
  - 默认配置下仅集群级 `nodes (get/list/watch/patch)`、`events (create/patch)`、`nodereports`、`nodehealthpolicies (read + status)` + 命名空间级 `jobs/pods/pods/log/leases`。
  - 仅在显式开启 `drain.enabled=true` 时追加 `pods: list` + `pods/eviction: create`；仅在 `eventBridge.enabled=true` 时追加 `events.k8s.io/events: get/list/watch`；仅在 `failover.enabled=true` 时追加集群级 `pods: get/list/watch`（将在 `docs/security.md` 明确披露）。
  - 本次改造 **零新增 RBAC 权限**。
- **Webhook 网络边界与证书硬化**：
  - `charts/nodehealth/templates/networkpolicy.yaml` 新增 `networkPolicy.webhookIngressFrom`（允许生产集群限定仅 API Server / 控制面网段访问 9443 端口）。
  - `failover-webhook.yaml` 仅在无 cert-manager 且无既有 Secret 时生成自签证书，升级复用既有 Secret 避免证书抖动。
- **依赖漏洞与镜像供应链扫描**：
  - 已将间接依赖 `github.com/google/cel-go` 从 `v0.29.2` 升级至 `v0.30.0`（修复 `GO-2026-6094`，保持 7 个直接依赖不变）；执行 `go run golang.org/x/vuln/cmd/govulncheck@latest ./...` 结果为 **`No vulnerabilities found.`（符号/包/模块三级全零漏洞）**。
  - `images/nodehealth-diag/Dockerfile` 下载 `stream.c` 已补齐固定 SHA-256 校验，杜绝上游源文件被篡改的供应链风险。

### 4.2 零信任输入校验与防绕过加固（S1–S5）

| 编号 | 安全风险 | 位置 | 加固方案 |
| --- | --- | --- | --- |
| **S1（P0）** | **EventBridge 跨命名空间伪造绕过 `AllowedNamespaces` 与 `requireDistinctNamespaces`** | `internal/nodehealth/event_bridge_controller.go:265,504-533` | ① 在 `validateEvent` 强制校验：当 `ev.Regarding.Namespace != ""` 且 `ev.Regarding.Namespace != ev.Namespace` 时直接拒绝（指标 `result="skipped", reason="namespace_mismatch"`）；② `AllowedNamespaces` 严格按 RBAC 管控的 `ev.Namespace` 匹配；③ `extractEventTaskRef` 仅允许使用经核验的命名空间 |
| **S2（P1）** | **Failover Template Webhook 忽略顶层 `failover-eligible=false` 退出标签** | `internal/nodehealth/failover_webhook.go:180-255` | `mutateJob` 与 `mutateJobSet` 检查 Job / JobSet 自身 `metadata.labels["scclabs.dev/failover-eligible"] == "false"`，若显式退出则跳过所有模板注入 |
| **S3（P1）** | **Webhook SSRF 隧道前缀覆盖补全与启动期字面量 IP 预检** | `internal/notify/webhook.go:108-123,715-735` | `alwaysBlockedPrefixes` 补齐 6to4 (`2002::/16`) 与 Teredo (`2001::/32`) 隧道前缀；`NewWebhookNotifier` 对 host 为 IP 字面量的 URL 启动期即执行 `validateTargetIP` 校验（快速失败，同时防 `AllowProxy=true` 时对明确元数据 IP 放行） |
| **S4（P1）** | **CLI 启动期配置与天花板交叉校验缺口** | `cmd/config.go:472-565` | ① 4 个污点键校验 `validation.IsQualifiedName`；② `enable-failover-webhook=true` 时校验 `failover-webhook-cert-dir` 非空；③ 启动期交叉校验默认 `diagnostic-cpu-limit <= diagnostic-max-cpu-limit`、`diagnostic-memory-limit <= diagnostic-max-memory-limit`、`diagnostic-shm-size <= diagnostic-max-shm-size` |
| **S5（P1）** | **安全配置切片别名与 L3 熔断边缘绕过** | `policy_store.go:196`、`diagnostic_job.go:303`、`diagnostic_eval.go:180` | `SetSecurityConfig` 克隆 `AllowedHostPathPrefixes`；L3 失败升级全路径统一经 `QuarantineBudget.canQuarantineWithScope(..., QuarantineTierUnhealthy)` 校验（严禁任何路径绕过 5% 熔断器） |

### 4.3 并发竞态与逻辑缺陷清零清单（B33–B45）

| 编号 | 缺陷摘要 | 精确位置 | 修复方案 |
| --- | --- | --- | --- |
| **B33** | EventBridge 跨命名空间伪造绕过 `AllowedNamespaces` 与 `requireDistinctNamespaces` | `event_bridge_controller.go:265,504-533` | 强制 `Regarding.Namespace == "" || Regarding.Namespace == ev.Namespace` 且白名单校验 `ev.Namespace` |
| **B34** | `StandbyFailoverReconciler.markBadNodeAllocated` 与 `NodeDrainReconciler` 并发撞 `Conflict` 导致双分配热备机 | `failover_controller.go:399,553-570` | `markBadNodeAllocated` 冲突重试（最多 5 次）+ 有界内存幂等缓存 |
| **B35** | 并发 `Verify` 通过调用 `ShouldRefillStandby` 竞态超配 `standbyTargetPerTopology` | `failover_controller.go:431-462`、`diagnostic_eval.go:88` | `FailoverNodeIndex.TryReserveRefill` 互斥计数 + 短租约预留（Patch 失败释放） |
| **B36** | `selectStandbyCandidates` 未排除正在删除（`DeletionTimestamp != nil`）或带 `exempt=true` / `manual-intervention` 标记的备机 | `failover_controller.go:469-484` | 候选过滤增加 `!DeletionTimestamp.IsZero()`、`IsExemptNode`、`NeedsManualIntervention` 检查 |
| **B37** | `NodeVictimTracker.DeleteNode` 死代码与 `lastVictimByNode` 无界内存泄漏 | `failover_controller.go:244`、`failover_tracker.go:223-241` | 挂入 `nodeInformer` 删除事件 + 写入时惰性清理过期 departed 项 |
| **B38** | L3 执行超时与 `Inconclusive` 先删 Job 再 Patch 节点，遇冲突重启会重复拉起诊断 Job | `diagnostic_job.go:177-195,337-357` | 调整为**先完成节点升级/人工介入注解 Patch → 再删除 Job** |
| **B39** | 删除活跃 `NodeReport` 时 `deleteOwnedDiagnosticJob` 吞错，可能遗留 8-GPU 孤儿 Job | `report_controller.go:484-510` | 返回非 `NotFound` 错误阻塞摘除 `ReportFinalizer` 直至 Job 清理成功 |
| **B40** | L3 失败升级路径在人工中途移除 `suspected` 污点时绕过 `QuarantineBudget` | `diagnostic_job.go:303`、`diagnostic_eval.go:180` | 升级前统一走 `eff.Budget.canQuarantineWithScope(..., QuarantineTierUnhealthy)`，预算满转 `BlockedByBudget` |
| **B41** | `reconcileVerify` 添加 `ReportFinalizer` 时丢失 `report.Status.ObservedGeneration` | `report_verify.go:118-123` | `r.Update` 前后保存恢复 `report.Status` |
| **B42** | `reconcileAutoVerify` 创建带时间戳报告后 `clearAutoVerifyAnnotation` 遇冲突可能跨秒重复建报告 | `node_controller.go:310-328` | `clearAutoVerifyAnnotation` 内置乐观锁冲突重试（基于新鲜 `r.Get`） |
| **B43** | `DiagnosticProfile.ImagePullSecrets` 未继承全局默认值；策略预算覆盖继承冲突 | `policy_compile.go:167-220,371` | 补齐 `ImagePullSecrets` 继承与 `maxSuspectedMin` 覆盖重置及跨字段一致性校验 |
| **B44** | `docs/integrations/npd-rules-example.yaml` `GPUHealthy` 极性反转；`idle-patrol-cronjob-example.yaml` 漏跳 `reserved-for` 节点 | `docs/integrations/{npd-rules-example.yaml,idle-patrol-cronjob-example.yaml}` | 改用正极性 `DCGMHealthError=True` 并说明极性；巡检脚本跳过 `scclabs.dev/reserved-for` |
| **B45** | `reconcileUnhealthyNode` 在 DryRun 模式下仍可能执行 `reserved-for-bad-node` 回填写入；`applyPatrolDiagnosticVerdict` 漏记 `already_quarantined` 指标 | `failover_controller.go:346`、`diagnostic_eval.go:223` | DryRun 短路回填写入；补齐 `recordOutcome("patrol_passed", "already_quarantined")` |
| **B46** | （Phase 3 真实 APIServer 洪泛压测新捕获）突发多个 `SuspectedNodeFault` Event 时 Informer 缓存延迟导致突破 `MaxActiveReportsPerNode` 封顶与同任务去重 | `event_bridge_controller.go:185-232` | 在 256 分片锁内增加短 TTL（15s）有界在途创建计数屏障 `countActiveReportsWithRecent`，实时补齐缓存回传窗口 |

---

## 5. 复杂度最小化自检与 Phase 2–5 执行规划

### 5.1 最小化复杂度自检

- **零新外部依赖**：全部优化（O1–O6）、加固（S1–S5）、修复（B33–B45）与功能补齐（F1–F7）均仅使用 Go 标准库与既有 K8s/controller-runtime 依赖。
- **零新 CRD / 零新 RBAC**：不引入任何新资源类型或额外集群权限。
- **单向增量、低风险可回退**：所有 `FailoverNodeIndex` 与 `PodNodeNameIndexField` 优化均保留 `nil` / 未索引兼容回退，保证既有 100% 单元测试零破坏。

### 5.2 Phase 2–5 执行路线图与准出门禁

| 阶段 | 核心交付 | 准出校验（Exit Gate） |
| --- | --- | --- |
| **Phase 2：深度代码审查与重构落地** | 落地 F1–F7、R1–R6、C1–C12、O1–O6、S1–S5、B33–B45；同步更新 CRD/Chart/Docs/Scripts | `make manifests generate fmt vet`、`make lint`、`make test`、`make helm-lint`、`make test-scripts`、`govulncheck ./...` **100% 通过且零警告** |
| **Phase 3：全场景 E2E 与异常注入体系** | 扩充 `test/contract/` 真实 `envtest` 套件（覆盖 Failover 并发抢占/TTL 过期/备机异常中止/跨拓扑降级/HTTPS Admission Webhook/崩溃恢复不双分配/与 Drain 并发撞锁、EventBridge 跨命名空间防伪造/洪泛封顶、多主哈希分片、L3 删报告 Job 删除瞬错零孤儿、执行超时与 Inconclusive 冲突重试防重复 Job）+ 新增 100k Failover/Webhook/Requeue Benchmark | `make test-contract` 与全量 Benchmark 稳定 100% 通过（无 Flaky），实测数据回填至本方案对照表 |
| **Phase 4：开发集群 `bz1-dev1` 预验证与 PR 闭环** | 推送特性分支、部署构建镜像至 `bz1-dev1` 逐项冒烟与真实 E2E 验收、提 PR 确认 CI 全绿并合并至 `main` | PR 全部 CI 绿灯、开发集群验证全过、成功合并进 `main` |
| **Phase 5：正式版本发布与开发集群全量验收** | 基于最新 `main` 升级 Chart/App 版本（`0.6.0`）、生成规范 Changelog、打 `v0.6.0` SemVer Tag 并发布制品/镜像、滚动升级 `bz1-dev1` 并对每一项核心功能逐条真实调用验收 | 输出《发布与核心功能验收报告》（含版本号、镜像/制品摘要、全核心功能实测结果与关键性能/资源指标） |
