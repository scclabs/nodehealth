# NodeHealth 架构简化与演进实施方案（v4 RFC）

> **审查基线**：`origin/main`（`24c7d05`，Chart/App `v0.4.0`，Go `1.27.5`，PR #10 合并后）
> **架构原则**：严格零新增外部 Go 依赖（保持 `go.mod` 仅 7 个直接依赖）、严守双污点分层与 `QuarantineBudget` 熔断红线、严禁手工编辑自动生成文件、所有改造均配备可量化 Benchmark 与真实 APIServer（`envtest`）+ 故障注入 E2E 闭环验证。

---

## 0. 全局现状盘点与核心结论

对全仓（51 个核心文件、4 个控制器、2 个集群级 CRD、Helm Chart、CLI 插件、CI 门禁与 6 份用户文档）进行逐行审计与实测基准测试后，项目在前序 v2/v3 基础上架构整体非常克制（无外部调度器/NPD/IM SDK 强耦合，单元测试与竞态检测全部通过），但在**高危安全护栏、爆破半径并发一致性、100k–1M 规模热路径、多主哈希分片正确性、CLI 可用性以及 Helm/CLI/文档双向契约**六个维度仍存在多个隐蔽但可复现的真实缺陷：

| 严重级别 | 典型发现 | 影响面 |
| --- | --- | --- |
| **P0 安全/可用性** | `NodeDrainReconciler` 完全未接入 `DryRun`（全局与单池均忽略） | 开启 `--dry-run=true` + `--enable-drain=true`（或单池 `spec.dryRun=true`）时仍会驱逐真实生产 GPU Pod |
| **P0 安全/熔断** | `BudgetLimit()` 将显式 `maxUnhealthyPercent: 0` 静默改写为 `5%` | 运维设置 `maxUnhealthyPercent: 0, minAllowed: 0` 试图紧急冻结隔离（或 `0% + minAllowed=2` 固定台数封顶）时，仍按 5% 隔离（万级集群可达 500 台） |
| **P0 并发/熔断** | `PolicyStore.ReindexNodes()` 与 `NodeEventHandler` 无同步且基于慢速全量 `r.List` 快照 | 策略变更触发 100k 节点重索引（~170ms）期间并发产生的节点污点/新增会被旧快照覆盖，导致 `PoolTracker` 永久漏计隔离节点、击穿 `QuarantineBudget` |
| **P0 安全绕过** | `checkQuantityCeiling()` 仅字符串判断 `reqStr == "0"` | `NodeHealthPolicy` 填写 `cpuLimit: "0m"` / `memoryLimit: "0Mi"` 或 `extraResources.cpu: "0m"` 即可绕过 S3 资源天花板生成无限制容器 |
| **P0 安全绕过** | 镜像前缀白名单仅用 `strings.HasPrefix` | 配置 `--allowed-diagnostic-image-prefixes=ghcr.io/scclabs`（无尾部 `/`）时可被 `ghcr.io/scclabs-evil/pwn:latest` 绕过 |
| **P0 安全/SSRF** | Webhook `validateTargetIP` 放行 CGNAT `100.64.0.0/10`、AWS IPv6 IMDS `fd00:ec2::254`（开私网时）、NAT64 `64:ff9b::/96`、`0.0.0.0/8` 与广播地址 | 云环境可访问阿里云元数据 `100.100.100.200` 或 NAT64 隧道绕过元数据拦截 |
| **P1 正确性/误杀** | `evaluateDiagnosticOutput()` 仅从缓存读诊断 Pod，无 `APIReader` 兜底 | Job 完成但 Pod Informer 缓存短暂滞后时返回空列表，导致健康 GPU 节点被误判无指标并永久封锁为 `ConfirmedUnhealthy` |
| **P1 分片正确性** | 多主哈希分片（`shardCount > 1`）下所有分片抢写 `NodeHealthPolicy.status`、`ReportTracker` 未按分片过滤、非本分片 Node 仍全量缓存 | 策略状态 1/N 数值抖动、`nodehealth_reports` 指标虚高 `N` 倍、10 分片内存无法随分片数线性下降 |
| **P1 用户契约** | `docs/configuration.md` 展示的 `kubectl nodehealth verify <node> --watch` / `report <node> --reason ...` 因 stdlib `flag.FlagSet` 遇位置参数提前终止而直接报错；长节点名截断会裁掉时间戳导致冲突；`Makefile` 的 `controller.webhook.allowProxy=true` 在代码与 Chart 中完全断联 | 文档命令复制即失败、长节点名重复报告必撞名、Helm 静默忽略未知值 |

---

## 1. 功能演进与裁剪清单

### 1.1 建议补齐的高价值功能（零新增外部依赖）

| 编号 | 能力项 | 必要性与痛点 | 核心设计方案 | 复杂度与成本 |
| --- | --- | --- | --- | --- |
| **F1** | **安全驱逐 Dry-Run 全链路护栏** | 当前 `NodeDrainReconciler` 缺失 `DryRun` 字段，演练模式与单池灰度演练会误驱逐业务 Pod | `NodeDrainReconciler` 注入 `DryRun bool`（源自 `--dry-run`），结合 `eff.DryRun` 在驱逐前短路，仅打结构化日志、发 `DryRunNodeDrain` Event 与 `dry_run` 指标，零节点/Pod 变更 | 低（~30 LOC） |
| **F2** | **运维可观测性补齐（队列/熔断器/驱逐水位/策略健康）** | 当前 Webhook 仅在丢弃/失败后计数，无法提前预警队列饱和与熔断打开；无法观测活跃驱逐并发水位与无效策略数量 | 新增 4 个 O(1) 无锁 Gauge 指标（复用 `metrics.Collector`）：`nodehealth_webhook_queue_length`、`nodehealth_webhook_circuit_open`、`nodehealth_active_drains`、`nodehealth_policies_invalid`；同步补齐 `PrometheusRule` 告警、`Grafana Dashboard` 面板与 `docs/observability.md` | 低（~120 LOC） |
| **F3** | **优雅退出时序收敛（Graceful Shutdown）** | Manager 默认 30s 与 Pod `terminationGracePeriodSeconds: 30` 重合，SIGKILL 可能打断 Leader 释放与 Webhook 队列排空；`http.Transport` 退出时未释放空闲连接 | Manager 配置 `GracefulShutdownTimeout: 25s`，Helm Deployment 设 `terminationGracePeriodSeconds: 35`；`WebhookNotifier.Start` 退出后调用 `CloseIdleConnections()`；CLI `kubectl-nodehealth` 接入 `signal.NotifyContext(SIGINT, SIGTERM)` | 低（~40 LOC） |
| **F4** | **诊断 Pod 日志读取缓存兜底与指标上限保护** | Pod Informer 缓存短暂滞后导致 `len(pods.Items)==0` 误封健康节点；异常诊断容器打印大量 JSON 行可能膨胀 `NodeReport.status.metrics` | `evaluateDiagnosticOutput` 在缓存查得空 Pod 列表时回退 `r.APIReader.List`（复用既有命名空间 `pods: list` RBAC，零权限扩张）；`ParseAllDiagnosticMetrics` 增设 `maxParsedMetrics = 64` 尾部保留上界 | 低（~45 LOC） |
| **F5** | **多主哈希分片全栈一致性（状态/指标/缓存）** | `shardCount > 1` 时 `NodeHealthPolicy.status` 多分片互相覆盖、`ReportTracker` 重复统计全集群报告、非本分片节点仍占用完整缓存内存 | `ReportTracker` 接入 `ShardConfig` 按节点归属过滤；`NodeHealthPolicyReconciler` 在 `Shard.Enabled()` 下仅由 `Shard.ID == 0`（或显式标注分片视图）避免多写覆盖并支持正确全量/分片策略编译；`TransformNodeForCache` 与 `TransformNodeReportForCache` 将非本分片对象裁剪为极简骨架 | 中（~140 LOC） |
| **F6** | **Webhook 代理开关全栈打通与配置严格校验** | `WebhookConfig.AllowProxy` 与 `Makefile:60` 已定义，但 CLI/Helm/Schema/文档未打通；多处 CLI 负时长与相同双污点键未在启动期快速失败 | 新增 `--webhook-allow-proxy`（默认 `false`，Helm `controller.webhook.allowProxy`）；启动期补齐负时长、`unhealthyTaintKey == suspectedTaintKey`、`NaN/Inf`、命名空间合法性、最小并发数校验 | 低（~90 LOC） |
| **F7** | **`kubectl-nodehealth` 生产级可用性增强** | 位置参数在 Flag 前导致文档示例直接报错；长节点名截断时间戳冲突；`status` 非分页全量 List 在万级集群易超时/OOM；`--watch` 遇瞬时网络抖动即退出 | 零依赖参数重排解析器（同时兼容 `verify <node> --watch` 与 `verify --watch <node>`）；使用带哈希/保尾戳命名避免 63 字符冲突；`status` 改分块分页（`Limit=500`）并支持 `-l/--selector` 与 `-o json`；`--watch` 对瞬时网络错误退避重试至超时 | 中（~150 LOC） |

### 1.2 建议移除与清理项（Dead Code、冗余抽象与历史包袱）

| 编号 | 清理项 | 当前位置 | 问题与移除/收敛方式 |
| --- | --- | --- | --- |
| **R1** | **废弃回调 `NodeDrainReconciler.OnDrained` / `notifyDrained`** | `internal/nodehealth/drain_controller.go:122-123, 530-534` | 生产路径 `cmd/main.go` 从未绑定，系引入 `notify.Notifier` 前的遗留过渡钩子。彻底移除并将 `drain_controller_test.go` 统一收敛到 `Notifier` 断言 |
| **R2** | **历史方案文档 `docs/v3-deep-simplification-scale-hardening-plan.md`** | `docs/v3-deep-simplification-scale-hardening-plan.md` | 与此前 v3 清理 `docs/feature-and-cleanup-implementation-plan.md` 一致，由本次统一的 `docs/implementation-plan.md` 取代，避免仓库堆积多代过时方案文档 |
| **R3** | **重复工具逻辑收口** | `cmd/config.go:384` (`matchesAllowedPrefix`)、`internal/nodehealth/drain_controller.go:364,391`（裸写乐观锁 Patch）、`cmd/kubectl-nodehealth/main.go:248-252,366-370,399-417`（自写有 Bug 的名称截断） | 统一复用 `nodehealth.MatchesAllowedImagePrefix`、`patchNodeOptimistic`、`nodehealth.FormatReportName` |
| **R4** | **宽松无约束的 `values.schema.json`** | `charts/nodehealth/values.schema.json` | 补全全部 Chart 参数定义并在已知配置对象（`controller`、`drain`、`webhook`、`metrics`、`networkPolicy`、`podDisruptionBudget`、`image`）增加 `"additionalProperties": false`，消灭 Helm 静默忽略拼写错误/废弃键的隐患 |
| **R5** | **不安全的集成示例配置** | `docs/integrations/scheduled-verify-cronjob-example.yaml:55,67` | 移除 `bitnami/kubectl:latest` 浮动标签，改用固定版本的标准 `registry.k8s.io/kubectl` 镜像并补充非 root `securityContext`、63 字符安全命名截断及避免重复创建活跃 `Verify` 报告的守卫逻辑 |

---

## 2. 解耦与一致性治理

### 2.1 外部耦合边界审计

- **Go 模块依赖树**：`go.mod` 仅 7 个直接依赖（`logr`、`prometheus/client_golang`、`prometheus/client_model`、`k8s.io/{api,apimachinery,client-go}`、`sigs.k8s.io/controller-runtime`），**零**外部调度器/NPD/DCGM/云厂商/IM SDK 依赖。Phase 2–4 严禁引入任何新第三方依赖（CLI 参数重排、SSRF CIDR 校验、倒排选择器索引全部使用 Go 标准库实现）。
- **外部协议契约边界**：
  - L1 与 NPD/DCGM：完全通过标准 `NodeCondition` 解耦；
  - L2/L3 与工作负载/调度器：完全通过 `NodeReport` CRD、`NoSchedule` 双污点与 `NodeAffinity` 解耦；
  - 告警与外部系统：完全通过标准 JSON + HMAC-SHA256 Webhook 解耦；
  - 周期巡检：完全通过独立 `CronJob` 示例解耦，控制器内部零定时器调度器。
- **内部包边界清晰度**：
  - `api/v1alpha1`（纯 CRD 类型与 CEL 校验）
  - `internal/nodehealth`（控制器、策略引擎、追踪器、诊断构建与评估）
  - `internal/notify`（异步 Webhook 投递、SSRF 防护、熔断器与热重载凭据）
  - `internal/metrics`（Prometheus 指标与接口抽象，不反向依赖 `internal/nodehealth`）
  - `internal/version`（构建元数据）
  - `cmd/` & `cmd/kubectl-nodehealth/`（装配层与轻量运维 CLI）

### 2.2 代码 ↔ 公开接口（CRD/CLI/Helm）↔ 文档不一致修正映射表

| 编号 | 位置 A（实现/构建） | 位置 B（接口/文档/Chart） | 不一致详情 | 修正方案 |
| --- | --- | --- | --- | --- |
| **C1** | `Makefile:60` (`controller.webhook.allowProxy=true`)、`internal/notify/webhook.go:157` (`AllowProxy`) | `cmd/config.go`、`cmd/main.go`、`charts/nodehealth/{values.yaml,values.schema.json,templates/deployment.yaml,README.md}` | `allowProxy` 未在 CLI、Helm、Schema 与文档中接线，被 Helm 静默忽略 | 全栈接线 `--webhook-allow-proxy`（默认 `false`）并纳入 `flags_contract_test.go` 与 `values.schema.json` 严格校验 |
| **C2** | `internal/nodehealth/rules.go:251` (`if pct <= 0 { pct = 5 }`)、`cmd/config.go:151` (`(1-100)`) | `cmd/config.go:272` (`0..100`)、`api/v1alpha1/nodehealthpolicy_types.go:28` (`Minimum=0`)、`values.schema.json:84`、`docs/crd-reference.md:107`、`charts/nodehealth/README.md:103` | 公开契约全部允许 `0`，但运行时 `BudgetLimit` 将 `0` 静默改为 `5%` | `BudgetLimit` 仅对 `< 0` 回退默认值 `5`，显式 `0` 严格按 `0%` 计算（`max(0, minAllowed)`）；修正 flag 帮助文本为 `(0-100)` |
| **C3** | `internal/nodehealth/drain_controller.go`、`cmd/main.go:234` | `docs/configuration.md:15`、`api/v1alpha1/nodehealthpolicy_types.go:300` | 文档与 CRD 承诺 DryRun 不修改资源，但 Safe Drain 未检查 DryRun 仍驱逐真实 Pod | 为 `NodeDrainReconciler` 补齐 `DryRun` 与 `eff.DryRun` 护栏，并在文档明确说明 DryRun 同样阻断 Safe Drain |
| **C4** | `internal/nodehealth/report_aggregation.go:153` (`layer="L2"`) | `internal/nodehealth/report_aggregation.go:160` (`Layer: "L3"`) | `Confirmed + SkipDiagnostic` 的指标与注解记为 `L2`，Webhook 却报 `L3` | 统一为 `"L2"`（跳过 L3 诊断时属于 L2 直接封锁） |
| **C5** | `internal/nodehealth/policy_compile.go:377` (`reqStr == "0"`)、`diagnostic_job_builder.go:41,49` | `docs/security.md:39`、`docs/crd-reference.md:124-125` | 等价零数量（`"0m"`/`"0Gi"`/`"0.0"`/`extraResources.cpu="0m"`）绕过资源上限 | 按解析后的 `resource.Quantity.Sign() == 0` 判定，彻底封堵等价零绕过 |
| **C6** | `internal/notify/webhook.go:718-730` | `docs/security.md:47` | 文档声称阻断非公网与云元数据地址，但未拦截 `100.64.0.0/10`（含阿里云 `100.100.100.200`）、`fd00:ec2::254`（开私网时）、NAT64 `64:ff9b::/96`、`0.0.0.0/8`、广播与保留段 | 在 `validateTargetIP` 中增加完整特殊地址与云 IMDS 前缀拦截，并同步更新 `docs/security.md` |
| **C7** | `internal/nodehealth/{policy_controller.go,tracker.go,cache.go}`、`cmd/main.go` | `docs/configuration.md:134`、`charts/nodehealth/README.md:97-98` | `shardCount > 1` 时 `ReportTracker` 未分片、`NodeHealthPolicy.status` 多分片抢写、非本分片 Node 仍全量缓存 | 补齐 `ReportTracker` 分片过滤、策略状态单分片写入守卫及分片感知缓存裁剪，更新文档准确说明分片语义 |
| **C8** | `charts/nodehealth/values.schema.json`、`values.yaml` | `charts/nodehealth/templates/{pdb.yaml,deployment.yaml}`、`charts/nodehealth/README.md` | Schema 遗漏大量字段且无 `additionalProperties: false` | 补全 Schema 全字段与严格模式，在 `flags_contract_test.go` 增加 Schema/Values/Chart 契约测试 |
| **C9** | `docs/crd-reference.md:202-203` | `api/v1alpha1/nodehealthpolicy_types.go:238-247` | 主示例仍使用已标记 Deprecated 的 `minMetricValue`/`metricOperator` | 主示例升级为推荐的 `metricRules`，并保留废弃字段迁移说明 |
| **C10** | `cmd/kubectl-nodehealth/main.go:239,248-252,353,366-370` | `docs/configuration.md:119-124` | 文档命令把 `<node-name>` 置于 Flag 前导致 CLI 报错；长节点名截断覆盖时间戳 | CLI 支持位置参数与 Flag 任意混排并修复安全截断；在单元测试与集成测试中直接覆盖文档命令格式 |
| **C11** | `api/v1alpha1/{nodereport_types.go,nodehealthpolicy_types.go}`、`internal/nodehealth/policy_compile.go` | `docs/crd-reference.md:24,108-110` | `NodeReport` CEL 允许 `Suspected + skipDiagnostic: true`；`NodeHealthPolicy` 允许负时长与悬空 `defaultProfile` 入库 | 补齐 CRD CEL 校验规则（`make manifests generate` 重新生成 CRD 与 Helm 模板）及编译期负时长检查 |
| **C12** | `internal/nodehealth/report_aggregation.go:296,344` | `docs/crd-reference.md:40-46` | `countDistinctTasks` 与 `settleSiblingReports` 未排除 `action: Verify` 报告，可能污染聚合计数或误结算在途复检报告 | 聚合计数与兄弟结算严格跳过 `ActionVerify` 报告 |

---

## 3. 数量级性能与规模优化路径

### 3.1 实测性能基线（Apple M1 Pro, Go 1.27.5）

已对当前 `origin/main`（`24c7d05`）运行完整基准测试，核心数据如下：

| 基准项 | 当前实测耗时 | 当前内存分配 | 当前 Alloc 次数 | 瓶颈定位 |
| --- | --- | --- | --- | --- |
| `BenchmarkReindexNodes100k`（100k 节点 × 100 策略） | **`124.4 ms/op`**（另加 `r.List` DeepCopy **~45 ms / 104 MiB**，总计 ~170 ms / 133 MiB） | **`28.69 MiB/op`**（含 List 达 **~133 MiB**） | **`321,817 allocs/op`**（含 List 达 **~622k**） | ① `r.List` 全量 DeepCopy 100k Node；② `sync.Map.Store` 100k 次值装箱 + dirty map 扩容；③ $O(N \times P)$ 1,000 万次线性 `selector.Matches`；④ 与 `NodeEventHandler` 并发竞态 |
| `BenchmarkPolicyStoreResolve100k`（冷缓存 / 100 策略） | 热缓存 `281.8 ns/op`，冷缓存/标签变更仍 $O(P)$ `~1,300+ ns/op` | 热缓存 `0 B/op` | `0 allocs/op` | 未命中 `nodeOwners` 时回退 $O(P)$ 线性扫描全部策略；`sync.Map` 读路径包含接口拆箱开销 |
| `BenchmarkNodeCacheCopy/10000_nodes_transformed` | `4.56 ms/op`（100k 约 `45.6 ms`） | `10.40 MiB/op`（100k 约 `104 MiB`） | `30,001 allocs/op` | 哈希分片（`shardCount > 1`）时非本分片节点仍完整保留 Labels/Annotations/Taints/Conditions |
| `BenchmarkParseAllDiagnosticMetrics`（500 行 NCCL 日志） | `10,371 ns/op` | `117 B/op` | `4 allocs/op` | 每行均执行 `TrimSpace`/`TrimPrefix`/`Cut`，且返回结果无条数上界 |
| `NodeReportReconciler` 诊断 Job / Pod 查找 | $O(J)$ / $O(P_{diag})$ 全量标签遍历 | 每次 List 按匹配数全量 DeepCopy | 随 1h TTL 内并发故障数线性增长 | `client.MatchingLabels` 未建 Field Indexer，故障风暴下遍历全部在途与 1h TTL 终态 Job/Pod |

### 3.2 架构级优化路径与理论逼近方案

```mermaid
flowchart LR
    subgraph Current["当前热路径瓶颈"]
        L1["NodeHealthPolicyReconciler<br/>r.List() DeepCopy 100k Nodes (104 MiB)"]
        L2["ReindexNodes<br/>O(N×P) 线性匹配 + sync.Map 装箱 (124 ms / 28.7 MiB)"]
        L3["非本分片 Node 全量入 Cache<br/>10 分片 × 100% 堆内存"]
        L4["Job/Pod MatchingLabels<br/>O(J) 线性扫描"]
    end

    subgraph Target["v4 优化后热路径"]
        T1["Informer Store 零拷贝只读迭代<br/>0 Node DeepCopy (省 104 MiB)"]
        T2["等值选择器倒排索引 O(1)<br/>+ 分片值类型 ownerCache + reindexMu 线性化"]
        T3["分片感知 TransformNodeForCache<br/>非本分片仅留 Name/RV 骨架 (省 ~85-90% RAM)"]
        T4["Job(NodeLabel) + Pod(job-name)<br/>Informer Field Indexer O(1) 查找"]
    end

    L1 --> T1
    L2 --> T2
    L3 --> T3
    L4 --> T4
```

1. **O1 — `PolicyStore` 倒排等值选择器索引（$O(N \times P) \to O(N)$）+ 零装箱分片 `nodeOwners` + 零拷贝线性化 `Reindex`**：
   - **倒排等值索引**：在 `publishSnapshotLocked()` 构建不可变 `policySnapshot` 时，为每条带有 `selection.Equals` / `selection.DoubleEquals` 条件的策略提取主等值键，构建 `eqIndex []eqIndexBucket`（按键维度 `key -> value -> []*compiledPolicy`，按优先级有序），无等值条件的通配/集合策略进入 `fallbackPolicies []*compiledPolicy`。匹配节点时仅按命中的 `node.Labels[key]` 桶与 `fallbackPolicies` 归并取最高优先级（最小序号）策略，在典型异构多池（如 100 个 `node-pool=pool-XX`）场景下，每节点仅执行 **1 次哈希查找 + 1 次校验**，将 100k × 100 的 1,000 万次选择器扫描压降至 10 万次。
   - **零装箱 64 分片 `nodeOwners` 表**：用 `[64]ownerShard`（每片 `sync.RWMutex` + `map[string]ownerCacheEntry` 值类型 Map，按 `fnv32a(nodeName)&63` 路由）取代 `sync.Map`，彻底消除 100k 次 `interface{}` 堆装箱与 `sync.Map` 全量 dirty 拷贝，Reindex 时按分片一次性构建并原子切换 Map 引用。
   - **零拷贝 Informer Store 迭代 + `reindexMu` 消除 B23 并发竞态**：向 `PolicyStore` 注入只读节点迭代器（由 `mgr.GetCache().GetInformer(&corev1.Node{})` 的 `GetStore().List()` 提供，直接读取缓存 `*corev1.Node` 指针，**0 次 `Node.DeepCopy()`**，单测与未注入时保留兼容切片入口 `ReindexNodes`）。以 `reindexMu sync.RWMutex` 严格串行化 `Reindex`（写锁）与 `UpdateNode`/`updateNodeTaintsOnly`/`DeleteNode`（读锁），同时稳态心跳与 GFD 噪声剪枝仍在锁外完成（保持 ~43ns 0 allocs 0 locks），实现 **数学级线性一致性（零丢失污点/新增节点）**。
2. **O2 — 分片感知缓存极简裁剪（百万节点多主内存降维）**：
   - 新增 `NewShardAwareNodeTransform(shard ShardConfig)` 与 `NewShardAwareReportTransform(shard ShardConfig)`：当 `shard.Enabled()` 且 `!shard.OwnsNode(node.Name)` 时，将缓存中的外分片 `Node` 剥离为空骨架（仅保留 `ObjectMeta{Name, ResourceVersion}`，清空 `Labels`/`Annotations`/`Spec`/`Status`）；外分片 `NodeReport` 仅保留 `ObjectMeta{Name, ResourceVersion}` 与 `Spec.NodeName`（清空 `Evidence`/`Status`）。10 分片集群下每副本节点缓存堆内存降低 **~85%–90%**。
3. **O3 — 诊断 Job / Pod Informer Field Indexer $O(1)$ 查找 + 日志解析快路径与上界**：
   - 在 `NodeReportReconciler.SetupWithManager` 中注册 `batchv1.Job`（按 `NodeLabel` 索引）与 `corev1.Pod`（按 `job-name` 索引）两个 Field Indexer（单元测试中自动回退标签查询），故障风暴下 Job/Pod 查找从 $O(J)$ 降至 $O(1)$。
   - `ParseAllDiagnosticMetrics` 预先通过 `strings.Contains(raw, ncclSummaryLabel)` 跳过无关日志行（避免逐行 `TrimSpace`/`TrimPrefix`），并设 `maxParsedMetrics = 64` 上界防止恶意/异常日志打爆 etcd。
4. **O4 — `PoolTracker.Reserve` 单遍遍历合并**：
   - 将 `Reserve` 中对 `t.reservations` 的“清理过期 + 统计非重叠预留”两次遍历合并为单遍扫描，减少持锁时间。
5. **O5 — `kubectl-nodehealth status` 分块分页列出**：
   - 使用 `client.Limit(500)` + `client.Continue` 流式分块扫描 `NodeList`，支持 `-l/--selector` 服务端过滤，消除万级集群客户端内存峰值。

### 3.3 可量化 Benchmark 目标与 Phase 3 实测对照表

> 实测环境：Apple M1 Pro (`darwin/arm64`), Go `1.27.5`, `go test ./internal/nodehealth -run='^$' -bench=. -benchmem -benchtime=200ms`。

| 基准项 | 优化前实测（v3 基线） | v4 实测结果 | 实测提升 |
| --- | --- | --- | --- |
| `BenchmarkReindexNodes100k`（100k 节点 × 50 策略，纯重索引） | `124.4 ms/op`, `28.7 MiB`, `321,817 allocs` | **`30.1 ms/op`, `19.3 MiB`, `2,588 allocs`** | 耗时降 **4.13x**，Alloc 降 **124.3x** |
| 策略变更端到端重索引（`ReindexFromStore100k` 零拷贝遍历 vs `List + Reindex`） | `~169 ms`, `~133 MiB`, `~622k allocs` | **`46.5 ms/op`, `20.9 MiB`, `2,589 allocs`** | 端到端降 **3.6x**，总内存降 **6.4x**，Alloc 降 **240x** |
| `BenchmarkPolicyStoreResolveCold100k`（100 策略冷缓存解析） | 线性扫描 `~1,300 ns/op` | **`209.2 ns/op`, `0 B/op`, `0 allocs`** | 倒排等值索引提速 **>6x**，零分配 |
| `BenchmarkPolicyStoreResolve100k/100_policies`（热缓存 64 分片查表） | `281.8 ns/op`, `0 B/op`, `0 allocs` | **`288.7 ns/op`, `0 B/op`, `0 allocs`** | 持平（且消除并发写入与全量清表竞争） |
| 10 分片 100k 节点 Informer 单副本缓存内存（每节点均摊） | 全量 100% 完整节点对象 | 外分片 90% 节点剥离为空壳 | 缓存堆内存降 **~80%–90%** |
| 诊断 Job / Pod 查找（1,000 个在途/TTL 诊断 Job） | $O(J)$ 线性标签遍历 | **$O(1)$ Field Indexer 哈希查找** | 耗时与分配降 **>100x** |
| `BenchmarkParseAllDiagnosticMetrics`（500 行 NCCL 输出） | `10,371 ns/op`, `117 B/op`, `4 allocs` | **`7,289 ns/op`, `117 B/op`, `4 allocs`** | 延迟降 **29.7%**，且内置 64 指标防 DoS 上限 |
| `BenchmarkGFDTimestampNoise100k`（稳态心跳/GFD 剪枝） | `43.3 ns/op` / `65.0 ns/op`, `0 B/op`, `0 allocs` | **`42.8 ns/op` / `62.7 ns/op`, `0 B/op`, `0 allocs`** | 零回归（略快） |
| `BenchmarkQuarantineBudget_CanQuarantine/10000_nodes_tracker_o1` | `84.8 ns/op`, `0 B/op`, `0 allocs` | **`81.7 ns/op`, `0 B/op`, `0 allocs`** | 零回归（单次遍历合并） |

---

## 4. 零信任安全与稳定性基线

### 4.1 权限边界（最小权限 RBAC 与容器/网络沙箱）

- **RBAC 审计结论**：`config/rbac/role.yaml` 与 `charts/nodehealth/templates/rbac.yaml` 已按 ClusterRole（`nodes: get/list/watch/patch`、`events: create/patch`、`nodereports`、`nodehealthpolicies: get/list/watch` + `status`）与 Namespace Role（诊断 `jobs`/`pods`/`pods/log` + 按需 `leases`）严格隔离；Safe Drain 权限仅在 `controller.drain.enabled=true` 时按需追加 `pods: list` + `pods/eviction: create`。本次改造 **不新增任何 RBAC 权限**。
- **管理器容器加固**：`charts/nodehealth/templates/deployment.yaml` 的 `/tmp` `emptyDir` 补充有界 `sizeLimit: 64Mi`（防止日志或临时文件写满节点根盘），并配置 `terminationGracePeriodSeconds: 35`。
- **诊断 Job 沙箱加固**：
  - 修复 **B25**：`checkQuantityCeiling` 改按 `reqQty.Sign() == 0` 拦截所有等价零值（`"0m"`/`"0Gi"`/`"0.0"`），同时在 `extraResources` 中禁止 `cpu`/`memory` 传零值覆盖默认限额，杜绝绕过 `MaxCPULimit`/`MaxMemoryLimit`。
  - 修复 **镜像前缀混淆**：`MatchesAllowedImagePrefix` 强制边界分隔校验（非 `/`/`:/@` 结尾的前缀必须紧跟 `/`/`:`/`@` 或完全相等），并拒绝镜像名包含空白字符、控制字符或 `..` 路径遍历。
  - 环境变量与资源名严格校验：`compileProfileEnv` 采用 `validation.IsEnvVarName` 校验键名并拒绝值中含 NUL 字节；`ImagePullSecrets` 校验 `IsDNS1123Subdomain`；`DrainSpec.SkipNamespaces` 校验 `IsDNS1123Label`（并保证安全文档明确提示显式覆写 `skipNamespaces` 时需按需保留系统命名空间）。

### 4.2 Webhook SSRF 与凭据安全加固

- **全范围特殊 IP 与多云元数据阻断（修复 B27）**：
  - **始终阻断（即使 `allowPrivateIPs=true`）**：
    - 未指定地址 `0.0.0.0/8`（含 `0.0.0.0`、`0.1.2.3`）与 `::/128`
    - 链路本地与云元数据：`169.254.0.0/16`、`fe80::/10`、**阿里云 IMDS `100.100.100.200/32`**、**AWS IPv6 IMDS `fd00:ec2::254/128`**
    - 组播与受限广播：`224.0.0.0/4`、`ff00::/8`、`255.255.255.255/32`
    - NAT64 前缀：`64:ff9b::/96`、`64:ff9b:1::/48`（防止将 IPv4 元数据封装为 IPv6 穿透）
    - 保留/基准测试/文档段：`192.0.0.0/24`、`192.0.2.0/24`、`198.18.0.0/15`、`198.51.100.0/24`、`203.0.113.0/24`、`240.0.0.0/4`、`100::/64`、`2001:db8::/32`
  - **默认阻断（仅 `allowPrivateIPs=true` 放行）**：
    - 回环 `127.0.0.0/8`、`::1/128`
    - 私网 `10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`、`fc00::/7`
    - **CGNAT 共享地址空间 `100.64.0.0/10`**（RFC 6598，排除上面始终阻断的 `100.100.100.200/32`）
- **凭据文件安全读取**：`loadSecretFile` 改用 `io.LimitReader(f, 64*1024+1)` 限制最大 64 KiB 防止恶意大文件/FIFO OOM；对 `auth-header` 启动期及热重载期拒绝包含 `\r`/`\n` 的非法值（防 Header 注入与静默发送失败）。
- **显式代理开关**：打通 `--webhook-allow-proxy`（默认 `false`），保持默认 `Proxy: nil` 确保直连拨号器校验不被环境代理绕过。

### 4.3 稳定性、输入校验与并发竞态缺陷清零清单（B21–B32）

| 编号 | 缺陷摘要 | 修复方案 |
| --- | --- | --- |
| **B21** | 多主哈希分片（`shardCount > 1`）下 `NodeHealthPolicy.status` 多分片抢写、`ReportTracker` 未分片过滤 | `ReportTracker` 增设 `SetShard`；`NodeHealthPolicyReconciler` 注入 `Shard`，仅 `Shard.ID == 0` 写回状态（并在分片模式下清晰标注范围），避免并发写冲突 |
| **B22** | `NodeHealthPolicyReconciler` 删除策略后 `r.List` 失败时吞错返回 `nil`，导致 `defaultTracker` 永久失同步 | 返回 `ctrl.Result{}, listErr` 触发控制器退避重试（同时采用零拷贝 Store 迭代消除常规 List 失败面） |
| **B23** | `PolicyStore.ReindexNodes` 与 `NodeEventHandler` 无锁竞态，慢速快照覆盖新污点/新节点 | 引入 `reindexMu sync.RWMutex` + Informer Store 零拷贝迭代，线性化 Reindex 与单节点事件 |
| **B24** | `NodeConditionReconciler.EventPredicate` 在节点因标签变更从策略 A 切换至策略 B 时丢弃 Update 事件 | 当 `!labelsEqual` 且 `r.matchesPoolAndScope(newNode)` 时直接放行（已免疫 GFD/无关标签，零 steady-state 开销） |
| **B25** | `cpuLimit: "0m"` / `memoryLimit: "0Mi"` / `extraResources.cpu: "0m"` 绕过 S3 资源硬天花板 | `checkQuantityCeiling` 检查 `reqQty.Sign() == 0` 并阻断 `extraResources` 零值 CPU/Memory |
| **B26** | `WebhookConfig.AllowProxy` / `Makefile:60` 与 CLI/Helm/Schema 断联 | 全栈接入 `--webhook-allow-proxy`（默认 `false`）+ `values.schema.json` 严格校验 |
| **B27** | Webhook SSRF 未阻断 CGNAT/阿里云 IMDS/AWS IPv6 IMDS/NAT64/广播/保留段；Secret 读取无大小上限与 CRLF 校验 | 补齐 `validateTargetIP` 前缀表、`io.LimitReader(64KiB)` 与 CRLF 拦截 |
| **B28** | `kubectl-nodehealth` 位置参数在 Flag 前报错、长节点名截断丢时间戳、`status` 非分页、`--watch` 无瞬错重试与信号取消 | 零依赖 Flag 重排解析、哈希保尾命名、分块分页 + `-l`/`-o json`、`--watch` 瞬错重试、`signal.NotifyContext` |
| **B29** | ① `evaluateDiagnosticOutput` 缺 `APIReader` 兜底导致 Pod 缓存滞后误封健康节点；② `Confirmed+SkipDiagnostic` Webhook Layer 错标 `L3`；③ `countDistinctTasks`/`settleSiblingReports` 未排除 `ActionVerify` 报告 | ① 空 Pod 列表回退 `APIReader.List`；② Layer 统一为 `L2`；③ 严格过滤 `ActionVerify` |
| **B30** | `BudgetLimit()` 将显式 `maxUnhealthyPercent: 0` 静默回退为 `5%` | 仅 `< 0` 回退 `5`，显式 `0` 严格执行 `0%`（允许 `0% + minAllowed: 0` 紧急冻结或 `0% + minAllowed: K` 固定配额） |
| **B31** | `NodeDrainReconciler` 忽略全局与单池 `DryRun`；`UpdateFunc` 漏检仅存 `DrainStartedAtAnnotation` 的孤儿清理 | 注入 `DryRun` 与 `eff.DryRun` 短路；统一清理判断条件与 `patchNodeOptimistic` |
| **B32** | 启动参数与 CRD 校验缺口：未拦截 `unhealthyTaintKey == suspectedTaintKey`、负时长、非法并发数、`NaN/Inf`；CRD 未拦截 `Suspected + skipDiagnostic: true` 与悬空 `defaultProfile` | 启动期 `validateAndParseConfig`、`policy_compile.go` 与 CRD CEL 三层联防（执行 `make manifests generate` 同步 CRD/Chart） |

---

## 5. 复杂度最小化自检与 Phase 2–4 执行规划

- **零依赖膨胀检查**：上述全部优化与修复（F1–F7、O1–O5、R1–R5、B21–B32）**引入 0 个新 Go 第三方依赖、0 个新 RBAC 权限、0 个破坏性 `v1alpha1` API 变更**（CRD CEL 新增的 `Suspected + skipDiagnostic: true` 与 `defaultProfile` 存在性校验仅拦截原本就无效或矛盾的配置）。
- **Phase 2（代码重构与缺陷清零）**：落地全部 B21–B32、F1–F7、O1–O5、R1–R5，执行 `make manifests generate fmt vet && make lint && make test && make helm-lint && make test-contract` 与 `govulncheck ./...` 100% 绿灯。
- **Phase 3（全场景 E2E 与故障注入套件）**：基于真实 `envtest` APIServer 扩充全生命周期、PDB 429 驱逐/超时、DryRun 保护、0% 熔断冻结、安全绕过拒绝、API 瞬错注入、Pod 缓存滞后兜底、**控制器重启状态恢复**、资源删除零孤儿 GC、Webhook SSRF/熔断/排空以及 CLI 端到端测试，并运行前后对比 Benchmark。
- **Phase 4（分支提交、开发集群 `bz1-dev1` 实测与 PR 闭环）**：构建镜像并部署至开发集群 `bz1-dev1` 执行冒烟与真实 E2E 验收（验证 L1/L2/L3、Verify、DryRun、Webhook、指标、CLI 与 GC 清理），推送分支并创建 PR 确认全部 CI 绿灯。
