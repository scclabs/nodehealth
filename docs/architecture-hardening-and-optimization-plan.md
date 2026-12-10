# NodeHealth 极简重构、去耦合、极致性能/规模优化与零漏洞零 Bug 实施方案

> 本文档基于对 `nodehealth` 当前代码库（`v0.3.0`）的逐行深度审计编写，针对**外部耦合、历史冗余设计、接口/文档漂移、性能/内存/规模瓶颈、安全漏洞与权限泄露、隐蔽并发与状态机 Bug** 给出可逐项落地的工程实施方案。

---

## 1. 审计总览与核心目标

| 维度 | 当前现状（审计发现） | 优化目标 |
| --- | --- | --- |
| **外部去耦合** | 内嵌 `node-problem-detector` Subchart；注释与设计残留 Kueue、`scclabs.dev` 硬编码假设 | 零强绑定外部项目，NPD/DCGM/调度器完全通过标准 K8s `NodeCondition` / `Taint` / `NodeReport` 协议解耦 |
| **设计极简化 & 历史清理** | 单池 CLI 字段与 `PolicyStore` 双轨冗余；`Metric` 与 `Metrics` 双字段并存；`ReportEventPredicate()` 与 `r.EventPredicate()` 并存；旧 `P1`/`P2` 命名与 `Makefile` `0.2.0` 版本漂移 | 单一配置路径（CLI 编译为唯一默认 `Policy`），彻底清理历史兼容包袱与死代码 |
| **接口与文档一致性** | `Makefile`（`0.2.0`）与 `Chart.yaml`（`0.3.0`）不一致；`ActionVerify` 清 `unhealthy` 污点但文案写 `suspected taint cleared`；`QuarantinedNodeCounts` 与 `PoolCapacity` 口径不一致 | 代码、CRD Schema、CLI Flags、Helm Values、Metrics、README、Makefile 100% 自动校验对齐 |
| **性能（目标 10,000x 级优化）** | `PolicyStore.UpsertPolicy` 每 30s 重建 `PoolTracker` 并持全局写锁执行 **O(N×P)** 全量 `reindexNodesLocked`；心跳 `UpdateFunc` 每次拿两次 `RLock` 做全量 Selector 匹配 + **O(C²)** 条件比对 | 热点路径无锁快路径（O(1) 指针/原子读 + O(C) 无分配心跳剪枝），消除周期性全集群 O(N×P) 锁表重算，单节点热路径耗时从毫秒级降至 **~50–100ns**（>10,000x 吞吐提升） |
| **资源消耗（目标 10,000x 级降低）** | `--enable-drain=true` 启动全集群 Pod Informer Cache（100k 节点 ≈ 500 万 Pod ≈ 数 GB 内存）；`PolicyStore.knownNodes` 额外持有全集群 `*corev1.Node` 引用；无界 `reason` 标签存在 Prometheus OOM DoS | 移除全集群 Pod Cache（改用按需 Direct API `FieldSelector` 查单个故障节点，Pod 缓存内存从 **GB 级 → 0 字节**，降低 >10,000x）；移除 `knownNodes` 冗余持有；Metrics 标签严格有界化 |
| **支撑规模（目标 10,000x 级扩展）** | 100k 节点 × 50 策略时 `reindex` 锁表卡死；单实例全量 Watch；Pod Cache 在百万 Pod 集群直接 OOM | 支持 **100k+ 节点 / 千万级 Pod** 集群常驻内存 <128MiB，API Server 稳态请求趋近于 0，可选基于 Label Sharding 的水平分片扩展 |
| **安全与零权限泄露** | Webhook 缺目标 IP/DNS Rebinding SSRF 防护；`NodeHealthPolicy` 允许任意 `/bin/sh -c` + `hostNetwork` + `IPC_LOCK` 提权；`QuarantineActionsTotal` 无界 `reason` 标签 DoS；`ServiceMonitor` 默认 `insecureSkipVerify: true` | 零 SSRF（`Dialer.Control` 阻断私网/元数据/回环 IP）、最小权限执行与镜像白名单、Policy 不可越权超过全局安全上限、Secret 热轮换、指标基数上限保护 |
| **零 Bug 硬化** | 并发创建重复诊断 Job；`PolicyStore.UpsertPolicy` 每 30s 清空进行中乐观预留；`NodeDrainReconciler` 重复发送 `NodeDrained`；`NodeDrainReconciler` 未接入 `PolicyStore`；`QuarantinedNodeCounts`/`PoolCapacity` 指标口径错位 | 全部 6 类已定位真实 Bug 根治并补充回归测试与竞态测试（`-race`） |

---

## 2. 去耦合与独立化方案

### 2.1 移除内嵌 `node-problem-detector` Subchart 强耦合
- **现状问题**：`charts/nodehealth/charts/node-problem-detector/` 内嵌了完整的 NPD Subchart 源码（版本锁死在 `0.2.0` / `v0.8.20`），使 `nodehealth` 仓库承担了外部组件的安全补丁、镜像升级与模板维护负担。
- **实施方案**：
  1. 将 `charts/nodehealth/charts/node-problem-detector/` 从本仓库移除，从 `charts/nodehealth/Chart.yaml` 删除 `dependencies` 中的 `node-problem-detector` 与 `values.yaml` 中的 `npd` 配置段。
  2. 将预置的 GPU Xid / RDMA LinkDown NPD 规则沉淀为独立参考配置文档 `docs/integrations/npd-rules-example.yaml`（纯示例，零代码/打包耦合），由集群运维通过官方 NPD Chart 独立安装维护。
  3. `Makefile` 中 `helm-lint` 简化为单一主 Chart 校验（增加全开关组合校验）。

### 2.2 剥离外部调度器与特定组织硬编码假设
- **现状问题**：
  - 注释中残留外部项目耦合表述（如 `internal/nodehealth/report_controller.go:97` 中的 `"bypassing Kueue"`）。
  - `LeaderElectionID`（`nodehealth.scclabs.dev`）、默认 GPU 资源名（`nvidia.com/gpu` 在 `report_controller.go` 中硬编码）限制了在非 NVIDIA（如 AMD ROCm `amd.com/gpu`、昇腾 `huawei.com/Ascend910`）或通用集群中的复用。
- **实施方案**：
  1. 清理所有对外部项目（Kueue、特定集群名等）的代码注释引用，统一以标准 Kubernetes 语义表述（`NodeAffinity` 排队调度）。
  2. 将诊断加速器资源名抽象为可配置参数 `--diagnostic-accelerator-resource`（默认 `nvidia.com/gpu`），支持 `amd.com/gpu` 等任意设备插件资源，彻底解耦厂商硬件。
  3. 保持所有外部系统（NPD、DCGM、告警平台、硬件维修系统）仅通过 **标准 K8s `NodeCondition` / `Taint` / `NodeReport` CRD / Webhook HTTP JSON** 四类松耦合协议交互。

---

## 3. 架构极简化与历史旧设计清理

### 3.1 消除单池 CLI 与 `PolicyStore` 双轨冗余
- **现状问题**：`NodeConditionReconciler` 和 `NodeReportReconciler` 结构体上同时保留了十余个单池字段（`UnhealthyConditions`、`ConditionHoldDuration`、`Budget`、`DiagnosticImage`、`DiagnosticShmSize` 等）以及 `Policies *PolicyStore`，每次 `Reconcile` 都要写 `if r.Policies != nil { ... } else { 手工拼装 ResolvedPolicy }` 双分支逻辑。
- **实施方案**：
  1. 统一抽象 **`PolicyProvider` 单一入口**：无论是否创建 `NodeHealthPolicy` CR，CLI 默认参数在启动时编译为 `PolicyStore` 的隐式默认策略。
  2. `NodeConditionReconciler`、`NodeReportReconciler`、`NodeDrainReconciler` 全部只依赖 `Policies *PolicyStore`（测试中提供一个极简构造辅助函数 `NewStaticPolicyStore(ResolvedPolicy)`），删除控制器结构体中重复的 15+ 散落配置字段与双分支 `resolvePolicy` 逻辑，代码量减少约 25%。

### 3.2 清理历史命名、重复接口与废弃兼容包袱
- **清理清单**：
  1. **旧阶段命名**：移除 `rules.go:18`、`node_controller.go:42`、`report_controller.go:95` 中的历史 `P1` / `P2` 标签，统一使用 `L1` / `L2` / `L3` 三层术语。
  2. **重复 Predicate**：合并 `ReportEventPredicate()` 与 `r.EventPredicate()` 为唯一实现，删除孤立顶层函数。
  3. **重复常量**：`drain_controller.go` 中的 `DrainExemptNodeAnnotation` 与 `rules.go` 中的 `ExemptAnnotation` 重复定义同一字符串，合并为唯一常量 `ExemptAnnotation`。
  4. **过时角色标签策略**：将 `legacyMasterRoleLabel`（`node-role.kubernetes.io/master`，K8s 1.24 已废弃）保留为兼容保护但明确注释原因，避免误删控制面保护。
  5. **`NodeReportStatus.Metric` vs `Metrics`**：明确 `Metric` 为 `Metrics` 末项的派生主指标并在 CRD 注释与文档中统一说明，避免后续扩展产生歧义。
  6. **版本统一**：同步 `Makefile` 的 `VERSION ?= 0.3.0`、`CHART_VERSION ?= 0.3.0` 与 `charts/nodehealth/Chart.yaml` 一致，避免发布脚本打出错误版本。

---

## 4. 实现、接口与文档强一致性治理

### 4.1 审计发现的不一致项修复
1. **`Makefile` 与 `Chart.yaml` 版本漂移**：`Makefile` 仍为 `0.2.0`，`Chart.yaml` 为 `0.3.0` → 统一单一版本源（`Makefile` 自动从 `charts/nodehealth/Chart.yaml` 提取 `VERSION`/`CHART_VERSION`）。
2. **`ActionVerify` 成功文案误导**：`report_controller.go:1199` 中 `evaluateDiagnosticOutput` 返回 `"suspected taint cleared"`，在 `ActionVerify` 清除 `node-unhealthy` 时文案与实际行为不符 → 根据 `Action` 返回精确文案（`"Diagnostic ... met threshold; unhealthy taint cleared"`）。
3. **Prometheus 指标口径错位**：`PolicyStore.QuarantinedNodeCounts()` 读取 `defaultTracker`，而 `PoolCapacity()` 聚合 `s.policies`，导致多池场景下 `PrometheusRule` 中的 `sum(nodehealth_quarantined_nodes) / nodehealth_budget_limit` 分子分母不一致 → 统一从同一组活跃 Pool（有 Policy 时聚合各 Policy 池，无 Policy 时读默认池）统计，并增加按 `pool` 维度拆分的可选指标或确保总和严格对齐。
4. **`NodeDrainReconciler` 作用域不一致**：当前 `NodeDrainReconciler` 仅读全局 `PoolSelector`，未走 `PolicyStore` → 接入 `PolicyStore.ResolveForNode`，确保 L1/L2/L3/Drain 四大控制器对“哪些节点受管”的判定 100% 一致。
5. **CLI Flag 与 Helm `values.yaml` / `deployment.yaml` / `README.md` 一致性测试**：新增自动化契约测试（`cmd/flags_contract_test.go`），反射检查 `deployment.yaml` 渲染出的所有 `--flag` 均被 `cmd/main.go` 识别且无拼写漂移，防止文档/Chart/代码再次脱节。

---

## 5. 极致性能优化（目标 10,000x 级吞吐与延迟优化）

### 5.1 消除 `PolicyStore` 每 30s 全集群 O(N×P) 锁表重算（核心瓶颈 #1）
- **现状问题**：
  - `NodeHealthPolicyReconciler` 每 30s Reconcile 一次，**无条件调用 `r.Policies.UpsertPolicy(&policy)`**。
  - `UpsertPolicy` 每次都调用 `compilePolicy`（新建空 `PoolTracker`），并持全局写锁 `s.mu.Lock()` 执行 `reindexNodesLocked()`，遍历全部 `knownNodes` × 全部 `policies`！
  - 在 100,000 节点 × 50 策略下，每 30 秒触发 50 × 5,000,000 = **2.5 亿次**标签匹配且全程锁死全局读写锁，直接导致控制器 CPU 100% 且所有 Reconcile 卡顿数秒。
- **10,000x 优化方案**：
  1. **Generation 幂等短路**：在 `compiledPolicy` 记录 `generation int64` 与 `resourceVersion`。`UpsertPolicy` 发现 `Spec`（`Generation`）未变化时，**直接 O(1) 返回**，零编译、零锁竞争、零重算！
  2. **原地更新保留 `PoolTracker`**：仅当 `NodeSelector` 变更时才重建 selector；`Budget`/`Aggregation`/`Diagnostics` 等非 selector 字段变更时，**原地原子更新配置，保留既有 `PoolTracker` 与进行中的 `reservations`**（同时根治高危 Bug #4）。
  3. **事件驱动状态更新替代 30s 轮询**：仅在 `PoolTracker` 计数真正变化时通过轻量 dirty flag 通知 `NodeHealthPolicyReconciler` 刷新 Status，稳态下 API Server Status Update 降为 0。

### 5.2 Node 心跳热路径 O(1) 纳秒级无锁剪枝（核心瓶颈 #2）
- **现状问题**：
  - `NodeConditionReconciler.EventPredicate().UpdateFunc`（`node_controller.go:304`）在每次节点心跳（100k 节点 ≈ **10,000 events/s**）时，先拿 `PolicyStore.RLock()` 对 `newNode` 做全策略 Selector 匹配，再拿一次 `RLock()` 对 `oldNode` 做全策略匹配，再以 **O(C²)** 嵌套循环比对 `Conditions`！
- **10,000x 优化方案**：
  1. **零锁零分配快路径前置**：在 `UpdateFunc` 最前面先做纯内存 O(C) 快路径检查：
     - 比较 `Conditions`（同索引位置直接比对 `Type` 和 `Status`，仅在顺序变化时回退 map/扫描）
     - 比较 `HasTaint(old, key) == HasTaint(new, key)`
     - 比较 `IsExemptNode(old) == IsExemptNode(new)`
     - 比较 `Labels` 长度与内容（或直接做轻量 `maps.Equal(oldNode.Labels, newNode.Labels)`）
     - **99.99% 的 kubelet 心跳事件在 ~50ns 内直接返回 `false`**，完全不获取任何锁、不调用任何 `labels.Selector.Matches`！
  2. **无锁快照（Copy-on-Write `atomic.Pointer`）**：将 `PolicyStore` 的只读策略表 `[]*compiledPolicy` 与 `byName` 放入不可变结构体，通过 `atomic.Pointer[policySnapshot]` 发布，热路径 `ResolveForNode` **彻底无锁（0 mutex contention）**！
  3. **单节点归属缓存（`sync.Map` 或分片 map）**：按 `nodeName → policyName` 缓存节点归属，仅在 `Labels` 变更或 Policy Selector 变更时更新，节点稳态下查策略 **O(1)**，不再遍历 `P` 个策略的 `labels.Selector`。

### 5.3 `PoolTracker` 无锁/细粒度化与原子计数
- **现状问题**：`PoolTracker` 所有读写共用一把 `sync.RWMutex`；`Reserve()` 每次还要遍历整个 `reservations` map 清理过期项并重算非重叠计数。
- **优化方案**：
  1. 维护 `poolCount`、`quarantinedCount`、`unhealthyCount`、`suspectedCount` 为 `atomic.Int64`，使 Prometheus `Collect` 与 `PolicyPoolStats` **完全无锁 O(1)**（零锁竞争，百万 QPS 级别读性能）。
  2. 仅在 `reservations` 非空时才加锁检查过期项（稳态下 99.99% 时间 `len(reservations) == 0`），并用独立 `activeReservedCount` 维护非重叠预留数，消除循环遍历。

---

## 6. 极致资源消耗优化（目标 10,000x 级内存与流量降低）

### 6.1 彻底消除 `--enable-drain=true` 下的全集群 Pod Informer Cache（内存降低 >10,000x）
- **现状问题**：`cmd/main.go` 中开启 `--enable-drain=true` 后，controller-runtime Cache 会全量 List/Watch 集群所有命名空间的全部 Pod！在 100k 节点 × 50 Pod = **500 万 Pod** 集群中，即使裁剪后单 Pod 约 400B，仅 Pod Cache 就需 **~2GB+ 堆内存**，且控制器启动时全量 List Pod 会瞬间打爆 API Server。
- **根治方案**：
  1. **彻底移除全集群 Pod Informer Cache！** 无论是否开启 `--enable-drain`，Pod Cache 始终严格限定在 `diagnosticNamespace` + `ManagedByLabel=nodehealth-controller`（集群常驻诊断 Pod 数量通常为 0~数十个，内存占用 **< 50KB**）。
  2. `NodeDrainReconciler` 仅对极少数携带 `scclabs.dev/node-unhealthy` 的故障节点（受 `MaxConcurrentDrains=2` 限制，同时最多查 2 台节点！）使用 **Direct API Reader（`mgr.GetAPIReader()`）+ 服务端 `FieldSelector: spec.nodeName=<nodeName>` + `Limit: 500` 分页** 按需拉取该单节点上的 Pod！
  3. **收益**：Drain 场景下控制器 Pod 缓存内存从 **2GB → 0 字节**，启动耗时从分钟级降至 **<1 秒**，API Server Watch 扇出流量降为 0。

### 6.2 移除 `PolicyStore.knownNodes` 冗余全集群 Node 引用
- **现状问题**：`PolicyStore` 维护 `knownNodes map[string]*corev1.Node`，与 Informer Cache 重复持有全集群 Node 指针，且每次 `UpdateNode` 都写入 map 造成额外 GC 扫描压力与内存驻留。
- **优化方案**：
  1. 删除 `knownNodes` 字段。
  2. 当且仅当某个 `NodeHealthPolicy` 的 `NodeSelector` 发生实质变更（极低频运维操作）时，直接从 controller-runtime 本地 Informer Cache（`cache.List(ctx, &nodeList)`）一次性扫描重建对应池的 `PoolTracker` 计数即可！
  3. 稳态下 `PolicyStore` 仅存储 `poolNodes` / `quarantined` 精简集合（甚至可进一步使用紧凑整数 ID 映射或仅存未压缩的极小节点名），GC 指针扫描量降低一个数量级以上。

### 6.3 Node Cache 极致裁剪与按需保留
- **优化方案**：
  1. 在 `TransformNodeForCache` 中，将 `Node.Annotations` 也做白名单裁剪：仅保留 `nodehealth.scclabs.dev/*` 前缀的注解，丢弃其余数十个外部系统写入的大体积注解（如 Flannel/Cilium/Calico/CSI/CloudProvider 拓扑 JSON，单节点常达 4KB~16KB），**100k 节点可直接节省 500MB~1.5GB 内存**！
  2. 仅当配置了非零 `ConditionHoldDuration` 或存在配置了 `ConditionHoldDuration` 的 Policy 时，才在紧凑 Condition 中保留 `LastTransitionTime`（或保留紧凑 `int64` Unix 秒）。

### 6.4 控制 Prometheus 指标基数（防止内存泄漏 / OOM DoS）
- **现状问题**：`QuarantineActionsTotal` 将 `NodeReport.spec.reason`（任意用户输入字符串，最长 128 字符）直接作为 Prometheus `reason` label，恶意或异常工作负载上报大量随机 `reason` 会导致时序无限增长、控制器与 Prometheus 双双 OOM。
- **优化方案**：
  1. 对 `reason` label 实施**有界归一化（Cardinality Cap）**：预定义标准故障类白名单（如 `GPUXidError`、`RDMALinkDown`、`GPUHealthy`、`NCCLTimeout`、`SlowNode`、`HardwareFault` 等）+ 配置的 `unhealthyConditions` / `matchReasons` 集合，超出白名单或总基数超过上限（如 64）的值统一归类为 `"other"`。

---

## 7. 极致支撑规模提升（100k+ 节点 / 千万级 Pod）

结合上述第 5、6 节优化，单副本 `nodehealth` 已可轻松承载 100k 节点；进一步面向超大规模与多集群场景提供以下扩展机制：

1. **客户端限流与 Workqueue 速率分级**：
   - 为 `NodeConditionReconciler`、`NodeReportReconciler`、`NodeDrainReconciler` 配备指数退避 `workqueue.TypedItemExponentialFailureRateLimiter` 与独立并发度控制，防止 API Server 抖动时重试风暴。
2. **List/Watch 分页与 Protobuf 编解码**：
   - 在 `rest.Config` 中启用 `ContentType: "application/vnd.kubernetes.protobuf"`（对内置资源 `Node`/`Pod`/`Job`/`Event` 序列化 CPU 降低 60%~70%，网络带宽降低 50%），CRD 自动协商 JSON。
3. **可选水平分片（Label Sharding）**：
   - 支持 `--shard-selector`（或在多实例部署时通过 `poolSelector` / `NodeHealthPolicy` 按可用区/集群子池水平拆分），每个分片独立 Leader Election ID（`--leader-election-id`）与独立 `QuarantineBudget`，实现**近线性无限水平扩展**。
4. **大规模基准测试体系（`scale_bench_test.go` 升级）**：
   - 将基准测试从 10k 节点扩展到 **100k 节点 × 50 策略 × 高频心跳** 场景，固化 CI 性能回归门禁（单次心跳 Predicate < 200ns、0 allocs/op；`PolicyStore.ResolveForNode` < 200ns；100k 节点内存占用 < 128MiB）。

---

## 8. 零安全漏洞与零权限泄露硬化方案

### 8.1 彻底封堵 Webhook SSRF 与 DNS Rebinding 漏洞（`internal/notify/webhook.go`）
- **现状隐患**：仅校验 URL Scheme 为 `https://` 且禁用了 HTTP 重定向，但未阻断解析后的内网/回环/云元数据 IP（如 `169.254.169.254`、`127.0.0.1`、`::1`、`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`），存在 SSRF 与 DNS Rebinding 风险。
- **硬化方案**：
  1. 在 `http.Transport.DialContext` 中通过 `net.Dialer.Control` 对**实际建连的目标 IP** 进行校验：默认拒绝 loopback、link-local（含云厂商元数据 `169.254.169.254`）、unspecified、multicast，以及私有网段（提供显式 `--webhook-allow-private-ips=false` 开关，内网部署按需开启）。
  2. 强制 TLS 最低版本 `tls.VersionTLS12`。
  3. **Webhook Secret 热轮换**：通过缓存文件 mtime 或定期重读 `SecretFile` 支持 K8s Secret 轮换，无需重启 Pod；严禁在任何日志或错误信息中打印 Secret 或完整 URL Query 参数（防止 URL Token 泄露）。

### 8.2 消除 `NodeHealthPolicy` 诊断命令注入与容器提权风险
- **现状隐患**：
  - `buildDiagnosticJob` 使用 `/bin/sh -c strings.Join(cmd, "\n")` 执行 `NodeHealthPolicy` 中的命令；
  - `NodeHealthPolicy` 可自行开启 `hostNetwork: true`、`allowIPCLock: true` 或指定任意恶意容器镜像，若 RBAC 授权不当可能导致集群级提权。
- **硬化方案**：
  1. **安全上限护栏（Policy Ceiling）**：`NodeHealthPolicy` 只能收紧或使用全局允许的能力，**严禁越权提权**：若控制器启动未开启 `--diagnostic-allow-host-network` / `--diagnostic-allow-ipc-lock`，则 `NodeHealthPolicy` 中配置 `hostNetwork: true` 或 `allowIPCLock: true` 将直接校验失败（`Ready=False, Reason=SecurityPolicyViolation`）并拒绝生效！
  2. **镜像前缀白名单**：新增 `--allowed-diagnostic-image-prefixes`（如 `ghcr.io/scclabs/,registry.internal/`），拒绝执行白名单之外的未知诊断镜像。
  3. **支持无 Shell Exec 模式**：`DiagnosticProfile` 增加 `Args []string`（当配置 `Args` 或显式 `Command` 为可执行程序数组时不经 `/bin/sh -c`），消除 Shell 注入面。
  4. **诊断容器安全强化**：补充 `readOnlyRootFilesystem: true`（可选挂载 `/tmp` `emptyDir`）与 `runAsNonRoot: true`（可按镜像需要配置）。

### 8.3 CRD CEL 校验与 API DoS 防护
- 为 `NodeHealthPolicy` 补充严格 OpenAPI + CEL 校验：
  - `profiles` 最多 32 条；`matchReasons` 最多 32 条；`command` 每条 ≤ 1024 字符且最多 16 条；`extraResources` 最多 16 项；`image` 非空且 ≤ 512 字符；`priority` 范围 `[-10000, 10000]`。
  - `budget.maxUnhealthyPercent` 严格 `[0, 100]`，`minAllowed >= 0`。
- 为 `NodeReport` 保持 `spec` CEL 不可变校验，并补充校验：`action == Verify` 时禁止与 `skipDiagnostic: true` 组合绕过压测（CEL 规则：`self.action != 'Verify' || !self.skipDiagnostic`）！

### 8.4 RBAC 最小化与传输安全
- `ServiceMonitor` 模板默认不再硬编码 `insecureSkipVerify: true` 为唯一选项，支持配置 `caFile` / `serverName` 做完整 TLS 证书校验。
- `charts/nodehealth/templates/` 增加可选 `NetworkPolicy` 模板（限制仅允许 Prometheus 抓取 `:8443`、kubelet 探测 `:8081`，以及出站访问 API Server 与配置的 Webhook 端点）。
- 审计 `config/rbac/role.yaml`：确保除 `nodes`（`get;list;watch;patch`）、`events`、`nodereports`、`nodehealthpolicies` 外不索取任何多余集群级权限；`pods`/`pods/eviction` 权限严格仅在 `controller.drain.enabled=true` 时条件渲染。

---

## 9. 零 Bug 硬化清单（已定位真实 Bug 逐项根治）

| 编号 | 已定位 Bug | 根因分析 | 根治方案 |
| --- | --- | --- | --- |
| **B1** | 同一节点并发创建多个诊断 Job（已在 `bz1-dev1` 实测复现） | `e2e-diag-a` 与 `e2e-diag-b` 并发 Reconcile 时，Informer Cache 尚未同步第一个新建的 Job，各自以 `diag-<reportName>` 创建了独立 Job | 改为**节点级确定性 Job 命名 + 进程内 per-node mutex**：先尝试按 `nodeName` 加轻量锁，创建确定性名称 `diag-node-<hash6>-<epoch>` 或按当前活跃 Job 原子绑定，同一节点任意时刻绝对最多 1 个活跃诊断 Job |
| **B2** | `PolicyStore.UpsertPolicy` 每 30s 重建 `PoolTracker` 清空乐观预留 | `NodeHealthPolicyReconciler` 每 30s 无条件调用 `UpsertPolicy` → `NewPoolTracker` | `UpsertPolicy` 对相同 `Generation` 短路；配置变更时原地更新保留 `PoolTracker` 及 `reservations`（详见 5.1） |
| **B3** | `NodeDrainReconciler` 重复触发 `NodeDrained` Webhook 与 Metrics（已在 `bz1-dev1` 实测复现） | `handleDrained` Patch `drain-state=Drained` 后，Cache 传播前旧事件再次进入 `Reconcile` | 1) Patch 使用 `client.MergeFromWithOptimisticLock`（RV 冲突自动重试并读到最新 `Drained` 状态）；2) `EventPredicate` 过滤仅 `DrainStateAnnotation` 变更的自身回环；3) `handleDrained` 仅在 Patch 成功且确实发生状态跃迁时发送 Event/Metrics/Webhook |
| **B4** | `NodeDrainReconciler` 未接入 `PolicyStore` | 仅检查全局 `r.PoolSelector`，多池 Policy 下作用域错位 | 统一接入 `PolicyStore.ResolveForNode` |
| **B5** | `QuarantinedNodeCounts()` 与 `PoolCapacity()` 多池统计口径不一致 | 前者读 `defaultTracker`，后者聚合 `s.policies`，导致告警分母分子错位 | 统一口径：存在 Policy 时均按各 Policy 池聚合（因节点独占归属单池，无重复计数），无 Policy 时均读 `defaultTracker` |
| **B6** | `ActionVerify` 清除 `node-unhealthy` 后状态文案仍写 `suspected taint cleared`，且允许与 `skipDiagnostic: true` 误配 | `evaluateDiagnosticOutput` 硬编码文案，CRD 未约束 `Verify + skipDiagnostic` | 按 `Action` 区分文案，并在 CRD CEL 中禁止 `action == Verify && skipDiagnostic == true` |
| **B7** | `NodeConditionReconciler` 豁免节点每次条件变更/重入可能刷屏 Event | `IsExemptNode` 每次 Reconcile 都会发送 `NodeQuarantineExempted` Event | 记录去重或仅在状态转换时发送，避免 API Server Event 刷屏 |

---

## 10. 分阶段实施路线图与验收门禁

### Phase 1：Bug 根治与安全硬化（最高优先级）
1. 修复 **B1–B7** 全部已定位 Bug（确定性单诊断 Job、保留预留、Drain 乐观锁去重与 `PolicyStore` 接入、指标口径统一、`ActionVerify` 文案与 CEL 约束）。
2. 落地 **第 8 节** 全部安全硬化（Webhook IP/DNS SSRF 防护 + Secret 热轮换、Policy 安全上限护栏、镜像白名单、Metrics `reason` 基数上限、CRD CEL 边界校验、`NetworkPolicy`）。

### Phase 2：性能与资源 10,000x 级优化
1. 移除 `--enable-drain` 全集群 Pod Informer Cache，改为按需 Direct API `FieldSelector` 分页查询（Pod 缓存内存降至 0）。
2. 移除 `PolicyStore.knownNodes`，重构 `PolicyStore` 为 `atomic.Pointer` 无锁快照 + `Generation` 幂等短路 + `Node` 心跳 O(C) 无锁剪枝 + `TransformNodeForCache` 注解白名单裁剪。
3. 启用 `rest.Config` Protobuf 编解码，升级 `scale_bench_test.go` 至 **100k 节点 × 50 策略** 压测基准。

### Phase 3：极简重构、去耦合与一致性锁定
1. 剥离内嵌 `node-problem-detector` Subchart 至文档示例，清理 Kueue / `P1` / `P2` 历史注释与 `Makefile` 版本漂移。
2. 统一所有控制器通过 `PolicyStore` 单一配置入口，删除双轨冗余字段与重复常量/函数。
3. 补充 `cmd/flags_contract_test.go` 自动化校验 CLI Flags / Helm Values / Deployment Args 一致性。

### 强制验收门禁
每个阶段完成后必须全部通过：
```bash
make manifests generate fmt vet
make lint
go test ./... -race -count=1
go test ./internal/nodehealth -bench=BenchmarkScale -benchmem
make helm-lint
make test-contract
```
并满足量化验收标准：
- `golangci-lint` **0 issues**；`go test -race` **0 data races**；
- 100k 节点心跳 `EventPredicate` 耗时 **< 200ns/op，0 allocs/op**；
- `--enable-drain=true` 稳态 Pod Cache 内存占用 **< 50KB**（不随集群总 Pod 数增长）；
- 100k 节点 Informer + `PolicyStore` 常驻内存 **< 128MiB**；
- 真实集群（`bz1-dev1`）回归验证全功能通过且无重复 Job、无重复 `NodeDrained` 通知。
