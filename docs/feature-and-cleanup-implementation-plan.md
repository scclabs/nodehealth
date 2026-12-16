# NodeHealth 功能演进与精简清理实施方案

> 本文档基于对 `nodehealth` 主分支（`v0.3.0`，提交 `04a947d`）的全量源码、CRD Schema、Helm Chart、监控告警模板、CI 工作流及现有文档的逐行审计编写，系统回答两个核心问题：
> 1. **在当前 `v0.3.0` 基座之上，还有哪些生产常见、高收益的功能建议实现？**
> 2. **当前代码库、配置与文档中，有哪些冗余设计、死代码、过期资产或潜在隐患建议移除？**

---

## 1. 现状基线与核心审计结论

### 1.1 当前已完备的核心能力（避免重复建设）

经过前两轮功能建设与深度硬化（PR #4–#7），`nodehealth`（API Group：`nodehealth.scclabs.dev/v1alpha1`）已具备较为完整的大规模 GPU/RDMA 节点健康隔离闭环：

- **三层健康治理主链路**：L1 确定性 `NodeCondition` 快路（含 `ConditionHoldDuration` 与可选 `AutoClearHealthy`）、L2 疑似 `NodeReport` 滑动时间窗跨任务聚合、L3 基于 `NodeAffinity` 排队的独占诊断 `batch/v1 Job`（含 `[256]sync.Mutex` 分片锁 + `APIReader` 强一致单节点去重）。
- **多池异构与熔断基座**：`NodeHealthPolicy` CRD（优先级路由、每池独立 `QuarantineBudget` 与乐观预留、每池按 `matchReasons` 路由诊断 Profile）、控制面节点保护、无锁 `PolicyStore` 快照与 25ns 级零锁心跳剪枝、100k 节点缓存裁剪。
- **运维闭环与外围能力**：终态 `NodeReport` TTL 自动 GC、全局 `--dry-run`、运维逃生舱 `exempt=true`、隔离溯源注解、维修后 `action: Verify` 复检放行、冷却期与震荡熔断、可选安全驱逐（`NodeDrainReconciler`，按需 Direct API 查单节点 Pod，零全集群 Pod Cache）、异步 SSRF 防护 Webhook 通知、14 项 O(1) Prometheus 指标与 `ServiceMonitor`/`PrometheusRule`/`PDB`/`NetworkPolicy` 模板。

### 1.2 源码级审计发现的两大类问题

对照千卡至万卡级 AI 训推集群（GPU + InfiniBand/RoCE）生产落地经验，当前版本仍存在以下**高优先级缺口与可移除包袱**：

| 类别 | 核心发现（附代码证据） | 影响 |
| --- | --- | --- |
| **生产功能缺口与隐藏陷阱** | 1. 诊断容器硬编码 `ReadOnlyRootFilesystem: true`（`diagnostic_job.go:664`）却**未挂载 `/tmp` `EmptyDir`**，且无法配置 `env`（如 `NCCL_IB_HCA`、`NCCL_DEBUG`）与多指标联合阈值规则；<br>2. `DiagnosticProfile` 缺少每池 `acceleratorResource`、`cpuLimit`/`memoryLimit` 覆盖，且 `deployment.yaml:73-78` 存在设空字符串 `""` 无法关闭限额的模板缺陷；<br>3. Prometheus 指标缺少 `pool` 维度，多池场景下 `NodeHealthQuarantineBudgetNearLimit` 告警存在**单池熔断漏报盲区**（`prometheusrule.yaml:26`）；<br>4. `NodeHealthPolicy` 不支持单池灰度 `dryRun` 与每池差异化 `drain`，且 `defaultProfile` 拼写错误被静默忽略（`policy.go:647-655`）；<br>5. Safe Drain 未无条件跳过带 `nodehealth.scclabs.dev/managed-by` 标签的诊断 Pod（`drain_controller.go:438-449`）；<br>6. Webhook 仅覆盖 4 类事件且 `cmd/main.go:527` 主动丢弃了 `NodeDrainTimeout`，缺少恢复/震荡/超时闭环通知；<br>7. `readyz` 仅为 `healthz.Ping` 未检查缓存同步；缺 Grafana Dashboard、上线预检、`kubectl-nodehealth` 插件、`--shard-selector`、全链路 `envtest` 集成测试；CI 漏跑 `make helm-lint` 与 `-race` | 真实压测易因 `/tmp` 只读假阳性误封节点；多池告警漏报；异构混部与灰度上线受阻；工单无法自动闭环 |
| **建议移除的包袱与死代码** | 1. 三大控制器仍残留 **28 个**与 `PolicyStore` 并存的单池双轨字段及 `if r.Policies != nil` 分支（`cmd/main.go:449-525` 仍重复传参且已出现字段遗漏）；<br>2. `internal/metrics/metrics.go` 残留已忽略的 `_ client.Reader` 参数、完全未读取的 `Collector.UnhealthyTaintKey`/`SuspectedTaintKey` 死字段与冗余双接口；<br>3. 仅测试调用的重复函数（`ReportEventPredicate()`、`ParseDiagnosticMetric()`）与违背规模红线的全集群 `NodeList` 回退路径（`rules.go:369-399`）；<br>4. `docs/` 中残留 **3 份已完成的历史规划文档（共 771 行）**，多处陈述与 `v0.3.0` 现状直接矛盾；<br>5. `NetworkPolicy` 在未启用 Webhook 时仍无条件放行全网 TCP `443` 出站（`networkpolicy.yaml:50-56`）；`Dockerfile:13` 残留拖慢构建的 `go build -a`；全局 CLI Flags 已膨胀至 **53 个**亟需划定收敛边界 | 维护成本高、双轨逻辑易漂移、新成员与 Agent 易被过期文档误导、网络策略与构建产物存在隐蔽缺陷 |

---

## 2. 第一部分：建议实现的常见功能（N1–N7）

### 2.1 功能全景与优先级路线图

| 编号 | 功能模块 | 优先级 | 核心价值 | 主要涉及目录/文件 | 架构红线关注点 |
| --- | --- | --- | --- | --- | --- |
| **N1** | 诊断容器压测完整性补齐（可写 `/tmp`、环境变量、多指标联合规则、每池异构覆盖与 Helm 修复） | **P0** | 消除真实 GPU/RDMA 压测假阳性崩溃，支持异构多卡与复合阈值判决 | `api/v1alpha1/nodehealthpolicy_types.go`, `internal/nodehealth/diagnostic_job.go`, `policy.go`, `measure.go`, `charts/` | 保持 `ReadOnlyRootFilesystem: true` + 有界 `/tmp`；`Env` 禁止挂载外部 Secret 引用 |
| **N2** | 多池粒度可观测性、精准告警、`readyz` 缓存就绪与 Grafana Dashboard | **P0** | 消除多池熔断告警盲区，补全版本/就绪可观测与开箱即用看板 | `internal/metrics/`, `internal/nodehealth/policy.go`, `cmd/main.go`, `charts/nodehealth/templates/`, `docs/observability.md` | 指标维持无锁 O(P) 采集，`pool` 仅来自受控策略名（低基数） |
| **N3** | `NodeHealthPolicy` 治理增强（单池灰度 `dryRun`、每池 `drain`、配置严校验与 Drain 自保护） | **P0** | 支持新节点池零风险灰度与训推池差异化驱逐，防止误驱逐自身诊断 Pod | `api/v1alpha1/nodehealthpolicy_types.go`, `internal/nodehealth/policy.go`, `node_controller.go`, `report_controller.go`, `drain_controller.go` | 全局 `--dry-run=true` 与 `--enable-drain=false` 保持最高安全上限，Policy 不得越权 |
| **N4** | 外部通知全生命周期闭环（补全事件谱系、`policy` 路由字段与鉴权头热加载） | **P1** | 打通工单自动关闭、Drain 超时升级告警与企业网关鉴权 | `internal/notify/webhook.go`, `cmd/main.go`, `internal/nodehealth/`, `charts/` | 不耦合具体 IM 厂商私有协议；凭据仅从 Secret 文件只读加载且零日志泄露 |
| **N5** | 新节点上线自动预检（Onboarding Burn-in）与周期巡检范式 | **P1** | 拦截新上架/换修带病 GPU 节点流入生产调度池 | `internal/nodehealth/node_controller.go`（或轻量触发器）, `docs/integrations/` | 100% 复用 `action: Verify` 与单节点诊断去重，不把 Cron 调度器塞进主进程 |
| **N6** | 运维体验工具化（`kubectl-nodehealth` CLI 插件 + Helm 生产部署完备项） | **P1** | 降低日常排查/复检/豁免手工操作成本，补齐企业级 Helm 调度/鉴权字段 | `cmd/kubectl-nodehealth/`, `charts/nodehealth/templates/deployment.yaml`, `charts/nodehealth/values.yaml`, `values.schema.json` | 插件为独立零常驻二进制，对控制器零运行时依赖 |
| **N7** | 超大规模水平分片（`--shard-selector`）与全链路工程门禁补强 | **P1** | 支撑超十万节点多实例线性分片扩展，封堵 CI/Release 校验漏洞 | `cmd/main.go`, `test/contract/`, `.github/workflows/test.yml`, `.github/workflows/release.yml` | 分片在 Informer 源头过滤，与独立 `LeaderElectionID` 绑定 |

---

### N1：诊断容器真实硬件压测完整性补齐（P0）

#### 1. 问题与代码证据
1. **只读根文件系统无 `/tmp` 导致真实诊断崩溃**：`internal/nodehealth/diagnostic_job.go:664` 硬编码 `ReadOnlyRootFilesystem: new(true)`，但 lines 574–590 仅在配置 `ShmSize` 时挂载 `/dev/shm`，**未挂载可写 `/tmp`**。真实 `dcgmi diag -r 3`、`nccl-tests`（CUDA JIT/PTX cache）、`ib_write_bw` 或 Python 压测脚本一旦写 `/tmp` 即报 `EROFS` 退出，触发**假阳性永久隔离**。
2. **缺少容器环境变量配置**：多卡 NCCL / RDMA 压测几乎必需设置 `NCCL_IB_HCA`、`NCCL_SOCKET_IFNAME`、`NCCL_DEBUG`、`UCX_NET_DEVICES`、`CUDA_DEVICE_ORDER` 等环境变量，当前 `DiagnosticProfile` 无法声明 `env`。
3. **多指标仅校验末项**：`NodeReport.status.metrics` 已记录全部解析出的指标，但 `evaluateDiagnosticOutput`（`diagnostic_job.go:699-727`）仅拿最后一条指标与单一 `minMetricValue` 比对，无法联合校验“带宽 `>= 300 GB/s` 且 ECC 未纠正错误 `<= 0` 且 RDMA 延迟 `<= 5 us`”。
4. **异构多池无法覆盖加速器资源名与 CPU/内存限额**：`DiagnosticProfile`（`api/v1alpha1/nodehealthpolicy_types.go:74-149`）没有 `acceleratorResource`、`cpuLimit`、`memoryLimit` 字段（`policy.go:755-770` 强制继承全局默认值）。同时 `charts/nodehealth/templates/deployment.yaml:73-78` 使用 `{{- if .Values.controller.diagnosticCPULimit }}`，导致用户在 Helm 中按文档设为 `""` 关闭限额时**静默回退为二进制默认 `"2"`**。

#### 2. 接口与 CRD 设计
在 `api/v1alpha1/nodehealthpolicy_types.go` 的 `DiagnosticProfile` 中向后兼容扩展（新增字段仅通过 CRD 暴露，不膨胀全局 CLI Flags）：

```go
type MetricRule struct {
    // Name matches DiagnosticMetric.Name (exact match).
    // +kubebuilder:validation:MinLength=1
    // +kubebuilder:validation:MaxLength=64
    Name string `json:"name"`

    // Operator is gte (>=), lte (<=), or eq (==).
    // +kubebuilder:validation:Enum=gte;lte;eq
    // +kubebuilder:default=gte
    // +optional
    Operator string `json:"operator,omitempty"`

    // Threshold is the finite decimal threshold value.
    // +kubebuilder:validation:MinLength=1
    // +kubebuilder:validation:MaxLength=32
    Threshold string `json:"threshold"`

    // Required fails verification if this metric is absent from diagnostic logs.
    // +kubebuilder:default=true
    // +optional
    Required *bool `json:"required,omitempty"`
}
```

在 `DiagnosticProfile` 增加：
- `AcceleratorResource string`（可选，默认继承全局 `--diagnostic-accelerator-resource`；支持同集群混部 `nvidia.com/gpu`、`amd.com/gpu`、`huawei.com/Ascend910`）
- `CPULimit string` / `MemoryLimit string`（可选，支持 8 卡节点设为如 `"8"` / `"16Gi"`；受控制器可选全局上限或合法 Quantity 校验）
- `TmpSizeLimit string`（可选，默认 `"256Mi"`，设为 `"0"` 关闭）
- `Env map[string]string`（可选，最多 32 项、键值均做长度上限限制，仅支持纯字符串明文配置，禁止 `valueFrom.secretKeyRef` 以防跨命名空间读取凭据）
- `MetricRules []MetricRule`（可选，最多 16 条；为空时完全保持既有 `minMetricValue` + `metricOperator` 单指标行为）

#### 3. 核心实现要点
1. **`buildDiagnosticJob` 默认挂载有界 `/tmp` `EmptyDir`**：挂载 `Volume{Name: "tmp", EmptyDir: &EmptyDirVolumeSource{SizeLimit: &tmpQty}}` 至 `/tmp`，保留 `ReadOnlyRootFilesystem: true` 安全基线同时彻底消除 `EROFS` 假阳性。
2. **确定性环境变量排序注入**：遍历 `prof.Env` 时按 Key 排序后生成 `[]corev1.EnvVar`，保证 Job PodSpec 渲染结果确定性。
3. **`evaluateDiagnosticOutput` 多规则联合判定**：当 `len(prof.MetricRules) > 0` 时，将 `allMetrics` 按 `Name` 索引（同指标名多次出现取最后一次观测值），逐条执行 `gte`/`lte`/`eq` 校验；任意 `Required` 指标缺失或超阈值即判定失败并在 `NodeReport.Status.Message` 列出具体失败项（`avg-bus-bandwidth=180 < 300; ecc-uncorrected=2 > 0`）。
4. **修复 Helm 模板空值缺陷**：将 `charts/nodehealth/templates/deployment.yaml:73-78` 改为始终透传 `--diagnostic-cpu-limit={{ .Values.controller.diagnosticCPULimit | quote }}`（当显式配置为 `""` 或 `"0"` 时正确关闭限额，默认值为 `"2"`/`"2Gi"`）。

#### 4. 测试方案
- 单测覆盖：`/tmp` 卷默认挂载与 `SizeLimit` 校验；`Env` 排序注入与最大数量校验；多指标 `MetricRules`（全通过、单条失败、必选指标缺失、可选指标缺失放行、`eq` 精确匹配）；异构双池分别使用 `nvidia.com/gpu` 与 `amd.com/gpu`。
- Contract 测试：`envtest` 验证 `MetricRules` 枚举/上限校验；`make helm-lint` 验证 `diagnosticCPULimit=""` 渲染结果。

---

### N2：多池粒度可观测性、精准告警、`readyz` 真实就绪与 Grafana Dashboard（P0）

#### 1. 问题与代码证据
1. **多池熔断告警盲区**：`internal/metrics/metrics.go:270-290` 中 `nodehealth_quarantined_nodes`、`nodehealth_pool_nodes_total`、`nodehealth_budget_limit`、`nodehealth_budget_blocks_total` 均无 `pool` 标签。当集群存在多个 `NodeHealthPolicy`（如 `h100-ib` 预算 10 台已满 `10/10`，`a100-roce` 预算 10 台为 `0/10`）时，`charts/nodehealth/templates/prometheusrule.yaml:26` 的全局比值 `sum(nodehealth_quarantined_nodes) / nodehealth_budget_limit = 10 / 20 = 0.5 < 0.8`，**告警完全漏报**。
2. **缺少卡死诊断与排空超时告警**：`PrometheusRule` 尚未覆盖“`NodeReport` 长期卡在 `Diagnosing`”与“Safe Drain 超时”两类高频故障。
3. **`readyz` 探针与版本信息缺失**：`cmd/main.go:643-650` 的 `readyz` 仅为 `healthz.Ping`，Pod 在 Informer Cache 完成同步前即进入 Ready；二进制缺少 `--version` 与 `nodehealth_build_info` 指标。

#### 2. 指标、探针与看板设计
1. **新增低基数 Per-Pool 指标（保持既有全局聚合指标向后兼容，无锁 O(P) 采集）**：
   - `nodehealth_pool_quarantined_nodes{pool, state="unhealthy|suspected"}`（Gauge）
   - `nodehealth_pool_size{pool}`（Gauge）
   - `nodehealth_pool_budget_limit{pool}`（Gauge）
   - `nodehealth_build_info{version, commit, go_version}`（Gauge，值恒为 `1`）
   - 说明：`pool` 取值严格限定为已编译 `NodeHealthPolicy` 名称（无 Policy 时为 `"default"`），基数与策略数线性相关（通常 1–50），完全无高基数 DoS 风险。
2. **升级内置 `PrometheusRule`（`charts/nodehealth/templates/prometheusrule.yaml`）**：
   - 将 `NodeHealthQuarantineBudgetNearLimit` 升级为按 `pool` 独立计算：
     `nodehealth_pool_budget_limit > 0 and (sum by (pool) (nodehealth_pool_quarantined_nodes) / nodehealth_pool_budget_limit) >= 0.8`
   - 新增 `NodeHealthReportStuckDiagnosing`：`nodehealth_reports{phase="Diagnosing"} > 0` 且长时间无诊断完成（或 `for: 45m`）告警。
   - 新增 `NodeHealthDrainTimeouts`：`increase(nodehealth_drains_total{result="timeout"}[30m]) > 0` 告警。
3. **真实 `readyz` 缓存同步检查**：
   - 在 `cmd/main.go` 中引入 `cacheSynced atomic.Bool`（或使用 `mgr.GetCache().WaitForCacheSync` 封装的 `healthz.Checker`），在 Informer 同步完成前 `/readyz` 返回 `503`，同步完成后返回 `200`。
   - 新增 `internal/version/version.go`，通过 `Makefile` 与 `Dockerfile` 的 `-ldflags` 注入 `Version` / `Commit` / `BuildDate`，支持 `--version` 参数与启动日志打印。
4. **提供官方 Grafana Dashboard 资产**：
   - 新增 `docs/dashboards/nodehealth-overview.json`（覆盖集群各池水位、预算使用率、L1/L2/L3 动作趋势、诊断耗时 P50/P95/P99、Report 状态分布、Safe Drain 与 Webhook 投递健康度）。
   - 在 Helm Chart 增加可选 `charts/nodehealth/templates/dashboard-configmap.yaml`（默认 `metrics.grafanaDashboard.enabled: false`，带 `grafana_dashboard: "1"` 标签）。

#### 3. 测试方案
- `internal/metrics/metrics_test.go` 验证多池模式下每个 `pool` 的指标值准确且与全局聚合一致，零分配/零锁；
- 同步更新 `docs/observability.md` 并确保 `cmd/flags_contract_test.go` 的 `TestMetricsMatchPrometheusRules` 与 `TestObservabilityDocMetricsMatchCode` 双向契约测试 100% 通过。

---

### N3：`NodeHealthPolicy` 治理增强与 Safe Drain 自保护（P0）

#### 1. 问题与代码证据
1. **缺少单池灰度演练模式**：当前 `--dry-run` 为全局开关，无法在存量 GPU 池已正式拦截的前提下，对新扩容的异构 GPU 池（新 `NodeHealthPolicy`）单独开启 Shadow Mode 观测。
2. **缺少每池差异化 Safe Drain 策略**：推理节点池与千卡同步训练节点池对自动驱逐的容忍度截然不同，当前 `--enable-drain` / `--drain-timeout` / `--drain-skip-namespaces` 全部为全局一刀切。
3. **策略配置静默漂移与重名未拦截**：`internal/nodehealth/policy.go:647-655` 中若 `diagnostics.defaultProfile` 填写了不存在的 Profile 名，代码会静默回退而不报错；`diagnostics.profiles` 也未限制重复 `name`。
4. **Safe Drain 可能误驱逐本控制器自身诊断 Pod**：`internal/nodehealth/drain_controller.go:438-449` 的 `shouldSkipPodForDrain` 仅按 `skipNamespaces` 与 `no-drain` 注解跳过 Pod。若用户自定义了 `--drain-skip-namespaces` 遗漏 `diagnosticNamespace`，或在节点处于 `Draining` 期间触发 `ActionVerify`，Safe Drain 会直接驱逐正在运行的诊断 Pod！

#### 2. CRD 与控制器设计
1. **`NodeHealthPolicySpec` 增量字段（`api/v1alpha1/nodehealthpolicy_types.go`）**：
   - `DryRun *bool`（可选）：
     - 生效语义：`effectiveDryRun = globalDryRun || policy.DryRun`（全局 `--dry-run=true` 拥有最高强制优先级，单池不能反向关闭全局演练）。
   - `Drain *DrainSpec`（可选）：
     ```go
     type DrainSpec struct {
         Enabled        *bool            `json:"enabled,omitempty"`
         Timeout        *metav1.Duration `json:"timeout,omitempty"`
         SkipNamespaces []string         `json:"skipNamespaces,omitempty"`
     }
     ```
     - 安全上限护栏（沿用 `PolicySecurityConfig` 模型）：若控制器未开启全局 `--enable-drain=true`（即 ClusterRole 未授予 `pods/eviction` 权限），则 Policy 声明 `drain.enabled: true` 在 `compilePolicyLocked` 中返回 `*SecurityPolicyError`（`Ready=False, Reason=SecurityPolicyViolation`）；全局开启 `--enable-drain=true` 时，个别训练池可通过 `drain.enabled: false` 单独关闭自动驱逐，或自定义 `timeout`/`skipNamespaces`。
   - `DiagnosticsSpec.Profiles` 添加 Kubebuilder 标记 `// +listType=map` 与 `// +listMapKey=name`，在 API Server 准入阶段直接拒绝同名 Profile。
2. **严格编译校验（`internal/nodehealth/policy.go`）**：
   - 当 `pol.Spec.Diagnostics.DefaultProfile != ""` 且未在 `pol.Spec.Diagnostics.Profiles` 中找到匹配项时，返回明确错误并设置 `Ready=False, Reason=InvalidSpec`。
3. **Safe Drain 无条件保护控制器自身诊断 Pod（`internal/nodehealth/drain_controller.go`）**：
   - 在 `shouldSkipPodForDrain` 中增加：
     ```go
     if pod.Labels[ManagedByLabel] == ManagedByValue {
         return true
     }
     ```
     确保无论用户如何配置 `skipNamespaces`，Safe Drain 永远不驱逐 NodeHealth 自身的诊断压测 Pod。

#### 3. 测试方案
- 单测覆盖：全局 `DryRun=false` + 单池 `DryRun=true` 仅跳过该池节点打污点与建 Job，不影响另一池正常隔离；全局 `DryRun=true` + 单池 `DryRun=false` 仍强制演练；单池 `drain.enabled=false` 跳过驱逐；全局未开 Drain 时 Policy 开 Drain 报 `SecurityPolicyViolation`；`defaultProfile` 拼错返回 `InvalidSpec`；`shouldSkipPodForDrain` 在任意命名空间下跳过带 `ManagedByLabel=ManagedByValue` 的诊断 Pod。

---

### N4：外部通知全生命周期闭环增强（P1）

#### 1. 问题与代码证据
1. **生命周期事件断链**：`internal/notify/webhook.go:80-83` 仅定义了 4 类事件（`NodeQuarantined`、`QuarantineBlockedByBudget`、`DiagnosticFailed`、`NodeDrained`）。而且 `cmd/main.go:527` 显式写了 `if result == "succeeded"`，导致 **Drain 超时（`result == "timeout"`）完全不触发 Webhook**！此外，当节点经 L1 `autoClearHealthy` 恢复、经 `action: Verify` 复检放行或触发震荡熔断时，外部工单系统/CMDB 收不到闭环通知，只能靠人工关闭故障单。
2. **缺少池名路由字段与标准鉴权头**：`EventPayload`（`webhook.go:106-117`）缺少 `policy`（节点所属池名）字段；企业内部告警网关/自动化流水线通常要求 `Authorization: Bearer <token>` 或静态路由头，而非仅支持 `X-NodeHealth-Signature`。

#### 2. 接口与实现设计
1. **补全标准事件常量（`internal/notify/webhook.go`）**：
   - 保留原有 4 类默认事件不变（100% 向后兼容），新增事件类型：
     - `EventNodeDrainTimeout = "NodeDrainTimeout"`（默认加入 `DefaultEvents()`，修复 `cmd/main.go:527` 超时静默丢失问题）
     - `EventNodeRecovered = "NodeRecovered"`（L1 自动恢复或 `action: Verify` 复检解封时触发，默认加入或按需订阅）
     - `EventNodeFlappingDetected = "NodeFlappingDetected"`（触发震荡熔断停止自动诊断时触发）
     - `EventNodeSuspected = "NodeSuspected"`（可选事件，默认不订阅，供精细化监控消费）
2. **扩展 `EventPayload`**：增加 `Policy string \`json:"policy,omitempty"\`` 字段，方便下游按池分群路由或分发不同硬件修复流水线。
3. **支持只读 Secret 鉴权头热加载**：
   - 新增 `--webhook-auth-header-file`（Helm：`controller.webhook.authHeaderSecretName` / `authHeaderSecretKey`），文件内容为完整 HTTP 鉴权头值（如 `Bearer <token>`），复用 `currentSecret()` 的 `mtime` 热轮换机制写入 `Authorization` 请求头，严禁出现在命令行、环境变量或日志中。
4. **架构去耦合约束**：坚持**不在控制器内硬编码飞书/企微/Slack/PagerDuty 私有报文格式**，保持单一标准 JSON Webhook 契约，在 `docs/configuration.md` 补充轻量 Adapter 接入指引。

#### 3. 测试方案
- `internal/notify/webhook_test.go` 补充新事件过滤、`Policy` 字段序列化、`Authorization` 热轮换与错误日志脱敏测试；`drain_controller_test.go` 与 `features_test.go` 补充 `NodeDrainTimeout` / `NodeRecovered` / `NodeFlappingDetected` 通知断言。

---

### N5：新节点上线自动预检（Onboarding Burn-in）与周期巡检范式（P1）

#### 1. 背景与痛点
大规模 GPU 集群扩容或节点返修重新上架时，常存在隐性硬件亚健康（单卡算力跌落、NVLink 降速、IB 端口速率异常、显存坏块）。若直接开放调度，首个落上去的大模型训练任务会被直接拖死。行业主流实践（如 NVIDIA NVSentinel、云厂商 GPU Burn-in 流水线）要求节点**先压测验收通过再开放业务调度**。

#### 2. 轻量解耦实施方案（零新 CRD、零内置 Cron 调度器）
1. **上线自动预检（Onboarding Auto-Verify）**：
   - 约定节点上架时由基础设施初始化脚本（cloud-init / kubelet `--register-with-taints`）预设永久隔离污点 `scclabs.dev/node-unhealthy=onboarding:NoSchedule` 与注解 `nodehealth.scclabs.dev/auto-verify: "true"`。
   - 在 `NodeConditionReconciler`（或独立轻量逻辑）中新增可选开关 `--enable-auto-verify`（默认 `false`）：当检测到节点同时携带 `unhealthyTaintKey`、注解 `nodehealth.scclabs.dev/auto-verify: "true"`、无活跃 L1 异常 `NodeCondition` 且尚无未终结的 `Verify` 报告时，自动创建一个确定性命名的 `NodeReport`（`action: Verify`, `reason: OnboardingVerify`, `source: nodehealth-onboarding`），并在创建后清除 `auto-verify` 注解避免重复触发。
   - 后续压测排队、单节点去重、多指标校验、通过即移除污点开放调度、失败则维持隔离并发送 `DiagnosticFailed` Webhook，**100% 复用现有 L3 机制**。
   - RBAC 影响：`NodeReportReconciler` 所在 `ClusterRole` 为 `nodereports` 补充 `create` 权限（经 `make manifests generate` 同步）。
2. **空闲节点周期巡检（文档化 `CronJob` 范式，不耦合主控制器）**：
   - 在 `docs/integrations/scheduled-verify-cronjob-example.yaml` 提供官方参考 `CronJob` 示例：按需扫描长时间空闲或指定标签的 GPU 节点并提交 `NodeReport`，避免把复杂定时任务引擎、并发排队限流逻辑塞入控制器进程。

#### 3. 测试方案
- 单测覆盖：开关关闭时忽略注解；节点存在 L1 故障条件时不自动发起 Verify；正常新节点仅生成 1 条 `action: Verify` 报告并移除 `auto-verify` 注解；通过后自动移除 `onboarding` 污点。

---

### N6：运维体验工具化（`kubectl-nodehealth` CLI 与 Helm 生产完备度）（P1）

#### 1. `kubectl-nodehealth` 轻量运维插件（`cmd/kubectl-nodehealth/`）
当前运维人员执行高频操作（查看池水位、追踪故障溯源、维修后发起复检并实时看日志、临时豁免节点）需要拼装多条 `kubectl get/annotate/apply/logs` 命令。建议在仓库内提供独立的零常驻客户端插件（随 Release 同步发布静态二进制，不引入任何控制器运行时依赖）：
- `kubectl nodehealth status [--policy <name>]`：汇总表格展示各 `NodeHealthPolicy` 的 `PoolNodes / Quarantined / BudgetLimit / Utilization`，并列出全部被隔离节点（污点类型、原因、来源、隔离时长、Drain 状态、活跃诊断 Job）。
- `kubectl nodehealth verify <node> [--reason PostRepairVerify] [--watch]`：一键创建 `action: Verify` 的 `NodeReport`，开启 `--watch` 时自动跟踪阶段流转并流式输出诊断 Pod 日志，直到输出最终指标与判决。
- `kubectl nodehealth exempt <node> [--remove]`：安全添加/移除 `nodehealth.scclabs.dev/exempt=true` 注解并打印当前节点状态。
- `kubectl nodehealth report <node> --reason <reason> [--severity Suspected|Confirmed] [--skip-diagnostic]`：快速手工提交诊断或封锁报告。

#### 2. Helm Chart 生产部署参数补齐
对标生产级 Kubernetes Operator Helm Chart，补齐 `charts/nodehealth/templates/deployment.yaml` 与 `values.yaml` 的常见部署字段：
- `imagePullSecrets: []`（用于拉取私有仓库中的控制器自身镜像；注意区分于 `controller.diagnosticImagePullSecrets`）
- `podAnnotations: {}`、`podLabels: {}`
- `priorityClassName: ""`（高优控制面保障，如 `system-cluster-critical`）
- `affinity: {}` 与 `topologySpreadConstraints: []`（多副本 `replicaCount >= 2` 时防止主备调度至同一物理机）
- `charts/nodehealth/values.schema.json`：对布尔、整数范围（如 `maxUnhealthyPercent: 0..100`）、枚举（`diagnosticMetricOperator: gte|lte`）做 Helm 静态 Schema 校验，安装前即拦截参数拼写错误。

---

### N7：超大规模水平分片（`--shard-selector`）与全链路工程质量门禁（P1）

#### 1. 实现真正的 Informer 源头水平分片（`--shard-selector`）
- 早在 `architecture-hardening-and-optimization-plan.md:142` 就提出过水平分片构想，但 `cmd/main.go` 至今未落地。
- 实现极其轻量（约 25 行代码）：新增 `--shard-selector`（如 `topology.kubernetes.io/zone=az-a`），在 `buildManagerOptions`（`cmd/main.go:395`）中将其附加到 `&corev1.Node{}` 的 `cache.ByObject.Label` 上，并要求与独立的 `--leader-election-id` 搭配部署。
- **收益**：单副本仅 List/Watch 本分片节点，内存、CPU 与 API Server Watch 扇出按分片数线性下降，支撑跨可用区/超十万节点级部署。

#### 2. 补齐真实 API Server 级控制器集成测试与 CI 门禁缺口
1. **升级 `test/contract/` 为完整 `envtest` 控制器集成测试**：
   - 在现有 CRD CEL 契约测试基础上，新增测试套件直接启动 `ctrl.Manager` + 4 个 Reconciler 连接真实 `kube-apiserver` + `etcd`，端到端验证：
     - L1 故障隔离与 `ConditionHoldDuration`；
     - B8 并发多 `Suspected` 报告严格仅创建 1 个诊断 Job；
     - `NodeHealthPolicy` 热更新保留乐观预留；
     - `NodeDrainReconciler` 乐观锁防重复 `NodeDrained`；
     - `NodeReport` Finalizer 与 TTL GC。
2. **修复 CI 与发布流水线门禁漏洞**：
   - `.github/workflows/test.yml`：补齐 `make helm-lint` 步骤，并将测试升级为 `go test ./... -race -count=1`（与 `AGENTS.md` 提交前校验对齐）。
   - `.github/workflows/release.yml`：在 `image` 发布任务之前强制串联 `make lint`、`make helm-lint`、`make test-contract`，杜绝未经全套门禁校验即发版。

---

## 3. 第二部分：建议移除的东西（R1–R10）

### 3.1 清理与移除总览表

| 编号 | 建议移除对象 | 优先级 | 破坏性评估 | 精确代码/文件位置 | 净收益 |
| --- | --- | --- | --- | --- | --- |
| **R1** | 三大控制器中与 `PolicyStore` 并存的 **28 个单池双轨字段**、双分支逻辑与 `buildDiagnosticJob` 变长兼容参数 | **P0** | 零外部破坏（`internal/` 包） | `internal/nodehealth/node_controller.go:51-77,227-240,277-281,326-336`；`report_controller.go:108-160,792-881`；`drain_controller.go:97-99,242-248`；`diagnostic_job.go:524-528`；`cmd/main.go:449-525` | 净删 ~350–400 行冗余代码，彻底消灭生产与单测路径分叉 |
| **R2** | `internal/metrics/metrics.go` 废弃的 `_ client.Reader` 参数、未读取的 `Collector` 死字段与冗余双接口 | **P0** | 零外部破坏（`internal/` 包） | `internal/metrics/metrics.go:195-203,231-257,296-297,321-331`；`cmd/main.go:620`；`internal/nodehealth/tracker.go:447-456` | 清除死代码、迷惑性参数与分配 map 的冗余采集路径 |
| **R3** | 仅测试使用的重复函数与全集群 `NodeList` 危险回退 | **P0** | 零外部破坏（`internal/` 包） | `internal/nodehealth/report_controller.go:930-934`（`ReportEventPredicate`）；`measure.go:142-169`（`ParseDiagnosticMetric`）；`rules.go:369-399`（`Tracker == nil` 全集群 `List`） | 消除重复维护面，彻底封堵误触发全集群 `NodeList` 的性能地雷 |
| **R4** | `docs/` 下 **3 份已完成且严重过时的历史规划文档（771 行）** | **P0** | 零破坏（Git 历史永久留存） | `docs/suggested-features-implementation-plan.md`；`docs/architecture-hardening-and-optimization-plan.md`；`docs/v2-deep-simplification-and-hardening-plan.md` | 消除与 `v0.3.0` 代码相矛盾的文档噪音，防止误导贡献者与 Agent |
| **R5** | `NetworkPolicy` 在未配置 Webhook 时的无条件 TCP `443` 出站放行规则 | **P0** | 低风险（收紧至预期安全语义） | `charts/nodehealth/templates/networkpolicy.yaml:50-56`；`charts/nodehealth/values.yaml:46-48` | 封堵仅开 `NetworkPolicy` 未开 Webhook 时的意外全网 443 出站洞 |
| **R6** | `Dockerfile` 中强制全量重编标准库的 `-a` 编译参数 | **P1** | 零破坏 | `Dockerfile:13` | 显著加速镜像构建并减小产物体积（配合 `-trimpath -ldflags="-s -w"`） |
| **R7** | `leaderElection=false` 时的多余 `leases` RBAC 权限 + `ServiceMonitor` 未声明幽灵参数/默认跳过校验治理 | **P1** | 低风险（补全显式配置与文档） | `hack/sync-helm-rbac.sh:74-76`；`charts/nodehealth/templates/rbac.yaml:118-120`；`servicemonitor.yaml:25-39`；`values.yaml:25-32` | 严格贯彻最小权限 RBAC，对齐模板与 `values.yaml` 契约 |
| **R8** | 冻结 53 个 CLI Flags 的策略面膨胀，规划长尾策略 Flag 收敛至 `NodeHealthPolicy` | **P1** | 向后兼容（先冻结后弃用） | `cmd/main.go:128-233`；`charts/nodehealth/values.yaml:50-100` | 遏制五处同步修改的配置维护爆炸，降低用户心智负担 |
| **R9** | 面向 `v1beta1` 的 CRD 冗余字段计划弃用（`Status.Metric`、单指标阈值的统一收口等） | **P2** | `v1alpha1` 保持兼容，`v1beta1` 移除 | `api/v1alpha1/nodereport_types.go:133-138`；`api/v1alpha1/nodehealthpolicy_types.go:139-148` | 为 API 迈向稳定版扫清历史冗余字段 |
| **R10** | 明确“**不应移除**的保护性设计”与“**不应引入**的反模式功能” | — | 防误删、防架构腐化 | `rules.go:78`、`cache.go`、`diagnostic_job.go`、`docs/integrations/npd-rules-example.yaml` | 守住单职责、低内存、去耦合与零误封红线 |

---

### 3.2 逐项移除与清理实施方案

#### R1：彻底移除三大控制器中的 28 个单池双轨字段与双分支代码（P0）
- **现状证据**：
  - `cmd/main.go:584-616` 启动时已将全部 CLI 默认配置编译为 `policyStore` 并注入三大控制器，但 `cmd/main.go:449-525` 仍重复传递了二十余个单池字段——且 `cmd/main.go:467-501` 已发生**遗漏传参**（未传入 `DiagnosticAcceleratorResource`、`DiagnosticCPULimit`、`DiagnosticMemoryLimit`），证明双轨字段在生产中已是死路径且正在腐化。
  - 三大控制器结构体上当前残留的 **28 个冗余单池字段**：
    - `NodeConditionReconciler`（5 个，`node_controller.go:51-77`）：`UnhealthyConditions`、`PoolSelector`、`Budget`、`AutoClearHealthy`、`ConditionHoldDuration`。
    - `NodeReportReconciler`（22 个，`report_controller.go:108-160`）：`MinDistinctTasks`、`AggregationWindow`、`PoolSelector`、`Budget`、`DiagnosticImage`、`DiagnosticCommand`、`DiagnosticGPUCount`、`DiagnosticAcceleratorResource`、`DiagnosticCPULimit`、`DiagnosticMemoryLimit`、`DiagnosticShmSize`、`DiagnosticExtraResources`、`DiagnosticAllowIPCLock`、`DiagnosticHostNetwork`、`DiagnosticImagePullSecrets`、`DiagnosticTimeoutSeconds`、`MinMetricValue`、`MetricOperator`、`DiagnosticCooldown`、`FlappingWindow`、`MaxDiagnosticsPerWindow`、`UnhealthyConditions`。
    - `NodeDrainReconciler`（1 个，`drain_controller.go:97-99`）：`PoolSelector`。
  - `internal/nodehealth/diagnostic_job.go:524-528` 的 `buildDiagnosticJob(..., profiles ...DiagnosticProfileConfig)` 仅为兼容旧单测保留变长回退。
- **清理步骤**：
  1. 要求 `NodeConditionReconciler`、`NodeReportReconciler`、`NodeDrainReconciler` 统一强制依赖 `Policies *PolicyStore`（`SetupWithManager` 中校验 `r.Policies != nil` 并快速失败）；删除上述 28 个单池字段及 `resolvePolicy`、`defaultProfileConfig`、`effectiveMinDistinctTasks`、`effectiveAggregationWindow`、`relevantConditionChanged` 中的 `r.Policies == nil` 双分支代码。
  2. 将 `buildDiagnosticJob` 签名简化为显式接收 `prof DiagnosticProfileConfig`。
  3. 同步精简 `cmd/main.go:449-525` 控制器组装代码（仅传运行态字段如 `Client`/`APIReader`/`Policies`/`Notifier`/`DryRun`/`ReportTTL`/`DiagnosticNamespace`/`ExtraTolerationKeys`/`MaxConcurrentReconciles` 等）。
  4. 将 `nodehealth_test.go`、`features_test.go`、`drain_controller_test.go`、`security_perf_test.go`、`scale_bench_test.go` 中直接赋值散落字段的测试用例统一迁至 `NewStaticPolicyStore(ResolvedPolicy{...})`（并可提供轻量测试构造器 `newTestReportReconciler(...)` 保持单测可读性）。

#### R2：移除 `internal/metrics/metrics.go` 废弃参数、死字段与冗余双接口（P0）
- **现状证据**：
  - `metrics.Register(_ client.Reader, nodeStats NodeStatsProvider, reportStats ReportStatsProvider, unhealthyKey, suspectedKey string)`（`metrics.go:231-236`）：
    - 第 1 个参数 `_ client.Reader` 已彻底废弃，却仍要求 `cmd/main.go:620` 传入 `mgr.GetCache()`；
    - 第 4、5 个参数 `unhealthyKey, suspectedKey` 写入 `Collector.UnhealthyTaintKey` 与 `Collector.SuspectedTaintKey`（`metrics.go:296-297`），但这两个字段在 `metrics.go` 全文**从未被读取过一次**！
  - `ReportStatsProvider`（分配新 map）与 `FastReportStatsProvider`（无分配读取）双接口并存（`metrics.go:195-203, 321-331`），生产唯一实现 `ReportTracker` 已支持零分配按 Phase 原子读。
- **清理步骤**：
  1. 精简 `metrics.Register(nodeStats NodeStatsProvider, reportStats ReportStatsProvider)`，删除 `_ client.Reader` 与 `unhealthyKey, suspectedKey` 参数，并删除 `Collector` 上的 `UnhealthyTaintKey`/`SuspectedTaintKey` 死字段；同步更新 `cmd/main.go:620`。
  2. 合并 `ReportStatsProvider` 与 `FastReportStatsProvider` 为单一零分配接口 `ReportStatsProvider { ReportPhaseCount(phase nhv1alpha1.NodeReportPhase) int }`，移除 `Collector.Collect` 的 map 回退分支、`ReportTracker.ReportPhaseCounts()`（`tracker.go:447-456`）及 `metrics_test.go` 中的 `stubMapReportStats` 历史回退测试。

#### R3：移除仅测未用函数与危险全集群 `NodeList` 回退（P0）
- **现状证据与清理动作**：
  1. **移除 `ReportEventPredicate()`（`internal/nodehealth/report_controller.go:930-934`）**：生产零调用，仅 `security_perf_test.go:426` 调用一次，且因构造空接收者导致 `ReportTTL == 0` 语义失真。删除该函数并将测试改为调用 `(&NodeReportReconciler{}).EventPredicate()`。
  2. **去重 `ParseDiagnosticMetric`（`internal/nodehealth/measure.go:142-169`）**：生产代码（`diagnostic_job.go:699`）全部调用 `ParseAllDiagnosticMetrics`，`ParseDiagnosticMetric` 仅在测试和基准测试中使用，与 `ParseAllDiagnosticMetrics` 维护两套几乎相同的扫描逻辑。建议移除 `ParseDiagnosticMetric`（并将 `BenchmarkParseDiagnosticMetric` 替换为覆盖真实生产热路径的 `BenchmarkParseAllDiagnosticMetrics`），消除基准测试与生产热路径脱节。
  3. **移除 `QuarantineBudget.CanQuarantine` 中 `b.Tracker == nil` 的全集群 `NodeList` 回退（`internal/nodehealth/rules.go:369-399`）**：该 30 行回退会在未注入 `PoolTracker` 时对全集群执行 `c.List(ctx, &list)`，违背 100k 节点内存与 API 性能红线。随着 R1 强制所有路径统一走 `PolicyStore`（必含 `*PoolTracker`），将 `b.Tracker == nil` 改为明确 fail-closed 错误返回（拒绝隔离而非全量 List），同时将 `CanQuarantine` 签名精简为不再需要传入 `client.Reader`。

#### R4：移除 `docs/` 下 3 份已完成且过时的历史实施方案文档（P0）
- **现状证据**：
  - `docs/suggested-features-implementation-plan.md`（391 行）— F1–F8 已在 PR #4 全部落地，正文仍声称项目缺少 `--dry-run`、`ServiceMonitor`、`NodeHealthPolicy`、Safe Drain 和 Webhook。
  - `docs/architecture-hardening-and-optimization-plan.md`（225 行）— v1 架构硬化已在 PR #5 全部落地，正文仍描述已被删除的 NPD Subchart 与全集群 Pod Cache。
  - `docs/v2-deep-simplification-and-hardening-plan.md`（155 行）— v2 性能优化与 B8–B10 已在 PR #6 全部落地，正文仍称 `report_controller.go` 为 1,575 行未拆分。
- **清理动作**：
  - 直接从工作树 `docs/` 中删除上述 3 份已完成的历史设计文档（完整历史通过 Git 提交与 PR #4/#5/#6 永久可追溯）。
  - 确立文档治理纪律：后续所有阶段性规划文档在全部里程碑合入主分支后随收尾 PR 清理，`docs/` 目录始终保持为当前发布版本的**唯一可信真相源**（仅保留面向用户的 `crd-reference.md`、`configuration.md`、`security.md`、`observability.md`、`integrations/*`、`dashboards/*` 及处于活跃执行中的当前规划文档）。

#### R5：移除 `NetworkPolicy` 无 Webhook 时的宽泛 443 出站规则（P0）
- **现状证据**：`charts/nodehealth/templates/networkpolicy.yaml:50-56` 在 `webhookCIDRs` 为空且 `webhookPorts` 非空（而 `values.yaml:46-47` 默认即为 `webhookPorts: [443]`）时，即使 `controller.webhook.url` 为空（未启用 Webhook），也会渲染出一条无目标限制的 TCP `443` Egress 规则。若运维将 `apiServerPorts` 收紧为 `[6443]`，该默认规则会意外绕过限制放行全网 443 出站。
- **清理动作**：
  - 在 `charts/nodehealth/templates/networkpolicy.yaml:38-56` 外层增加条件 `{{- if or (and .Values.controller.webhook .Values.controller.webhook.url) .Values.networkPolicy.webhookCIDRs }}`，仅在实际启用 Webhook 或显式声明 CIDR 时渲染 Webhook 出站规则；并补充 `helm template` 单测/校验确认未配置 Webhook 时不产生多余 443 Egress。

#### R6：移除 `Dockerfile` 中的 `-a` 标记并优化编译参数（P1）
- **现状证据**：`Dockerfile:13` 当前为 `go build -a -o nodehealth cmd/main.go`。`-a` 强制抛弃并重新编译全部标准库包，在多架构（`linux/amd64,linux/arm64`）QEMU 构建下显著拉长发布时间。
- **清理动作**：移除 `-a`，改为：
  ```dockerfile
  RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
      go build -trimpath \
      -ldflags="-s -w -X github.com/scclabs/nodehealth/internal/version.Version=${VERSION} -X github.com/scclabs/nodehealth/internal/version.Commit=${COMMIT}" \
      -o nodehealth ./cmd
  ```

#### R7：移除 `leaderElection=false` 时的多余 `leases` 权限并收敛 `ServiceMonitor` 配置漂移（P1）
- **现状证据**：
  1. `hack/sync-helm-rbac.sh:74-76` 无条件向命名空间 `Role` 写入 `coordination.k8s.io/leases` 完整权限，即使 `leaderElection: false` 亦然。
  2. `charts/nodehealth/templates/servicemonitor.yaml:25,35` 引用了 `.Values.metrics.serviceMonitor.scheme` 和 `.Values.metrics.serviceMonitor.bearerTokenFile`，但 `values.yaml:25-32` 与 `charts/nodehealth/README.md` 均未声明；同时 lines 29–34 在未配 `tlsConfig` 时静默回退 `insecureSkipVerify: true`。
- **清理动作**：
  1. 修改 `hack/sync-helm-rbac.sh` 为 `leases` 规则添加 `{{- if .Values.leaderElection }}` 包裹，运行 `make manifests generate` 重新生成 `charts/nodehealth/templates/rbac.yaml`（严格遵守不手改生成文件红线）。
  2. 在 `values.yaml` 与 `charts/nodehealth/README.md` 中补齐 `scheme`、`bearerTokenFile` 字段声明（或移除未文档化的隐式键），并在 `ServiceMonitor` 启用但未配 `tlsConfig` 时通过 `NOTES.txt` 输出明确的生产 TLS 安全提示。

#### R8：冻结并收敛 53 个 CLI Flags 的配置面膨胀（P1）
- **现状证据**：`cmd/main.go:128-233` 已累计 **53 个 CLI Flag**，其中过半属于节点池策略参数（同时在 `cmd/main.go`、`values.yaml`、`deployment.yaml`、`charts/README.md`、`NodeHealthPolicy` CRD 五处重复维护）。
- **收敛原则与移除路线**：
  1. **立即冻结策略类 CLI Flag 增量**：本方案 N1/N3 新增的全部精细化策略字段（`metricRules`、`env`、`acceleratorResource` 每池覆盖、`tmpSizeLimit`、单池 `dryRun`、每池 `drain`）**仅在 `NodeHealthPolicy` CRD 提供**，严禁再同步新增全局 CLI Flags 与 `values.yaml` 顶层扁平字段。
  2. **明确全局 Flag 的永久边界**：仅保留 ① 进程运维与性能参数（`--metrics-*`、`--health-probe-*`、`--leader-elect*`、`--kube-api-*`、`--max-concurrent-*`、`--shard-selector`、`--report-ttl`、`--webhook-*`、`--cluster-name`）；② 全局安全上限与总开关（`--dry-run`、`--allow-control-plane`、`--enable-drain`、`--allowed-diagnostic-image-prefixes`、`--diagnostic-allow-ipc-lock`、`--diagnostic-host-network`）；③ 零 CRD 快速上手所需的最小默认池参数。
  3. **长尾 Flag 弃用评估（v0.5+ → v1.0）**：在提供 Helm 内置默认 `NodeHealthPolicy` 可选模板后，评估将高定制化单池诊断 Flag（如 `--diagnostic-shm-size`、`--diagnostic-extra-resources`、`--diagnostic-image-pull-secrets`、`--diagnostic-metric-operator`）标记为 `Deprecated`，最终收口到 CRD 管理。

#### R9：面向 `v1beta1` 的 CRD 冗余字段弃用路线（P2）
- **`NodeReportStatus.Metric`（`api/v1alpha1/nodereport_types.go:133-138`）**：恒等于 `Metrics[len(Metrics)-1]`，在 `v1alpha1` 保持写入与兼容，在类型注释与 `docs/crd-reference.md` 标注 `Deprecated in favor of status.metrics`，计划在升级 `v1beta1` 时移除。
- **`DiagnosticProfile.MinMetricValue` + `MetricOperator`（`api/v1alpha1/nodehealthpolicy_types.go:139-148`）**：N1 落地 `MetricRules` 后，作为单指标向后兼容配置在 `v1alpha1` 保留，并在 `v1beta1` 评估统一收口为 `metricRules`。
- **`NodeReport` 中 `action: Verify` 的无效字段约束**：在 `v1alpha1`（或 `v1beta1`）补充 CEL 提示/校验，避免用户对 `action: Verify` 误填 `severity: Confirmed` 或 `taskRef` 产生行为困惑。

#### R10：明确“不应移除”的保护机制与“不应引入”的反模式清单

为防止精简过程中误伤核心护栏，或功能演进过程中破坏项目极简定位，明确以下边界：

1. **严禁移除的保护性设计**：
   - `legacyMasterRoleLabel`（`node-role.kubernetes.io/master`，`rules.go:78`）：仅 2 行零开销，保障旧版集群控制面节点绝不被误封。
   - `TransformNodeForCache` / `TransformPodForCache`（`cache.go`）：100k 节点低内存基石，不可移除或无界放宽。
   - `APIReader` 直连回退与 `diagCacheSyncGrace`（`diagnostic_job.go:182, 290-310`）：真实集群根治 B8 并发重复建 Job 的关键机制，不可退回纯 Informer Cache。
   - `docs/integrations/npd-rules-example.yaml`：NPD 解耦后的唯一标准规则参考（反而建议顺手补充常见致命硬件 Xid，如 `69`、`92`、`119`、`120`、`140`、`149`）。
   - `v1alpha1` 已发布 CRD 字段：在未推出 `v1beta1` 转换版本前，严禁直接删除已发布 CRD 字段破坏存量集群升级。
2. **明确不引入的反模式功能**：
   - **不内嵌硬件采集 Agent**（NPD / DCGM Exporter / IB Exporter）：坚持通过标准 `NodeCondition` 协议解耦。
   - **不直接集成云厂商 API 或 BMC/IPMI 重启换机逻辑**：坚持通过标准 Webhook / `NodeReport` 与外部基础设施自愈系统解耦。
   - **不在控制器内硬编码飞书/企微/Slack/PagerDuty 私有协议模板**：坚持标准 JSON Webhook，由外部轻量 Adapter 适配各家 IM。
   - **不引入全集群 Pod Informer Cache 或自研调度器插件**：坚持百万级 Pod 集群零 Pod Cache 内存开销与标准 `Taint`/`NodeAffinity` 协作。
   - **绝不为 `scclabs.dev/node-suspected` 增加任何自动驱逐能力**：死守双污点分层红线，保护存量在途训练任务。

---

## 4. 分阶段实施路线图、架构红线与验收门禁

### 4.1 推荐分阶段落地节奏

1. **Phase 1（`v0.3.1` — 消债清理与 P0 缺陷止血，零 CRD 破坏）**：
   - **清理项**：**R1**（删除 28 个单池双轨字段并统一 `NewStaticPolicyStore`）+ **R2**（精简 `internal/metrics` 死字段与双接口）+ **R3**（删除 `ReportEventPredicate`、`ParseDiagnosticMetric` 与全集群 `NodeList` 回退）+ **R4**（清理 3 份过期历史规划文档）+ **R5**（收紧 `NetworkPolicy` 443 出站）+ **R6**（移除 `Dockerfile -a`）+ **R7**（条件化 `leases` RBAC 与 `ServiceMonitor` 对齐）。
   - **止血项**：**N1 子项**（`buildDiagnosticJob` 默认挂载有界 `/tmp` `EmptyDir` + 修复 `deployment.yaml` 空串关闭限额缺陷）+ **N3 子项**（Safe Drain 无条件跳过自身诊断 Pod + `defaultProfile` 拼写严校验）+ **N7 子项**（补齐 CI `make helm-lint`、`-race` 与 Release 全量门禁）。
2. **Phase 2（`v0.4.0` — 生产多池治理与可观测闭环）**：
   - 落地完整 **N1**（`MetricRules`、`Env`、每池 `AcceleratorResource` / `CPULimit` / `MemoryLimit`）、**N2**（Per-Pool 指标、修复多池熔断告警、`readyz` 缓存同步、`build_info`、Grafana Dashboard）、**N3**（单池灰度 `dryRun`、每池 `drain` 策略与安全上限护栏）、**N4**（补齐 `NodeDrainTimeout`/`NodeRecovered`/`NodeFlappingDetected` 事件、`policy` 字段与 Auth Header 热加载）、**R8**（冻结策略类 CLI Flags 增量）。
3. **Phase 3（`v0.5.0` — 运维生态与超大规模扩展）**：
   - 落地 **N5**（Onboarding 自动预检与周期巡检 `CronJob` 示例）、**N6**（`kubectl-nodehealth` CLI 插件 + Helm 生产部署字段与 `values.schema.json`）、**N7**（`--shard-selector` 水平分片 + `envtest` 完整控制器集成测试）。
4. **Phase 4（`v1beta1` 演进）**：
   - 按 **R9** 执行 `NodeReportStatus.Metric` 与单指标阈值字段的正式弃用和 API 版本升级。

### 4.2 跨阶段研发红线检查清单

所有变更合入前必须逐项满足：

1. **严禁手工修改自动生成文件**：凡涉及 `api/v1alpha1/*_types.go`、`+kubebuilder:rbac` 或 `hack/sync-helm-*.sh` 的变更（N1、N3、N5、R7），必须通过 `make manifests generate` 重新生成 `config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`charts/nodehealth/templates/crd.yaml`、`charts/nodehealth/templates/rbac.yaml`、`charts/nodehealth/templates/metrics-auth-rbac.yaml` 与 `zz_generated.deepcopy.go`。
2. **双污点严格分层**：`scclabs.dev/node-suspected` 仅拦截新调度、严禁任何驱逐动作；`scclabs.dev/node-unhealthy` 表示确诊硬件故障。
3. **爆炸半径熔断不可绕过**：所有自动打污点路径必须经对应池的 `PoolTracker` + `QuarantineBudget` 乐观预留校验；Dry-Run（含单池 `dryRun`）严禁遗留未释放预留。
4. **安全上限不可越权**：`NodeHealthPolicy` 中的 `hostNetwork`、`allowIPCLock`、`image`、`drain.enabled` 与 `dryRun` 均不得突破控制器全局启动安全护栏。
5. **100k 规模性能不退化**：所有新增 Per-Pool Prometheus Gauge 保持无锁 O(P) 采集；稳态节点心跳剪枝维持 `< 200ns/op, 0 allocs/op`；Safe Drain 严禁重新引入全集群 Pod Informer Cache。
6. **日志规范**：所有新增与修改日志严格遵循首字母大写、结尾不加句号、明确指明对象类型、键值对成对平衡。

### 4.3 强制提交前验收门禁

每个阶段 PR 提交前必须全部通过：

```bash
make manifests generate fmt vet
make lint
make test
go test ./... -race -count=1
go test ./internal/nodehealth -run=^$ -bench="Benchmark(NodeHeartbeatPredicate100k|PolicyStoreHeartbeat100k|PolicyStoreResolve100k)" -benchmem
make helm-lint
make test-contract
```
