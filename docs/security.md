# 安全与隔离架构

NodeHealth 面向大规模生产 GPU/RDMA 集群设计，从权限边界、爆炸半径熔断、诊断容器沙箱、外部通信防护到网络安全全面遵循最小权限与纵深防御原则。

---

## 最小权限 RBAC

Helm Chart 默认创建的权限严格区分集群级与命名空间级作用域：

- **`ClusterRole`（集群级最小权限）**：
  - `nodes`：`get`、`list`、`watch`、`patch`（不授予 `create` / `delete` / `update`）
  - `events`（`""` 与 `events.k8s.io`）：`create`、`patch`
  - `nodereports`（含 `status`、`finalizers`）：完整读写、`create`（用于 `--enable-auto-verify`）与 `delete`（用于终态 TTL 自动回收）
  - `nodehealthpolicies`：仅只读（`get`、`list`、`watch`）及 `status` 更新
- **按需授予的驱逐与选主权限**：仅在显式开启 `controller.drain.enabled=true` 时，才向 `ClusterRole` 追加集群级 `pods`（仅 `list`，严格最小权限）与 `pods/eviction`（`create`）权限；仅在 `leaderElection=true` 时，才向命名空间 `Role` 授予 `coordination.k8s.io/leases` 权限。
- **`Role`（严格收敛至控制器部署命名空间）**：
  - `batch/jobs`（`create`、`delete`、`get`、`list`、`watch`）
  - `pods`（`get`、`list`、`watch`）与 `pods/log`（`get`）
  - `coordination.k8s.io/leases`（选主锁管理）

---

## 爆炸半径熔断与控制面保护

- **强制 `QuarantineBudget` 熔断**：所有自动施加隔离污点的操作（L1 快路与 L2/L3 链路）均必须通过 `QuarantineBudget` 校验（默认池内上限 `5%`，小池保底 `1` 台），严禁绕过熔断器封锁节点。
- **O(1) 计数、乐观预留与乐观锁 Patch 防并发覆盖**：`PoolTracker` 通过 Informer 维护 O(1) 节点池与隔离计数，在执行 `Node` `Patch` 前写入并发互斥的乐观预留，消除 Informer 传播延迟导致的并发超额封锁；所有对 `Node` 污点与注解的写入均强制采用 `MergeFromWithOptimisticLock` 乐观锁，并发冲突自动重试而非静默覆盖其他控制器的修改。
- **控制面节点保护**：默认拒绝隔离带有 `node-role.kubernetes.io/control-plane` 或 `node-role.kubernetes.io/master` 标签的节点（仅当显式配置 `--allow-control-plane` / `controller.allowControlPlane=true` 时覆盖），并在启动时严格校验 `poolSelector` 语法。
- **双污点严格分层**：`scclabs.dev/node-suspected` 仅拦截新调度、严禁触发驱逐；`scclabs.dev/node-unhealthy` 表示确诊硬件故障。

---

## 诊断 Job 沙箱隔离与供应链约束

- **最小权限容器沙箱**：诊断 `Job` 默认设置 `automountServiceAccountToken: false`、`enableServiceLinks: false` 与 `shareProcessNamespace: false`，启用 `seccompProfile: RuntimeDefault`、`allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true`（配默认 `256Mi` 有界 `/tmp` `EmptyDir`）与 `capabilities.drop: ["ALL"]`；支持通过 `--diagnostic-run-as-non-root` / `--diagnostic-run-as-user` 强制非 root 执行；仅当用户显式开启 `allowIPCLock` / `hostNetwork` 时才放行对应 RDMA 压测能力，且 `NodeHealthPolicy` 不可越权超过全局控制器安全上限（含 `drain.enabled`、`dryRun` 与 `runAsNonRoot` 护栏）。
- **精确节点调度**：诊断 Pod 仅通过 `NodeAffinity` 定向调度至目标节点，并只容忍隔离污点与显式配置的 `extraTolerationKeys`。
- **镜像前缀白名单**：支持通过 `--allowed-diagnostic-image-prefixes`（`controller.allowedDiagnosticImagePrefixes`）限制全局及所有 `NodeHealthPolicy` 允许拉取的诊断镜像前缀，防止策略配置引用未授权镜像。
- **无 Shell 直连执行**：`DiagnosticProfile.args`（或多元素 `command`）支持直接执行二进制及参数，避免经过 `/bin/sh -c` 引入命令注入面。
- **资源硬天花板与超时护栏**：默认注入 CPU/内存 `Limits`（`--diagnostic-cpu-limit` 默认 `"2"`、`--diagnostic-memory-limit` 默认 `"2Gi"`），并通过 `--diagnostic-max-cpu-limit`（默认 `"16"`）、`--diagnostic-max-memory-limit`（默认 `"32Gi"`）、`--diagnostic-max-tmp-size-limit`（默认 `"2Gi"`）与 `--diagnostic-max-shm-size`（默认 `"16Gi"`）强制限制所有 `NodeHealthPolicy` 的资源申请上限并阻止设 `"0"` 取消限制；`timeoutSeconds` 受 CRD 校验上限 `86400` 秒及数组元素长度约束保护。
- **CRD 不可变与防绕过校验**：`NodeReport.spec` 创建后受 CEL 约束不可变（`self == oldSelf`），且强制禁止 `action: Verify` 与 `skipDiagnostic: true` 组合绕过维修后复检压测。

---

## Webhook SSRF 防护与凭据安全

- **强制 HTTPS 与禁止重定向**：默认仅接受 `https://` 目标地址（除非显式开启 `--webhook-allow-http`），并始终禁用 HTTP 3xx 重定向跟踪。
- **拨号层 IP 校验与禁用隐式代理（防 SSRF / DNS Rebinding）**：Webhook 客户端默认禁用 `HTTP_PROXY`/`HTTPS_PROXY` 环境变量代理，确保所有出站连接直达 `net.Dialer.Control` 阶段对解析后的真实目标 IP 执行拦截，默认阻断回环、RFC1918/ULA 私网、链路本地/云元数据（如 `169.254.169.254`）、未指定及组播地址；内网部署可通过 `--webhook-allow-private-ips`（`controller.webhook.allowPrivateIPs`）按需放行私网/回环 IP，链路本地与云元数据地址始终保持阻断。
- **签名与鉴权凭据保护**：HMAC-SHA256 签名密钥与可选 `Authorization` 鉴权头均通过 Kubernetes Secret 以只读卷挂载（不通过环境变量或命令行参数传递），通过比对修改时间、文件大小与符号链接目标路径实现可靠热轮换；日志中自动剔除 Webhook URL 中的凭据信息、查询参数与片段。

---

## 网络隔离与安全指标采集

- **`NetworkPolicy`**：开启 `networkPolicy.enabled=true` 后：
  - **控制器入站**：仅放行健康检查端口 `:8081` 与指标端口（`metrics.port`，支持 `networkPolicy.metricsIngressFrom` 限定来源）。
  - **控制器出站**：仅放行目标为 `kube-system`（`networkPolicy.dnsNamespace`）的 DNS（TCP/UDP `53`）、Kubernetes API Server 端口（`networkPolicy.apiServerPorts` / 可选 `apiServerCIDRs`），以及仅在配置 Webhook URL 或 `networkPolicy.webhookCIDRs` 时放行对应 Webhook 端口与 CIDR。
  - **诊断 Pod 独立隔离**：默认随 `networkPolicy.enabled=true` 自动创建 `<release>-nodehealth-diagnostics` `NetworkPolicy`（`networkPolicy.diagnosticPodIsolation.enabled: true`），默认拒绝全部入站与出站流量，阻断诊断容器访问集群内网、API Server 与 `169.254.169.254` 云元数据。
- **控制器容器硬化**：控制器 Pod 默认以非 root 用户运行（`runAsNonRoot: true`），启用只读根文件系统（`readOnlyRootFilesystem: true`）、`seccompProfile: RuntimeDefault`、`allowPrivilegeEscalation: false` 及 `capabilities.drop: ["ALL"]`。
- **安全指标采集**：指标端点默认启用 HTTPS 并通过 `TokenReview` / `SubjectAccessReview` 鉴权；支持通过 `--metrics-cert-dir`（Helm：`metrics.tls.secretName`）挂载正式 CA 签发的 TLS 证书（如 cert-manager Secret），配合 `metrics.serviceMonitor.tlsConfig`（`caFile` 与 `serverName`）完成严格 TLS 证书校验。

## 相关文档

- [CRD 接口参考](crd-reference.md)
- [配置与运维指南](configuration.md)
- [监控指标与可观测性](observability.md)
- [Helm Chart 部署与参数参考](../charts/nodehealth/README.md)
