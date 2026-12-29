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
- **按需授予的驱逐、事件桥接、备机补位与选主权限**：仅在显式开启 `controller.drain.enabled=true` 时，才向 `ClusterRole` 追加集群级 `pods`（仅 `list`，严格最小权限）与 `pods/eviction`（`create`）权限；仅在开启 `controller.eventBridge.enabled=true`（默认开启）时，才向 `ClusterRole` 追加 `events.k8s.io/events` 的 `get`、`list`、`watch` 只读权限（Informer 强制绑定服务端 `FieldSelector: reason=SuspectedNodeFault`）；仅在显式开启 `controller.failover.enabled=true` 时，才向 `ClusterRole` 追加集群级 `pods` 的 `get`、`list`、`watch` 只读权限（配合超精简 ~300B 缓存裁剪与分片剥离，不授予写/删 Pod 权限）；仅在 `leaderElection=true` 时，才向命名空间 `Role` 授予 `coordination.k8s.io/leases` 权限。
- **`Role`（严格收敛至控制器部署命名空间）**：
  - `batch/jobs`（`create`、`delete`、`get`、`list`、`watch`）
  - `pods`（`get`、`list`、`watch`）与 `pods/log`（`get`）
  - `coordination.k8s.io/leases`（选主锁管理）

---

## 爆炸半径熔断与控制面保护

- **强制 `QuarantineBudget` 熔断与疑似子上限预留**：所有自动施加隔离污点的操作（L1 快路与 L2/L3 链路）均必须通过 `QuarantineBudget` 校验（默认池内上限 `5%`，小池保底 `1` 台），严禁绕过熔断器封锁节点；显式配置 `maxUnhealthyPercent: 0` 严格按 `0%` 计算（配合 `minAllowed: 0` 可作为紧急冻结开关，配合 `minAllowed: N` 实现固定台数配额）。可选配置 `maxSuspectedPercent` / `maxSuspectedMin`（CLI：`--max-suspected-percent` / `--max-suspected-min`）对 L2 `Suspected` 临时污点施加独立子上限（始终受池总预算钳位），防止疑似节点占满全部名额而饿死 L1 确定性硬故障、`Confirmed` 上报与 L3 巡检确诊升级。
- **O(1) 计数、乐观预留、线性重索引与乐观锁 Patch 防并发覆盖**：`PoolTracker` 通过 Informer 维护 O(1) 节点池与隔离计数，在执行 `Node` `Patch` 前写入并发互斥的乐观预留，消除 Informer 传播延迟导致的并发超额封锁；策略变更触发的重索引与单节点事件通过读写锁线性化，彻底消除重索引覆盖并发污点的竞态；所有对 `Node` 污点与注解的写入均强制采用 `MergeFromWithOptimisticLock` 乐观锁，并发冲突自动重试而非静默覆盖其他控制器的修改。
- **控制面保护与污点强校验**：默认拒绝隔离带有 `node-role.kubernetes.io/control-plane` 或 `node-role.kubernetes.io/master` 标签的节点（仅当显式配置 `--allow-control-plane` / `controller.allowControlPlane=true` 时覆盖），启动期强制校验 `unhealthy-taint-key` / `suspected-taint-key` / `standby-taint-key` / `reserved-taint-key` 均满足合法 Kubernetes QualifiedName 且互不冲突、合法 `poolSelector`、非负时长及默认诊断资源限额不超过硬天花板。
- **双污点严格分层与 Dry-Run 全链路保护**：`scclabs.dev/node-suspected` 仅拦截新调度、严禁触发驱逐或分配备机；`scclabs.dev/node-unhealthy` 表示确诊硬件故障（L1、L2、L3 全部升级路径强制经由 `QuarantineBudget` 校验）；开启全局 `--dry-run=true` 或单池 `spec.dryRun=true` 时，L1/L2/L3、Safe Drain 与 Standby Failover 全链路均不修改污点、不创建诊断 `Job`、不驱逐 Pod 且不分配备机。
- **`SuspectedNodeFault` 事件桥接零信任边界**：Event 属于低信任度信号，桥接器硬编码仅生成 `severity: Suspected`、`action: Report`、`skipDiagnostic: false` 的 `NodeReport`，永不直接升格为 `Confirmed` 或跳过诊断；强制校验 `regarding.namespace` 必须为空或与 RBAC 管控的 `event.namespace` 一致（阻断跨命名空间伪造绕过白名单与 `requireDistinctNamespaces` 防刷），写入前校验目标 `Node` 真实存在且位于受管节点池、非控制面、非豁免、未确诊隔离，并对同节点同 `taskRef` 自动去重及限制单节点活跃报告上限以阻断 etcd 洪泛；默认 `--event-bridge-allowed-controllers=training,training-enhancer` 仅接纳训练双轨算子发出的 `SuspectedNodeFault` 事件；多租户集群可进一步配置 `--event-bridge-allowed-controllers` / `--event-bridge-allowed-kinds` / `--event-bridge-allowed-namespaces` 白名单，或设置 `--enable-event-bridge=false` 完全关闭。
- **Standby Failover 准入 Webhook 安全边界**：内置 Pod 及 Job/JobSet 模板 Mutating Webhook（`controller.failover.webhook.enabled=true`）强制配置 `failurePolicy: Ignore`、`sideEffects: None` 与短超时（默认 `2s`），并在 `namespaceSelector` 排除 `kube-system`、`kube-public`、`kube-node-lease` 及控制器自身命名空间；仅基于命名空间隔离的确定性短哈希（`DeriveFailoverID`）注入单一 `scclabs.dev/reserved-for=<id>:NoSchedule` 容忍，尊重 Pod/Job/JobSet 级 `scclabs.dev/failover-eligible: "false"` 退出标记；未启用 `cert-manager` 时 Helm 通过 `lookup` 复用已有 TLS Secret 避免升级证书抖动（生产仍推荐启用 `cert-manager`）。

---

## 诊断 Job 沙箱隔离与供应链约束

- **最小权限容器沙箱**：诊断 `Job` 默认设置 `automountServiceAccountToken: false`、`enableServiceLinks: false` 与 `shareProcessNamespace: false`，启用 `seccompProfile: RuntimeDefault`、`allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true`（配默认 `256Mi` 有界 `/tmp` `EmptyDir`）与 `capabilities.drop: ["ALL"]`；支持通过 `--diagnostic-run-as-non-root` / `--diagnostic-run-as-user` 强制非 root 执行；仅当用户显式开启 `allowIPCLock` / `hostNetwork` 时才放行对应 RDMA 压测能力，且 `NodeHealthPolicy` 不可越权超过全局控制器安全上限（含 `drain.enabled`、`dryRun` 与 `runAsNonRoot` 护栏）。
- **精确节点调度**：诊断 Pod 仅通过 `NodeAffinity` 定向调度至目标节点，并只容忍隔离污点与显式配置的 `extraTolerationKeys`。
- **边界安全镜像前缀白名单**：支持通过 `--allowed-diagnostic-image-prefixes`（`controller.allowedDiagnosticImagePrefixes`）限制全局及所有 `NodeHealthPolicy` 允许拉取的诊断镜像前缀，按路径/标签边界（`/`、`:`、`@`）严格匹配（防止 `ghcr.io/scclabs` 误放行 `ghcr.io/scclabs-evil/...`），同时拒绝空白、控制字符及 `..` 路径穿越段。
- **零默认宿主机路径挂载与边界安全前缀白名单**：`DiagnosticProfile.storageTestPath` 默认完全禁止（`--allowed-diagnostic-hostpath-prefixes` 为空），仅当控制器显式配置白名单前缀时才放行，且强制校验规范非根绝对路径、按目录边界 `/` 精确匹配（防止 `/mnt/diag` 误放行 `/mnt/diag-secret`），挂载类型固定为 `HostPathDirectory`（不在宿主机自动创建目录）。
- **无 Shell 直连执行**：`DiagnosticProfile.args`（或多元素 `command`）支持直接执行二进制及参数，避免经过 `/bin/sh -c` 引入命令注入面。
- **资源硬天花板与超时护栏**：默认注入 CPU/内存 `Limits`（`--diagnostic-cpu-limit` 默认 `"2"`、`--diagnostic-memory-limit` 默认 `"2Gi"`），并通过 `--diagnostic-max-cpu-limit`（默认 `"16"`）、`--diagnostic-max-memory-limit`（默认 `"32Gi"`）、`--diagnostic-max-tmp-size-limit`（默认 `"2Gi"`）与 `--diagnostic-max-shm-size`（默认 `"16Gi"`）强制限制所有 `NodeHealthPolicy` 的资源申请上限，按解析后数量值拦截一切等价零值（`"0"`、`"0m"`、`"0Mi"`、`"0.0"` 及 `extraResources` 零值绕过）；`timeoutSeconds` 受 CRD 校验上限 `86400` 秒及数组元素长度约束保护。
- **CRD 不可变与防绕过校验**：`NodeReport.spec` 创建后受 CEL 约束不可变（`self == oldSelf`），强制禁止 `action: Verify` 与 `skipDiagnostic: true` 组合绕过复检以及 `severity: Suspected` 搭配 `skipDiagnostic: true`；`NodeHealthPolicy.spec.diagnostics` 在准入层通过 CEL 校验 `defaultProfile` 必须指向有效配置项。

---

## Webhook SSRF 防护与凭据安全

- **强制 HTTPS 与禁止重定向**：默认仅接受 `https://` 目标地址（除非显式开启 `--webhook-allow-http`），并始终禁用 HTTP 3xx 重定向跟踪。
- **拨号层全范围 IP 校验与禁用隐式代理（防 SSRF / DNS Rebinding）**：Webhook 客户端默认禁用 `HTTP_PROXY`/`HTTPS_PROXY` 环境变量代理（仅在显式配置 `--webhook-allow-proxy=true` / `controller.webhook.allowProxy=true` 时开启），启动期即对 IP 字面量目标执行快速校验，且所有出站连接直达 `net.Dialer.Control` 阶段对解析后的真实目标 IP 执行拦截：默认阻断回环、RFC1918/ULA 私网与 CGNAT（`100.64.0.0/10`）；链路本地（`169.254.0.0/16`、`fe80::/10`）、多云元数据（含 `169.254.169.254`、阿里云 `100.100.100.200`、AWS IPv6 `fd00:ec2::254`）、NAT64（`64:ff9b::/96`、`64:ff9b:1::/48`）、6to4（`2002::/16`）、Teredo（`2001::/32`）、未指定（`0.0.0.0/8`、`::/128`）、广播/保留/文档测试段及组播地址**无论是否启用 `--webhook-allow-private-ips` 均始终阻断**。
- **签名、URL 与鉴权凭据保护**：Webhook URL（`--webhook-url-file` / `controller.webhook.urlSecretName`）、HMAC-SHA256 签名密钥与可选 `Authorization` 鉴权头均支持通过 Kubernetes Secret 以只读卷挂载（避免将含 IM 机器人 Token 的 URL 暴露在环境变量或命令行参数中），读取受 `64 KiB` 上限与 CRLF 注入校验保护，通过比对修改时间、文件大小与符号链接目标路径实现可靠热轮换；日志中自动剔除 Webhook URL 中的凭据信息、查询参数、片段以及飞书/Slack 等 IM 机器人路径 Token。

---

## 网络隔离与安全指标采集

- **`NetworkPolicy`**：开启 `networkPolicy.enabled=true` 后：
  - **控制器入站**：仅放行健康检查端口 `:8081`、指标端口（`metrics.port`，支持 `networkPolicy.metricsIngressFrom` 限定来源）及按需启用的 Failover Webhook 端口（`controller.failover.webhook.port`，支持 `networkPolicy.webhookIngressFrom` 限定来源）。
  - **控制器出站**：仅放行目标为 `kube-system`（`networkPolicy.dnsNamespace`）的 DNS（TCP/UDP `53`）、Kubernetes API Server 端口（`networkPolicy.apiServerPorts` / 可选 `apiServerCIDRs`），以及仅在配置 Webhook URL 或 `networkPolicy.webhookCIDRs` 时放行对应 Webhook 端口与 CIDR。
  - **诊断 Pod 独立隔离**：默认随 `networkPolicy.enabled=true` 自动创建 `<release>-nodehealth-diagnostics` `NetworkPolicy`（`networkPolicy.diagnosticPodIsolation.enabled: true`），默认拒绝全部入站与出站流量，阻断诊断容器访问集群内网、API Server 与 `169.254.169.254` 云元数据。
- **控制器容器硬化与优雅退出**：控制器 Pod 默认以非 root 用户运行（`runAsNonRoot: true`），启用只读根文件系统（`readOnlyRootFilesystem: true`、`emptyDir.sizeLimit: 64Mi` 挂载 `/tmp`）、`seccompProfile: RuntimeDefault`、`allowPrivilegeEscalation: false` 及 `capabilities.drop: ["ALL"]`；控制器 `GracefulShutdownTimeout` 为 `25s`（Pod `terminationGracePeriodSeconds: 35`），确保停机时平滑释放选主租约并排空 Webhook 队列。
- **安全指标采集**：指标端点默认启用 HTTPS 并通过 `TokenReview` / `SubjectAccessReview` 鉴权；支持通过 `--metrics-cert-dir`（Helm：`metrics.tls.secretName`）挂载正式 CA 签发的 TLS 证书（如 cert-manager Secret），配合 `metrics.serviceMonitor.tlsConfig`（`caFile` 与 `serverName`）完成严格 TLS 证书校验。

## 相关文档

- [部署指南](deployment.md)
- [CRD 接口参考](crd-reference.md)
- [配置与运维指南](configuration.md)
- [监控指标与可观测性](observability.md)
- [Helm Chart 部署与参数参考](../charts/nodehealth/README.md)
