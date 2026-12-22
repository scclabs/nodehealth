# Workload 级备机定向补位（Standby Failover）实施方案

- **方案定位**：面向按量/任务级计费的共享 GPU 集群，构建跨 Workload 通用（`training` / `devbox` / `inference` / 原生 `Deployment` & `StatefulSet` & `LWS`）、零业务侵入、不依赖 `workspace`、兼容 Kubernetes `1.32` 与 `1.35` 的节点故障定向补位机制。
- **核心归属**：全部核心逻辑收敛于 `scclabs/nodehealth`（单组件自闭环，保持 `Node.spec.taints` 单一写者、零新 CRD、零新增外部 Go 依赖）；`scclabs/training` 仅可选叠加 `--recovery-priority-class` 防满载 Kueue 队列插队。

## 1. 核心设计：4 个标准 Kubernetes 原语

| 原语 | Key / 格式 | 语义 |
| --- | --- | --- |
| **Node Taint** | `scclabs.dev/standby=true:NoSchedule` | 热备待命污点。拦截普通任务调度，放行 DaemonSet 与 `Patrol`/`Verify` 诊断 Job 保活体检 |
| **Node Taint** | `scclabs.dev/reserved-for=<id>:NoSchedule` | 定向留机污点。由 `standby` 原子切换而来，仅放行匹配 `<id>` 的故障 Workload Pod |
| **Node Annotation** | `nodehealth.scclabs.dev/reserved-until=<RFC3339>` | 租约超时时间戳（默认 `10m`）。控制器无状态重启不丢租约，超时自动回 `standby` |
| **Pod Toleration** | `scclabs.dev/reserved-for=<id>:NoSchedule` | 由内置 `v1` Pod Mutating Webhook（`failurePolicy: Ignore`、`reinvocationPolicy: IfNeeded`）透明注入 |

## 2. 单源身份推导与防退出竞态

1. **`DeriveFailoverID(pod)` 单源推导**（Webhook 与 Controller 共用）：
   - 排除 `DaemonSet`、裸 Pod 及带 `scclabs.dev/failover-eligible=false` 的 Pod；
   - 优先匹配有序稳定顶层标签（默认 `training.scclabs.dev/task`、`jobset.sigs.k8s.io/jobset-name`、`leaderworkerset.sigs.k8s.io/name`、`ray.io/cluster`、`training.kubeflow.org/job-name`）；
   - 兜底取 `controller=true` 的 `OwnerReference.UID`（覆盖 `StatefulSet`、`Deployment`/`ReplicaSet`、第三方 CRD）；
   - 输出 16 位十六进制短哈希，满足 Taint Value 规范且跨命名空间隔离。
2. **抗“任务先退出查不到 `<id>`”时序竞态**：
   - `NodeVictimTracker` 通过超精简 Pod Cache Transform（每业务 Pod ~300B）实时维护每节点主 Workload；
   - `Succeeded` 正常完成立即清空；`Failed` 或非 `Succeeded` 删除保留 `victimRetentionWindow`（默认 `10m`）；
   - L1 隔离、L2 Event Bridge 或 `NodeReport` 协调瞬间将受害者 `<id>` 固化到 `nodehealth.scclabs.dev/failover-victim` 快照（防重启与 L3 耗时丢失）。

## 3. 备机闭环与安全门禁

- **安全门禁**：仅在节点持有确诊污点 `scclabs.dev/node-unhealthy` 时才允许分配备机；严禁在 `scclabs.dev/node-suspected`（租户日志证据）阶段分配备机，防止刷空热备池。
- **并发原子占锁**：按同机型（`--failover-match-node-labels`）+ 同拓扑（`--failover-topology-labels`）挑选健康 `standby` 节点，以乐观锁（`ResourceVersion`）原子换锁并写入 `nodehealth.scclabs.dev/reserved-for-bad-node` 防崩溃重复留机。
- **落位拆锁与修好回池**：目标 `<id>` Pod 绑定到预留备机后自动移除 `reserved-for` 污点（角色互换转正）；原坏机修复通过 `action: Verify` 后，若同机型+同拓扑热备数低于 `spec.failover.standbyTargetPerTopology`（或 `--failover-standby-target-per-topology`），在摘除 `node-unhealthy` 的同一次原子更新中打回 `scclabs.dev/standby=true:NoSchedule`。

## 4. 相关文档

- [CRD 接口参考](crd-reference.md)
- [监控指标与可观测性](observability.md)
- [Helm Chart 部署与参数参考](../charts/nodehealth/README.md)
