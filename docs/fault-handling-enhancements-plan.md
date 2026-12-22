# GPU/RDMA 集群故障增强处理（P0 + P1）执行方案

- **基线版本**：`scclabs/nodehealth` `main`（`v0.6.0` + 运行期慢节点侦测）
- **架构红线**：严格遵守双污点分层（`scclabs.dev/node-suspected` vs `scclabs.dev/node-unhealthy`）、爆炸半径熔断（`QuarantineBudget`）、控制器零特权解耦、零新增外部 Go 依赖、零新增 CRD 与 100k+ 节点 O(1)/O(S) 缓存与性能红线。
- **目标范围**：端到端落地 **P0（4 项）** 与 **P1（3 项）** 共 7 个核心模块（`NH-F1` ~ `NH-F7`），完成全量单元测试、离线脚本测试、envtest 真实 API Server 契约测试、开发集群 `bz1-dev1` 实机部署验证及 PR 合入。

---

## 1. 总体架构与模块映射

```mermaid
flowchart TB
    subgraph Detection["感知与探针增强 (NH-F1 / NH-F3 / NH-F4)"]
        F1["NH-F1: Xid 三级分级规则<br/>Fatal / Resettable / AppSuspected<br/>+ RemapPending / FabricManager / ACS / Zombie 探针<br/>+ 异常 Condition.Message 缓存保留"]
        F3["NH-F3: nodehealth-straggler 增强<br/>SM Clock min-by 去稀释 + 节点内卡间偏斜(1+节点)<br/>+ TensorActive 真算力 + RoCEv2/PFC 错包"]
        F4["NH-F4: ExpectedAllocatable Guard<br/>GPU/RDMA 容量漂移守卫(8卡变7卡防半残)<br/>白名单零膨胀缓存保留"]
    end

    subgraph Guard["关联熔断与分层隔离 (NH-F2)"]
        F2["NH-F2: 拓扑域关联故障熔断<br/>ToR / Rack / NVLink-Domain / CDU 突发识别<br/>暂停同域级联隔离 + 发射 DomainFaultDetected"]
        BGT["QuarantineBudget<br/>总配额 + Suspected 子上限"]
    end

    subgraph Action["协同处置、联机验证与分级自愈 (NH-F5 / NH-F6 / NH-F7)"]
        F7["NH-F7: Pre-Drain Checkpoint 宽限窗口<br/>+ 优先级感知 StandbyFailover 补位"]
        F6["NH-F6: Golden-Peer 2-Node 联合诊断<br/>复用 Standby 池运行真实跨节点 RDMA/NCCL"]
        F5["NH-F5: 解耦式分级自愈编排<br/>GPUReset → RestartRuntime → NodeReboot<br/>→ Auto-Verify → RepairRequired(RMA)"]
    end

    F1 & F4 --> F2 --> BGT
    F3 --> BGT
    BGT -- "node-suspected" --> F6
    BGT -- "node-unhealthy" --> F7 --> F5
    F5 -- "Verify 通过" --> OK["原子摘污点 / 按需回填 Standby 池"]
```

---

## 2. 分模块详细设计

### 2.1 NH-F1（P0-1）：Xid 三级精细分类、关键硬件探针补齐与异常 Condition Message 保留

1. **NPD Xid 三级拆分与宿主机硬件规则（`docs/integrations/npd-rules-example.yaml`）**：
   - `GPUXidError`（Fatal，L1 `QuarantineUnhealthy` `0s`）：收敛为真硬件/总线/不可恢复 Xid（`48|64|69|74|79|95|119|120|140|149` + `Fell off the bus`），**移除 `Xid 31`**（防单租户 CUDA 非法访存毒化集群）及可重置 Xid（`63|92|94`）。
   - `GPUXidResettable`（可重置硬件错误，L1 `QuarantineSuspected`）：覆盖 `63`（Row Remap Pending）、`92`（High SBE）、`94`（Contained ECC），保护在途任务并进入 L2/L3 或受控自愈重置。
   - `GPUXidAppError`（用户代码易诱发，NPD `temporary` Event 规则）：覆盖 `13|31|43|45`，避免直通 L1，通过 L2 跨任务/跨命名空间聚合防单租户刷爆节点池。
   - 新增 `HostHardwareError`（内核 MCE/EDAC DRAM UCE、PCIe AER Uncorrectable、Read-Only Filesystem）及 `GPUZombieProcess` 示例规则。
2. **NPD 与诊断镜像探针补齐**：
   - 升级 `docs/integrations/npd-plugins/check_dcgm_health.sh`：新增 `--fail-on-remap-pending`（检测 `remapped_rows.pending > 0`）、`--check-fabric-manager`（检测 `nvidia-fabricmanager`/`nvidia-imex` 健康状态）、`--check-peermem`（检测 `nvidia_peermem`/dmabuf）与 `--check-pcie-acs`（检测 PCIe ACS 误开启）。
   - 新增 `docs/integrations/npd-plugins/check_gpu_zombie.sh`：检测处于内核 `D` 状态或无对应活跃进程的僵尸 GPU 显存占用。
   - 新增 `images/nodehealth-diag/bin/check_fabric_topo.sh`：在 L3 诊断中输出 `gpu_remap_pending_count`、`fabric_manager_ok`、`pcie_acs_disabled` 指标（支持离线 mock 契约测试）。
3. **修复缓存裁剪丢失异常 Condition Message（`internal/nodehealth/cache.go`）**：
   - `TransformNodeForCache` 保持正常稳态 Condition 零消息开销（`Ready=True`、`*Pressure=False`、`NetworkUnavailable=False` 及通用正常条件清空 `Message`），对非稳态/异常 Condition 保留截断至 `256` 字节的 `Message`，确保 `node_controller.go` 写入 `NodeReport.spec.evidence` 时携带 NPD 精准故障卡号/HCA 详情。

---

### 2.2 NH-F2（P0-2）：拓扑域关联故障熔断（Correlated / Blast-Domain Circuit Breaker）

1. **CRD 扩展（`api/v1alpha1/nodehealthpolicy_types.go`）**：
   - 在 `BudgetSpec` 新增可选 `DomainCorrelation *DomainCorrelationSpec`：
     - `topologyLabels`（1–4 个 Node 标签键，如 `network.scclabs.dev/tor`、`topology.kubernetes.io/rack`、`nvidia.com/superpod-su`）；
     - `window`（默认 `2m`）：突发关联统计滑窗；
     - `minAffectedNodes`（默认 `3`，范围 `2–1000`）：滑窗内同域同类故障最小触发节点数；
     - `maxDomainPercent`（可选 `0–100`，默认 `0` 关闭）：同域受影响节点占比阈值（配合 `PoolTracker` 域内节点计数）；
     - `cooldown`（默认 `10m`）：域级熔断触发后的抑制冷却时长。
2. **O(1) 内存滑窗关联追踪器（`internal/nodehealth/domain_correlation.go`）**：
   - `DomainCorrelationTracker` 按 `(policy, labelKey=labelVal, faultKey)` 维护有界滑窗样本集与熔断截止时间，自动清理过期桶。
   - 在 L1 `NodeConditionReconciler`（`reconcileUnhealthy` / `reconcileSuspectedCondition`）与 L2 `NodeReportReconciler`（非 `Confirmed+SkipDiagnostic` 路径）执行 `QuarantineBudget` 之前检查域关联：
     - 达标即触发域熔断，拦截该域后续自动隔离并避免耗尽全池配额与热备池；
     - 同域冷却期内去重发送 `DomainFaultDetected` Event 与 Webhook（携带拓扑域、故障原因与受影响节点列表）；
     - 暴露指标 `nodehealth_domain_correlation_blocks_total{domain_label,reason}`。
   - `PolicyStore` 自动将 `domainCorrelation.topologyLabels` 加入 `watchedLabelKeys`，确保标签变化即时触发重算。

---

### 2.3 NH-F3（P0-3）：`nodehealth-straggler` 去均值稀释 + 卡间偏斜 + 真算力/RoCEv2

1. **`PromClient` 增强（`internal/straggler/prom_client.go`）**：扩展 `AggMode` 支持 `AggMin` 与 `AggMax`。
2. **默认查询升级与新增维度（`internal/straggler/runner.go`、`detector.go`、`cmd/nodehealth-straggler/main.go`）**：
   - `SMClockQuery` 默认由 `avg by` 升级为 **`min by (%s) (avg_over_time(DCGM_FI_DEV_SM_CLOCK[5m]))`**，彻底解决 8 卡中单卡降频 50% 被均值稀释逃逸的问题；
   - 新增 **`intra_node_sm_skew`**（`min / max` 本机最慢卡相对最快卡比值，阈值 `--intra-node-sm-skew-ratio` 默认 `0.80`）：作用于**所有高负载活跃 GPU 节点（含 1–3 节点小作业/推理节点，不受 `minPeerNodes >= 4` 限制）**，误报极低；
   - 新增 **`tensor_active`**（`DCGM_FI_PROF_PIPE_TENSOR_ACTIVE` 同侪离群，阈值 `--tensor-active-ratio` 默认 `0.50`、`--tensor-active-min-peer` 默认 `0.20`），穿透 NCCL Spin-Wait 导致的 `GPU_UTIL=100%` 假健康；
   - 增强 `RDMAErrQuery`：同时聚合标准 IB 错包与 `symbol_error` / `link_downed` / RoCEv2 `out_of_sequence` / `packet_seq_err` / `rnr_nak_retry_err`（兼容无 RoCE 计数器环境优雅降级）。
3. 同步更新 Helm `stragglerDetector.*` 配置、`values.schema.json`、`straggler-deployment.yaml` 与 `cmd/nodehealth-straggler/main_test.go`。

---

### 2.4 NH-F4（P0-4）：GPU / RDMA 资源容量漂移守卫（Expected Allocatable Guard）

1. **CRD 扩展（`api/v1alpha1/nodehealthpolicy_types.go`）**：
   - 在 `NodeHealthPolicySpec` 新增可选 `ExpectedAllocatable *ExpectedAllocatableSpec`：
     - `resources`（`map[string]string`，1–8 项，如 `{"nvidia.com/gpu": "8", "rdma/hca": "8"}`）；
     - `action`（`QuarantineUnhealthy` 默认 | `QuarantineSuspected`）；
     - `holdDuration`（默认 `2m`，避免开机/Device Plugin 重启瞬时抖动）。
2. **零膨胀缓存裁剪（`internal/nodehealth/cache.go`）**：
   - `TransformNodeForCache` 仅保留 `node.Status.Allocatable` 中的扩展设备资源键（包含 `/` 且排除 `ephemeral-storage`/`hugepages-*` 等噪声键，每节点最多保留 2–4 个设备键），其余基础资源仍保持清空。
3. **L1 守卫逻辑（`internal/nodehealth/node_controller.go`）**：
   - 仅当 `NodeReady=True` 时检查 `ExpectedAllocatable`，通过内存 `capacityDeficitSince` 记录首次掉卡时间（Node 恢复或删除即清理）落实 `holdDuration` 防抖；
   - 超时后按 `action` 分别经域关联 + `QuarantineBudget` 执行 `QuarantineUnhealthy`（原因 `CapacityDeficit`）或创建可信 `Suspected` `NodeReport`（`Reason: CapacityDeficit`）；
   - `NodeConditionReconciler.EventPredicate()` 同步监听 `Allocatable` 变化。

---

### 2.5 NH-F5（P1-1）：解耦式分级自愈编排（Tiered Remediation State Machine）

1. **安全天花板**：新增全局 CLI `--enable-remediation=false`（Helm `controller.remediation.enabled=false`）；未全局开启时，任何策略开启 `spec.remediation.enabled=true` 将被 `SecurityPolicyError` 拒绝。主控零特权、零新增 RBAC。
2. **CRD 扩展（`api/v1alpha1/nodehealthpolicy_types.go`）**：
   - `NodeHealthPolicySpec.Remediation *RemediationSpec`：支持 `enabled`、`steps`（有序阶梯 `GPUReset` / `RestartRuntime` / `NodeReboot` + 单步 `timeout`）、`matchReasons`、`requireDrained`（默认在开启 Drain 时为 `true`）、`maxConcurrent`（默认 `1`）、`maxAttemptsPerWindow`（默认 `2`）、`window`（默认 `24h`）、`triggerVerifyAfterRemediation`（默认 `true`）。
3. **标准注解协议与 `NodeRemediationReconciler`（`internal/nodehealth/remediation_controller.go`）**：
   - 仅作用于携带 `scclabs.dev/node-unhealthy` 的节点（严禁作用于 `node-suspected`）；
   - 注解协议：`remediation-action`、`remediation-state`（`Requested` → 外部 Agent 写 `InProgress`/`Succeeded`/`Failed` → 控制器推进 `Verifying`/`Exhausted`）、`remediation-step`、`remediation-requested-at`、`remediation-history`、`repair-required`；
   - 外部 Agent 置 `Succeeded` 且节点 Ready + L1 硬故障恢复后，自动创建 `action: Verify` 报告验收；若失败/超时则推进下一步骤；阶梯耗尽或超窗内最大次数则置 `repair-required=true` 并发射 `NodeRepairRequired` Webhook 通知建 RMA 工单；
   - 节点摘除 `node-unhealthy` 后自动清理全部自愈过程注解（保留 `remediation-history` 用于 24h 防循环）。
   - 新增指标：`nodehealth_remediation_actions_total{action,result}`、`nodehealth_active_remediations`。

---

### 2.6 NH-F6（P1-2）：复用 Standby 池实现 Golden-Peer 2-Node 联合诊断

1. **CRD 扩展（`api/v1alpha1/nodehealthpolicy_types.go`）**：
   - `DiagnosticProfile` 新增可选 `peerMode`（`SingleNode` 默认 | `GoldenPeer`）、`peerFallbackMode`（`FallbackLocal` 默认 | `Inconclusive`）与 `peerPort`（默认 `18515`）。
2. **双 Job 无状态协同与 Peer 独占锁（`internal/nodehealth/diagnostic_job.go`、`diagnostic_job_builder.go`、`failover_controller.go`）**：
   - 在 `FailoverNodeIndex` 增加轻量 `TryAcquireGoldenPeer` / `ReleaseGoldenPeer`（带 TTL 兜底与并发隔离）：挑选一台同机型健康空闲 Standby 节点且不与 Failover 留机冲突；
   - `TransformPodForCache` 额外保留诊断 Pod 的 `Status.PodIP`；
   - 当 `PeerMode == GoldenPeer` 时：
     1. 若成功借用 `peerNode`，先在 `diagnosticNamespace` 启动绑定 `peerNode` 的轻量 Peer Responder Job（`--suite rdma-responder`，仅占 `peerNode` 测试期间，绝不给 `peerNode` 打故障污点）；
     2. 待 Peer Pod 就绪拿到 `PodIP` 后，将 `RDMA_TEST_MODE=responder`、`RDMA_RESPONDER_HOST=<peerPodIP>`、`RDMA_PORT_BASE=<peerPort>`、`DIAG_GOLDEN_PEER_NODE=<peerNode>` 注入 Target Diagnostic Job；
     3. Target Job 结束/超时/Report 删除时，控制器连带删除 Peer Responder Job 并释放 `FailoverNodeIndex` 的 Golden-Peer 占用；
     4. 若未启用 Failover 或无空闲匹配 Standby，按 `peerFallbackMode` 自动降级为单机本地压测（`FallbackLocal`）或转 `Inconclusive(NoGoldenPeerAvailable)`。

---

### 2.7 NH-F7（P1-3）：Pre-Drain Checkpoint 宽限协同 & 优先级感知的热备补位

1. **Pre-Drain Checkpoint 宽限窗口（`api/v1alpha1/nodehealthpolicy_types.go` & `internal/nodehealth/drain_controller.go`）**：
   - `DrainSpec` 新增 `preDrainGracePeriod`（全局 CLI `--drain-pre-grace-period`，默认 `0s` 关闭）；
   - 开启后，当节点存在可驱逐业务 Pod 且未带 `nodehealth.scclabs.dev/skip-pre-drain=true` 时，先置 `drain-state=PreDrainWait`、`drain-pending-at`、`drain-evict-after` 并发射 `NodeDrainPending` Event 与 Webhook，通知训练算子执行紧急 Checkpoint；
   - 宽限期内若业务 Pod 提前全部退出则立即完成 `Drained`，到达截止时间仍有残留则自动转入 `Draining` 走标准 PDB-aware Eviction。
2. **优先级感知的热备定向补位（`api/v1alpha1/nodehealthpolicy_types.go`、`internal/nodehealth/cache.go`、`failover_tracker.go`、`failover_controller.go`）**：
   - `NewShardAwareFailoverPodTransform` 保留 `pod.Spec.Priority`（仅 8B/Pod）；`NodeVictimTracker` 同步追踪主 Workload 的最高 `Priority`；
   - `FailoverSpec` 新增 `minWorkloadPriority *int32`（全局 CLI `--failover-min-workload-priority`，默认关闭）；当故障节点主 Workload 优先级低于策略门槛时，不占用稀缺热备节点，记录 `FailoverAllocationsTotal{result="below_priority"}` 并保留热备给高优主干训练任务。

---

## 3. 验收与上线门禁

1. **全量自动化验证**：
   ```bash
   make manifests generate fmt vet
   make lint
   make test
   make test-scripts
   make helm-lint
   make test-contract
   ```
2. **`bz1-dev1` 开发集群端到端部署与实机测试**：
   - 构建并推送新镜像（同时包含 `/nodehealth` 与 `/nodehealth-straggler`），升级部署 `nodehealth`（含 `stragglerDetector` 对接 `http://vmsingle-vmc-vmstack.mon.svc:8428` 演练验证）；
   - 实机验证：
     - 拓扑域关联熔断（同拓扑域并发故障触发 `DomainFaultCorrelated` 拦截）；
     - `ExpectedAllocatable` 容量漂移守卫；
     - `PreDrainGracePeriod` 与 `NodeRemediationReconciler` 阶梯自愈（`Requested` → `Succeeded` → 自动 `Verify` / `Exhausted` → `repair-required`）；
     - `GoldenPeer` 联合诊断（含 Standby 借用与无 Standby 降级路径）；
     - `Failover` `minWorkloadPriority` 门禁与 `nodehealth-straggler` 新维度指标采集；
   - 测试完成后完整清理临时测试资源，恢复集群基线，提交代码、创建并合并 PR。
