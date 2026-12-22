# 运行期慢节点（Straggler）侦测与分级处置实施方案

- **基线版本**：`scclabs/nodehealth` Commit `bb2b61d`（Go `1.27.5`）
- **方案目标**：在不破坏 `nodehealth` 双污点严格分层、爆炸半径熔断（`QuarantineBudget`）、零新增 CRD、零新增外部 Go 依赖以及主控制器 O(1) 轻量架构红线的前提下，补齐大规模 GPU/RDMA 训练集群中**运行期慢节点（硬件/链路亚健康 + 同作业横向离群慢机）**的端到端侦测、分级隔离、专项基准复测与热备补位闭环。

---

## 1. 现状盘点与核心缺口

`scclabs/nodehealth` 已具备 L1 确定性 Condition 快路、L2 `SuspectedNodeFault` 事件桥接与双层预算（`maxUnhealthyPercent` + `maxSuspectedPercent`）、L3 多维基准诊断镜像（DCGM / `nvbandwidth` / BF16+FP8 `gemm_sdc_bench` / `nccl-tests` / `perftest` / `STREAM` / `fio`）、空闲池 `action: Patrol` 与 `StandbyFailover` 热备定向补位。

围绕运行期慢节点场景，存在 5 项待补齐缺口：

| 编号 | 模块 | 现状缺口 | 解决模块 |
| --- | --- | --- | --- |
| **G1** | L1 `NodeConditionReconciler` | 所有 `unhealthyConditions` 共用单一 `conditionHoldDuration` 且一律直接打永久 `node-unhealthy`，无法对慢节点亚健康做长防抖 + 非破坏性 `node-suspected` 分级处置 | **NH-S1** |
| **G2** | NPD 宿主机探针脚本 | 缺 GPU 持续热/功耗限频、满载 SM 掉频与 NVLink 错包增量检测；`check_rdma_degraded.sh` 直接比较累计绝对值导致长运行老节点假阳性且缺 RoCE/PFC 错包增量；`check_storage_mount.sh` 仅测死活不测延迟劣化 | **NH-S2** |
| **G3** | L2 聚合与 L3 套件 | 长跑百卡单作业下，单节点可信组件上报 1 条 `SlowNode` 报告会受 `minDistinctTasks=2` 阻塞直至过期；现有 Profile 未覆盖 `SlowNode`/`GPUThrottled`/`RDMADegraded`/`StorageSlowIO`/`RuntimeStraggler`/`StartupTimeout`，且缺少兼顾 GPU/RDMA/STREAM/Storage 的 4–6 分钟综合慢节点压测套件 | **NH-S3** |
| **G4** | 同作业横向离群检测 | 单机硬件指标全绿、但在多机同步训练中因局部微弱丢包/ToR 拥塞/局部存储抖动显著落后于同行的隐性慢节点无人侦测 | **NH-S4** |
| **G5** | 可观测性与运维配置 | 缺分级 L1 动作指标、Straggler 检出与跳过原因指标、慢节点突增告警及 Helm 可选部署开关 | **NH-S5** |

---

## 2. 总体架构

```mermaid
flowchart TD
    subgraph S2["NH-S2: NPD 宿主机慢节点探针"]
        P1["check_gpu_throttled.sh<br/>持续热/功耗限频 + 满载SM掉频 + NVLink错包增量<br/>→ GPUThrottled=True"]
        P2["check_rdma_degraded.sh<br/>滑动增量差分 + RoCE乱序/重传/PFC风暴<br/>→ RDMADegraded=True"]
        P3["check_storage_mount.sh<br/>死活 + 4KB write+fsync 延迟阈值<br/>→ StorageSlowIO=True"]
    end

    subgraph S4["NH-S4: 独立可选组件 nodehealth-straggler"]
        D1["精简 Pod Informer (复用 DeriveFailoverID)<br/>按 (failoverID, role, gpuProduct) 分桶 (N >= 4)"]
        D2["Prometheus/VictoriaMetrics 批量查询 (60s)<br/>SM时钟 / GPU利用率 / RDMA吞吐与错包<br/>自动支持 Hostname + Node InternalIP 反查"]
        D3["Median + MAD 双门槛 + 跳过低负载/Checkpoint期<br/>+ 连续K周期防抖 + 多数派反毒化保护"]
        D1 --> D2 --> D3
    end

    subgraph Core["nodehealth 主控制器 (NH-S1 + NH-S3)"]
        L1["L1 NodeConditionReconciler<br/>conditionRules 独立 HoldDuration + 分级动作"]
        L2["L2 NodeReportReconciler<br/>trustedSources 单条可信直通<br/>(租户/事件源强制走跨命名空间聚合)"]
        BGT["QuarantineBudget 熔断<br/>maxUnhealthyPercent + maxSuspectedPercent"]
        L3["L3 专项套件 slow-node-verify (4-6min)<br/>DCGM + nvbandwidth + GEMM偏斜/热限频 + NCCL + RDMA P99/错包 + STREAM (+ fio)"]
        L1 -- "QuarantineUnhealthy<br/>(硬故障 / 重度劣化)" --> BGT
        L1 -- "QuarantineSuspected<br/>(创建可信 NodeReport)" --> L2
        L2 --> BGT
    end

    P1 & P2 & P3 --> L1
    D3 -- "仅创建 NodeReport (Reason=SlowNode)<br/>无 nodes: patch 权限" --> L2
    BGT -- "node-suspected<br/>不杀在途任务" --> L3
    L3 -- "通过: Cleared" --> OK["恢复调度池"]
    L3 -- "失败: 过总预算升 node-unhealthy" --> FO["StandbyFailover 定向热备补位"]
```

---

## 3. 分模块设计

### 3.1 NH-S1：L1 分级条件规则引擎（`NodeHealthPolicy.spec.conditionRules`）
- **CRD 扩展**（`api/v1alpha1/nodehealthpolicy_types.go`）：
  - 保留 `unhealthyConditions` 与 `conditionHoldDuration` 100% 向后兼容；
  - 新增 `conditionRules []ConditionPolicyRule`（`listType: map`，`listMapKey: type`，最多 32 条）：每条规则声明 `type`、`unhealthyStatus`（默认 `True`）、`action`（`QuarantineUnhealthy` 默认 | `QuarantineSuspected`）、独立 `holdDuration`、`reportReason`（`QuarantineSuspected` 时写入 `NodeReport.spec.reason`，默认取 `type`）。
  - 同一 `type` 同时配置在 `unhealthyConditions` 与 `conditionRules` 时在编译阶段报错，避免语义冲突。
- **裁决优先级**（`internal/nodehealth/rules.go` & `node_controller.go`）：
  1. 已满足自身 `holdDuration` 的 `QuarantineUnhealthy` 规则永远最优先（取最早 `LastTransitionTime`），确保 `GPUXidError`（`0s`）绝不被慢节点长 hold 规则阻塞；
  2. 其次处理已满足自身 `holdDuration` 的 `QuarantineSuspected` 规则：检查无现存隔离污点、未豁免、未处于冷却期且未触发震荡阈值后，幂等创建 1 条 `NodeReport`（`Severity: Suspected`, `Action: Report`, `Source: "nodehealth-l1-condition"`, `Reason: rule.ReportReason`），复用 `NodeReportReconciler` 统一走 `maxSuspectedPercent` 熔断、Finalizer 与 L3 压测；
  3. 若当前命中规则均处于 hold 倒计时内，返回最短剩余时间 `RequeueAfter`。

### 3.2 NH-S2：NPD 宿主机慢节点探针升级
- **新增 `docs/integrations/npd-plugins/check_gpu_throttled.sh`**（对应 `GPUThrottled=True`）：
  - 单次 `nvidia-smi` 查询检测 `hw_thermal_slowdown` / `hw_power_brake_slowdown` / `sw_thermal_slowdown`、高温阈值（默认 `>85°C`）；
  - 仅在 `utilization.gpu >= 50%` 时检测满载 SM 掉频（`clocks.current.sm < clocks.max.sm * 0.75`，避免空闲省电降频误报）；
  - 通过状态文件差分 `nvidia-smi nvlink -e` 的 Replay/CRC 错包增量（首次/回绕重置基线）。
- **升级 `docs/integrations/npd-plugins/check_rdma_degraded.sh`**（对应 `RDMADegraded=True`）：
  - 保持 `--max-symbol-errors` 兼容的同时，引入 `--state-file` + `--max-error-delta`（默认 `10`）滑动差分模式，根治长运行老节点累计值假阳性；
  - 扩展监控 `port_xmit_discards`、`local_link_integrity_errors`、`excessive_buffer_overrun_errors` 及 RoCEv2 `hw_counters`（`out_of_sequence`、`packet_seq_err`、`rnr_nak_retry_err`、`rx_prio*_pause_duration`）。
- **升级 `docs/integrations/npd-plugins/check_storage_mount.sh`**：
  - 新增 `--latency-probe --max-latency-ms 500` 模式，检测 4KB 临时文件写 + `sync` + 删除的端到端延迟劣化（对应 `StorageSlowIO=True`）。
- 同步更新 `docs/integrations/npd-rules-example.yaml` 与 `docs/integrations/npd-plugins/test_npd_plugins.sh`。

### 3.3 NH-S3：L2 可信源直通 + L3 `slow-node-verify` 专项诊断套件
- **L2 `aggregation.trustedSources`**（`api/v1alpha1/nodehealthpolicy_types.go` & `internal/nodehealth/report_aggregation.go`）：
  - 允许在策略中配置可信集群基础设施上报源（如 `["nodehealth-l1-condition", "nodehealth-straggler"]`）；
  - 仅当 `Spec.Source` 命中 `trustedSources` **且**不带 `evidence-source=tenant-pod` **且**不带 `source-event`（禁止任何事件桥接/租户报告冒充）时，单条报告即可越过 `minDistinctTasks` 进入 L2 冷却/震荡/预算校验与 L3 独占压测。
- **L3 `--suite slow-node-verify`**（`images/nodehealth-diag/bin/diag-runner.sh`）：
  - 串行覆盖：`dcgm-r2` → `nvbandwidth --mode quick` → `gemm-sdc (30s)` → `nccl-ar` → `rdma-perftest` → `host-stream` → 可选 `storage-fio`，在 4–6 分钟内完整排查计算、显存、互联、RDMA 延迟/错包、主机内存与存储慢因。
- 更新 `docs/integrations/policy-gpu-rdma-example.yaml`：切换为分层 `conditionRules`、启用 `trustedSources`，新增匹配 `SlowNode` / `RuntimeStraggler` / `StartupTimeout` / `GPUThrottled` / `RDMADegraded` / `StorageSlowIO` 的 `slow-node-verify` Profile。

### 3.4 NH-S4：独立可选组件 `nodehealth-straggler`
- **二进制与镜像**：同仓新增 `cmd/nodehealth-straggler/main.go` 与 `internal/straggler/`（纯标准库 `net/http` Prometheus 客户端，零新增外部 Go 依赖）；`Dockerfile` 多阶段同时产出 `/nodehealth` 与 `/nodehealth-straggler`，共用同一 distroless 非 root 镜像。
- **最小 RBAC**：仅申请 `pods`/`nodes` 只读、`nodereports` `get;list;create` 及可选 `leases` 选主权限，**严禁 `nodes: patch`**。
- **核心算法**：
  1. 复用 `DeriveFailoverID` + 角色标签 + GPU 型号标签对运行满 `minWorkloadAge`（默认 `10m`）且规模 `N >= minPeerNodes`（默认 `4`）的活跃 GPU 作业分桶；
  2. 每周期执行常数次集群级 PromQL 批量查询，并维护 `Node InternalIP -> NodeName` 映射表，同时兼容 DCGM（`Hostname=<node>`）与 Node Exporter（`instance=<ip>:9100`）；
  3. 跳过低负载/Checkpoint 期（组内中位数 `GPU_UTIL < 30%`）；
  4. 按 Median + MAD 稳健 Z-score 与比值双门槛检测 `sm_clock`、`rdma_bw`、`rdma_err`、`gpu_util` 离群；
  5. 多数派反毒化（单桶单轮命中 `> min(max(1, N/4), 4)` 整轮丢弃）+ 连续 $K$ 周期（默认 `5`）防抖；
  6. 支持 `--dry-run`（Helm 默认开启用于阈值标定）及每轮上报数上限，正式模式创建标准 `NodeReport(Severity=Suspected, Source=nodehealth-straggler, Reason=SlowNode)`。

### 3.5 NH-S5：可观测性与 Helm Chart
- 主控制器新增 `nodehealth_l1_condition_actions_total{condition,action,result}` 并同步更新 `docs/observability.md`、`prometheusrule.yaml`、`nodehealth-overview.json` 与 `cmd/flags_contract_test.go` 门禁。
- `nodehealth-straggler` 暴露独立 Prometheus 指标（`nodehealth_straggler_evaluations_total`、`nodehealth_straggler_detections_total`、`nodehealth_straggler_peer_groups_active`）。
- Helm Chart 新增 `stragglerDetector` 配置段（默认 `enabled: false`, `dryRun: true`），补齐 `values.schema.json`、`straggler-deployment.yaml`、`straggler-rbac.yaml`、`straggler-networkpolicy.yaml`、`straggler-service.yaml`、`straggler-servicemonitor.yaml` 与 `charts/nodehealth/README.md`。

---

## 4. 验收门禁

1. 仓库全量自动化校验通过：
   ```bash
   make manifests generate fmt vet
   make lint
   make test
   make test-scripts
   make helm-lint
   make test-contract
   ```
2. 开发集群 `bz1-dev1` 实机部署与验证：
   - 构建并推送包含 `/nodehealth` 与 `/nodehealth-straggler` 的新镜像；
   - 使用 Helm 升级 `nodehealth` 并启用 `stragglerDetector`（对接集群 `http://vmsingle-vmc-vmstack.mon.svc:8428`，先验证 Shadow 指标抓取与 Prometheus 连通性）；
   - 验证 L1 `conditionRules`（`QuarantineSuspected` 非破坏性创建 `NodeReport` + `QuarantineUnhealthy` 优先级）、L2 `trustedSources` 单条直通与租户防伪造、以及 `nodehealth-straggler` 端到端健康运行与实测离群上报；
   - 验证完成后清理临时测试资源，确保集群恢复健康基线并合并 PR。
