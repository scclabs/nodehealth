# NodeHealth

Kubernetes 集群级 GPU/RDMA 节点故障隔离、灰故障交叉聚合与主动压测自愈算子（API Group：`nodehealth.scclabs.dev/v1alpha1`）。通过标准 Kubernetes `NodeCondition` / `Taint` / `SuspectedNodeFault` Event / `NodeReport` / Webhook 协议与 NPD、DCGM、工作负载算子、告警系统及外部调度器完全解耦。

## 核心能力

| 层级 | 输入信号 | 处理机制 | 输出动作 |
| --- | --- | --- | --- |
| **L1 确定性快路与容量/域守卫** | NPD / DCGM `NodeCondition`（支持 `conditionRules` 硬/软分级与独立防抖）与 `expectedAllocatable` GPU/RDMA 容量漂移守卫 | 经拓扑域关联熔断（`domainCorrelation`）与 `QuarantineBudget`（默认池内上限 `5%`，保底 `1` 台）校验 | 硬故障施加永久污点 `scclabs.dev/node-unhealthy:NoSchedule`；软劣化创建可信 `Suspected` 报告走 L2/L3 复核 |
| **L2 疑似聚合与慢节点侦测** | 工作负载 `SuspectedNodeFault` Event（内置事件桥接）、直接提交的 `Suspected` `NodeReport`，以及可选同侪离群慢节点检测器 `nodehealth-straggler` | 时间窗（默认 `30m`）内满 `minDistinctTasks`（默认 `2`）个不同 `taskRef` 交叉上报（支持跨命名空间防刷与可信基础设施来源直通） | 施加临时污点 `scclabs.dev/node-suspected:NoSchedule`（仅拦新调度，不杀在途任务；支持疑似子预算 `maxSuspectedPercent`） |
| **L3 主动压测、巡检与恢复闭环** | 达聚合阈值的节点、`Confirmed` 上报、维修复检（`action: Verify`）或空闲池巡检（`action: Patrol`） | 通过 `NodeAffinity` 排队运行独占诊断 `Job`（支持多维基准镜像 `nodehealth-diag` 与 `GoldenPeer` 联机压测）并校验 `metricRules`；可选 Safe Drain、Standby Failover 热备定向补位与解耦式分级自愈编排 | 通过则恢复调度或记录 `last-patrolled-at`（`Cleared`）；压测未运行保持疑似并告警转人工（`Inconclusive`）绝不误判确诊；实测失败经 `QuarantineBudget` 校验升级为 `scclabs.dev/node-unhealthy` |

## 快速开始

> 首次部署强烈建议从 **Dry-Run 演练模式**起步（仅观察与记录，不修改节点污点、不创建压测 Job、不驱逐 Pod）。完整的分阶段生产部署、NPD 集成、阈值标定与排查指南请阅读 **[部署指南](docs/deployment.md)**。

### 1. 安全演练安装（Dry-Run）

将 `controller.poolSelector` 替换为集群实际的 GPU 节点标签（可通过 `kubectl get nodes --show-labels` 确认）：

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system --create-namespace \
  --set controller.dryRun=true \
  --set controller.poolSelector="node-role.kubernetes.io/gpu=true" \
  --set controller.conditionHoldDuration="30s"
```

### 2. 检查部署状态

```bash
kubectl -n nodehealth-system rollout status deployment/nodehealth-nodehealth
kubectl get crd nodereports.nodehealth.scclabs.dev nodehealthpolicies.nodehealth.scclabs.dev
```

### 3. 切换为生产配置与节点池策略

确认演练日志与节点池匹配无误后，使用预置的生产 Values 与多维诊断策略模板上线：

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system --create-namespace \
  -f docs/integrations/values-gpu-production-example.yaml

kubectl apply -f docs/integrations/policy-gpu-rdma-example.yaml
kubectl get nodehealthpolicies
```

## 文档导航

### 核心文档

| 文档 | 内容说明 |
| --- | --- |
| [部署指南](docs/deployment.md) | 从 5 分钟 Dry-Run 上手到多 GPU/RDMA 生产部署、阈值标定、NPD/慢节点/热备补位启用与排障手册 |
| [Helm Chart 部署与参数参考](charts/nodehealth/README.md) | 安装、升级、卸载与全量 `values.yaml` 配置参数对照 |
| [CRD 接口参考](docs/crd-reference.md) | `NodeReport` 与 `NodeHealthPolicy` 字段定义、CEL 校验、复检/巡检流程与 TTL 自动回收 |
| [配置与运维指南](docs/configuration.md) | Dry-Run、运维逃生舱、防抖震荡、多维诊断压测、安全驱逐、热备补位、慢节点侦测、分级自愈、Webhook 与规模调优 |
| [安全与隔离架构](docs/security.md) | 最小权限 RBAC、爆炸半径熔断、控制面保护、诊断沙箱、Webhook SSRF 防护与 NetworkPolicy |
| [监控指标与可观测性](docs/observability.md) | HTTPS 指标端点、Per-Pool 指标、`ServiceMonitor`、`PrometheusRule`、Grafana Dashboard 与全量指标清单 |
| [`nodehealth-diag` 多维诊断镜像](images/nodehealth-diag/README.md) | DCGM / `nvbandwidth` / GEMM+SDC / `nccl-tests` / RDMA `perftest` / `STREAM` / `fio` 基准套件说明与镜像构建 |

### 开箱即用的配置与集成示例

| 示例清单 | 用途说明 |
| --- | --- |
| [Dry-Run 快速演练 Values](docs/integrations/values-quickstart-dryrun-example.yaml) | 首次安装的最小安全演练 Helm Values 模板 |
| [GPU/RDMA 生产 Values](docs/integrations/values-gpu-production-example.yaml) | 含高可用、诊断资源天花板与可选扩展注释的生产 Helm Values 模板（与下方策略模板对齐） |
| [GPU/RDMA 多 Profile 策略示例](docs/integrations/policy-gpu-rdma-example.yaml) | 面向大规模 GPU/RDMA 集群的生产 `NodeHealthPolicy`（覆盖分层 L1 规则、容量守卫、域级熔断与 5 套诊断 Profile） |
| [NPD 规则与自定义插件示例](docs/integrations/npd-rules-example.yaml) | 独立 `node-problem-detector` 的 Xid 三级拆分、RDMA 断链/降级、DCGM、僵尸进程与存储探测规则（脚本见 [npd-plugins/](docs/integrations/npd-plugins/)） |
| [空闲节点巡检 CronJob 示例](docs/integrations/idle-patrol-cronjob-example.yaml) | 通过标准 Kubernetes `CronJob` 定期对健康空闲 GPU 节点发起 `action: Patrol` 体检 |
| [周期复检 CronJob 示例](docs/integrations/scheduled-verify-cronjob-example.yaml) | 通过标准 Kubernetes `CronJob` 定期触发已隔离节点的 `action: Verify` 复检压测 |
| [跨节点 RDMA Responder 锚点示例](docs/integrations/rdma-responder-example.yaml) | 面向跨机架 / Leaf-Spine RDMA 压测的无状态 Responder 锚点 `DaemonSet` 与 `Service` 编排 |

## 许可

Apache-2.0，详见 [LICENSE](LICENSE)。
