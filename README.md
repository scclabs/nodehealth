# NodeHealth

Kubernetes 集群级 GPU/RDMA 节点故障隔离、灰故障交叉聚合与主动压测自愈算子（API Group：`nodehealth.scclabs.dev/v1alpha1`）。通过标准 Kubernetes `NodeCondition` / `Taint` / `SuspectedNodeFault` Event / `NodeReport` / Webhook 协议与 NPD、DCGM、工作负载算子（如 Training）、告警系统及外部调度器完全解耦。

## 核心能力

| 层级 | 输入信号 | 处理机制 | 输出动作 |
| --- | --- | --- | --- |
| **L1 确定性快路** | NPD / DCGM `NodeCondition`（默认 `GPUXidError=True,RDMALinkDown=True,GPUHealthy=False`） | 经 `QuarantineBudget`（默认池内上限 `5%`，保底 `1` 台）熔断校验 | 直接施加永久污点 `scclabs.dev/node-unhealthy:NoSchedule` |
| **L2 疑似聚合层** | 工作负载算子发出的 `SuspectedNodeFault` K8s Warning Event（经内置事件桥接）或直接提交的 `Suspected` `NodeReport` | 时间窗（默认 `30m`）内满 `minDistinctTasks`（默认 `2`）个不同 `taskRef` 交叉上报 | 施加临时污点 `scclabs.dev/node-suspected:NoSchedule`（仅拦新调度，不杀在途任务） |
| **L3 主动压测与巡检层** | 达聚合阈值的节点、未跳过诊断的 `Confirmed` 上报、维修复检（`action: Verify`）或空闲池巡检（`action: Patrol`） | 通过 `NodeAffinity` 排队运行独占诊断 `Job`（如 DCGM / `nccl-tests` / RDMA）并校验 `metricRules`；`Patrol` 不打 `suspected` 污点且支持节点繁忙自动让出 | 通过则恢复调度或记录 `last-patrolled-at`（`Cleared`）；未能运行（排队超时/镜像拉取失败等）保持疑似、告警转人工（`Inconclusive`）绝不判确诊；实际运行失败经 `QuarantineBudget` 熔断校验升级为 `scclabs.dev/node-unhealthy` |

## 快速安装

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system --create-namespace \
  --set controller.poolSelector="node-role.kubernetes.io/gpu=true"
```

若需配合 `node-problem-detector`（NPD）上报 GPU Xid / RDMA 断链等内核事件，请独立部署官方 NPD Chart 并参考 [docs/integrations/npd-rules-example.yaml](docs/integrations/npd-rules-example.yaml) 加载自定义规则。完整的安装选项与 Helm 参数说明见 [charts/nodehealth/README.md](charts/nodehealth/README.md)。

## 文档导航

| 文档 | 内容说明 |
| --- | --- |
| [Helm Chart 部署与参数参考](charts/nodehealth/README.md) | 安装、升级、卸载与 `values.yaml` 配置参数对照 |
| [CRD 接口参考](docs/crd-reference.md) | `NodeReport` 与 `NodeHealthPolicy` 字段定义、CEL 校验、复检流程与 TTL 自动回收 |
| [配置与运维指南](docs/configuration.md) | Dry-Run、运维逃生舱、防抖震荡、诊断压测、安全驱逐（Safe Drain）、Webhook 通知与规模调优 |
| [安全与隔离架构](docs/security.md) | 最小权限 RBAC、爆炸半径熔断、控制面保护、诊断沙箱、Webhook SSRF 防护与 NetworkPolicy |
| [监控指标与可观测性](docs/observability.md) | HTTPS 指标端点、Per-Pool 指标、`ServiceMonitor`、`PrometheusRule`、Grafana Dashboard 与全量指标清单 |
| [NPD 规则集成示例](docs/integrations/npd-rules-example.yaml) | 独立 `node-problem-detector` 的 GPU Xid / RDMA 断链与降级 / DCGM / 存储挂载监控规则示例 |
| [周期复检 CronJob 示例](docs/integrations/scheduled-verify-cronjob-example.yaml) | 通过标准 Kubernetes `CronJob` 定期触发节点复检压测的解耦集成示例 |
| [空闲节点巡检 CronJob 示例](docs/integrations/idle-patrol-cronjob-example.yaml) | 通过标准 Kubernetes `CronJob` 定期对健康空闲 GPU 节点发起 `action: Patrol` 体检的解耦集成示例 |
| [GPU/RDMA 多 Profile 策略示例](docs/integrations/policy-gpu-rdma-example.yaml) | 面向大规模 GPU/RDMA 集群的生产 `NodeHealthPolicy`（覆盖空闲巡检、硬件/RDMA 专项压测与跨命名空间防刷） |
| [跨节点 RDMA Responder 锚点示例](docs/integrations/rdma-responder-example.yaml) | 面向跨机架 / Leaf-Spine RDMA 压测的无状态 Responder 锚点 `DaemonSet` 与 `Service` 编排示例 |
| [多维基准诊断落地执行方案](docs/diagnostic-benchmark-plan.md) | 超越 `nccl-tests` 的多维基准（DCGM / `nvbandwidth` / GEMM+SDC / `perftest` / `STREAM` / `fio`）镜像工程与灰度标定方案 |
| [备机定向补位（Standby Failover）方案](docs/standby-failover-plan.md) | 跨 Workload 零侵入热备节点定向留机、Pod/JobSet 准入容忍注入与修好自动回池机制 |
| [运行期慢节点侦测与分级处置实施方案](docs/slow-node-detection-plan.md) | L1 软条件分级（`conditionRules`）、可信基础设施来源（`trustedSources`）、NPD 降级插件、同侪离群检测（`nodehealth-straggler`）与 L3 `slow-node-verify` 压测落地架构 |
| [GPU/RDMA 集群故障增强处理执行方案](docs/fault-handling-enhancements-plan.md) | Xid 三级分级、拓扑域关联熔断、GPU/RDMA 容量漂移守卫、卡间偏斜/Tensor 活跃度慢检、解耦式分级自愈编排、Golden-Peer 联机诊断与 Pre-Drain Checkpoint 协同 |

## 许可

Apache-2.0，详见 [LICENSE](LICENSE)。
