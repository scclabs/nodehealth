# 监控指标与可观测性

## 指标端点与内置模板

- **安全指标端点**：Helm Chart 默认在 `:8443` 暴露受 `TokenReview` / `SubjectAccessReview` 保护的 HTTPS Prometheus 指标（直接运行二进制时 `--metrics-bind-address` 默认为 `0` 关闭）。
- **`ServiceMonitor`**：通过 `metrics.serviceMonitor.enabled=true` 启用，支持自定义 `interval`、`scrapeTimeout`、`additionalLabels` 及 `metrics.serviceMonitor.tlsConfig`（生产环境推荐配置 `caFile` 与 `serverName` 进行完整 TLS 校验）。
- **`PrometheusRule`**：通过 `metrics.prometheusRule.enabled=true` 启用，内置 5 条生产告警规则：
  - `NodeHealthBudgetBlocked`（`critical`）：过去 15 分钟内触发爆炸半径熔断拦截
  - `NodeHealthQuarantineBudgetNearLimit`（`warning`）：隔离节点数持续达到预算上限的 80%
  - `NodeHealthHighDiagnosticFailureRate`（`warning`）：30 分钟内诊断确诊故障节点达到 3 台及以上
  - `NodeHealthNodeFlapping`（`warning`）：1 小时内检测到节点诊断频次震荡
  - `NodeHealthWebhookDrops`（`warning`）：15 分钟内存在因队列满被丢弃的 Webhook 通知
- **`PodDisruptionBudget`**：通过 `podDisruptionBudget.enabled=true` 启用（默认 `minAvailable: 1`），保障多副本部署时的滚动更新与节点维护可用性。

## Prometheus 指标清单

所有实时水位 Gauge 均直接从 O(1) 内存计数器无锁采集，不扫描集群 `NodeList` 或 `NodeReportList`；`nodehealth_quarantine_actions_total` 的 `reason` 标签受内置白名单与动态基数上限（最多 64 个动态值，超出归一化为 `other`）保护，防止高基数 DoS。

| 指标名称 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `nodehealth_quarantined_nodes` | Gauge | `state="unhealthy\|suspected"` | 当前带有隔离污点的节点数量 |
| `nodehealth_reports` | Gauge | `phase="Pending\|BlockedByBudget\|Diagnosing\|Cleared\|ConfirmedUnhealthy"` | 当前各生命周期阶段的 `NodeReport` 数量 |
| `nodehealth_pool_nodes_total` | Gauge | — | 当前受管节点池内的节点总数 |
| `nodehealth_budget_limit` | Gauge | — | 当前爆炸半径熔断器允许同时隔离的最大节点数 |
| `nodehealth_budget_blocks_total` | Counter | — | 因触达爆炸半径预算上限而被拦截的隔离尝试总数 |
| `nodehealth_quarantine_actions_total` | Counter | `layer,action,reason,dry_run` | 按层级、动作、原因与演练标记统计的隔离动作总数 |
| `nodehealth_diagnostics_total` | Counter | `verdict="cleared\|confirmed_unhealthy"` | 已完成的主动诊断判决总数 |
| `nodehealth_diagnostic_duration_seconds` | Histogram | `verdict` | 主动诊断 `Job` 耗时分布（秒） |
| `nodehealth_reports_gc_total` | Counter | `phase` | 被终态 TTL 自动回收删除的 `NodeReport` 总数 |
| `nodehealth_node_flapping_total` | Counter | — | 触发节点诊断震荡熔断的总次数 |
| `nodehealth_drains_total` | Counter | `result` | 安全驱逐执行结果计数 |
| `nodehealth_drain_evictions_total` | Counter | `result` | 安全驱逐过程中 Pod Eviction 结果计数 |
| `nodehealth_webhook_events_total` | Counter | `event,result` | Webhook 告警事件投递结果计数 |
| `nodehealth_webhook_dropped_total` | Counter | `event` | 因异步队列饱和而被丢弃的 Webhook 事件计数 |

## 相关文档

- [配置与运维指南](configuration.md)
- [安全与隔离架构](security.md)
- [Helm Chart 部署与参数参考](../charts/nodehealth/README.md)
