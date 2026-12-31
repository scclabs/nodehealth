# 监控指标与可观测性

## 指标端点、就绪探针与内置模板

- **安全指标端点**：Helm Chart 默认在 `:8443` 暴露受 `TokenReview` / `SubjectAccessReview` 保护的 HTTPS Prometheus 指标（直接运行二进制时 `--metrics-bind-address` 默认为 `0` 关闭），并支持通过 `--metrics-cert-dir`（Helm：`metrics.tls.secretName`）挂载正式 CA 签发证书。
- **真实缓存同步就绪探针**：`/readyz` 在 Informer Cache 完成首次同步前返回 `503`，同步完成后返回 `200`（多副本选主场景下主备副本均会同步缓存并独立就绪）。
- **`ServiceMonitor`**：通过 `metrics.serviceMonitor.enabled=true` 启用，支持自定义 `interval`、`scrapeTimeout`、`scheme`、`bearerTokenFile`、`additionalLabels` 及 `metrics.serviceMonitor.tlsConfig`（生产环境推荐配置 `caFile` 与 `serverName` 进行完整 TLS 校验）。
- **`PrometheusRule`**：通过 `metrics.prometheusRule.enabled=true` 启用，内置 16 条生产告警规则：
  - `NodeHealthBudgetBlocked`（`critical`）：过去 15 分钟内触发总爆炸半径熔断拦截（`scope="total"`）
  - `NodeHealthSuspectedBudgetBlocked`（`warning`）：过去 15 分钟内触发 L2 疑似子配额上限拦截（`scope="suspected"`，剩余池额度为 L1/确诊故障预留）
  - `NodeHealthQuarantineBudgetNearLimit`（`warning`）：任意节点池（按 `pool` 独立计算）隔离节点数持续达到该池预算上限的 80%
  - `NodeHealthHighDiagnosticFailureRate`（`warning`）：30 分钟内诊断确诊故障节点达到 3 台及以上
  - `NodeHealthDiagnosticInconclusive`（`warning`）：15 分钟内存在诊断压测未能运行（排队超时、镜像拉取失败或容器启动异常等），节点保持疑似等待人工介入
  - `NodeHealthReportStuckDiagnosing`（`warning`）：存在 `NodeReport` 持续处于 `Diagnosing` 阶段超过 45 分钟
  - `NodeHealthDrainTimeouts`（`warning`）：过去 30 分钟内发生安全驱逐超时（未强杀 Pod，需人工介入）
  - `NodeHealthNodeFlapping`（`warning`）：1 小时内检测到节点诊断频次震荡
  - `NodeHealthWebhookDrops`（`warning`）：15 分钟内存在因队列满被丢弃的 Webhook 通知
  - `NodeHealthWebhookCircuitOpen`（`warning`）：Webhook 连续投递失败导致熔断器持续打开超过 5 分钟
  - `NodeHealthPolicyInvalid`（`warning`）：存在编译失败或违反安全上限的无效 `NodeHealthPolicy`
  - `NodeHealthStandbyDepleted`（`warning`）：15 分钟内存在确诊故障节点未能匹配到可用热备节点进行定向补位
  - `NodeHealthSlowNodeSpike`（`warning`）：15 分钟内通过 L1 慢节点条件或同侪离群检测触发疑似封锁的慢节点数达到 3 台及以上
  - `NodeHealthStragglerPromQueryFailing`（`warning`）：15 分钟内 `nodehealth-straggler` 查询 Prometheus/VictoriaMetrics 失败达到 3 次及以上（依赖 `stragglerDetector.enabled=true`；未部署 straggler 时该序列不存在，规则处于无数据状态，不会误告警）
  - `NodeHealthDomainFaultCorrelated`（`critical`）：15 分钟内同拓扑域多节点同时爆发同类故障触发域级关联熔断（疑似交换机/机柜/供电/液冷/共享存储公共设施故障）
  - `NodeHealthRemediationExhausted`（`warning`）：30 分钟内存在确诊故障节点耗尽分级自愈阶梯仍未恢复，已标记 `repair-required=true` 待人工 RMA 维修
- **Grafana Dashboard**：内置看板 JSON 位于 [charts/nodehealth/dashboards/nodehealth-overview.json](../charts/nodehealth/dashboards/nodehealth-overview.json)，可通过 `metrics.grafanaDashboard.enabled=true` 渲染为带 `grafana_dashboard: "1"` 标签的 `ConfigMap`。
- **`PodDisruptionBudget`**：通过 `podDisruptionBudget.enabled=true` 启用（默认 `minAvailable: 1`），保障多副本部署时的滚动更新与节点维护可用性。

## Prometheus 指标清单

所有实时水位 Gauge 均直接从 O(1)/O(P) 内存计数器无锁采集，不扫描集群 `NodeList` 或 `NodeReportList`；`nodehealth_quarantine_actions_total` 的 `reason` 标签受内置白名单与动态基数上限（最多 64 个动态值，超出归一化为 `other`）保护，防止高基数 DoS；Per-Pool 指标的 `pool` 标签严格限定为已编译的 `NodeHealthPolicy` 名称（未命中任何策略而回退至默认 `poolSelector` 的节点独占计入 `default` 池，零重复、零漏统）。

| 指标名称 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `nodehealth_build_info` | Gauge | `version,commit,go_version` | 控制器构建版本元数据（恒为 `1`） |
| `nodehealth_quarantined_nodes` | Gauge | `state="unhealthy\|suspected"` | 当前带有隔离污点的节点总数（全受管池聚合） |
| `nodehealth_pool_quarantined_nodes` | Gauge | `pool,state="unhealthy\|suspected"` | 按节点池与污点状态拆分的当前隔离节点数 |
| `nodehealth_pool_nodes_total` | Gauge | — | 当前受管节点池内的节点总数（全受管池聚合） |
| `nodehealth_pool_size` | Gauge | `pool` | 按节点池拆分的当前受管节点数量 |
| `nodehealth_budget_limit` | Gauge | — | 当前爆炸半径熔断器允许同时隔离的聚合最大节点数 |
| `nodehealth_pool_budget_limit` | Gauge | `pool` | 按节点池拆分的爆炸半径熔断预算上限 |
| `nodehealth_pool_suspected_budget_limit` | Gauge | `pool` | 按节点池拆分的疑似节点有效子预算上限（未启用子上限时等于 `nodehealth_pool_budget_limit`） |
| `nodehealth_reports` | Gauge | `phase="Pending\|BlockedByBudget\|Diagnosing\|Cleared\|ConfirmedUnhealthy\|Inconclusive"` | 当前各生命周期阶段的 `NodeReport` 数量（多主哈希分片模式下按本分片节点独立统计） |
| `nodehealth_policies_invalid` | Gauge | — | 当前编译失败或违反安全上限的无效 `NodeHealthPolicy` 数量 |
| `nodehealth_active_drains` | Gauge | — | 当前正在执行安全驱逐的活跃故障节点数量 |
| `nodehealth_active_remediations` | Gauge | — | 当前正在执行解耦式分级自愈的活跃故障节点数量 |
| `nodehealth_webhook_queue_length` | Gauge | — | 当前异步 Webhook 投递队列中积压的待发送事件数 |
| `nodehealth_webhook_circuit_open` | Gauge | — | 外部 Webhook 熔断器当前状态（`1` 为熔断打开，`0` 为闭合或半开探测） |
| `nodehealth_budget_blocks_total` | Counter | — | 因触达爆炸半径预算上限而被拦截的隔离尝试总数 |
| `nodehealth_budget_blocks_by_layer_total` | Counter | `layer,scope` | 按触发层级（`L1`/`L2`/`L3`）与熔断范围（`total`/`suspected`）拆分的预算拦截总数 |
| `nodehealth_domain_correlation_blocks_total` | Counter | `domain_label,reason` | 因同拓扑域并发爆发同类故障而被域级关联熔断拦截的隔离尝试总数 |
| `nodehealth_remediation_actions_total` | Counter | `action,result` | 解耦式分级自愈状态机动作计数（`requested`/`succeeded`/`timeout`/`recovery_timeout`/`verify_failed`/`exhausted`/`dry_run`） |
| `nodehealth_quarantine_actions_total` | Counter | `layer,action,reason,dry_run` | 按层级、动作、原因与演练标记统计的隔离动作总数 |
| `nodehealth_diagnostics_total` | Counter | `verdict="cleared\|confirmed_unhealthy\|inconclusive\|patrol_passed\|patrol_busy"` | 已完成的主动诊断与空闲巡检判决总数 |
| `nodehealth_diagnostic_profile_results_total` | Counter | `pool,profile,verdict,reason` | 按节点池、诊断套件（Profile）、判决与有界失败原因拆分的诊断结果总数 |
| `nodehealth_diagnostic_inconclusive_total` | Counter | `reason="pending_timeout\|image_pull_failed\|container_start_failed\|unschedulable\|job_create_rejected\|not_executed\|no_golden_peer\|oom_killed\|logs_unavailable"` | 压测未能运行、容器 OOM、日志不可用或无可用 Golden Peer 并收口为 `Inconclusive` 转人工的按原因分类计数 |
| `nodehealth_diagnostic_duration_seconds` | Histogram | `verdict="cleared\|confirmed_unhealthy\|inconclusive\|patrol_passed"` | 主动诊断与空闲巡检 `Job` 耗时分布（秒） |
| `nodehealth_diagnostic_profile_duration_seconds` | Histogram | `pool,profile,verdict` | 按节点池、诊断套件（Profile）与判决拆分的诊断 `Job` 耗时分布（秒，可用于计算均值与 P95） |
| `nodehealth_reports_gc_total` | Counter | `phase` | 被终态 TTL 自动回收删除的 `NodeReport` 总数 |
| `nodehealth_node_flapping_total` | Counter | — | 触发节点诊断震荡熔断的总次数 |
| `nodehealth_drains_total` | Counter | `result` | 安全驱逐执行结果计数 |
| `nodehealth_drain_evictions_total` | Counter | `result` | 安全驱逐过程中 Pod Eviction 结果计数 |
| `nodehealth_event_bridge_events_total` | Counter | `result,reason` | `SuspectedNodeFault` 事件桥接器处理结果计数（`created\|deduplicated\|skipped\|error`） |
| `nodehealth_standby_nodes` | Gauge | `gpu_type,topology` | 按机型与拓扑域统计的当前健康可用热备节点数 |
| `nodehealth_reserved_nodes` | Gauge | `gpu_type,topology` | 按机型与拓扑域统计的当前处于定向补位留机状态的备机数 |
| `nodehealth_failover_allocations_total` | Counter | `result` | 确诊故障节点触发备机定向分配结果计数（`allocated\|no_standby\|no_victim\|below_priority\|conflict_exhausted`） |
| `nodehealth_failover_reservations_total` | Counter | `outcome` | 备机定向留机租约核销结果计数（`claimed\|expired\|aborted`） |
| `nodehealth_failover_claim_seconds` | Histogram | `gpu_type` | 备机定向留机到故障 Workload 成功绑定认领的耗时分布（秒） |
| `nodehealth_webhook_events_total` | Counter | `event,result` | Webhook 告警事件投递结果计数 |
| `nodehealth_webhook_dropped_total` | Counter | `event` | 因异步队列饱和而被丢弃的 Webhook 事件计数 |
| `nodehealth_l1_condition_actions_total` | Counter | `condition,action,result` | L1 分级条件规则触发结果计数（`action` 区分 `unhealthy` 与 `suspected`，`result` 区分 `applied`/`report_created`/`budget_blocked`/`domain_suppressed`/`cooldown`/`flapping`/`dry_run`） |
| `nodehealth_straggler_evaluations_total` | Counter | `result` | `nodehealth-straggler` 同侪离群评估周期结果计数（`ok`/`skipped_small_group`/`skipped_low_util`/`skipped_majority`/`prom_error`/`list_error`） |
| `nodehealth_straggler_detections_total` | Counter | `dimension,result` | `nodehealth-straggler` 按维度（`sm_clock`/`intra_node_sm_skew`/`rdma_bw`/`rdma_err`/`gpu_util`/`tensor_active`）与处置结果（`dry_run`/`reported`/`deduplicated`/`cooldown`/`rate_limited`）统计的慢节点检出计数 |
| `nodehealth_straggler_peer_groups_active` | Gauge | — | `nodehealth-straggler` 当前活跃的同侪比较分组数量 |

## 相关文档

- [部署指南](deployment.md)
- [配置与运维指南](configuration.md)
- [安全与隔离架构](security.md)
- [Helm Chart 部署与参数参考](../charts/nodehealth/README.md)
