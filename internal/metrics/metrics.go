/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package metrics registers Prometheus metrics for the nodehealth controller.
package metrics

import (
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/version"
)

const (
	labelResult  = "result"
	labelReason  = "reason"
	labelAction  = "action"
	labelGPUType = "gpu_type"
	labelProfile = "profile"
	labelVerdict = "verdict"

	defaultPoolMetricLabel    = "default"
	defaultProfileMetricLabel = "default"

	// ReasonOther is the fallback metric label value used when a reason is empty
	// or exceeds the dynamic cardinality cap.
	ReasonOther = "other"

	maxDynamicReasons = 64
)

var builtinAllowedReasons = map[string]struct{}{
	"GPUXidError":                  {},
	"GPUXidResettable":             {},
	"GPUThrottled":                 {},
	"RDMALinkDown":                 {},
	"RDMADegraded":                 {},
	"GPUHealthy":                   {},
	"DCGMHealthError":              {},
	"HostHardwareError":            {},
	"GPUZombieProcess":             {},
	"CapacityDeficit":              {},
	"StorageMountUnhealthy":        {},
	"StorageSlowIO":                {},
	"NCCLTimeout":                  {},
	"SlowNode":                     {},
	"RuntimeStraggler":             {},
	"HardwareFault":                {},
	"GPUMemoryError":               {},
	"OnboardingVerify":             {},
	"PostRepairVerify":             {},
	"ScheduledVerify":              {},
	"IdlePatrol":                   {},
	"PreflightHardwareFault":       {},
	"PreflightCommFault":           {},
	"PreflightStorageFault":        {},
	"SuspectedNodeFault":           {},
	"SuspectedHardwareOrCommFault": {},
	"StartupTimeout":               {},
	"UserExcludedNode":             {},
	"recovered":                    {},
	"verified":                     {},
	"passed":                       {},
	"node_busy":                    {},
	"metric_rule_failed":           {},
	"threshold_failed":             {},
	"job_failed":                   {},
	"execution_timeout":            {},
	"already_unhealthy":            {},
	"already_quarantined":          {},
	"image_pull_failed":            {},
	"container_start_failed":       {},
	"pending_timeout":              {},
	"unschedulable":                {},
	"job_create_rejected":          {},
	"no_golden_peer":               {},
	"not_executed":                 {},
	ReasonOther:                    {},
}

type reasonNormalizer struct {
	mu             sync.RWMutex
	dynamicReasons map[string]struct{}
	maxDynamic     int
}

func newReasonNormalizer() *reasonNormalizer {
	return &reasonNormalizer{
		dynamicReasons: make(map[string]struct{}, maxDynamicReasons),
		maxDynamic:     maxDynamicReasons,
	}
}

func (n *reasonNormalizer) normalize(reason string) string {
	trimmed := strings.TrimSpace(reason)
	if trimmed == "" {
		return ReasonOther
	}
	if _, ok := builtinAllowedReasons[trimmed]; ok {
		return trimmed
	}

	n.mu.RLock()
	_, exists := n.dynamicReasons[trimmed]
	n.mu.RUnlock()
	if exists {
		return trimmed
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if _, exists := n.dynamicReasons[trimmed]; exists {
		return trimmed
	}
	if len(n.dynamicReasons) >= n.maxDynamic {
		return ReasonOther
	}
	n.dynamicReasons[trimmed] = struct{}{}
	return trimmed
}

var defaultReasonNormalizer = newReasonNormalizer()

// NormalizeReason returns a cardinality-bounded Prometheus label value for reason.
// Built-in standard reasons are always preserved; up to 64 distinct dynamic reasons
// are admitted, and any further distinct values are mapped to "other".
func NormalizeReason(reason string) string {
	return defaultReasonNormalizer.normalize(reason)
}

// RecordQuarantineAction increments QuarantineActionsTotal with a cardinality-protected reason label.
func RecordQuarantineAction(layer, action, reason string, dryRun bool) {
	QuarantineActionsTotal.WithLabelValues(
		layer,
		action,
		NormalizeReason(reason),
		strconv.FormatBool(dryRun),
	).Inc()
}

// RecordL1ConditionAction increments L1ConditionActionsTotal with a cardinality-protected condition label.
func RecordL1ConditionAction(condition, action, result string) {
	L1ConditionActionsTotal.WithLabelValues(
		NormalizeReason(condition),
		action,
		result,
	).Inc()
}

// RecordDomainCorrelationBlock increments DomainCorrelationBlocksTotal with a bounded reason label.
func RecordDomainCorrelationBlock(domainLabel, reason string) {
	if strings.TrimSpace(domainLabel) == "" {
		domainLabel = "unknown"
	}
	DomainCorrelationBlocksTotal.WithLabelValues(domainLabel, NormalizeReason(reason)).Inc()
}

// RecordRemediationAction increments RemediationActionsTotal for decoupled auto-remediation steps.
func RecordRemediationAction(action, result string) {
	switch strings.TrimSpace(action) {
	case "GPUReset", "RestartRuntime", "NodeReboot":
		action = strings.TrimSpace(action)
	case "", "none":
		action = "none"
	default:
		action = ReasonOther
	}
	RemediationActionsTotal.WithLabelValues(action, result).Inc()
}

// RecordBudgetBlock increments both the aggregate BudgetBlocksTotal counter and
// the layer/scope-partitioned BudgetBlocksByLayerTotal counter.
func RecordBudgetBlock(layer, scope string) {
	if scope == "" {
		scope = "total"
	}
	BudgetBlocksTotal.Inc()
	BudgetBlocksByLayerTotal.WithLabelValues(layer, scope).Inc()
}

// RecordDiagnosticOutcome records aggregate and per-pool/profile diagnostic
// outcome counters and optional job duration histograms with bounded labels.
func RecordDiagnosticOutcome(pool, profile, verdict, reason string, durationSeconds float64, observeDuration bool) {
	pool = strings.TrimSpace(pool)
	if pool == "" {
		pool = defaultPoolMetricLabel
	}
	profile = strings.TrimSpace(profile)
	if profile == "" {
		profile = defaultProfileMetricLabel
	}
	normReason := NormalizeReason(reason)
	DiagnosticsTotal.WithLabelValues(verdict).Inc()
	DiagnosticProfileResultsTotal.WithLabelValues(pool, profile, verdict, normReason).Inc()
	if observeDuration && durationSeconds >= 0 {
		DiagnosticDurationSeconds.WithLabelValues(verdict).Observe(durationSeconds)
		DiagnosticProfileDurationSeconds.WithLabelValues(pool, profile, verdict).Observe(durationSeconds)
	}
}

var (
	// BuildInfo exposes static controller build metadata (always 1).
	BuildInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nodehealth_build_info",
		Help: "Build metadata for the nodehealth controller.",
	}, []string{"version", "commit", "go_version"})

	// BudgetBlocksTotal counts quarantine attempts blocked by the blast-radius circuit breaker.
	BudgetBlocksTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "nodehealth_budget_blocks_total",
		Help: "Total number of node quarantine attempts blocked by the blast-radius budget.",
	})

	// BudgetBlocksByLayerTotal counts quarantine attempts blocked by budget,
	// partitioned by triggering layer (L1/L2/L3) and budget scope (total/suspected).
	BudgetBlocksByLayerTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_budget_blocks_by_layer_total",
		Help: "Total number of node quarantine attempts blocked by budget, partitioned by layer and scope.",
	}, []string{"layer", "scope"})

	// DomainCorrelationBlocksTotal counts quarantine attempts suppressed because
	// multiple nodes in the same topology domain reported the same fault simultaneously.
	DomainCorrelationBlocksTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_domain_correlation_blocks_total",
		Help: "Total number of node quarantine attempts suppressed by topology-domain correlated failure protection.",
	}, []string{"domain_label", labelReason})

	// RemediationActionsTotal counts decoupled tiered auto-remediation state transitions.
	RemediationActionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_remediation_actions_total",
		Help: "Total number of tiered auto-remediation actions partitioned by action and result.",
	}, []string{labelAction, labelResult})

	// DiagnosticsTotal counts completed diagnostic verdicts partitioned by verdict.
	DiagnosticsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_diagnostics_total",
		Help: "Total number of completed node diagnostic verdicts.",
	}, []string{labelVerdict})

	// DiagnosticProfileResultsTotal counts completed diagnostic verdicts partitioned
	// by managed pool, diagnostic profile name, verdict, and bounded outcome reason.
	DiagnosticProfileResultsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_diagnostic_profile_results_total",
		Help: "Total number of completed node diagnostic verdicts by pool, profile, verdict, and reason.",
	}, []string{labelPool, labelProfile, labelVerdict, labelReason})

	// DiagnosticInconclusiveTotal counts diagnostic Jobs that could not execute
	// partitioned by the non-execution failure reason.
	DiagnosticInconclusiveTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_diagnostic_inconclusive_total",
		Help: "Total number of node diagnostics that ended Inconclusive because the benchmark could not run.",
	}, []string{labelReason})

	// QuarantineActionsTotal counts quarantine actions partitioned by layer, action, reason, and dry_run.
	QuarantineActionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_quarantine_actions_total",
		Help: "Total number of node quarantine actions by layer, action, reason, and dry-run mode.",
	}, []string{"layer", labelAction, labelReason, "dry_run"})

	// L1ConditionActionsTotal counts L1 condition evaluations resulting in an unhealthy or suspected action.
	L1ConditionActionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_l1_condition_actions_total",
		Help: "Total number of L1 condition actions partitioned by condition, action, and result.",
	}, []string{"condition", labelAction, labelResult})

	// DiagnosticDurationSeconds observes diagnostic job duration in seconds partitioned by verdict.
	DiagnosticDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nodehealth_diagnostic_duration_seconds",
		Help:    "Duration of completed node diagnostic jobs in seconds.",
		Buckets: []float64{10, 30, 60, 120, 300, 600, 1200},
	}, []string{labelVerdict})

	// DiagnosticProfileDurationSeconds observes diagnostic job duration in seconds
	// partitioned by managed pool, diagnostic profile name, and verdict.
	DiagnosticProfileDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nodehealth_diagnostic_profile_duration_seconds",
		Help:    "Duration of completed node diagnostic jobs in seconds by pool, profile, and verdict.",
		Buckets: []float64{10, 30, 60, 120, 300, 600, 1200},
	}, []string{labelPool, labelProfile, labelVerdict})

	// ReportsGCTotal counts garbage-collected terminal NodeReports partitioned by phase.
	ReportsGCTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_reports_gc_total",
		Help: "Total number of expired terminal NodeReports deleted by GC.",
	}, []string{"phase"})

	// NodeFlappingTotal counts nodes flagged for flapping diagnostics.
	NodeFlappingTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "nodehealth_node_flapping_total",
		Help: "Total number of node flapping detections.",
	})

	// DrainsTotal counts node drain outcomes partitioned by result.
	DrainsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_drains_total",
		Help: "Total number of node drain attempts by result.",
	}, []string{labelResult})

	// DrainEvictionsTotal counts pod eviction outcomes during node drain partitioned by result.
	DrainEvictionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_drain_evictions_total",
		Help: "Total number of pod eviction attempts during node drain by result.",
	}, []string{labelResult})

	// WebhookEventsTotal counts webhook delivery attempts partitioned by event and result.
	WebhookEventsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_webhook_events_total",
		Help: "Total number of webhook notification delivery attempts by event and result.",
	}, []string{"event", labelResult})

	// WebhookDroppedTotal counts webhook events dropped before delivery partitioned by event.
	WebhookDroppedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_webhook_dropped_total",
		Help: "Total number of webhook notification events dropped due to queue saturation.",
	}, []string{"event"})

	// EventBridgeEventsTotal counts SuspectedNodeFault Kubernetes Events processed by the event bridge.
	EventBridgeEventsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_event_bridge_events_total",
		Help: "Total number of SuspectedNodeFault Kubernetes Events processed by the event bridge by result and reason.",
	}, []string{labelResult, labelReason})

	// FailoverAllocationsTotal counts standby node allocation attempts for confirmed unhealthy nodes.
	FailoverAllocationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_failover_allocations_total",
		Help: "Total number of standby failover allocation attempts partitioned by result.",
	}, []string{labelResult})

	// FailoverReservationsTotal counts standby reservation resolution outcomes (claimed, expired, aborted).
	FailoverReservationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_failover_reservations_total",
		Help: "Total number of standby node reservation outcomes partitioned by outcome.",
	}, []string{"outcome"})

	// FailoverClaimSeconds observes elapsed seconds from standby reservation to workload pod claim.
	FailoverClaimSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nodehealth_failover_claim_seconds",
		Help:    "Elapsed seconds between reserving a standby node and the recovering workload claiming it.",
		Buckets: []float64{5, 15, 30, 60, 120, 300, 600},
	}, []string{labelGPUType})

	registerOnce sync.Once
)

func init() {
	BuildInfo.WithLabelValues(version.Version, version.Commit, version.GoVersion()).Set(1)
}

// PoolSnapshot holds point-in-time counters for one managed node pool.
type PoolSnapshot struct {
	Pool                 string
	TotalNodes           int
	BudgetLimit          int
	SuspectedBudgetLimit int
	Unhealthy            int
	Suspected            int
}

// NodeStatsProvider returns point-in-time quarantined node counts without
// scanning the entire cluster NodeList.
type NodeStatsProvider interface {
	QuarantinedNodeCounts() (unhealthy, suspected int)
}

// PoolCapacityProvider is an optional interface that a NodeStatsProvider may
// implement to expose aggregate pool size and quarantine budget limit metrics in O(1).
type PoolCapacityProvider interface {
	PoolCapacity() (totalNodes, budgetLimit int)
}

// PoolBreakdownProvider is an optional interface that a NodeStatsProvider may
// implement to expose per-pool size, quarantined counts, and budget limits in O(P).
type PoolBreakdownProvider interface {
	PoolSnapshots() []PoolSnapshot
}

// PolicyHealthProvider is an optional interface that a NodeStatsProvider may
// implement to expose the number of invalid NodeHealthPolicies in O(1).
type PolicyHealthProvider interface {
	InvalidPolicyCount() int
}

// DrainStatsProvider exposes the current number of actively draining nodes in O(1).
type DrainStatsProvider interface {
	ActiveDrainCount() int
}

// RemediationStatsProvider exposes the current number of nodes actively undergoing remediation in O(1).
type RemediationStatsProvider interface {
	ActiveRemediationCount() int
}

// WebhookStatsProvider exposes live webhook queue depth and circuit breaker state in O(1).
type WebhookStatsProvider interface {
	WebhookQueueLength() int
	WebhookCircuitOpen() bool
}

// FailoverBucketSnapshot holds live healthy standby and reserved node counts for one hardware/topology bucket.
type FailoverBucketSnapshot struct {
	GPUType  string
	Topology string
	Standby  int
	Reserved int
}

// FailoverStatsProvider exposes live standby and reserved node counts per hardware/topology bucket.
type FailoverStatsProvider interface {
	FailoverSnapshots() []FailoverBucketSnapshot
}

// ReportStatsProvider returns point-in-time NodeReport counts per phase in
// lock-free O(1) without allocating a map.
type ReportStatsProvider interface {
	ReportPhaseCount(phase nhv1alpha1.NodeReportPhase) int
}

// RegisteredMetricNames returns the complete sorted list of all nodehealth_*
// Prometheus metric names emitted by this package.
func RegisteredMetricNames() []string {
	names := []string{
		"nodehealth_active_drains",
		"nodehealth_active_remediations",
		"nodehealth_budget_blocks_by_layer_total",
		"nodehealth_budget_blocks_total",
		"nodehealth_budget_limit",
		"nodehealth_build_info",
		"nodehealth_diagnostic_duration_seconds",
		"nodehealth_diagnostic_inconclusive_total",
		"nodehealth_diagnostic_profile_duration_seconds",
		"nodehealth_diagnostic_profile_results_total",
		"nodehealth_diagnostics_total",
		"nodehealth_domain_correlation_blocks_total",
		"nodehealth_drain_evictions_total",
		"nodehealth_drains_total",
		"nodehealth_event_bridge_events_total",
		"nodehealth_failover_allocations_total",
		"nodehealth_failover_claim_seconds",
		"nodehealth_failover_reservations_total",
		"nodehealth_l1_condition_actions_total",
		"nodehealth_node_flapping_total",
		"nodehealth_policies_invalid",
		"nodehealth_pool_budget_limit",
		"nodehealth_pool_nodes_total",
		"nodehealth_pool_quarantined_nodes",
		"nodehealth_pool_size",
		"nodehealth_pool_suspected_budget_limit",
		"nodehealth_quarantine_actions_total",
		"nodehealth_quarantined_nodes",
		"nodehealth_remediation_actions_total",
		"nodehealth_reports",
		"nodehealth_reports_gc_total",
		"nodehealth_reserved_nodes",
		"nodehealth_standby_nodes",
		"nodehealth_straggler_detections_total",
		"nodehealth_straggler_evaluations_total",
		"nodehealth_straggler_peer_groups_active",
		"nodehealth_webhook_circuit_open",
		"nodehealth_webhook_dropped_total",
		"nodehealth_webhook_events_total",
		"nodehealth_webhook_queue_length",
	}
	slices.Sort(names)
	return names
}

// CollectorOption configures optional runtime stat providers on Collector.
type CollectorOption func(*Collector)

// WithDrainStats attaches a DrainStatsProvider to the live Collector.
func WithDrainStats(p DrainStatsProvider) CollectorOption {
	return func(c *Collector) {
		c.DrainStats = p
	}
}

// WithWebhookStats attaches a WebhookStatsProvider to the live Collector.
func WithWebhookStats(p WebhookStatsProvider) CollectorOption {
	return func(c *Collector) {
		c.WebhookStats = p
	}
}

// WithFailoverStats attaches a FailoverStatsProvider to the live Collector.
func WithFailoverStats(p FailoverStatsProvider) CollectorOption {
	return func(c *Collector) {
		c.FailoverStats = p
	}
}

// WithRemediationStats attaches a RemediationStatsProvider to the live Collector.
func WithRemediationStats(p RemediationStatsProvider) CollectorOption {
	return func(c *Collector) {
		c.RemediationStats = p
	}
}

// Register registers counters, build metadata, and the live node/report collector
// on the controller-runtime Prometheus registry.
func Register(nodeStats NodeStatsProvider, reportStats ReportStatsProvider, opts ...CollectorOption) {
	registerOnce.Do(func() {
		BuildInfo.WithLabelValues(version.Version, version.Commit, version.GoVersion()).Set(1)
		ctrlmetrics.Registry.MustRegister(
			BuildInfo,
			BudgetBlocksTotal,
			BudgetBlocksByLayerTotal,
			DomainCorrelationBlocksTotal,
			RemediationActionsTotal,
			DiagnosticsTotal,
			DiagnosticProfileResultsTotal,
			DiagnosticInconclusiveTotal,
			QuarantineActionsTotal,
			L1ConditionActionsTotal,
			DiagnosticDurationSeconds,
			DiagnosticProfileDurationSeconds,
			ReportsGCTotal,
			NodeFlappingTotal,
			DrainsTotal,
			DrainEvictionsTotal,
			WebhookEventsTotal,
			WebhookDroppedTotal,
			EventBridgeEventsTotal,
			FailoverAllocationsTotal,
			FailoverReservationsTotal,
			FailoverClaimSeconds,
		)
		collector := &Collector{
			NodeStats:   nodeStats,
			ReportStats: reportStats,
		}
		for _, opt := range opts {
			if opt != nil {
				opt(collector)
			}
		}
		if collector.NodeStats != nil || collector.ReportStats != nil ||
			collector.DrainStats != nil || collector.WebhookStats != nil ||
			collector.FailoverStats != nil || collector.RemediationStats != nil {
			ctrlmetrics.Registry.MustRegister(collector)
		}
	})
}

var allReportPhases = []nhv1alpha1.NodeReportPhase{
	nhv1alpha1.ReportPhasePending,
	nhv1alpha1.ReportPhaseBlockedByBudget,
	nhv1alpha1.ReportPhaseDiagnosing,
	nhv1alpha1.ReportPhaseCleared,
	nhv1alpha1.ReportPhaseConfirmedUnhealthy,
	nhv1alpha1.ReportPhaseInconclusive,
}

var (
	quarantinedNodesDesc = prometheus.NewDesc(
		"nodehealth_quarantined_nodes",
		"Current number of nodes carrying quarantine taints.",
		[]string{"state"}, nil,
	)
	reportsDesc = prometheus.NewDesc(
		"nodehealth_reports",
		"Current number of NodeReports by lifecycle phase.",
		[]string{"phase"}, nil,
	)
	poolNodesTotalDesc = prometheus.NewDesc(
		"nodehealth_pool_nodes_total",
		"Current total number of nodes across managed node pools.",
		nil, nil,
	)
	budgetLimitDesc = prometheus.NewDesc(
		"nodehealth_budget_limit",
		"Current aggregate maximum number of nodes allowed to be quarantined by the blast-radius budget.",
		nil, nil,
	)
	poolQuarantinedNodesDesc = prometheus.NewDesc(
		"nodehealth_pool_quarantined_nodes",
		"Current number of quarantined nodes per managed node pool and taint state.",
		[]string{labelPool, "state"}, nil,
	)
	poolSizeDesc = prometheus.NewDesc(
		"nodehealth_pool_size",
		"Current number of nodes in each managed node pool.",
		[]string{labelPool}, nil,
	)
	poolBudgetLimitDesc = prometheus.NewDesc(
		"nodehealth_pool_budget_limit",
		"Current maximum number of nodes allowed to be quarantined in each managed node pool.",
		[]string{labelPool}, nil,
	)
	poolSuspectedBudgetLimitDesc = prometheus.NewDesc(
		"nodehealth_pool_suspected_budget_limit",
		"Current effective maximum number of nodes allowed to hold the suspected taint in each managed node pool.",
		[]string{labelPool}, nil,
	)
	policiesInvalidDesc = prometheus.NewDesc(
		"nodehealth_policies_invalid",
		"Current number of NodeHealthPolicies failing compilation or security ceiling checks.",
		nil, nil,
	)
	activeDrainsDesc = prometheus.NewDesc(
		"nodehealth_active_drains",
		"Current number of confirmed unhealthy nodes actively undergoing safe drain.",
		nil, nil,
	)
	activeRemediationsDesc = prometheus.NewDesc(
		"nodehealth_active_remediations",
		"Current number of confirmed unhealthy nodes actively undergoing decoupled tiered auto-remediation.",
		nil, nil,
	)
	webhookQueueLengthDesc = prometheus.NewDesc(
		"nodehealth_webhook_queue_length",
		"Current number of webhook notification events buffered in the delivery queue.",
		nil, nil,
	)
	webhookCircuitOpenDesc = prometheus.NewDesc(
		"nodehealth_webhook_circuit_open",
		"Whether the outbound webhook circuit breaker is currently open (1) or closed/probing (0).",
		nil, nil,
	)
	standbyNodesDesc = prometheus.NewDesc(
		"nodehealth_standby_nodes",
		"Current number of healthy available standby nodes by GPU type and topology.",
		[]string{labelGPUType, "topology"}, nil,
	)
	reservedNodesDesc = prometheus.NewDesc(
		"nodehealth_reserved_nodes",
		"Current number of standby nodes currently reserved for recovering workloads by GPU type and topology.",
		[]string{labelGPUType, "topology"}, nil,
	)
)

const labelPool = "pool"

// Collector emits point-in-time gauges from O(1) trackers.
type Collector struct {
	NodeStats        NodeStatsProvider
	ReportStats      ReportStatsProvider
	DrainStats       DrainStatsProvider
	RemediationStats RemediationStatsProvider
	WebhookStats     WebhookStatsProvider
	FailoverStats    FailoverStatsProvider
}

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- quarantinedNodesDesc
	ch <- reportsDesc
	ch <- poolNodesTotalDesc
	ch <- budgetLimitDesc
	ch <- poolQuarantinedNodesDesc
	ch <- poolSizeDesc
	ch <- poolBudgetLimitDesc
	ch <- poolSuspectedBudgetLimitDesc
	ch <- policiesInvalidDesc
	ch <- activeDrainsDesc
	ch <- activeRemediationsDesc
	ch <- webhookQueueLengthDesc
	ch <- webhookCircuitOpenDesc
	ch <- standbyNodesDesc
	ch <- reservedNodesDesc
}

// Collect implements prometheus.Collector.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	if c.NodeStats != nil {
		unhealthy, suspected := c.NodeStats.QuarantinedNodeCounts()
		ch <- prometheus.MustNewConstMetric(quarantinedNodesDesc, prometheus.GaugeValue, float64(unhealthy), "unhealthy")
		ch <- prometheus.MustNewConstMetric(quarantinedNodesDesc, prometheus.GaugeValue, float64(suspected), "suspected")
		if capProvider, ok := c.NodeStats.(PoolCapacityProvider); ok {
			totalNodes, budgetLimit := capProvider.PoolCapacity()
			ch <- prometheus.MustNewConstMetric(poolNodesTotalDesc, prometheus.GaugeValue, float64(totalNodes))
			ch <- prometheus.MustNewConstMetric(budgetLimitDesc, prometheus.GaugeValue, float64(budgetLimit))
		}
		if breakdown, ok := c.NodeStats.(PoolBreakdownProvider); ok {
			snaps := breakdown.PoolSnapshots()
			seenPools := make(map[string]struct{}, len(snaps))
			for _, ps := range snaps {
				if _, dup := seenPools[ps.Pool]; dup {
					continue
				}
				seenPools[ps.Pool] = struct{}{}
				ch <- prometheus.MustNewConstMetric(poolSizeDesc, prometheus.GaugeValue, float64(ps.TotalNodes), ps.Pool)
				ch <- prometheus.MustNewConstMetric(poolBudgetLimitDesc, prometheus.GaugeValue, float64(ps.BudgetLimit), ps.Pool)
				ch <- prometheus.MustNewConstMetric(
					poolSuspectedBudgetLimitDesc, prometheus.GaugeValue, float64(ps.SuspectedBudgetLimit), ps.Pool)
				ch <- prometheus.MustNewConstMetric(poolQuarantinedNodesDesc, prometheus.GaugeValue, float64(ps.Unhealthy), ps.Pool, "unhealthy")
				ch <- prometheus.MustNewConstMetric(poolQuarantinedNodesDesc, prometheus.GaugeValue, float64(ps.Suspected), ps.Pool, "suspected")
			}
		}
		if health, ok := c.NodeStats.(PolicyHealthProvider); ok {
			ch <- prometheus.MustNewConstMetric(policiesInvalidDesc, prometheus.GaugeValue, float64(health.InvalidPolicyCount()))
		}
	}

	if c.ReportStats != nil {
		for _, p := range allReportPhases {
			ch <- prometheus.MustNewConstMetric(reportsDesc, prometheus.GaugeValue, float64(c.ReportStats.ReportPhaseCount(p)), string(p))
		}
	}

	activeDrains := 0
	if c.DrainStats != nil {
		activeDrains = c.DrainStats.ActiveDrainCount()
	}
	ch <- prometheus.MustNewConstMetric(activeDrainsDesc, prometheus.GaugeValue, float64(activeDrains))

	activeRemediations := 0
	if c.RemediationStats != nil {
		activeRemediations = c.RemediationStats.ActiveRemediationCount()
	}
	ch <- prometheus.MustNewConstMetric(activeRemediationsDesc, prometheus.GaugeValue, float64(activeRemediations))

	queueLen := 0
	circuitOpen := 0.0
	if c.WebhookStats != nil {
		queueLen = c.WebhookStats.WebhookQueueLength()
		if c.WebhookStats.WebhookCircuitOpen() {
			circuitOpen = 1
		}
	}
	ch <- prometheus.MustNewConstMetric(webhookQueueLengthDesc, prometheus.GaugeValue, float64(queueLen))
	ch <- prometheus.MustNewConstMetric(webhookCircuitOpenDesc, prometheus.GaugeValue, circuitOpen)

	if c.FailoverStats != nil {
		for _, fs := range c.FailoverStats.FailoverSnapshots() {
			ch <- prometheus.MustNewConstMetric(standbyNodesDesc, prometheus.GaugeValue, float64(fs.Standby), fs.GPUType, fs.Topology)
			ch <- prometheus.MustNewConstMetric(reservedNodesDesc, prometheus.GaugeValue, float64(fs.Reserved), fs.GPUType, fs.Topology)
		}
	}
}
