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
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	labelResult = "result"

	// ReasonOther is the fallback metric label value used when a reason is empty
	// or exceeds the dynamic cardinality cap.
	ReasonOther = "other"

	maxDynamicReasons = 64
)

var builtinAllowedReasons = map[string]struct{}{
	"GPUXidError":    {},
	"RDMALinkDown":   {},
	"GPUHealthy":     {},
	"NCCLTimeout":    {},
	"SlowNode":       {},
	"HardwareFault":  {},
	"GPUMemoryError": {},
	"recovered":      {},
	"verified":       {},
	ReasonOther:      {},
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

var (
	// BudgetBlocksTotal counts quarantine attempts blocked by the blast-radius circuit breaker.
	BudgetBlocksTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "nodehealth_budget_blocks_total",
		Help: "Total number of node quarantine attempts blocked by the blast-radius budget.",
	})

	// DiagnosticsTotal counts completed diagnostic verdicts partitioned by verdict.
	DiagnosticsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_diagnostics_total",
		Help: "Total number of completed node diagnostic verdicts.",
	}, []string{"verdict"})

	// QuarantineActionsTotal counts quarantine actions partitioned by layer, action, reason, and dry_run.
	QuarantineActionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_quarantine_actions_total",
		Help: "Total number of node quarantine actions by layer, action, reason, and dry-run mode.",
	}, []string{"layer", "action", "reason", "dry_run"})

	// DiagnosticDurationSeconds observes diagnostic job duration in seconds partitioned by verdict.
	DiagnosticDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nodehealth_diagnostic_duration_seconds",
		Help:    "Duration of completed node diagnostic jobs in seconds.",
		Buckets: []float64{10, 30, 60, 120, 300, 600, 1200},
	}, []string{"verdict"})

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

	registerOnce sync.Once
)

// NodeStatsProvider returns point-in-time quarantined node counts without
// scanning the entire cluster NodeList.
type NodeStatsProvider interface {
	QuarantinedNodeCounts() (unhealthy, suspected int)
}

// PoolCapacityProvider is an optional interface that a NodeStatsProvider may
// implement to expose pool size and quarantine budget limit metrics in O(1).
type PoolCapacityProvider interface {
	PoolCapacity() (totalNodes, budgetLimit int)
}

// ReportStatsProvider returns point-in-time NodeReport counts per phase
// without scanning the entire NodeReportList.
type ReportStatsProvider interface {
	ReportPhaseCounts() map[nhv1alpha1.NodeReportPhase]int
}

// FastReportStatsProvider is an optional interface that a ReportStatsProvider
// may implement to expose per-phase counts without allocating a map.
type FastReportStatsProvider interface {
	ReportPhaseCount(phase nhv1alpha1.NodeReportPhase) int
}

// RegisteredMetricNames returns the complete sorted list of all nodehealth_*
// Prometheus metric names emitted by this package.
func RegisteredMetricNames() []string {
	names := []string{
		"nodehealth_budget_blocks_total",
		"nodehealth_budget_limit",
		"nodehealth_diagnostic_duration_seconds",
		"nodehealth_diagnostics_total",
		"nodehealth_drain_evictions_total",
		"nodehealth_drains_total",
		"nodehealth_node_flapping_total",
		"nodehealth_pool_nodes_total",
		"nodehealth_quarantine_actions_total",
		"nodehealth_quarantined_nodes",
		"nodehealth_reports",
		"nodehealth_reports_gc_total",
		"nodehealth_webhook_dropped_total",
		"nodehealth_webhook_events_total",
	}
	slices.Sort(names)
	return names
}

// Register registers counters and the live node/report collector on the
// controller-runtime Prometheus registry. The reader parameter is ignored and
// retained solely for backward compatibility; Collector only reads O(1) trackers.
func Register(
	_ client.Reader,
	nodeStats NodeStatsProvider,
	reportStats ReportStatsProvider,
	unhealthyKey, suspectedKey string,
) {
	registerOnce.Do(func() {
		ctrlmetrics.Registry.MustRegister(
			BudgetBlocksTotal,
			DiagnosticsTotal,
			QuarantineActionsTotal,
			DiagnosticDurationSeconds,
			ReportsGCTotal,
			NodeFlappingTotal,
			DrainsTotal,
			DrainEvictionsTotal,
			WebhookEventsTotal,
			WebhookDroppedTotal,
		)
		if nodeStats != nil || reportStats != nil {
			ctrlmetrics.Registry.MustRegister(&Collector{
				NodeStats:         nodeStats,
				ReportStats:       reportStats,
				UnhealthyTaintKey: unhealthyKey,
				SuspectedTaintKey: suspectedKey,
			})
		}
	})
}

var allReportPhases = []nhv1alpha1.NodeReportPhase{
	nhv1alpha1.ReportPhasePending,
	nhv1alpha1.ReportPhaseBlockedByBudget,
	nhv1alpha1.ReportPhaseDiagnosing,
	nhv1alpha1.ReportPhaseCleared,
	nhv1alpha1.ReportPhaseConfirmedUnhealthy,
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
		"Current total number of nodes in the managed node pool.",
		nil, nil,
	)
	budgetLimitDesc = prometheus.NewDesc(
		"nodehealth_budget_limit",
		"Current maximum number of nodes allowed to be quarantined by the blast-radius budget.",
		nil, nil,
	)
)

// Collector emits point-in-time gauges from O(1) trackers.
type Collector struct {
	NodeStats         NodeStatsProvider
	ReportStats       ReportStatsProvider
	UnhealthyTaintKey string
	SuspectedTaintKey string
}

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- quarantinedNodesDesc
	ch <- reportsDesc
	ch <- poolNodesTotalDesc
	ch <- budgetLimitDesc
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
	}

	if c.ReportStats != nil {
		if fast, ok := c.ReportStats.(FastReportStatsProvider); ok {
			for _, p := range allReportPhases {
				ch <- prometheus.MustNewConstMetric(reportsDesc, prometheus.GaugeValue, float64(fast.ReportPhaseCount(p)), string(p))
			}
			return
		}
		counts := c.ReportStats.ReportPhaseCounts()
		for _, p := range allReportPhases {
			ch <- prometheus.MustNewConstMetric(reportsDesc, prometheus.GaugeValue, float64(counts[p]), string(p))
		}
	}
}
