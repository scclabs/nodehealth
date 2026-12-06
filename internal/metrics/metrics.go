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
	"context"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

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

	registerOnce sync.Once
)

// NodeStatsProvider returns point-in-time quarantined node counts without
// scanning the entire cluster NodeList.
type NodeStatsProvider interface {
	QuarantinedNodeCounts() (unhealthy, suspected int)
}

// ReportStatsProvider returns point-in-time NodeReport counts per phase
// without scanning the entire NodeReportList.
type ReportStatsProvider interface {
	ReportPhaseCounts() map[nhv1alpha1.NodeReportPhase]int
}

// Register registers counters and the live node/report collector on the
// controller-runtime Prometheus registry.
func Register(
	reader client.Reader,
	nodeStats NodeStatsProvider,
	reportStats ReportStatsProvider,
	unhealthyKey, suspectedKey string,
) {
	registerOnce.Do(func() {
		ctrlmetrics.Registry.MustRegister(BudgetBlocksTotal, DiagnosticsTotal)
		if reader != nil || (nodeStats != nil && reportStats != nil) {
			ctrlmetrics.Registry.MustRegister(&Collector{
				Reader:            reader,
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
)

// Collector emits point-in-time gauges from O(1) trackers or the informer cache.
type Collector struct {
	Reader            client.Reader
	NodeStats         NodeStatsProvider
	ReportStats       ReportStatsProvider
	UnhealthyTaintKey string
	SuspectedTaintKey string
}

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- quarantinedNodesDesc
	ch <- reportsDesc
}

// Collect implements prometheus.Collector.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	ctx := context.Background()

	if c.NodeStats != nil {
		unhealthy, suspected := c.NodeStats.QuarantinedNodeCounts()
		ch <- prometheus.MustNewConstMetric(quarantinedNodesDesc, prometheus.GaugeValue, float64(unhealthy), "unhealthy")
		ch <- prometheus.MustNewConstMetric(quarantinedNodesDesc, prometheus.GaugeValue, float64(suspected), "suspected")
	} else if c.Reader != nil {
		var nodes corev1.NodeList
		if err := c.Reader.List(ctx, &nodes); err == nil {
			var unhealthy, suspected float64
			for i := range nodes.Items {
				for _, t := range nodes.Items[i].Spec.Taints {
					switch t.Key {
					case c.UnhealthyTaintKey:
						unhealthy++
					case c.SuspectedTaintKey:
						suspected++
					}
				}
			}
			ch <- prometheus.MustNewConstMetric(quarantinedNodesDesc, prometheus.GaugeValue, unhealthy, "unhealthy")
			ch <- prometheus.MustNewConstMetric(quarantinedNodesDesc, prometheus.GaugeValue, suspected, "suspected")
		}
	}

	if c.ReportStats != nil {
		counts := c.ReportStats.ReportPhaseCounts()
		for _, p := range allReportPhases {
			ch <- prometheus.MustNewConstMetric(reportsDesc, prometheus.GaugeValue, float64(counts[p]), string(p))
		}
		return
	}

	if c.Reader != nil {
		var reports nhv1alpha1.NodeReportList
		if err := c.Reader.List(ctx, &reports); err == nil {
			counts := make(map[nhv1alpha1.NodeReportPhase]float64, len(allReportPhases))
			for i := range reports.Items {
				p := reports.Items[i].Status.Phase
				if p == "" {
					p = nhv1alpha1.ReportPhasePending
				}
				counts[p]++
			}
			for _, p := range allReportPhases {
				ch <- prometheus.MustNewConstMetric(reportsDesc, prometheus.GaugeValue, counts[p], string(p))
			}
		}
	}
}
