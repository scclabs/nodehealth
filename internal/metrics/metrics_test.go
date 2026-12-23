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

package metrics

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatalf("read prometheus counter: %v", err)
	}
	return m.GetCounter().GetValue()
}

func TestNormalizeReasonAllowlist(t *testing.T) {
	allowlist := []string{
		"GPUXidError",
		"RDMALinkDown",
		"GPUHealthy",
		"NCCLTimeout",
		"SlowNode",
		"HardwareFault",
		"GPUMemoryError",
		"recovered",
		"verified",
		"other",
	}

	n := newReasonNormalizer()
	for _, reason := range allowlist {
		if got := n.normalize(reason); got != reason {
			t.Errorf("normalize(%q) = %q, want %q", reason, got, reason)
		}
	}

	if got := n.normalize(""); got != ReasonOther {
		t.Errorf("normalize(\"\") = %q, want %q", got, ReasonOther)
	}
	if got := n.normalize("   "); got != ReasonOther {
		t.Errorf("normalize(\"   \") = %q, want %q", got, ReasonOther)
	}
}

func TestNormalizeReasonDynamicCap(t *testing.T) {
	n := newReasonNormalizer()
	unique := make(map[string]struct{})

	// First record all built-in allowlist values.
	for reason := range builtinAllowedReasons {
		unique[n.normalize(reason)] = struct{}{}
	}

	// Feed 200 distinct dynamic reasons.
	const totalDynamic = 200
	overflowCount := 0
	for i := range totalDynamic {
		reason := fmt.Sprintf("DynamicReason-%03d", i)
		got := n.normalize(reason)
		unique[got] = struct{}{}
		if i < maxDynamicReasons {
			if got != reason {
				t.Fatalf("dynamic reason %d (%q) = %q, want %q", i, reason, got, reason)
			}
		} else {
			if got != ReasonOther {
				t.Fatalf("overflow reason %d (%q) = %q, want %q", i, reason, got, ReasonOther)
			}
			overflowCount++
		}
	}

	if overflowCount != totalDynamic-maxDynamicReasons {
		t.Fatalf("overflowCount = %d, want %d", overflowCount, totalDynamic-maxDynamicReasons)
	}

	maxUnique := len(builtinAllowedReasons) + maxDynamicReasons
	if len(unique) > maxUnique {
		t.Fatalf("unique normalized reasons = %d, exceeds bound %d", len(unique), maxUnique)
	}

	// Previously admitted dynamic reasons remain admitted.
	if got := n.normalize("DynamicReason-000"); got != "DynamicReason-000" {
		t.Errorf("previously admitted reason = %q, want %q", got, "DynamicReason-000")
	}

	// Built-in allowlist reasons continue to pass through even when dynamic cap is saturated.
	if got := n.normalize("GPUXidError"); got != "GPUXidError" {
		t.Errorf("allowlisted reason after saturation = %q, want %q", got, "GPUXidError")
	}
}

func TestNormalizeReasonConcurrent(t *testing.T) {
	n := newReasonNormalizer()
	const (
		goroutines = 8
		perWorker  = 50
	)

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		unique = make(map[string]struct{})
	)
	for g := range goroutines {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range perWorker {
				got := n.normalize(fmt.Sprintf("Worker-%d-Reason-%d", worker, i))
				mu.Lock()
				unique[got] = struct{}{}
				mu.Unlock()
			}
		}(g)
	}
	wg.Wait()

	// At most maxDynamicReasons distinct dynamic values plus "other".
	if len(unique) > maxDynamicReasons+1 {
		t.Fatalf("concurrent unique values = %d, exceeds bound %d", len(unique), maxDynamicReasons+1)
	}
}

func TestRecordQuarantineAction(t *testing.T) {
	allowCounter := QuarantineActionsTotal.WithLabelValues("L1", "quarantine", "GPUXidError", "false")
	beforeAllow := counterValue(t, allowCounter)
	RecordQuarantineAction("L1", "quarantine", "GPUXidError", false)
	afterAllow := counterValue(t, allowCounter)
	if afterAllow-beforeAllow != 1 {
		t.Fatalf("expected counter delta 1 for allowlisted reason, got %v", afterAllow-beforeAllow)
	}

	dryRunCounter := QuarantineActionsTotal.WithLabelValues("L2", "suspect", ReasonOther, "true")
	beforeDryRun := counterValue(t, dryRunCounter)
	RecordQuarantineAction("L2", "suspect", "", true)
	afterDryRun := counterValue(t, dryRunCounter)
	if afterDryRun-beforeDryRun != 1 {
		t.Fatalf("expected counter delta 1 for empty reason mapped to other, got %v", afterDryRun-beforeDryRun)
	}

	// Verify exported NormalizeReason respects the cap on the default normalizer.
	seen := make(map[string]struct{})
	for i := range 200 {
		seen[NormalizeReason(fmt.Sprintf("ExportedRandomReason-%03d", i))] = struct{}{}
	}
	if len(seen) > maxDynamicReasons+1 {
		t.Fatalf("exported NormalizeReason produced %d unique values, exceeds bound %d", len(seen), maxDynamicReasons+1)
	}
	if _, hasOther := seen[ReasonOther]; !hasOther {
		t.Fatal("expected overflow reasons to map to \"other\"")
	}
}

type stubNodeStats struct {
	unhealthy       int
	suspected       int
	totalNodes      int
	budgetLimit     int
	invalidPolicies int
	snapshots       []PoolSnapshot
}

func (s stubNodeStats) QuarantinedNodeCounts() (int, int) {
	return s.unhealthy, s.suspected
}

func (s stubNodeStats) PoolCapacity() (int, int) {
	return s.totalNodes, s.budgetLimit
}

func (s stubNodeStats) PoolSnapshots() []PoolSnapshot {
	return s.snapshots
}

func (s stubNodeStats) InvalidPolicyCount() int {
	return s.invalidPolicies
}

type stubDrainStats struct {
	active int
}

func (s stubDrainStats) ActiveDrainCount() int {
	return s.active
}

type stubWebhookStats struct {
	queueLen    int
	circuitOpen bool
}

func (s stubWebhookStats) WebhookQueueLength() int {
	return s.queueLen
}

func (s stubWebhookStats) WebhookCircuitOpen() bool {
	return s.circuitOpen
}

type stubFailoverStats struct {
	snapshots []FailoverBucketSnapshot
}

func (s stubFailoverStats) FailoverSnapshots() []FailoverBucketSnapshot {
	return s.snapshots
}

type stubReportStats struct {
	counts map[nhv1alpha1.NodeReportPhase]int
	calls  int
}

func (s *stubReportStats) ReportPhaseCount(phase nhv1alpha1.NodeReportPhase) int {
	s.calls++
	return s.counts[phase]
}

func TestRegisteredMetricNames(t *testing.T) {
	names := RegisteredMetricNames()
	if len(names) == 0 {
		t.Fatal("RegisteredMetricNames returned empty slice")
	}
	if !slices.IsSorted(names) {
		t.Fatalf("RegisteredMetricNames is not sorted: %v", names)
	}
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if !strings.HasPrefix(name, "nodehealth_") {
			t.Errorf("metric %q missing nodehealth_ prefix", name)
		}
		if _, dup := seen[name]; dup {
			t.Errorf("duplicate metric name %q", name)
		}
		seen[name] = struct{}{}
	}

	// Touch labeled metrics so every registered MetricFamily is emitted on Gather.
	BudgetBlocksByLayerTotal.WithLabelValues("L1", "total").Add(0)
	DomainCorrelationBlocksTotal.WithLabelValues("tor", "RDMALinkDown").Add(0)
	DiagnosticsTotal.WithLabelValues("cleared").Add(0)
	DiagnosticProfileResultsTotal.WithLabelValues("default", "default", "cleared", "passed").Add(0)
	DiagnosticInconclusiveTotal.WithLabelValues("image_pull_failed").Add(0)
	QuarantineActionsTotal.WithLabelValues("L1", "quarantine", "GPUXidError", "false").Add(0)
	L1ConditionActionsTotal.WithLabelValues("GPUThrottled", "suspected", "report_created").Add(0)
	DiagnosticDurationSeconds.WithLabelValues("cleared").Observe(0)
	DiagnosticProfileDurationSeconds.WithLabelValues("default", "default", "cleared").Observe(0)
	ReportsGCTotal.WithLabelValues("Cleared").Add(0)
	DrainsTotal.WithLabelValues("success").Add(0)
	DrainEvictionsTotal.WithLabelValues("evicted").Add(0)
	RemediationActionsTotal.WithLabelValues("GPUReset", "requested").Add(0)
	WebhookEventsTotal.WithLabelValues("quarantined", "ok").Add(0)
	WebhookDroppedTotal.WithLabelValues("quarantined").Add(0)
	EventBridgeEventsTotal.WithLabelValues("created", "created").Add(0)
	FailoverAllocationsTotal.WithLabelValues("allocated").Add(0)
	FailoverReservationsTotal.WithLabelValues("claimed").Add(0)
	FailoverClaimSeconds.WithLabelValues("RTX-5090").Observe(0)
	StragglerEvaluationsTotal.WithLabelValues("ok").Add(0)
	StragglerDetectionsTotal.WithLabelValues("sm_clock", "dry_run").Add(0)
	StragglerPeerGroupsActive.Set(0)

	reg := prometheus.NewRegistry()
	reg.MustRegister(
		BuildInfo,
		BudgetBlocksTotal,
		BudgetBlocksByLayerTotal,
		DomainCorrelationBlocksTotal,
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
		RemediationActionsTotal,
		WebhookEventsTotal,
		WebhookDroppedTotal,
		EventBridgeEventsTotal,
		FailoverAllocationsTotal,
		FailoverReservationsTotal,
		FailoverClaimSeconds,
		StragglerEvaluationsTotal,
		StragglerDetectionsTotal,
		StragglerPeerGroupsActive,
		&Collector{
			NodeStats: stubNodeStats{
				unhealthy:       1,
				suspected:       2,
				totalNodes:      10,
				budgetLimit:     2,
				invalidPolicies: 1,
				snapshots: []PoolSnapshot{{
					Pool:                 "h100-pool",
					TotalNodes:           10,
					BudgetLimit:          2,
					SuspectedBudgetLimit: 1,
					Unhealthy:            1,
					Suspected:            2,
				}},
			},
			ReportStats: &stubReportStats{
				counts: map[nhv1alpha1.NodeReportPhase]int{nhv1alpha1.ReportPhasePending: 1},
			},
			DrainStats:   stubDrainStats{active: 1},
			WebhookStats: stubWebhookStats{queueLen: 3, circuitOpen: true},
			FailoverStats: stubFailoverStats{
				snapshots: []FailoverBucketSnapshot{{
					GPUType:  "RTX-5090",
					Topology: "su1",
					Standby:  2,
					Reserved: 1,
				}},
			},
		},
	)

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather registry: %v", err)
	}
	gathered := make([]string, 0, len(mfs))
	for _, mf := range mfs {
		gathered = append(gathered, mf.GetName())
	}
	slices.Sort(gathered)

	if !slices.Equal(names, gathered) {
		t.Fatalf("RegisteredMetricNames() = %v, want gathered %v", names, gathered)
	}

	// Returned slice must be a fresh copy so callers cannot mutate package state.
	names[0] = "mutated"
	if RegisteredMetricNames()[0] == "mutated" {
		t.Fatal("RegisteredMetricNames returned a shared slice")
	}
}

func TestCollectorPerPoolAndReportStatsProvider(t *testing.T) {
	reports := &stubReportStats{
		counts: map[nhv1alpha1.NodeReportPhase]int{
			nhv1alpha1.ReportPhasePending:            2,
			nhv1alpha1.ReportPhaseBlockedByBudget:    1,
			nhv1alpha1.ReportPhaseDiagnosing:         3,
			nhv1alpha1.ReportPhaseCleared:            4,
			nhv1alpha1.ReportPhaseConfirmedUnhealthy: 5,
			nhv1alpha1.ReportPhaseInconclusive:       2,
		},
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(&Collector{
		NodeStats: stubNodeStats{
			unhealthy:   3,
			suspected:   1,
			totalNodes:  40,
			budgetLimit: 2,
			snapshots: []PoolSnapshot{
				{Pool: "h100", TotalNodes: 20, BudgetLimit: 2, SuspectedBudgetLimit: 1, Unhealthy: 2, Suspected: 0},
				{Pool: "a100", TotalNodes: 20, BudgetLimit: 1, SuspectedBudgetLimit: 1, Unhealthy: 1, Suspected: 1},
			},
		},
		ReportStats: reports,
	})

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather collector: %v", err)
	}
	if reports.calls != len(allReportPhases) {
		t.Fatalf("ReportPhaseCount calls = %d, want %d", reports.calls, len(allReportPhases))
	}

	byName := make(map[string]*dto.MetricFamily, len(mfs))
	for _, mf := range mfs {
		byName[mf.GetName()] = mf
	}

	reportsMF := byName["nodehealth_reports"]
	if reportsMF == nil {
		t.Fatal("missing nodehealth_reports metric family")
	}
	gotPhases := make(map[nhv1alpha1.NodeReportPhase]float64, len(reportsMF.GetMetric()))
	for _, m := range reportsMF.GetMetric() {
		for _, lp := range m.GetLabel() {
			if lp.GetName() == "phase" {
				gotPhases[nhv1alpha1.NodeReportPhase(lp.GetValue())] = m.GetGauge().GetValue()
			}
		}
	}
	for phase, want := range reports.counts {
		if got := gotPhases[phase]; got != float64(want) {
			t.Errorf("nodehealth_reports{phase=%q} = %v, want %d", phase, got, want)
		}
	}

	poolSizeMF := byName["nodehealth_pool_size"]
	if poolSizeMF == nil || len(poolSizeMF.GetMetric()) != 2 {
		t.Fatalf("expected 2 nodehealth_pool_size series, got %v", poolSizeMF)
	}
	poolQuarantinedMF := byName["nodehealth_pool_quarantined_nodes"]
	if poolQuarantinedMF == nil || len(poolQuarantinedMF.GetMetric()) != 4 {
		t.Fatalf("expected 4 nodehealth_pool_quarantined_nodes series, got %v", poolQuarantinedMF)
	}
	poolLimitMF := byName["nodehealth_pool_budget_limit"]
	if poolLimitMF == nil || len(poolLimitMF.GetMetric()) != 2 {
		t.Fatalf("expected 2 nodehealth_pool_budget_limit series, got %v", poolLimitMF)
	}
	poolSuspectedLimitMF := byName["nodehealth_pool_suspected_budget_limit"]
	if poolSuspectedLimitMF == nil || len(poolSuspectedLimitMF.GetMetric()) != 2 {
		t.Fatalf("expected 2 nodehealth_pool_suspected_budget_limit series, got %v", poolSuspectedLimitMF)
	}
}

func TestRecordBudgetBlock(t *testing.T) {
	beforeTotal := counterValue(t, BudgetBlocksTotal)
	layerCounter := BudgetBlocksByLayerTotal.WithLabelValues("L2", "suspected")
	beforeLayer := counterValue(t, layerCounter)

	RecordBudgetBlock("L2", "suspected")

	if delta := counterValue(t, BudgetBlocksTotal) - beforeTotal; delta != 1 {
		t.Fatalf("BudgetBlocksTotal delta = %v, want 1", delta)
	}
	if delta := counterValue(t, layerCounter) - beforeLayer; delta != 1 {
		t.Fatalf("BudgetBlocksByLayerTotal{L2,suspected} delta = %v, want 1", delta)
	}
}

func TestRecordDiagnosticOutcome(t *testing.T) {
	aggBefore := counterValue(t, DiagnosticsTotal.WithLabelValues("confirmed_unhealthy"))
	profBefore := counterValue(t, DiagnosticProfileResultsTotal.WithLabelValues("h100-pool", "gpu-deep-verify", "confirmed_unhealthy", "metric_rule_failed"))

	RecordDiagnosticOutcome("h100-pool", "gpu-deep-verify", "confirmed_unhealthy", "metric_rule_failed", 42.5, true)

	if delta := counterValue(t, DiagnosticsTotal.WithLabelValues("confirmed_unhealthy")) - aggBefore; delta != 1 {
		t.Fatalf("DiagnosticsTotal delta = %v, want 1", delta)
	}
	if delta := counterValue(t, DiagnosticProfileResultsTotal.WithLabelValues("h100-pool", "gpu-deep-verify", "confirmed_unhealthy", "metric_rule_failed")) - profBefore; delta != 1 {
		t.Fatalf("DiagnosticProfileResultsTotal delta = %v, want 1", delta)
	}

	// Empty pool/profile default cleanly to "default".
	defBefore := counterValue(t, DiagnosticProfileResultsTotal.WithLabelValues("default", "default", "patrol_busy", "node_busy"))
	RecordDiagnosticOutcome("", "", "patrol_busy", "node_busy", 0, false)
	if delta := counterValue(t, DiagnosticProfileResultsTotal.WithLabelValues("default", "default", "patrol_busy", "node_busy")) - defBefore; delta != 1 {
		t.Fatalf("default pool/profile DiagnosticProfileResultsTotal delta = %v, want 1", delta)
	}
}

func TestAuditH15L1_CollectorDedupDuplicatePoolsAndNormalizeRemediationAction(t *testing.T) {
	reg := prometheus.NewRegistry()
	c := &Collector{
		NodeStats: stubNodeStats{
			snapshots: []PoolSnapshot{
				{Pool: "default", TotalNodes: 10, BudgetLimit: 1, Unhealthy: 1},
				{Pool: "default", TotalNodes: 2, BudgetLimit: 1, Unhealthy: 0},
			},
		},
	}
	reg.MustRegister(c)
	if _, err := reg.Gather(); err != nil {
		t.Fatalf("expected Collector.Collect to deduplicate duplicate pool snapshots without gather error, got: %v", err)
	}

	beforeOther := counterValue(t, RemediationActionsTotal.WithLabelValues(ReasonOther, "requested"))
	RecordRemediationAction("arbitrary-unbounded-user-value", "requested")
	if delta := counterValue(t, RemediationActionsTotal.WithLabelValues(ReasonOther, "requested")) - beforeOther; delta != 1 {
		t.Fatalf("expected unknown remediation action normalized to %q, delta=%v", ReasonOther, delta)
	}
}
