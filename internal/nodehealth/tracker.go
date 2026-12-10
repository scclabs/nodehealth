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

package nodehealth

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	toolscache "k8s.io/client-go/tools/cache"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
)

var (
	_ metrics.NodeStatsProvider    = (*PoolTracker)(nil)
	_ metrics.PoolCapacityProvider = (*PoolTracker)(nil)
)

const defaultReservationTTL = 15 * time.Second

// PoolTracker maintains an O(1) in-memory view of pool membership, quarantined
// nodes, and short-lived optimistic reservations so QuarantineBudget checks and
// Prometheus scrapes never perform full-cluster NodeList scans and never exceed
// the blast-radius budget during informer cache propagation lag.
type PoolTracker struct {
	mu                sync.Mutex
	poolSelector      labels.Selector
	unhealthyTaintKey string
	suspectedTaintKey string
	reservationTTL    time.Duration
	nowFn             func() time.Time

	maxUnhealthyPercent atomic.Int64
	minAllowed          atomic.Int64
	poolCount           atomic.Int64
	quarantinedCount    atomic.Int64
	unhealthyCount      atomic.Int64
	suspectedCount      atomic.Int64

	poolNodes       map[string]struct{}
	poolQuarantined map[string]struct{}
	unhealthySet    map[string]struct{}
	suspectedSet    map[string]struct{}
	reservations    map[string]time.Time
}

// NewPoolTracker constructs a PoolTracker for the given pool selector and taint keys.
func NewPoolTracker(poolSelector labels.Selector, unhealthyKey, suspectedKey string) *PoolTracker {
	t := &PoolTracker{
		poolSelector:      poolSelector,
		unhealthyTaintKey: ResolveTaintKey(unhealthyKey, DefaultUnhealthyTaintKey),
		suspectedTaintKey: ResolveTaintKey(suspectedKey, DefaultSuspectedTaintKey),
		reservationTTL:    defaultReservationTTL,
		nowFn:             time.Now,
		poolNodes:         make(map[string]struct{}),
		poolQuarantined:   make(map[string]struct{}),
		unhealthySet:      make(map[string]struct{}),
		suspectedSet:      make(map[string]struct{}),
		reservations:      make(map[string]time.Time),
	}
	t.maxUnhealthyPercent.Store(5)
	t.minAllowed.Store(1)
	return t
}

// SetBudgetParams configures the blast-radius budget parameters used by PoolCapacity.
func (t *PoolTracker) SetBudgetParams(maxPercent, minAllowed int) {
	t.maxUnhealthyPercent.Store(int64(maxPercent))
	t.minAllowed.Store(int64(minAllowed))
}

// OnAdd implements toolscache.ResourceEventHandler.
func (t *PoolTracker) OnAdd(obj any, _ bool) {
	if node, ok := obj.(*corev1.Node); ok {
		t.UpdateNode(node)
	}
}

// OnUpdate implements toolscache.ResourceEventHandler.
func (t *PoolTracker) OnUpdate(_, newObj any) {
	if node, ok := newObj.(*corev1.Node); ok {
		t.UpdateNode(node)
	}
}

// OnDelete implements toolscache.ResourceEventHandler.
func (t *PoolTracker) OnDelete(obj any) {
	if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = tomb.Obj
	}
	if node, ok := obj.(*corev1.Node); ok {
		t.DeleteNode(node.Name)
	}
}

// UpdateNode updates tracked membership and quarantine taints for one Node.
func (t *PoolTracker) UpdateNode(node *corev1.Node) {
	t.updateNodeChanged(node)
}

func (t *PoolTracker) updateNodeChanged(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	inPool := t.poolSelector == nil || t.poolSelector.Matches(labels.Set(node.Labels))
	unhealthy := HasTaint(node, t.unhealthyTaintKey)
	suspected := HasTaint(node, t.suspectedTaintKey)

	t.mu.Lock()
	defer t.mu.Unlock()

	changed := false
	_, wasInPool := t.poolNodes[node.Name]
	if inPool {
		if !wasInPool {
			t.poolNodes[node.Name] = struct{}{}
			changed = true
		}
	} else if wasInPool {
		delete(t.poolNodes, node.Name)
		changed = true
	}

	_, wasUnhealthy := t.unhealthySet[node.Name]
	if unhealthy {
		if !wasUnhealthy {
			t.unhealthySet[node.Name] = struct{}{}
			changed = true
		}
	} else if wasUnhealthy {
		delete(t.unhealthySet, node.Name)
		changed = true
	}

	_, wasSuspected := t.suspectedSet[node.Name]
	if suspected {
		if !wasSuspected {
			t.suspectedSet[node.Name] = struct{}{}
			changed = true
		}
	} else if wasSuspected {
		delete(t.suspectedSet, node.Name)
		changed = true
	}

	quarantined := inPool && (unhealthy || suspected)
	_, wasQuarantined := t.poolQuarantined[node.Name]
	if quarantined {
		if !wasQuarantined {
			t.poolQuarantined[node.Name] = struct{}{}
			changed = true
		}
	} else if wasQuarantined {
		delete(t.poolQuarantined, node.Name)
		changed = true
	}

	if unhealthy || suspected {
		delete(t.reservations, node.Name)
	}
	if changed {
		t.syncCountersLocked()
	}
	return changed
}

// DeleteNode removes a deleted Node from all tracked sets.
func (t *PoolTracker) DeleteNode(name string) {
	t.deleteNodeChanged(name)
}

func (t *PoolTracker) deleteNodeChanged(name string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	changed := false
	if _, ok := t.poolNodes[name]; ok {
		delete(t.poolNodes, name)
		changed = true
	}
	if _, ok := t.poolQuarantined[name]; ok {
		delete(t.poolQuarantined, name)
		changed = true
	}
	if _, ok := t.unhealthySet[name]; ok {
		delete(t.unhealthySet, name)
		changed = true
	}
	if _, ok := t.suspectedSet[name]; ok {
		delete(t.suspectedSet, name)
		changed = true
	}
	delete(t.reservations, name)
	if changed {
		t.syncCountersLocked()
	}
	return changed
}

func (t *PoolTracker) syncCountersLocked() {
	t.poolCount.Store(int64(len(t.poolNodes)))
	t.quarantinedCount.Store(int64(len(t.poolQuarantined)))
	t.unhealthyCount.Store(int64(len(t.unhealthySet)))
	t.suspectedCount.Store(int64(len(t.suspectedSet)))
}

// QuarantinedNodeCounts implements metrics.NodeStatsProvider in lock-free O(1).
func (t *PoolTracker) QuarantinedNodeCounts() (unhealthy, suspected int) {
	return int(t.unhealthyCount.Load()), int(t.suspectedCount.Load())
}

// PoolSize returns the current number of nodes in the tracked pool in lock-free O(1).
func (t *PoolTracker) PoolSize() int {
	return int(t.poolCount.Load())
}

// PoolQuarantinedCount returns the current number of quarantined nodes in the tracked pool in lock-free O(1).
func (t *PoolTracker) PoolQuarantinedCount() int {
	return int(t.quarantinedCount.Load())
}

// PoolCapacity implements metrics.PoolCapacityProvider in lock-free O(1).
func (t *PoolTracker) PoolCapacity() (totalNodes, budgetLimit int) {
	total := int(t.poolCount.Load())
	if total == 0 {
		return 0, 0
	}
	allowed, _ := BudgetLimit(total, int(t.maxUnhealthyPercent.Load()), int(t.minAllowed.Load()))
	return total, allowed
}

// Reserve checks the blast-radius budget in O(1) and atomically records an
// optimistic reservation for targetNode if allowed.
func (t *PoolTracker) Reserve(targetNode *corev1.Node, maxUnhealthyPercent, minAllowed int) (bool, string) {
	if targetNode == nil {
		return false, "target node is nil"
	}
	if HasTaint(targetNode, t.unhealthyTaintKey) || HasTaint(targetNode, t.suspectedTaintKey) {
		return true, ""
	}
	if t.poolSelector != nil && !t.poolSelector.Matches(labels.Set(targetNode.Labels)) {
		return false, fmt.Sprintf("node %s does not match pool selector", targetNode.Name)
	}

	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()

	// Fast-path skip pruning when no reservations are active.
	if len(t.reservations) > 0 {
		for name, exp := range t.reservations {
			if !now.Before(exp) {
				delete(t.reservations, name)
			}
		}
	}

	// Ensure targetNode is represented in pool size if informer hasn't delivered it yet.
	total := len(t.poolNodes)
	if _, ok := t.poolNodes[targetNode.Name]; !ok {
		total++
	}
	if total == 0 {
		return false, "no nodes in pool"
	}

	// If targetNode is already recorded as quarantined in the tracker (e.g. a
	// concurrent reconcile already tainted it while caller holds a stale copy),
	// allow without consuming an additional budget slot.
	if _, already := t.poolQuarantined[targetNode.Name]; already {
		return true, ""
	}

	// Count quarantined pool nodes + active non-overlapping reservations.
	quarantined := len(t.poolQuarantined)
	if len(t.reservations) > 0 {
		// If targetNode already holds an active reservation, refresh TTL and allow.
		if _, reserved := t.reservations[targetNode.Name]; reserved {
			t.reservations[targetNode.Name] = now.Add(t.reservationTTL)
			return true, ""
		}
		for name := range t.reservations {
			if _, already := t.poolQuarantined[name]; !already {
				quarantined++
			}
		}
	}

	allowed, pct := BudgetLimit(total, maxUnhealthyPercent, minAllowed)
	if quarantined >= allowed {
		return false, fmt.Sprintf("quarantine budget reached: %d/%d pool nodes already quarantined (limit %d, %d%%)",
			quarantined, total, allowed, pct)
	}
	t.reservations[targetNode.Name] = now.Add(t.reservationTTL)
	return true, ""
}

// ReleaseReservation clears an optimistic reservation when a Patch fails or is skipped.
func (t *PoolTracker) ReleaseReservation(nodeName string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.reservations, nodeName)
}

func (t *PoolTracker) now() time.Time {
	if t.nowFn != nil {
		return t.nowFn()
	}
	return time.Now()
}

var knownReportPhases = [5]nhv1alpha1.NodeReportPhase{
	nhv1alpha1.ReportPhasePending,
	nhv1alpha1.ReportPhaseBlockedByBudget,
	nhv1alpha1.ReportPhaseDiagnosing,
	nhv1alpha1.ReportPhaseCleared,
	nhv1alpha1.ReportPhaseConfirmedUnhealthy,
}

func phaseIndex(p nhv1alpha1.NodeReportPhase) int {
	switch p {
	case nhv1alpha1.ReportPhasePending:
		return 0
	case nhv1alpha1.ReportPhaseBlockedByBudget:
		return 1
	case nhv1alpha1.ReportPhaseDiagnosing:
		return 2
	case nhv1alpha1.ReportPhaseCleared:
		return 3
	case nhv1alpha1.ReportPhaseConfirmedUnhealthy:
		return 4
	default:
		return -1
	}
}

// ReportTracker maintains O(1) lock-free per-phase NodeReport counts for Prometheus scrapes.
type ReportTracker struct {
	mu          sync.Mutex
	phases      map[string]nhv1alpha1.NodeReportPhase
	phaseCounts [5]atomic.Int64
}

// NewReportTracker constructs a ReportTracker.
func NewReportTracker() *ReportTracker {
	return &ReportTracker{
		phases: make(map[string]nhv1alpha1.NodeReportPhase),
	}
}

// OnAdd implements toolscache.ResourceEventHandler.
func (t *ReportTracker) OnAdd(obj any, _ bool) {
	if rep, ok := obj.(*nhv1alpha1.NodeReport); ok {
		t.UpdateReport(rep)
	}
}

// OnUpdate implements toolscache.ResourceEventHandler.
func (t *ReportTracker) OnUpdate(_, newObj any) {
	if rep, ok := newObj.(*nhv1alpha1.NodeReport); ok {
		t.UpdateReport(rep)
	}
}

// OnDelete implements toolscache.ResourceEventHandler.
func (t *ReportTracker) OnDelete(obj any) {
	if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = tomb.Obj
	}
	if rep, ok := obj.(*nhv1alpha1.NodeReport); ok {
		t.DeleteReport(rep.Name)
	}
}

// UpdateReport records the current phase of a NodeReport in O(1).
func (t *ReportTracker) UpdateReport(rep *nhv1alpha1.NodeReport) {
	if rep == nil {
		return
	}
	phase := rep.Status.Phase
	if phase == "" {
		phase = nhv1alpha1.ReportPhasePending
	}
	newIdx := phaseIndex(phase)

	t.mu.Lock()
	defer t.mu.Unlock()
	if prev, exists := t.phases[rep.Name]; exists {
		if prev == phase {
			return
		}
		if prevIdx := phaseIndex(prev); prevIdx >= 0 {
			t.phaseCounts[prevIdx].Add(-1)
		}
	}
	t.phases[rep.Name] = phase
	if newIdx >= 0 {
		t.phaseCounts[newIdx].Add(1)
	}
}

// DeleteReport removes a deleted NodeReport from phase tracking.
func (t *ReportTracker) DeleteReport(name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if prev, exists := t.phases[name]; exists {
		if prevIdx := phaseIndex(prev); prevIdx >= 0 {
			t.phaseCounts[prevIdx].Add(-1)
		}
		delete(t.phases, name)
	}
}

// ReportPhaseCount returns the current number of NodeReports in phase p in
// lock-free O(1) with zero allocations.
func (t *ReportTracker) ReportPhaseCount(p nhv1alpha1.NodeReportPhase) int {
	idx := phaseIndex(p)
	if idx < 0 {
		return 0
	}
	v := t.phaseCounts[idx].Load()
	if v < 0 {
		return 0
	}
	return int(v)
}

// ReportPhaseCounts implements metrics.ReportStatsProvider in lock-free O(1).
func (t *ReportTracker) ReportPhaseCounts() map[nhv1alpha1.NodeReportPhase]int {
	out := make(map[nhv1alpha1.NodeReportPhase]int, len(knownReportPhases))
	for i, p := range knownReportPhases {
		if v := t.phaseCounts[i].Load(); v > 0 {
			out[p] = int(v)
		}
	}
	return out
}
