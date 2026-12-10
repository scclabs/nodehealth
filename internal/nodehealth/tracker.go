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
	"maps"
	"sync"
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
	mu                  sync.RWMutex
	poolSelector        labels.Selector
	unhealthyTaintKey   string
	suspectedTaintKey   string
	maxUnhealthyPercent int
	minAllowed          int
	reservationTTL      time.Duration
	nowFn               func() time.Time

	poolNodes       map[string]struct{}
	poolQuarantined map[string]struct{}
	unhealthySet    map[string]struct{}
	suspectedSet    map[string]struct{}
	reservations    map[string]time.Time
}

// NewPoolTracker constructs a PoolTracker for the given pool selector and taint keys.
func NewPoolTracker(poolSelector labels.Selector, unhealthyKey, suspectedKey string) *PoolTracker {
	return &PoolTracker{
		poolSelector:        poolSelector,
		unhealthyTaintKey:   ResolveTaintKey(unhealthyKey, DefaultUnhealthyTaintKey),
		suspectedTaintKey:   ResolveTaintKey(suspectedKey, DefaultSuspectedTaintKey),
		maxUnhealthyPercent: 5,
		minAllowed:          1,
		reservationTTL:      defaultReservationTTL,
		nowFn:               time.Now,
		poolNodes:           make(map[string]struct{}),
		poolQuarantined:     make(map[string]struct{}),
		unhealthySet:        make(map[string]struct{}),
		suspectedSet:        make(map[string]struct{}),
		reservations:        make(map[string]time.Time),
	}
}

// SetBudgetParams configures the blast-radius budget parameters used by PoolCapacity.
func (t *PoolTracker) SetBudgetParams(maxPercent, minAllowed int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.maxUnhealthyPercent = maxPercent
	t.minAllowed = minAllowed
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
	if node == nil {
		return
	}
	inPool := t.poolSelector == nil || t.poolSelector.Matches(labels.Set(node.Labels))
	unhealthy := HasTaint(node, t.unhealthyTaintKey)
	suspected := HasTaint(node, t.suspectedTaintKey)

	t.mu.Lock()
	defer t.mu.Unlock()

	if inPool {
		t.poolNodes[node.Name] = struct{}{}
	} else {
		delete(t.poolNodes, node.Name)
	}
	if unhealthy {
		t.unhealthySet[node.Name] = struct{}{}
	} else {
		delete(t.unhealthySet, node.Name)
	}
	if suspected {
		t.suspectedSet[node.Name] = struct{}{}
	} else {
		delete(t.suspectedSet, node.Name)
	}
	if inPool && (unhealthy || suspected) {
		t.poolQuarantined[node.Name] = struct{}{}
	} else {
		delete(t.poolQuarantined, node.Name)
	}
	if unhealthy || suspected {
		delete(t.reservations, node.Name)
	}
}

// DeleteNode removes a deleted Node from all tracked sets.
func (t *PoolTracker) DeleteNode(name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.poolNodes, name)
	delete(t.poolQuarantined, name)
	delete(t.unhealthySet, name)
	delete(t.suspectedSet, name)
	delete(t.reservations, name)
}

// QuarantinedNodeCounts implements metrics.NodeStatsProvider in O(1).
func (t *PoolTracker) QuarantinedNodeCounts() (unhealthy, suspected int) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.unhealthySet), len(t.suspectedSet)
}

// PoolSize returns the current number of nodes in the tracked pool in O(1).
func (t *PoolTracker) PoolSize() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.poolNodes)
}

// PoolQuarantinedCount returns the current number of quarantined nodes in the tracked pool in O(1).
func (t *PoolTracker) PoolQuarantinedCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.poolQuarantined)
}

// PoolCapacity implements metrics.PoolCapacityProvider in O(1).
func (t *PoolTracker) PoolCapacity() (totalNodes, budgetLimit int) {
	t.mu.RLock()
	total := len(t.poolNodes)
	maxPct := t.maxUnhealthyPercent
	minAllowed := t.minAllowed
	t.mu.RUnlock()
	if total == 0 {
		return 0, 0
	}
	allowed, _ := BudgetLimit(total, maxPct, minAllowed)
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

	// Prune expired reservations before counting.
	for name, exp := range t.reservations {
		if !now.Before(exp) {
			delete(t.reservations, name)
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

	// Count quarantined pool nodes + active non-overlapping reservations in O(1).
	quarantined := len(t.poolQuarantined)
	for name := range t.reservations {
		if _, already := t.poolQuarantined[name]; !already {
			quarantined++
		}
	}
	// If targetNode already holds an active reservation, refresh TTL and allow.
	if _, reserved := t.reservations[targetNode.Name]; reserved {
		t.reservations[targetNode.Name] = now.Add(t.reservationTTL)
		return true, ""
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

// ReportTracker maintains O(1) per-phase NodeReport counts for Prometheus scrapes.
type ReportTracker struct {
	mu     sync.RWMutex
	phases map[string]nhv1alpha1.NodeReportPhase
	counts map[nhv1alpha1.NodeReportPhase]int
}

// NewReportTracker constructs a ReportTracker.
func NewReportTracker() *ReportTracker {
	return &ReportTracker{
		phases: make(map[string]nhv1alpha1.NodeReportPhase),
		counts: make(map[nhv1alpha1.NodeReportPhase]int, 5),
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
	t.mu.Lock()
	defer t.mu.Unlock()
	if prev, exists := t.phases[rep.Name]; exists {
		if prev == phase {
			return
		}
		if t.counts[prev] > 0 {
			t.counts[prev]--
		}
	}
	t.phases[rep.Name] = phase
	t.counts[phase]++
}

// DeleteReport removes a deleted NodeReport from phase tracking.
func (t *ReportTracker) DeleteReport(name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if prev, exists := t.phases[name]; exists {
		if t.counts[prev] > 0 {
			t.counts[prev]--
		}
		delete(t.phases, name)
	}
}

// ReportPhaseCounts implements metrics.ReportStatsProvider in O(1).
func (t *ReportTracker) ReportPhaseCounts() map[nhv1alpha1.NodeReportPhase]int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make(map[nhv1alpha1.NodeReportPhase]int, len(t.counts))
	maps.Copy(out, t.counts)
	return out
}
