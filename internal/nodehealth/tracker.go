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
	_ metrics.NodeStatsProvider     = (*PoolTracker)(nil)
	_ metrics.PoolCapacityProvider  = (*PoolTracker)(nil)
	_ metrics.PoolBreakdownProvider = (*PoolTracker)(nil)
	_ metrics.ReportStatsProvider   = (*ReportTracker)(nil)
)

const (
	defaultReservationTTL = 15 * time.Second

	nodeFlagInPool    uint8 = 1 << 0
	nodeFlagUnhealthy uint8 = 1 << 1
	nodeFlagSuspected uint8 = 1 << 2
	nodeFlagAnyTaint  uint8 = nodeFlagUnhealthy | nodeFlagSuspected
)

func computeNodeBits(node *corev1.Node, unhealthyKey, suspectedKey string) uint8 {
	bits := nodeFlagInPool
	if HasTaint(node, unhealthyKey) {
		bits |= nodeFlagUnhealthy
	}
	if HasTaint(node, suspectedKey) {
		bits |= nodeFlagSuspected
	}
	return bits
}

type budgetReservation struct {
	expiresAt    time.Time
	tier         QuarantineTier
	refs         int
	hasSuspected bool
}

// PoolTracker maintains an O(1) in-memory view of pool membership, quarantined
// nodes, and short-lived optimistic reservations using a compact single-map
// uint8 bitmap so QuarantineBudget checks and Prometheus scrapes never perform
// full-cluster NodeList scans and minimize heap & GC overhead at 100k+ scale.
type PoolTracker struct {
	mu                sync.Mutex
	poolSelector      labels.Selector
	unhealthyTaintKey string
	suspectedTaintKey string
	reservationTTL    time.Duration
	nowFn             func() time.Time

	maxUnhealthyPercent atomic.Int64
	minAllowed          atomic.Int64
	maxSuspectedPercent atomic.Int64
	maxSuspectedMin     atomic.Int64
	poolCount           atomic.Int64
	quarantinedCount    atomic.Int64
	unhealthyCount      atomic.Int64
	suspectedCount      atomic.Int64

	// nodes maps in-pool node names to a 3-bit state mask (inPool|unhealthy|suspected).
	// Out-of-pool nodes are never stored, bounding memory strictly to pool size.
	nodes        map[string]uint8
	nQuarantined int64
	nUnhealthy   int64
	nSuspected   int64
	reservations map[string]budgetReservation
}

// NewPoolTracker constructs a PoolTracker for the given pool selector and taint keys.
func NewPoolTracker(poolSelector labels.Selector, unhealthyKey, suspectedKey string) *PoolTracker {
	t := &PoolTracker{
		poolSelector:      poolSelector,
		unhealthyTaintKey: ResolveTaintKey(unhealthyKey, DefaultUnhealthyTaintKey),
		suspectedTaintKey: ResolveTaintKey(suspectedKey, DefaultSuspectedTaintKey),
		reservationTTL:    defaultReservationTTL,
		nowFn:             time.Now,
		nodes:             make(map[string]uint8),
		reservations:      make(map[string]budgetReservation),
	}
	t.maxUnhealthyPercent.Store(5)
	t.minAllowed.Store(1)
	t.maxSuspectedPercent.Store(-1)
	t.maxSuspectedMin.Store(0)
	return t
}

// SetBudgetParams configures the blast-radius budget parameters used by PoolCapacity.
func (t *PoolTracker) SetBudgetParams(maxPercent, minAllowed int) {
	t.maxUnhealthyPercent.Store(int64(maxPercent))
	t.minAllowed.Store(int64(minAllowed))
}

// SetSuspectedBudgetParams configures the optional suspected sub-budget parameters
// used by PoolSnapshots and PolicyPoolDetailedStats. A negative maxSuspectedPercent
// disables the separate suspected sub-cap.
func (t *PoolTracker) SetSuspectedBudgetParams(maxSuspectedPercent, maxSuspectedMin int) {
	t.maxSuspectedPercent.Store(int64(maxSuspectedPercent))
	t.maxSuspectedMin.Store(int64(maxSuspectedMin))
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
	var nextBits uint8
	if inPool {
		nextBits = computeNodeBits(node, t.unhealthyTaintKey, t.suspectedTaintKey)
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	prevBits, existed := t.nodes[node.Name]
	if nextBits == 0 {
		delete(t.reservations, node.Name)
		if !existed {
			return false
		}
		delete(t.nodes, node.Name)
		t.applyDeltaLocked(prevBits, 0)
		t.syncCountersLocked()
		return true
	}

	if nextBits&nodeFlagAnyTaint != 0 {
		delete(t.reservations, node.Name)
	}
	if existed && prevBits == nextBits {
		return false
	}
	t.nodes[node.Name] = nextBits
	t.applyDeltaLocked(prevBits, nextBits)
	t.syncCountersLocked()
	return true
}

// NodeNames returns a snapshot of the tracked node names in this pool.
func (t *PoolTracker) NodeNames() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	names := make([]string, 0, len(t.nodes))
	for name := range t.nodes {
		names = append(names, name)
	}
	return names
}

// DeleteNode removes a deleted Node from the tracker.
func (t *PoolTracker) DeleteNode(name string) {
	t.deleteNodeChanged(name)
}

func (t *PoolTracker) deleteNodeChanged(name string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	delete(t.reservations, name)
	prevBits, existed := t.nodes[name]
	if !existed {
		return false
	}
	delete(t.nodes, name)
	t.applyDeltaLocked(prevBits, 0)
	t.syncCountersLocked()
	return true
}

// ReplaceNodes atomically replaces the pool's tracked node bitmap under a
// single mutex acquisition while preserving active optimistic reservations for
// nodes that remain in the pool and are not yet tainted.
func (t *PoolTracker) ReplaceNodes(next map[string]uint8) {
	if next == nil {
		next = make(map[string]uint8)
	}
	var nQ, nU, nS int64
	for _, bits := range next {
		if bits&nodeFlagUnhealthy != 0 {
			nU++
		}
		if bits&nodeFlagSuspected != 0 {
			nS++
		}
		if bits&nodeFlagAnyTaint != 0 {
			nQ++
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	t.nodes = next
	t.nQuarantined = nQ
	t.nUnhealthy = nU
	t.nSuspected = nS
	for name := range t.reservations {
		bits, ok := t.nodes[name]
		if !ok || bits&nodeFlagAnyTaint != 0 {
			delete(t.reservations, name)
		}
	}
	t.syncCountersLocked()
}

func (t *PoolTracker) applyDeltaLocked(prev, next uint8) {
	prevU := prev&nodeFlagUnhealthy != 0
	nextU := next&nodeFlagUnhealthy != 0
	if prevU != nextU {
		if nextU {
			t.nUnhealthy++
		} else {
			t.nUnhealthy--
		}
	}

	prevS := prev&nodeFlagSuspected != 0
	nextS := next&nodeFlagSuspected != 0
	if prevS != nextS {
		if nextS {
			t.nSuspected++
		} else {
			t.nSuspected--
		}
	}

	prevQ := prev&nodeFlagAnyTaint != 0
	nextQ := next&nodeFlagAnyTaint != 0
	if prevQ != nextQ {
		if nextQ {
			t.nQuarantined++
		} else {
			t.nQuarantined--
		}
	}
}

func (t *PoolTracker) syncCountersLocked() {
	t.poolCount.Store(int64(len(t.nodes)))
	t.quarantinedCount.Store(t.nQuarantined)
	t.unhealthyCount.Store(t.nUnhealthy)
	t.suspectedCount.Store(t.nSuspected)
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

// SuspectedBudgetCapacity returns the effective maximum number of suspected
// nodes allowed in this pool and whether a separate suspected sub-cap is active.
func (t *PoolTracker) SuspectedBudgetCapacity() (suspectedLimit int, capped bool) {
	total, limit := t.PoolCapacity()
	maxSuspPct := int(t.maxSuspectedPercent.Load())
	if total == 0 {
		return 0, maxSuspPct >= 0
	}
	return SuspectedBudgetLimit(total, limit, maxSuspPct, int(t.maxSuspectedMin.Load()))
}

// PoolSnapshots implements metrics.PoolBreakdownProvider in lock-free O(1).
func (t *PoolTracker) PoolSnapshots() []metrics.PoolSnapshot {
	total, limit := t.PoolCapacity()
	suspectedLimit, _ := t.SuspectedBudgetCapacity()
	unhealthy, suspected := t.QuarantinedNodeCounts()
	return []metrics.PoolSnapshot{{
		Pool:                 defaultPoolLabel,
		TotalNodes:           total,
		BudgetLimit:          limit,
		SuspectedBudgetLimit: suspectedLimit,
		Unhealthy:            unhealthy,
		Suspected:            suspected,
	}}
}

// Reserve checks the blast-radius budget in O(1) and atomically records an
// optimistic high-priority unhealthy reservation for targetNode if allowed.
func (t *PoolTracker) Reserve(targetNode *corev1.Node, maxUnhealthyPercent, minAllowed int) (bool, string) {
	return t.ReserveFor(targetNode, QuarantineTierUnhealthy, maxUnhealthyPercent, minAllowed, -1, 0)
}

// ReserveFor checks the pool's total quarantine budget (and optional suspected
// sub-cap when tier is QuarantineTierSuspected) in O(1) and atomically records
// a tier-tagged optimistic reservation for targetNode if allowed.
func (t *PoolTracker) ReserveFor(
	targetNode *corev1.Node,
	tier QuarantineTier,
	maxUnhealthyPercent, minAllowed, maxSuspectedPercent, maxSuspectedMin int,
) (bool, string) {
	ok, _, reason := t.reserveWithScope(
		targetNode, tier, maxUnhealthyPercent, minAllowed, maxSuspectedPercent, maxSuspectedMin)
	return ok, reason
}

func (t *PoolTracker) reserveWithScope(
	targetNode *corev1.Node,
	tier QuarantineTier,
	maxUnhealthyPercent, minAllowed, maxSuspectedPercent, maxSuspectedMin int,
) (bool, string, string) {
	if targetNode == nil {
		return false, budgetBlockScopeTotal, "target node is nil"
	}
	if HasTaint(targetNode, t.unhealthyTaintKey) || HasTaint(targetNode, t.suspectedTaintKey) {
		return true, "", ""
	}
	if t.poolSelector != nil && !t.poolSelector.Matches(labels.Set(targetNode.Labels)) {
		return false, budgetBlockScopeTotal, fmt.Sprintf("node %s does not match pool selector", targetNode.Name)
	}

	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()

	// Ensure targetNode is represented in pool size if informer hasn't delivered it yet.
	total := len(t.nodes)
	targetBits, tracked := t.nodes[targetNode.Name]
	if !tracked {
		total++
	}
	if total == 0 {
		return false, budgetBlockScopeTotal, "no nodes in pool"
	}

	// If targetNode is already recorded as quarantined in the tracker (e.g. a
	// concurrent reconcile already tainted it while caller holds a stale copy),
	// allow without consuming an additional budget slot.
	if targetBits&nodeFlagAnyTaint != 0 {
		delete(t.reservations, targetNode.Name)
		return true, "", ""
	}

	// Single-pass reservation pruning + non-overlapping total and suspected counts.
	quarantined := int(t.nQuarantined)
	suspected := int(t.nSuspected)
	var existingRes budgetReservation
	hasExistingRes := false
	if len(t.reservations) > 0 {
		for name, res := range t.reservations {
			if !now.Before(res.expiresAt) {
				delete(t.reservations, name)
				continue
			}
			if name == targetNode.Name {
				existingRes = res
				hasExistingRes = true
				continue
			}
			bits := t.nodes[name]
			if bits&nodeFlagAnyTaint == 0 {
				quarantined++
			}
			if (res.hasSuspected || res.tier == QuarantineTierSuspected) && bits&nodeFlagSuspected == 0 {
				suspected++
			}
		}
	}

	allowed, pct := BudgetLimit(total, maxUnhealthyPercent, minAllowed)
	if hasExistingRes {
		// Target already holds a live reservation: still enforce the suspected
		// sub-cap if a suspected caller is joining an unhealthy-only reservation,
		// then refresh TTL and increment the concurrent reference count.
		if tier == QuarantineTierSuspected && existingRes.tier != QuarantineTierSuspected {
			suspectedLimit, capped := SuspectedBudgetLimit(total, allowed, maxSuspectedPercent, maxSuspectedMin)
			if capped && suspected >= suspectedLimit {
				return false, budgetBlockScopeSuspected, fmt.Sprintf(
					"suspected quarantine budget reached: %d/%d pool nodes already suspected (suspected limit %d, total %d/%d)",
					suspected, total, suspectedLimit, quarantined, allowed)
			}
		}
		nextTier := existingRes.tier
		if tier == QuarantineTierUnhealthy {
			nextTier = QuarantineTierUnhealthy
		}
		refs := max(existingRes.refs, 1) + 1
		t.reservations[targetNode.Name] = budgetReservation{
			expiresAt:    now.Add(t.reservationTTL),
			tier:         nextTier,
			refs:         refs,
			hasSuspected: nextTier == QuarantineTierSuspected,
		}
		return true, "", ""
	}

	if quarantined >= allowed {
		return false, budgetBlockScopeTotal, fmt.Sprintf(
			"quarantine budget reached: %d/%d pool nodes already quarantined (limit %d, %d%%)",
			quarantined, total, allowed, pct)
	}

	if tier == QuarantineTierSuspected {
		suspectedLimit, capped := SuspectedBudgetLimit(total, allowed, maxSuspectedPercent, maxSuspectedMin)
		if capped && suspected >= suspectedLimit {
			return false, budgetBlockScopeSuspected, fmt.Sprintf(
				"suspected quarantine budget reached: %d/%d pool nodes already suspected (suspected limit %d, total %d/%d)",
				suspected, total, suspectedLimit, quarantined, allowed)
		}
	}

	t.reservations[targetNode.Name] = budgetReservation{
		expiresAt:    now.Add(t.reservationTTL),
		tier:         tier,
		refs:         1,
		hasSuspected: tier == QuarantineTierSuspected,
	}
	return true, "", ""
}

// ReleaseReservation decrements or clears an optimistic reservation when a
// Patch fails or is skipped, preserving any concurrent caller's active reservation.
func (t *PoolTracker) ReleaseReservation(nodeName string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if res, ok := t.reservations[nodeName]; ok {
		if res.refs <= 1 {
			delete(t.reservations, nodeName)
		} else {
			res.refs--
			t.reservations[nodeName] = res
		}
	}
}

func (t *PoolTracker) now() time.Time {
	if t.nowFn != nil {
		return t.nowFn()
	}
	return time.Now()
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
	case nhv1alpha1.ReportPhaseInconclusive:
		return 5
	default:
		return -1
	}
}

// ReportTracker maintains O(1) lock-free per-phase NodeReport counts for Prometheus scrapes.
type ReportTracker struct {
	mu          sync.Mutex
	shardID     atomic.Int64
	shardCount  atomic.Int64
	phases      map[string]nhv1alpha1.NodeReportPhase
	phaseCounts [6]atomic.Int64
}

// NewReportTracker constructs a ReportTracker.
func NewReportTracker() *ReportTracker {
	t := &ReportTracker{
		phases: make(map[string]nhv1alpha1.NodeReportPhase),
	}
	t.shardCount.Store(1)
	return t
}

// SetShard configures deterministic hash sharding so metrics count only
// NodeReports targeting nodes owned by this shard.
func (t *ReportTracker) SetShard(shard ShardConfig) {
	if shard.Count <= 0 {
		shard = ShardConfig{ID: 0, Count: 1}
	}
	t.shardID.Store(int64(shard.ID))
	t.shardCount.Store(int64(shard.Count))
}

func (t *ReportTracker) ownsNode(nodeName string) bool {
	count := int(t.shardCount.Load())
	if count <= 1 {
		return true
	}
	return int(fnv32a(nodeName)%uint32(count)) == int(t.shardID.Load())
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
	if rep == nil || !t.ownsNode(rep.Spec.NodeName) {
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

// ReportPhaseCount implements metrics.ReportStatsProvider in lock-free O(1)
// with zero heap allocations.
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
