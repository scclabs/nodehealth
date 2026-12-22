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
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	"github.com/scclabs/nodehealth/internal/metrics"
)

const (
	maxFailoverAllocAttempts   = 3
	failoverNoStandbyRequeue   = 30 * time.Second
	failoverAllocatedNoneValue = "none"
	failoverDefaultGPUType     = "unknown"
	failoverDefaultTopology    = "default"
)

// StandbyRefillChecker decides whether a recovered Node should atomically return to
// the standby pool when its permanent unhealthy taint is cleared after Verify passes.
type StandbyRefillChecker interface {
	ShouldRefillStandby(ctx context.Context, recoveredNode *corev1.Node, targetPerTopology int) (bool, error)
}

type failoverNodeState struct {
	standby  bool
	reserved bool
	healthy  bool
	gpuType  string
	topology string
}

// FailoverNodeIndex tracks per-node standby/reserved state in O(1) for Prometheus
// scrape snapshots and low-noise Pod-to-Node watch filtering.
type FailoverNodeIndex struct {
	mu                  sync.RWMutex
	unhealthyTaintKey   string
	suspectedTaintKey   string
	standbyTaintKey     string
	reservedTaintKey    string
	matchNodeLabels     []string
	topologyMatchLabels []string
	nodes               map[string]failoverNodeState
}

var _ metrics.FailoverStatsProvider = (*FailoverNodeIndex)(nil)

// NewFailoverNodeIndex constructs an O(1) index of standby and reserved Nodes.
func NewFailoverNodeIndex(
	unhealthyKey, suspectedKey, standbyKey, reservedKey string,
	matchNodeLabels, topologyMatchLabels []string,
) *FailoverNodeIndex {
	return &FailoverNodeIndex{
		unhealthyTaintKey:   ResolveTaintKey(unhealthyKey, DefaultUnhealthyTaintKey),
		suspectedTaintKey:   ResolveTaintKey(suspectedKey, DefaultSuspectedTaintKey),
		standbyTaintKey:     ResolveTaintKey(standbyKey, DefaultStandbyTaintKey),
		reservedTaintKey:    ResolveTaintKey(reservedKey, DefaultReservedTaintKey),
		matchNodeLabels:     matchNodeLabels,
		topologyMatchLabels: topologyMatchLabels,
		nodes:               make(map[string]failoverNodeState),
	}
}

// OnAdd implements toolscache.ResourceEventHandler.
func (idx *FailoverNodeIndex) OnAdd(obj any, _ bool) {
	if node, ok := obj.(*corev1.Node); ok {
		idx.UpdateNode(node)
	}
}

// OnUpdate implements toolscache.ResourceEventHandler.
func (idx *FailoverNodeIndex) OnUpdate(_, newObj any) {
	if node, ok := newObj.(*corev1.Node); ok {
		idx.UpdateNode(node)
	}
}

// OnDelete implements toolscache.ResourceEventHandler.
func (idx *FailoverNodeIndex) OnDelete(obj any) {
	if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = tomb.Obj
	}
	if node, ok := obj.(*corev1.Node); ok {
		idx.DeleteNode(node.Name)
	}
}

// UpdateNode refreshes cached standby/reserved flags for one Node.
func (idx *FailoverNodeIndex) UpdateNode(node *corev1.Node) {
	if node == nil || node.Name == "" {
		return
	}
	standby := HasTaint(node, idx.standbyTaintKey)
	reserved := HasTaint(node, idx.reservedTaintKey)
	if !standby && !reserved {
		idx.DeleteNode(node.Name)
		return
	}
	healthy := isNodeReady(node) && !node.Spec.Unschedulable &&
		!HasTaint(node, idx.unhealthyTaintKey) && !HasTaint(node, idx.suspectedTaintKey)
	st := failoverNodeState{
		standby:  standby,
		reserved: reserved,
		healthy:  healthy,
		gpuType:  nodeFailoverGPUType(node, idx.matchNodeLabels),
		topology: nodeFailoverTopology(node, idx.topologyMatchLabels),
	}
	idx.mu.Lock()
	idx.nodes[node.Name] = st
	idx.mu.Unlock()
}

// DeleteNode removes nodeName from the index.
func (idx *FailoverNodeIndex) DeleteNode(nodeName string) {
	idx.mu.Lock()
	delete(idx.nodes, nodeName)
	idx.mu.Unlock()
}

// IsReserved reports whether nodeName currently carries the reserved taint.
func (idx *FailoverNodeIndex) IsReserved(nodeName string) bool {
	if idx == nil || nodeName == "" {
		return false
	}
	idx.mu.RLock()
	st, ok := idx.nodes[nodeName]
	idx.mu.RUnlock()
	return ok && st.reserved
}

// FailoverSnapshots implements metrics.FailoverStatsProvider.
func (idx *FailoverNodeIndex) FailoverSnapshots() []metrics.FailoverBucketSnapshot {
	if idx == nil {
		return nil
	}
	type key struct{ gpuType, topology string }
	idx.mu.RLock()
	buckets := make(map[key]metrics.FailoverBucketSnapshot, 4)
	for _, st := range idx.nodes {
		if !st.healthy {
			continue
		}
		k := key{gpuType: st.gpuType, topology: st.topology}
		cur := buckets[k]
		cur.GPUType = st.gpuType
		cur.Topology = st.topology
		if st.standby && !st.reserved {
			cur.Standby++
		}
		if st.reserved {
			cur.Reserved++
		}
		buckets[k] = cur
	}
	idx.mu.RUnlock()

	out := make([]metrics.FailoverBucketSnapshot, 0, len(buckets))
	for _, b := range buckets {
		out = append(out, b)
	}
	slices.SortFunc(out, func(a, b metrics.FailoverBucketSnapshot) int {
		if a.GPUType != b.GPUType {
			return strings.Compare(a.GPUType, b.GPUType)
		}
		return strings.Compare(a.Topology, b.Topology)
	})
	return out
}

// StandbyFailoverReconciler manages workload-level standby node reservations:
//   - On confirmed unhealthy Nodes (scclabs.dev/node-unhealthy), reserves one matching
//     healthy standby Node exclusively for the affected primary workload (<id>);
//   - On reserved standby Nodes, releases the lock once the target workload Pod lands
//     (role swap) or returns the Node to standby when reserved-until expires;
//   - Evaluates whether verified recovered Nodes should refill the standby bucket.
type StandbyFailoverReconciler struct {
	client.Client
	Recorder recorder.EventRecorder

	Policies      *PolicyStore
	VictimTracker *NodeVictimTracker
	NodeIndex     *FailoverNodeIndex
	Shard         ShardConfig

	UnhealthyTaintKey          string
	SuspectedTaintKey          string
	StandbyTaintKey            string
	ReservedTaintKey           string
	ReservationTTL             time.Duration
	VictimRetentionWindow      time.Duration
	TargetResources            []string
	StableOwnerLabelKeys       []string
	MatchNodeLabels            []string
	TopologyMatchLabels        []string
	AllowCrossTopologyFallback bool
	AllowControlPlane          bool
	DryRun                     bool
	MaxConcurrentReconciles    int
	Now                        func() time.Time
}

var _ StandbyRefillChecker = (*StandbyFailoverReconciler)(nil)

// Reconcile drives standby allocation for confirmed unhealthy Nodes and claim/expiry on reserved Nodes.
func (r *StandbyFailoverReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !r.Shard.OwnsNode(req.Name) {
		return ctrl.Result{}, nil
	}
	var node corev1.Node
	if err := r.Get(ctx, req.NamespacedName, &node); err != nil {
		if apierrors.IsNotFound(err) {
			if r.VictimTracker != nil {
				r.VictimTracker.DeleteNode(req.Name)
			}
			if r.NodeIndex != nil {
				r.NodeIndex.DeleteNode(req.Name)
			}
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !r.AllowControlPlane && IsControlPlaneNode(&node) {
		return ctrl.Result{}, nil
	}

	if HasTaint(&node, r.reservedKey()) {
		return r.reconcileReservedNode(ctx, &node)
	}
	if HasTaint(&node, r.unhealthyKey()) {
		return r.reconcileUnhealthyNode(ctx, &node)
	}
	return ctrl.Result{}, nil
}

func (r *StandbyFailoverReconciler) reconcileReservedNode(ctx context.Context, node *corev1.Node) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	ownerID, _ := TaintValue(node, r.reservedKey())
	now := r.now()

	// If the reserved standby node itself became unhealthy, suspected, cordoned, or NotReady,
	// immediately drop its reservation metadata so it cannot serve as a broken spare.
	if HasTaint(node, r.unhealthyKey()) || HasTaint(node, r.suspectedKey()) ||
		node.Spec.Unschedulable || !isNodeReady(node) {
		if r.isDryRun(node) {
			return ctrl.Result{}, nil
		}
		orig := node.DeepCopy()
		RemoveTaint(node, r.reservedKey())
		clearReservationAnnotations(node)
		if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
			return ctrl.Result{}, err
		}
		if r.NodeIndex != nil {
			r.NodeIndex.UpdateNode(node)
		}
		metrics.FailoverReservationsTotal.WithLabelValues("aborted").Inc()
		logger.Info("Aborted standby reservation on unhealthy Node",
			"node", node.Name, "ownerID", ownerID)
		r.event(node, corev1.EventTypeWarning, "StandbyReservationAborted",
			fmt.Sprintf("aborted standby reservation for workload %s because node became unhealthy or not ready", ownerID))
		return ctrl.Result{}, nil
	}

	claimed, err := r.isReservationClaimed(ctx, node.Name, ownerID)
	if err != nil {
		return ctrl.Result{}, err
	}
	if claimed {
		if r.isDryRun(node) {
			return ctrl.Result{}, nil
		}
		reservedAt, hasReservedAt := parseNodeTimeAnnotation(node, ReservedAtAnnotation)
		orig := node.DeepCopy()
		RemoveTaint(node, r.reservedKey())
		clearReservationAnnotations(node)
		if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
			return ctrl.Result{}, err
		}
		if r.NodeIndex != nil {
			r.NodeIndex.UpdateNode(node)
		}
		metrics.FailoverReservationsTotal.WithLabelValues("claimed").Inc()
		if hasReservedAt {
			gpuType := nodeFailoverGPUType(node, r.matchLabels())
			metrics.FailoverClaimSeconds.WithLabelValues(gpuType).Observe(max(now.Sub(reservedAt).Seconds(), 0))
		}
		logger.Info("Claimed reserved standby Node by recovering workload",
			"node", node.Name, "ownerID", ownerID)
		r.event(node, corev1.EventTypeNormal, "StandbyNodeClaimed",
			fmt.Sprintf("workload %s claimed standby node %s; reservation taint removed", ownerID, node.Name))
		return ctrl.Result{}, nil
	}

	until, hasUntil := parseNodeTimeAnnotation(node, ReservedUntilAnnotation)
	if !hasUntil || !now.Before(until) {
		if r.isDryRun(node) {
			return ctrl.Result{}, nil
		}
		orig := node.DeepCopy()
		RemoveTaint(node, r.reservedKey())
		EnsureTaint(node, r.standbyKey(), TaintValueTrue)
		clearReservationAnnotations(node)
		if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
			return ctrl.Result{}, err
		}
		if r.NodeIndex != nil {
			r.NodeIndex.UpdateNode(node)
		}
		metrics.FailoverReservationsTotal.WithLabelValues("expired").Inc()
		logger.Info("Returned expired standby reservation back to standby pool on Node",
			"node", node.Name, "ownerID", ownerID)
		r.event(node, corev1.EventTypeNormal, "StandbyReservationExpired",
			fmt.Sprintf("reservation for workload %s expired without claim; returned node %s to standby pool", ownerID, node.Name))
		return ctrl.Result{}, nil
	}

	rem := max(until.Sub(now), time.Second)
	return ctrl.Result{RequeueAfter: rem}, nil
}

func (r *StandbyFailoverReconciler) reconcileUnhealthyNode(ctx context.Context, badNode *corev1.Node) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	if r.Policies != nil {
		if _, matched := r.Policies.ResolveForNode(badNode); !matched {
			return ctrl.Result{}, nil
		}
	}
	if IsExemptNode(badNode) {
		return ctrl.Result{}, nil
	}

	now := r.now()
	faultToken := faultTokenForNode(badNode)
	if allocatedForToken(badNode, faultToken) {
		return ctrl.Result{}, nil
	}

	// Crash-recovery idempotency: if a standby node already carries reserved-for-bad-node
	// for this exact badNode/faultToken, backfill badNode's annotation instead of double-allocating.
	badNodeRef := badNode.Name + "/" + faultToken
	var allNodes corev1.NodeList
	if err := r.List(ctx, &allNodes); err != nil {
		return ctrl.Result{}, err
	}
	for i := range allNodes.Items {
		cand := &allNodes.Items[i]
		if HasTaint(cand, r.reservedKey()) &&
			cand.Annotations[ReservedForBadNodeAnnotation] == badNodeRef {
			ownerID, _ := TaintValue(cand, r.reservedKey())
			if err := r.markBadNodeAllocated(ctx, badNode, faultToken, cand.Name, ownerID); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, nil
		}
	}

	victimID, err := r.resolveVictimID(ctx, badNode, now)
	if err != nil {
		return ctrl.Result{}, err
	}
	if victimID == "" {
		if !r.isDryRun(badNode) {
			if err := r.markBadNodeAllocated(ctx, badNode, faultToken, failoverAllocatedNoneValue, ""); err != nil {
				return ctrl.Result{}, err
			}
		}
		metrics.FailoverAllocationsTotal.WithLabelValues("no_victim").Inc()
		return ctrl.Result{}, nil
	}

	// Avoid endlessly retrying standby allocation for stale historical quarantines.
	if qAt, ok := parseNodeTimeAnnotation(badNode, QuarantinedAtAnnotation); ok {
		if now.Sub(qAt) > r.retentionWindow()+r.reservationTTL() {
			return ctrl.Result{}, nil
		}
	}

	candidates := r.selectStandbyCandidates(badNode, allNodes.Items)
	if len(candidates) == 0 {
		metrics.FailoverAllocationsTotal.WithLabelValues("no_standby").Inc()
		logger.Info("No matching standby Node available for unhealthy Node",
			"node", badNode.Name, "victimID", victimID)
		r.event(badNode, corev1.EventTypeWarning, "StandbyUnavailable",
			fmt.Sprintf("no matching healthy standby node available for workload %s", victimID))
		return ctrl.Result{RequeueAfter: failoverNoStandbyRequeue}, nil
	}

	if r.isDryRun(badNode) {
		logger.Info("Dry-run: would reserve standby Node for unhealthy Node",
			"node", badNode.Name, "spareNode", candidates[0].Name, "victimID", victimID)
		r.event(badNode, corev1.EventTypeNormal, "DryRunStandbyReserved",
			fmt.Sprintf("dry-run: would reserve standby node %s for workload %s", candidates[0].Name, victimID))
		return ctrl.Result{}, nil
	}

	until := now.Add(r.reservationTTL()).UTC().Format(time.RFC3339)
	reservedAt := now.UTC().Format(time.RFC3339)
	attempts := min(len(candidates), maxFailoverAllocAttempts)
	for i := range attempts {
		cand := candidates[i].DeepCopy()
		orig := cand.DeepCopy()
		RemoveTaint(cand, r.standbyKey())
		EnsureTaint(cand, r.reservedKey(), victimID)
		if cand.Annotations == nil {
			cand.Annotations = make(map[string]string, 3)
		}
		cand.Annotations[ReservedUntilAnnotation] = until
		cand.Annotations[ReservedAtAnnotation] = reservedAt
		cand.Annotations[ReservedForBadNodeAnnotation] = badNodeRef

		if err := patchNodeOptimistic(ctx, r.Client, orig, cand); err != nil {
			if apierrors.IsConflict(err) {
				continue
			}
			return ctrl.Result{}, err
		}
		if r.NodeIndex != nil {
			r.NodeIndex.UpdateNode(cand)
		}
		if err := r.markBadNodeAllocated(ctx, badNode, faultToken, cand.Name, victimID); err != nil {
			return ctrl.Result{}, err
		}
		metrics.FailoverAllocationsTotal.WithLabelValues("allocated").Inc()
		logger.Info("Reserved standby Node for workload failover",
			"node", badNode.Name, "spareNode", cand.Name, "victimID", victimID, "reservedUntil", until)
		r.event(badNode, corev1.EventTypeNormal, "StandbyNodeReserved",
			fmt.Sprintf("reserved standby node %s for workload %s until %s", cand.Name, victimID, until))
		r.event(cand, corev1.EventTypeNormal, "StandbyNodeReserved",
			fmt.Sprintf("reserved as standby replacement for unhealthy node %s (workload %s) until %s", badNode.Name, victimID, until))
		return ctrl.Result{}, nil
	}

	metrics.FailoverAllocationsTotal.WithLabelValues("conflict_exhausted").Inc()
	return ctrl.Result{RequeueAfter: time.Second}, nil
}

// ShouldRefillStandby implements StandbyRefillChecker. It reports whether recoveredNode
// should be transitioned directly into the standby pool upon clearing its unhealthy taint.
func (r *StandbyFailoverReconciler) ShouldRefillStandby(
	ctx context.Context,
	recoveredNode *corev1.Node,
	targetPerTopology int,
) (bool, error) {
	if recoveredNode == nil || targetPerTopology <= 0 {
		return false, nil
	}
	var allNodes corev1.NodeList
	if err := r.List(ctx, &allNodes); err != nil {
		return false, err
	}
	matchLabels := r.matchLabels()
	topoLabels := r.topologyLabels()
	count := 0
	for i := range allNodes.Items {
		cand := &allNodes.Items[i]
		if cand.Name == recoveredNode.Name {
			continue
		}
		if !isNodeReady(cand) || cand.Spec.Unschedulable ||
			HasTaint(cand, r.unhealthyKey()) || HasTaint(cand, r.suspectedKey()) {
			continue
		}
		if !HasTaint(cand, r.standbyKey()) && !HasTaint(cand, r.reservedKey()) {
			continue
		}
		if !matchesRequiredLabels(recoveredNode, cand, matchLabels) {
			continue
		}
		if !matchesRequiredLabels(recoveredNode, cand, topoLabels) {
			continue
		}
		count++
	}
	return count < targetPerTopology, nil
}

func (r *StandbyFailoverReconciler) selectStandbyCandidates(badNode *corev1.Node, nodes []corev1.Node) []*corev1.Node {
	matchLabels := r.matchLabels()
	topoLabels := r.topologyLabels()
	var sameTopo []*corev1.Node
	var otherTopo []*corev1.Node

	for i := range nodes {
		cand := &nodes[i]
		if cand.Name == badNode.Name {
			continue
		}
		if !r.AllowControlPlane && IsControlPlaneNode(cand) {
			continue
		}
		if !HasTaint(cand, r.standbyKey()) ||
			HasTaint(cand, r.unhealthyKey()) ||
			HasTaint(cand, r.suspectedKey()) ||
			HasTaint(cand, r.reservedKey()) ||
			cand.Spec.Unschedulable ||
			!isNodeReady(cand) {
			continue
		}
		if r.VictimTracker != nil && r.VictimTracker.HasActiveWorkloadPods(cand.Name) {
			continue
		}
		if !matchesRequiredLabels(badNode, cand, matchLabels) {
			continue
		}
		if len(topoLabels) == 0 || matchesRequiredLabels(badNode, cand, topoLabels) {
			sameTopo = append(sameTopo, cand)
		} else if r.AllowCrossTopologyFallback {
			otherTopo = append(otherTopo, cand)
		}
	}

	sortNodesByName := func(list []*corev1.Node) {
		slices.SortFunc(list, func(a, b *corev1.Node) int {
			return strings.Compare(a.Name, b.Name)
		})
	}
	sortNodesByName(sameTopo)
	if len(sameTopo) > 0 {
		return sameTopo
	}
	sortNodesByName(otherTopo)
	return otherTopo
}

func (r *StandbyFailoverReconciler) resolveVictimID(ctx context.Context, badNode *corev1.Node, now time.Time) (string, error) {
	if id := strings.TrimSpace(badNode.Annotations[FailoverVictimAnnotation]); id != "" {
		return id, nil
	}
	if r.VictimTracker != nil {
		if id, ok := r.VictimTracker.VictimForNode(badNode.Name, now); ok {
			return id, nil
		}
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods); err != nil {
		return "", err
	}
	onNode := make([]corev1.Pod, 0, 8)
	for i := range pods.Items {
		if pods.Items[i].Spec.NodeName == badNode.Name {
			onNode = append(onNode, pods.Items[i])
		}
	}
	return PrimaryVictimFromPods(onNode, r.targetResources(), r.stableOwnerLabelKeys()), nil
}

func (r *StandbyFailoverReconciler) isReservationClaimed(ctx context.Context, nodeName, ownerID string) (bool, error) {
	if ownerID == "" {
		return false, nil
	}
	if r.VictimTracker != nil && r.VictimTracker.HasClaimedPod(nodeName, ownerID) {
		return true, nil
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods); err != nil {
		return false, err
	}
	targetRes := r.targetResources()
	stableKeys := r.stableOwnerLabelKeys()
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName != nodeName ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed ||
			p.Labels[ManagedByLabel] == ManagedByValue ||
			IsDaemonSetPod(p) {
			continue
		}
		if PodTargetResourceUnits(p, targetRes) <= 0 {
			continue
		}
		if DeriveFailoverID(p, stableKeys) == ownerID {
			return true, nil
		}
	}
	return false, nil
}

func (r *StandbyFailoverReconciler) markBadNodeAllocated(
	ctx context.Context,
	badNode *corev1.Node,
	faultToken, spareName, victimID string,
) error {
	var fresh corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: badNode.Name}, &fresh); err != nil {
		return client.IgnoreNotFound(err)
	}
	orig := fresh.DeepCopy()
	if fresh.Annotations == nil {
		fresh.Annotations = make(map[string]string, 2)
	}
	fresh.Annotations[FailoverAllocatedAnnotation] = faultToken + ":" + spareName
	if victimID != "" && strings.TrimSpace(fresh.Annotations[FailoverVictimAnnotation]) == "" {
		fresh.Annotations[FailoverVictimAnnotation] = victimID
	}
	return patchNodeOptimistic(ctx, r.Client, orig, &fresh)
}

func (r *StandbyFailoverReconciler) isDryRun(node *corev1.Node) bool {
	if r.DryRun {
		return true
	}
	if r.Policies != nil && node != nil {
		if eff, matched := r.Policies.ResolveForNode(node); matched && eff.DryRun {
			return true
		}
	}
	return false
}

func (r *StandbyFailoverReconciler) unhealthyKey() string {
	return ResolveTaintKey(r.UnhealthyTaintKey, DefaultUnhealthyTaintKey)
}

func (r *StandbyFailoverReconciler) suspectedKey() string {
	return ResolveTaintKey(r.SuspectedTaintKey, DefaultSuspectedTaintKey)
}

func (r *StandbyFailoverReconciler) standbyKey() string {
	return ResolveTaintKey(r.StandbyTaintKey, DefaultStandbyTaintKey)
}

func (r *StandbyFailoverReconciler) reservedKey() string {
	return ResolveTaintKey(r.ReservedTaintKey, DefaultReservedTaintKey)
}

func (r *StandbyFailoverReconciler) reservationTTL() time.Duration {
	if r.ReservationTTL > 0 {
		return r.ReservationTTL
	}
	return DefaultFailoverReservationTTL
}

func (r *StandbyFailoverReconciler) retentionWindow() time.Duration {
	if r.VictimRetentionWindow > 0 {
		return r.VictimRetentionWindow
	}
	return DefaultFailoverVictimRetention
}

func (r *StandbyFailoverReconciler) targetResources() []string {
	if len(r.TargetResources) > 0 {
		return r.TargetResources
	}
	return DefaultFailoverTargetResources()
}

func (r *StandbyFailoverReconciler) stableOwnerLabelKeys() []string {
	if len(r.StableOwnerLabelKeys) > 0 {
		return r.StableOwnerLabelKeys
	}
	return DefaultFailoverStableOwnerLabelKeys()
}

func (r *StandbyFailoverReconciler) matchLabels() []string {
	return r.MatchNodeLabels
}

func (r *StandbyFailoverReconciler) topologyLabels() []string {
	return r.TopologyMatchLabels
}

func (r *StandbyFailoverReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *StandbyFailoverReconciler) event(node *corev1.Node, eventType, reason, msg string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(node, nil, eventType, reason, reason, "%s", msg)
}

// NodePredicate filters Node events to only those relevant to standby failover reconciliation.
func (r *StandbyFailoverReconciler) NodePredicate() predicate.Funcs {
	unhKey := r.unhealthyKey()
	resKey := r.reservedKey()
	susKey := r.suspectedKey()
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			n, ok := e.Object.(*corev1.Node)
			if !ok || !r.Shard.OwnsNode(n.Name) {
				return false
			}
			return HasTaint(n, unhKey) || HasTaint(n, resKey)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldN, ok1 := e.ObjectOld.(*corev1.Node)
			newN, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 || !r.Shard.OwnsNode(newN.Name) {
				return false
			}
			if HasTaint(newN, resKey) {
				return HasTaint(oldN, resKey) != HasTaint(newN, resKey) ||
					HasTaint(oldN, unhKey) != HasTaint(newN, unhKey) ||
					HasTaint(oldN, susKey) != HasTaint(newN, susKey) ||
					isNodeReady(oldN) != isNodeReady(newN) ||
					oldN.Spec.Unschedulable != newN.Spec.Unschedulable ||
					oldN.Annotations[ReservedUntilAnnotation] != newN.Annotations[ReservedUntilAnnotation]
			}
			if HasTaint(newN, unhKey) {
				return !HasTaint(oldN, unhKey) ||
					oldN.Annotations[QuarantinedAtAnnotation] != newN.Annotations[QuarantinedAtAnnotation] ||
					oldN.Annotations[FailoverVictimAnnotation] != newN.Annotations[FailoverVictimAnnotation]
			}
			return false
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func (r *StandbyFailoverReconciler) mapPodToReservedNode(_ context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod == nil || pod.Spec.NodeName == "" {
		return nil
	}
	if !r.Shard.OwnsNode(pod.Spec.NodeName) {
		return nil
	}
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return nil
	}
	if r.NodeIndex != nil && !r.NodeIndex.IsReserved(pod.Spec.NodeName) {
		return nil
	}
	return []reconcile.Request{{Name: pod.Spec.NodeName}}
}

// SetupWithManager registers StandbyFailoverReconciler on mgr.
func (r *StandbyFailoverReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("nodehealth-failover")
	}
	maxConc := r.MaxConcurrentReconciles
	if maxConc <= 0 {
		maxConc = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}, builder.WithPredicates(r.NodePredicate())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToReservedNode)).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: maxConc,
			RateLimiter:             DefaultControllerRateLimiter(),
		}).
		Named("nodehealth-failover").
		Complete(r)
}

func clearReservationAnnotations(node *corev1.Node) {
	if node == nil || len(node.Annotations) == 0 {
		return
	}
	delete(node.Annotations, ReservedUntilAnnotation)
	delete(node.Annotations, ReservedAtAnnotation)
	delete(node.Annotations, ReservedForBadNodeAnnotation)
}

func faultTokenForNode(node *corev1.Node) string {
	if node != nil {
		if ts := strings.TrimSpace(node.Annotations[QuarantinedAtAnnotation]); ts != "" {
			return ts
		}
	}
	return "manual"
}

func allocatedForToken(node *corev1.Node, faultToken string) bool {
	if node == nil {
		return false
	}
	val := strings.TrimSpace(node.Annotations[FailoverAllocatedAnnotation])
	return val != "" && strings.HasPrefix(val, faultToken+":")
}

func parseNodeTimeAnnotation(node *corev1.Node, key string) (time.Time, bool) {
	if node == nil || len(node.Annotations) == 0 {
		return time.Time{}, false
	}
	raw := strings.TrimSpace(node.Annotations[key])
	if raw == "" {
		return time.Time{}, false
	}
	ts, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}
	return ts, true
}

func isNodeReady(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == corev1.NodeReady {
			return node.Status.Conditions[i].Status == corev1.ConditionTrue
		}
	}
	return false
}

func matchesRequiredLabels(refNode, cand *corev1.Node, keys []string) bool {
	for _, raw := range keys {
		k := strings.TrimSpace(raw)
		if k == "" {
			continue
		}
		want, hasWant := refNode.Labels[k]
		if !hasWant || want == "" {
			continue
		}
		if cand.Labels[k] != want {
			return false
		}
	}
	return true
}

func nodeFailoverGPUType(node *corev1.Node, matchLabels []string) string {
	if node == nil {
		return failoverDefaultGPUType
	}
	for _, raw := range matchLabels {
		k := strings.TrimSpace(raw)
		if k == "" {
			continue
		}
		if v := strings.TrimSpace(node.Labels[k]); v != "" {
			return v
		}
	}
	for _, fallback := range []string{"nvidia.com/gpu.product", "workspace.scclabs.dev/gpu-model"} {
		if v := strings.TrimSpace(node.Labels[fallback]); v != "" {
			return v
		}
	}
	return failoverDefaultGPUType
}

func nodeFailoverTopology(node *corev1.Node, topoLabels []string) string {
	if node == nil || len(topoLabels) == 0 {
		return failoverDefaultTopology
	}
	parts := make([]string, 0, len(topoLabels))
	for _, raw := range topoLabels {
		k := strings.TrimSpace(raw)
		if k == "" {
			continue
		}
		if v := strings.TrimSpace(node.Labels[k]); v != "" {
			parts = append(parts, v)
		}
	}
	if len(parts) == 0 {
		return failoverDefaultTopology
	}
	return strings.Join(parts, "/")
}
