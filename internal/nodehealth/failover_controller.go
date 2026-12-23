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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	maxFailoverAllocAttempts    = 3
	maxFailoverMarkAttempts     = 5
	failoverNoStandbyRequeue    = 30 * time.Second
	failoverAllocatedNoneValue  = "none"
	failoverDefaultGPUType      = "unknown"
	failoverDefaultTopology     = "default"
	defaultRefillReservationTTL = 15 * time.Second
)

// StandbyRefillChecker decides whether a recovered Node should atomically return to
// the standby pool when its permanent unhealthy taint is cleared after Verify passes.
type StandbyRefillChecker interface {
	ShouldRefillStandby(ctx context.Context, recoveredNode *corev1.Node, targetPerTopology int) (bool, error)
	ReleaseStandbyRefill(nodeName string)
}

type failoverNodeState struct {
	standby            bool
	reserved           bool
	healthy            bool
	controlPlane       bool
	exempt             bool
	manualIntervention bool
	deleting           bool
	gpuType            string
	topology           string
	matchVals          []string
	topoVals           []string
	reservedForBadNode string
	reservedOwnerID    string
}

type refillReservation struct {
	matchVals []string
	topoVals  []string
	expiresAt time.Time
}

type goldenPeerLease struct {
	reportName string
	expiresAt  time.Time
}

// FailoverNodeIndex tracks per-node standby/reserved state in O(1)/O(S) (where
// S is standby+reserved count << total cluster nodes N) for candidate selection,
// crash-recovery deduplication, Verify refill concurrency control, Golden Peer
// diagnostic leasing, Prometheus scrape snapshots, and low-noise Pod-to-Node watch filtering.
type FailoverNodeIndex struct {
	mu                  sync.RWMutex
	shardID             atomic.Int64
	shardCount          atomic.Int64
	unhealthyTaintKey   string
	suspectedTaintKey   string
	standbyTaintKey     string
	reservedTaintKey    string
	matchNodeLabels     []string
	topologyMatchLabels []string
	nodes               map[string]failoverNodeState
	reservedByBadNode   map[string]string
	refillReservations  map[string]refillReservation
	goldenPeerLeases    map[string]goldenPeerLease
}

var (
	_ metrics.FailoverStatsProvider = (*FailoverNodeIndex)(nil)
	_ GoldenPeerLeaseManager        = (*FailoverNodeIndex)(nil)
)

func cleanLabelKeyList(raw []string) []string {
	out := make([]string, 0, len(raw))
	for _, k := range raw {
		if trimmed := strings.TrimSpace(k); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func extractLabelValues(nodeLabels map[string]string, keys []string) []string {
	if len(keys) == 0 {
		return nil
	}
	vals := make([]string, len(keys))
	for i, k := range keys {
		vals[i] = nodeLabels[k]
	}
	return vals
}

func matchLabelValueSlices(wantVals, candVals []string) bool {
	for i, want := range wantVals {
		if i >= len(candVals) || candVals[i] != want {
			return false
		}
	}
	return true
}

// NewFailoverNodeIndex constructs an O(1)/O(S) index of standby and reserved Nodes.
func NewFailoverNodeIndex(
	unhealthyKey, suspectedKey, standbyKey, reservedKey string,
	matchNodeLabels, topologyMatchLabels []string,
) *FailoverNodeIndex {
	idx := &FailoverNodeIndex{
		unhealthyTaintKey:   ResolveTaintKey(unhealthyKey, DefaultUnhealthyTaintKey),
		suspectedTaintKey:   ResolveTaintKey(suspectedKey, DefaultSuspectedTaintKey),
		standbyTaintKey:     ResolveTaintKey(standbyKey, DefaultStandbyTaintKey),
		reservedTaintKey:    ResolveTaintKey(reservedKey, DefaultReservedTaintKey),
		matchNodeLabels:     cleanLabelKeyList(matchNodeLabels),
		topologyMatchLabels: cleanLabelKeyList(topologyMatchLabels),
		nodes:               make(map[string]failoverNodeState),
		reservedByBadNode:   make(map[string]string),
		refillReservations:  make(map[string]refillReservation),
		goldenPeerLeases:    make(map[string]goldenPeerLease),
	}
	idx.shardCount.Store(1)
	return idx
}

// SetShard configures deterministic hash sharding for the failover index.
func (idx *FailoverNodeIndex) SetShard(shard ShardConfig) {
	if shard.Count <= 0 {
		shard = ShardConfig{ID: 0, Count: 1}
	}
	idx.shardID.Store(int64(shard.ID))
	idx.shardCount.Store(int64(shard.Count))
}

func (idx *FailoverNodeIndex) ownsNode(nodeName string) bool {
	if nodeName == "" {
		return false
	}
	count := int(idx.shardCount.Load())
	if count <= 1 {
		return true
	}
	return int(fnv32a(nodeName)%uint32(count)) == int(idx.shardID.Load())
}

// OnAdd implements toolscache.ResourceEventHandler.
func (idx *FailoverNodeIndex) OnAdd(obj any, _ bool) {
	if node, ok := obj.(*corev1.Node); ok && node != nil && idx.ownsNode(node.Name) {
		if !HasTaint(node, idx.standbyTaintKey) && !HasTaint(node, idx.reservedTaintKey) {
			return
		}
		idx.UpdateNode(node)
	}
}

// OnUpdate implements toolscache.ResourceEventHandler with lock-free heartbeat pruning
// for the >95% of cluster nodes that carry neither standby nor reserved taints.
func (idx *FailoverNodeIndex) OnUpdate(oldObj, newObj any) {
	newNode, ok := newObj.(*corev1.Node)
	if !ok || newNode == nil || !idx.ownsNode(newNode.Name) {
		return
	}
	newRelevant := HasTaint(newNode, idx.standbyTaintKey) || HasTaint(newNode, idx.reservedTaintKey)
	if !newRelevant {
		if oldNode, okOld := oldObj.(*corev1.Node); okOld && oldNode != nil &&
			!HasTaint(oldNode, idx.standbyTaintKey) && !HasTaint(oldNode, idx.reservedTaintKey) {
			return
		}
	}
	idx.UpdateNode(newNode)
}

// OnDelete implements toolscache.ResourceEventHandler.
func (idx *FailoverNodeIndex) OnDelete(obj any) {
	if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = tomb.Obj
	}
	if node, ok := obj.(*corev1.Node); ok && node != nil {
		idx.DeleteNode(node.Name)
	}
}

// UpdateNode refreshes cached standby/reserved state for one Node.
func (idx *FailoverNodeIndex) UpdateNode(node *corev1.Node) {
	if node == nil || node.Name == "" || !idx.ownsNode(node.Name) {
		return
	}
	standby := HasTaint(node, idx.standbyTaintKey)
	ownerID, reserved := TaintValue(node, idx.reservedTaintKey)
	if !standby && !reserved {
		idx.mu.RLock()
		_, inNodes := idx.nodes[node.Name]
		_, inRefill := idx.refillReservations[node.Name]
		idx.mu.RUnlock()
		if !inNodes && !inRefill {
			return
		}
		idx.DeleteNode(node.Name)
		return
	}
	healthy := isNodeReady(node) && !node.Spec.Unschedulable &&
		!HasTaint(node, idx.unhealthyTaintKey) && !HasTaint(node, idx.suspectedTaintKey)
	st := failoverNodeState{
		standby:            standby,
		reserved:           reserved,
		healthy:            healthy,
		controlPlane:       IsControlPlaneNode(node),
		exempt:             IsExemptNode(node),
		manualIntervention: NeedsManualIntervention(node),
		deleting:           !node.DeletionTimestamp.IsZero(),
		gpuType:            nodeFailoverGPUType(node, idx.matchNodeLabels),
		topology:           nodeFailoverTopology(node, idx.topologyMatchLabels),
		matchVals:          extractLabelValues(node.Labels, idx.matchNodeLabels),
		topoVals:           extractLabelValues(node.Labels, idx.topologyMatchLabels),
		reservedForBadNode: strings.TrimSpace(node.Annotations[ReservedForBadNodeAnnotation]),
		reservedOwnerID:    ownerID,
	}
	idx.mu.Lock()
	if prev, existed := idx.nodes[node.Name]; existed && prev.reservedForBadNode != "" &&
		idx.reservedByBadNode[prev.reservedForBadNode] == node.Name {
		delete(idx.reservedByBadNode, prev.reservedForBadNode)
	}
	idx.nodes[node.Name] = st
	if reserved && st.reservedForBadNode != "" {
		idx.reservedByBadNode[st.reservedForBadNode] = node.Name
	}
	delete(idx.refillReservations, node.Name)
	idx.mu.Unlock()
}

// DeleteNode removes nodeName from the index.
func (idx *FailoverNodeIndex) DeleteNode(nodeName string) {
	idx.mu.Lock()
	if prev, existed := idx.nodes[nodeName]; existed && prev.reservedForBadNode != "" &&
		idx.reservedByBadNode[prev.reservedForBadNode] == nodeName {
		delete(idx.reservedByBadNode, prev.reservedForBadNode)
	}
	delete(idx.nodes, nodeName)
	delete(idx.refillReservations, nodeName)
	delete(idx.goldenPeerLeases, nodeName)
	idx.mu.Unlock()
}

// FindReservedForBadNode checks in O(1) whether a standby Node is already
// reserved for badNodeRef ("<badNode>/<faultToken>").
func (idx *FailoverNodeIndex) FindReservedForBadNode(badNodeRef string) (spareName, ownerID string, ok bool) {
	if idx == nil || badNodeRef == "" {
		return "", "", false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	spareName, found := idx.reservedByBadNode[badNodeRef]
	if !found {
		return "", "", false
	}
	st, exists := idx.nodes[spareName]
	if !exists || !st.reserved || st.reservedForBadNode != badNodeRef {
		return "", "", false
	}
	return spareName, st.reservedOwnerID, true
}

// SelectStandbyNames returns lexicographically sorted candidate standby Node names
// matching badNode's hardware labels and topology in O(S) without scanning all Nodes.
func (idx *FailoverNodeIndex) SelectStandbyNames(
	badNode *corev1.Node,
	allowCrossTopo, allowControlPlane bool,
	isBusy func(string) bool,
) []string {
	if idx == nil || badNode == nil {
		return nil
	}
	wantMatch := extractLabelValues(badNode.Labels, idx.matchNodeLabels)
	wantTopo := extractLabelValues(badNode.Labels, idx.topologyMatchLabels)

	now := time.Now()
	idx.mu.RLock()
	var sameTopo []string
	var otherTopo []string
	for name, st := range idx.nodes {
		if name == badNode.Name || !st.standby || st.reserved || !st.healthy ||
			st.deleting || st.exempt || st.manualIntervention {
			continue
		}
		if lease, leased := idx.goldenPeerLeases[name]; leased && now.Before(lease.expiresAt) {
			continue
		}
		if !allowControlPlane && st.controlPlane {
			continue
		}
		if !matchLabelValueSlices(wantMatch, st.matchVals) {
			continue
		}
		if isBusy != nil && isBusy(name) {
			continue
		}
		if len(wantTopo) == 0 || matchLabelValueSlices(wantTopo, st.topoVals) {
			sameTopo = append(sameTopo, name)
		} else if allowCrossTopo {
			otherTopo = append(otherTopo, name)
		}
	}
	idx.mu.RUnlock()

	if len(sameTopo) > 0 {
		slices.Sort(sameTopo)
		return sameTopo
	}
	slices.Sort(otherTopo)
	return otherTopo
}

// TryReserveRefill atomically checks whether recoveredNode's hardware/topology
// standby bucket is below targetPerTopology and records a short-lived optimistic
// refill reservation to prevent concurrent Verify completions from overshooting.
func (idx *FailoverNodeIndex) TryReserveRefill(recoveredNode *corev1.Node, targetPerTopology int, now time.Time) bool {
	if idx == nil || recoveredNode == nil || targetPerTopology <= 0 {
		return false
	}
	wantMatch := extractLabelValues(recoveredNode.Labels, idx.matchNodeLabels)
	wantTopo := extractLabelValues(recoveredNode.Labels, idx.topologyMatchLabels)

	idx.mu.Lock()
	defer idx.mu.Unlock()

	count := 0
	for name, st := range idx.nodes {
		if name == recoveredNode.Name || !st.healthy || st.deleting || st.exempt || st.manualIntervention {
			continue
		}
		if !st.standby && !st.reserved {
			continue
		}
		if !matchLabelValueSlices(wantMatch, st.matchVals) || !matchLabelValueSlices(wantTopo, st.topoVals) {
			continue
		}
		count++
	}
	for name, res := range idx.refillReservations {
		if !now.Before(res.expiresAt) {
			delete(idx.refillReservations, name)
			continue
		}
		if name == recoveredNode.Name {
			continue
		}
		if _, alreadyCounted := idx.nodes[name]; alreadyCounted {
			delete(idx.refillReservations, name)
			continue
		}
		if matchLabelValueSlices(wantMatch, res.matchVals) && matchLabelValueSlices(wantTopo, res.topoVals) {
			count++
		}
	}
	if count >= targetPerTopology {
		return false
	}
	idx.refillReservations[recoveredNode.Name] = refillReservation{
		matchVals: wantMatch,
		topoVals:  wantTopo,
		expiresAt: now.Add(defaultRefillReservationTTL),
	}
	return true
}

// ReleaseRefillReservation releases an optimistic Verify standby refill slot
// when the subsequent Node Patch fails.
func (idx *FailoverNodeIndex) ReleaseRefillReservation(nodeName string) {
	if idx == nil || nodeName == "" {
		return
	}
	idx.mu.Lock()
	delete(idx.refillReservations, nodeName)
	idx.mu.Unlock()
}

// TryAcquireGoldenPeer leases one healthy idle standby Node matching targetNode's
// hardware labels as a temporary Golden Peer responder for reportName.
func (idx *FailoverNodeIndex) TryAcquireGoldenPeer(
	targetNode *corev1.Node,
	reportName string,
	ttl time.Duration,
	now time.Time,
) (string, bool) {
	if idx == nil || targetNode == nil || reportName == "" {
		return "", false
	}
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	wantMatch := extractLabelValues(targetNode.Labels, idx.matchNodeLabels)
	wantTopo := extractLabelValues(targetNode.Labels, idx.topologyMatchLabels)

	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.goldenPeerLeases == nil {
		idx.goldenPeerLeases = make(map[string]goldenPeerLease)
	}
	for n, lease := range idx.goldenPeerLeases {
		if !now.Before(lease.expiresAt) {
			delete(idx.goldenPeerLeases, n)
			continue
		}
		if lease.reportName == reportName {
			idx.goldenPeerLeases[n] = goldenPeerLease{reportName: reportName, expiresAt: now.Add(ttl)}
			return n, true
		}
	}

	var sameTopo []string
	var otherTopo []string
	for name, st := range idx.nodes {
		if name == targetNode.Name || !st.standby || st.reserved || !st.healthy ||
			st.deleting || st.exempt || st.manualIntervention || st.controlPlane {
			continue
		}
		if _, busy := idx.goldenPeerLeases[name]; busy {
			continue
		}
		if !matchLabelValueSlices(wantMatch, st.matchVals) {
			continue
		}
		if len(wantTopo) == 0 || matchLabelValueSlices(wantTopo, st.topoVals) {
			sameTopo = append(sameTopo, name)
		} else {
			otherTopo = append(otherTopo, name)
		}
	}
	var chosen string
	if len(sameTopo) > 0 {
		slices.Sort(sameTopo)
		chosen = sameTopo[0]
	} else if len(otherTopo) > 0 {
		slices.Sort(otherTopo)
		chosen = otherTopo[0]
	}
	if chosen == "" {
		return "", false
	}
	idx.goldenPeerLeases[chosen] = goldenPeerLease{
		reportName: reportName,
		expiresAt:  now.Add(ttl),
	}
	return chosen, true
}

// ReleaseGoldenPeer releases the Golden Peer diagnostic lease held by reportName on peerNodeName.
func (idx *FailoverNodeIndex) ReleaseGoldenPeer(peerNodeName, reportName string) {
	if idx == nil || peerNodeName == "" {
		return
	}
	idx.mu.Lock()
	if cur, ok := idx.goldenPeerLeases[peerNodeName]; ok && (reportName == "" || cur.reportName == reportName) {
		delete(idx.goldenPeerLeases, peerNodeName)
	}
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
		if !st.healthy || st.deleting {
			continue
		}
		k := key{gpuType: st.gpuType, topology: st.topology}
		cur := buckets[k]
		cur.GPUType = st.gpuType
		cur.Topology = st.topology
		if st.standby && !st.reserved && !st.exempt && !st.manualIntervention {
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
	Notifier      notify.Notifier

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
	MinWorkloadPriority        *int32
	AllowControlPlane          bool
	DryRun                     bool
	UsePodNodeIndex            bool
	MaxConcurrentReconciles    int
	Now                        func() time.Time

	allocGuardMu      sync.Mutex
	allocGuard        map[string]time.Time
	noStandbyNotified map[string]time.Time
}

var _ StandbyRefillChecker = (*StandbyFailoverReconciler)(nil)

// ExtractPodNodeName extracts spec.nodeName for O(1) per-node Pod field indexing.
func ExtractPodNodeName(rawObj client.Object) []string {
	pod, ok := rawObj.(*corev1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}
	return []string{pod.Spec.NodeName}
}

func (r *StandbyFailoverReconciler) hasRecentAllocation(badNodeRef string, now time.Time) bool {
	r.allocGuardMu.Lock()
	defer r.allocGuardMu.Unlock()
	if len(r.allocGuard) == 0 {
		return false
	}
	exp, ok := r.allocGuard[badNodeRef]
	if !ok {
		return false
	}
	if !now.Before(exp) {
		delete(r.allocGuard, badNodeRef)
		return false
	}
	return true
}

func (r *StandbyFailoverReconciler) recordRecentAllocation(badNodeRef string, now time.Time) {
	r.allocGuardMu.Lock()
	defer r.allocGuardMu.Unlock()
	if r.allocGuard == nil {
		r.allocGuard = make(map[string]time.Time)
	}
	if len(r.allocGuard) >= 128 {
		for k, exp := range r.allocGuard {
			if !now.Before(exp) {
				delete(r.allocGuard, k)
			}
		}
	}
	r.allocGuard[badNodeRef] = now.Add(r.reservationTTL())
}

// Reconcile drives standby allocation for confirmed unhealthy Nodes and claim/expiry on reserved Nodes.
func (r *StandbyFailoverReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !r.Shard.OwnsNode(req.Name) {
		return ctrl.Result{}, nil
	}
	var node corev1.Node
	if err := r.Get(ctx, req.NamespacedName, &node); err != nil {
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
	if !HasTaint(&node, r.suspectedKey()) {
		if err := r.clearStaleFailoverAnnotations(ctx, &node); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, nil
}

func (r *StandbyFailoverReconciler) clearStaleFailoverAnnotations(ctx context.Context, node *corev1.Node) error {
	if node == nil || r.isDryRun(node) {
		return nil
	}
	if node.Annotations[FailoverVictimAnnotation] == "" &&
		node.Annotations[FailoverVictimPriorityAnnotation] == "" &&
		node.Annotations[FailoverAllocatedAnnotation] == "" {
		return nil
	}
	orig := node.DeepCopy()
	delete(node.Annotations, FailoverVictimAnnotation)
	delete(node.Annotations, FailoverVictimPriorityAnnotation)
	delete(node.Annotations, FailoverAllocatedAnnotation)
	return patchNodeOptimistic(ctx, r.Client, orig, node)
}

func (r *StandbyFailoverReconciler) shouldEmitNoStandbyAlert(badNodeRef string, now time.Time) bool {
	r.allocGuardMu.Lock()
	defer r.allocGuardMu.Unlock()
	if r.noStandbyNotified == nil {
		r.noStandbyNotified = make(map[string]time.Time)
	}
	if len(r.noStandbyNotified) >= 256 {
		for k, exp := range r.noStandbyNotified {
			if !now.Before(exp) {
				delete(r.noStandbyNotified, k)
			}
		}
	}
	if exp, ok := r.noStandbyNotified[badNodeRef]; ok && now.Before(exp) {
		return false
	}
	r.noStandbyNotified[badNodeRef] = now.Add(r.reservationTTL())
	return true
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

func (r *StandbyFailoverReconciler) findExistingBadNodeReservation(
	ctx context.Context,
	badNodeRef string,
) (spareName, ownerID string, found bool, fallbackNodes []corev1.Node, err error) {
	if r.NodeIndex != nil {
		spareName, ownerID, found = r.NodeIndex.FindReservedForBadNode(badNodeRef)
		return spareName, ownerID, found, nil, nil
	}
	var list corev1.NodeList
	if err = r.List(ctx, &list); err != nil {
		return "", "", false, nil, err
	}
	for i := range list.Items {
		cand := &list.Items[i]
		if HasTaint(cand, r.reservedKey()) && cand.Annotations[ReservedForBadNodeAnnotation] == badNodeRef {
			ownerID, _ = TaintValue(cand, r.reservedKey())
			return cand.Name, ownerID, true, list.Items, nil
		}
	}
	return "", "", false, list.Items, nil
}

func (r *StandbyFailoverReconciler) tryReserveStandbyCandidate(
	ctx context.Context,
	badNode *corev1.Node,
	candidateNames []string,
	faultToken, badNodeRef, victimID string,
	now time.Time,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	until := now.Add(r.reservationTTL()).UTC().Format(time.RFC3339)
	reservedAt := now.UTC().Format(time.RFC3339)
	attempts := min(len(candidateNames), maxFailoverAllocAttempts)
	for i := range attempts {
		var cand corev1.Node
		if err := r.Get(ctx, types.NamespacedName{Name: candidateNames[i]}, &cand); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return ctrl.Result{}, err
		}
		if !r.isValidStandbyCandidate(&cand, badNode) {
			if r.NodeIndex != nil {
				r.NodeIndex.UpdateNode(&cand)
			}
			continue
		}
		orig := cand.DeepCopy()
		RemoveTaint(&cand, r.standbyKey())
		EnsureTaint(&cand, r.reservedKey(), victimID)
		if cand.Annotations == nil {
			cand.Annotations = make(map[string]string, 3)
		}
		cand.Annotations[ReservedUntilAnnotation] = until
		cand.Annotations[ReservedAtAnnotation] = reservedAt
		cand.Annotations[ReservedForBadNodeAnnotation] = badNodeRef

		if err := patchNodeOptimistic(ctx, r.Client, orig, &cand); err != nil {
			if apierrors.IsConflict(err) {
				continue
			}
			return ctrl.Result{}, err
		}
		if r.NodeIndex != nil {
			r.NodeIndex.UpdateNode(&cand)
		}
		if err := r.markBadNodeAllocated(ctx, badNode, faultToken, cand.Name, victimID); err != nil {
			return ctrl.Result{}, err
		}
		r.recordRecentAllocation(badNodeRef, now)
		metrics.FailoverAllocationsTotal.WithLabelValues("allocated").Inc()
		logger.Info("Reserved standby Node for workload failover",
			"node", badNode.Name, "spareNode", cand.Name, "victimID", victimID, "reservedUntil", until)
		r.event(badNode, corev1.EventTypeNormal, "StandbyNodeReserved",
			fmt.Sprintf("reserved standby node %s for workload %s until %s", cand.Name, victimID, until))
		r.event(&cand, corev1.EventTypeNormal, "StandbyNodeReserved",
			fmt.Sprintf("reserved as standby replacement for unhealthy node %s (workload %s) until %s", badNode.Name, victimID, until))
		return ctrl.Result{}, nil
	}
	metrics.FailoverAllocationsTotal.WithLabelValues("conflict_exhausted").Inc()
	return ctrl.Result{RequeueAfter: time.Second}, nil
}

func (r *StandbyFailoverReconciler) reconcileUnhealthyNode(ctx context.Context, badNode *corev1.Node) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	var policyName string
	var policyMinPriority *int32
	if r.Policies != nil {
		eff, matched := r.Policies.ResolveForNode(badNode)
		if !matched {
			return ctrl.Result{}, nil
		}
		policyName = eff.PolicyName
		policyMinPriority = eff.FailoverMinWorkloadPriority
	}
	if IsExemptNode(badNode) {
		return ctrl.Result{}, nil
	}

	now := r.now()
	faultToken := faultTokenForNode(badNode)
	if allocatedForToken(badNode, faultToken) {
		return ctrl.Result{}, nil
	}

	badNodeRef := badNode.Name + "/" + faultToken
	if r.hasRecentAllocation(badNodeRef, now) {
		return ctrl.Result{}, nil
	}

	// Crash-recovery idempotency: if a standby node already carries reserved-for-bad-node
	// for this exact badNode/faultToken, backfill badNode's annotation instead of double-allocating.
	dryRun := r.isDryRun(badNode)
	spareName, existingOwnerID, found, allNodes, err := r.findExistingBadNodeReservation(ctx, badNodeRef)
	if err != nil {
		return ctrl.Result{}, err
	}
	if found {
		if !dryRun {
			if err := r.markBadNodeAllocated(ctx, badNode, faultToken, spareName, existingOwnerID); err != nil {
				return ctrl.Result{}, err
			}
			r.recordRecentAllocation(badNodeRef, now)
		}
		return ctrl.Result{}, nil
	}

	victim, err := r.resolveVictimEntry(ctx, badNode, now)
	if err != nil {
		return ctrl.Result{}, err
	}
	victimID := victim.OwnerID
	if victimID == "" {
		if !dryRun {
			if err := r.markBadNodeAllocated(ctx, badNode, faultToken, failoverAllocatedNoneValue, ""); err != nil {
				return ctrl.Result{}, err
			}
		}
		metrics.FailoverAllocationsTotal.WithLabelValues("no_victim").Inc()
		return ctrl.Result{}, nil
	}

	minPrio := r.effectiveMinWorkloadPriority(policyMinPriority)
	if minPrio != nil && victim.HasPriority && victim.Priority < *minPrio {
		if !dryRun {
			if err := r.markBadNodeAllocated(ctx, badNode, faultToken, failoverAllocatedNoneValue, victimID); err != nil {
				return ctrl.Result{}, err
			}
		}
		metrics.FailoverAllocationsTotal.WithLabelValues("below_priority").Inc()
		msg := fmt.Sprintf("skipped standby reservation for workload %s (priority %d < minWorkloadPriority %d)",
			victimID, victim.Priority, *minPrio)
		logger.Info("Skipped standby Node reservation because workload priority is below threshold",
			"node", badNode.Name, "victimID", victimID, "priority", victim.Priority, "minPriority", *minPrio)
		r.event(badNode, corev1.EventTypeNormal, "StandbySkippedLowPriority", msg)
		return ctrl.Result{}, nil
	}

	// Avoid endlessly retrying standby allocation for stale historical quarantines.
	if qAt, ok := parseNodeTimeAnnotation(badNode, QuarantinedAtAnnotation); ok {
		if now.Sub(qAt) > r.retentionWindow()+r.reservationTTL() {
			return ctrl.Result{}, nil
		}
	}

	candidateNames := r.selectStandbyCandidateNames(badNode, allNodes)
	if dryRun {
		if len(candidateNames) == 0 {
			logger.Info("Dry-run: no matching standby Node available for unhealthy Node",
				"node", badNode.Name, "victimID", victimID)
			return ctrl.Result{}, nil
		}
		logger.Info("Dry-run: would reserve standby Node for unhealthy Node",
			"node", badNode.Name, "spareNode", candidateNames[0], "victimID", victimID)
		r.event(badNode, corev1.EventTypeNormal, "DryRunStandbyReserved",
			fmt.Sprintf("dry-run: would reserve standby node %s for workload %s", candidateNames[0], victimID))
		return ctrl.Result{}, nil
	}

	if len(candidateNames) == 0 {
		metrics.FailoverAllocationsTotal.WithLabelValues("no_standby").Inc()
		msg := fmt.Sprintf("no matching healthy standby node available for workload %s", victimID)
		logger.Info("No matching standby Node available for unhealthy Node",
			"node", badNode.Name, "victimID", victimID)
		if r.shouldEmitNoStandbyAlert(badNodeRef, now) {
			r.event(badNode, corev1.EventTypeWarning, "StandbyUnavailable", msg)
			r.notify(notify.EventPayload{
				Event:     notify.EventStandbyUnavailable,
				Timestamp: now.UTC(),
				Policy:    policyName,
				Node:      badNode.Name,
				Layer:     "L3",
				Reason:    "StandbyUnavailable",
				Message:   msg,
			})
		}
		if _, hasQAt := parseNodeTimeAnnotation(badNode, QuarantinedAtAnnotation); !hasQAt {
			// Manual taints have no QuarantinedAtAnnotation; do not requeue forever.
			return ctrl.Result{}, nil
		}
		return ctrl.Result{RequeueAfter: failoverNoStandbyRequeue}, nil
	}

	return r.tryReserveStandbyCandidate(ctx, badNode, candidateNames, faultToken, badNodeRef, victimID, now)
}

// ShouldRefillStandby implements StandbyRefillChecker. It reports whether recoveredNode
// should be transitioned directly into the standby pool upon clearing its unhealthy taint,
// using O(S) FailoverNodeIndex counting with optimistic concurrency reservation when attached.
func (r *StandbyFailoverReconciler) ShouldRefillStandby(
	ctx context.Context,
	recoveredNode *corev1.Node,
	targetPerTopology int,
) (bool, error) {
	if recoveredNode == nil || targetPerTopology <= 0 {
		return false, nil
	}
	if r.NodeIndex != nil {
		return r.NodeIndex.TryReserveRefill(recoveredNode, targetPerTopology, r.now()), nil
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
		if cand.Name == recoveredNode.Name || !cand.DeletionTimestamp.IsZero() ||
			IsExemptNode(cand) || NeedsManualIntervention(cand) {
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

// ReleaseStandbyRefill implements StandbyRefillChecker.
func (r *StandbyFailoverReconciler) ReleaseStandbyRefill(nodeName string) {
	if r.NodeIndex != nil {
		r.NodeIndex.ReleaseRefillReservation(nodeName)
	}
}

func (r *StandbyFailoverReconciler) isValidStandbyCandidate(cand, badNode *corev1.Node) bool {
	if cand == nil || badNode == nil || cand.Name == badNode.Name || !cand.DeletionTimestamp.IsZero() {
		return false
	}
	if !r.AllowControlPlane && IsControlPlaneNode(cand) {
		return false
	}
	if IsExemptNode(cand) || NeedsManualIntervention(cand) {
		return false
	}
	if !HasTaint(cand, r.standbyKey()) ||
		HasTaint(cand, r.unhealthyKey()) ||
		HasTaint(cand, r.suspectedKey()) ||
		HasTaint(cand, r.reservedKey()) ||
		cand.Spec.Unschedulable ||
		!isNodeReady(cand) {
		return false
	}
	if r.VictimTracker != nil && r.VictimTracker.HasActiveWorkloadPods(cand.Name) {
		return false
	}
	return matchesRequiredLabels(badNode, cand, r.matchLabels())
}

func (r *StandbyFailoverReconciler) selectStandbyCandidateNames(badNode *corev1.Node, fallbackNodes []corev1.Node) []string {
	if r.NodeIndex != nil {
		var isBusy func(string) bool
		if r.VictimTracker != nil {
			isBusy = r.VictimTracker.HasActiveWorkloadPods
		}
		return r.NodeIndex.SelectStandbyNames(badNode, r.AllowCrossTopologyFallback, r.AllowControlPlane, isBusy)
	}
	cands := r.selectStandbyCandidates(badNode, fallbackNodes)
	names := make([]string, len(cands))
	for i, c := range cands {
		names[i] = c.Name
	}
	return names
}

func (r *StandbyFailoverReconciler) selectStandbyCandidates(badNode *corev1.Node, nodes []corev1.Node) []*corev1.Node {
	topoLabels := r.topologyLabels()
	var sameTopo []*corev1.Node
	var otherTopo []*corev1.Node

	for i := range nodes {
		cand := &nodes[i]
		if !r.isValidStandbyCandidate(cand, badNode) {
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

func (r *StandbyFailoverReconciler) listPodsOnNode(ctx context.Context, nodeName string) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if r.UsePodNodeIndex {
		if err := r.List(ctx, &pods, client.MatchingFields{PodNodeNameIndexField: nodeName}); err != nil {
			return nil, err
		}
		return pods.Items, nil
	}
	if err := r.List(ctx, &pods); err != nil {
		return nil, err
	}
	onNode := make([]corev1.Pod, 0, 8)
	for i := range pods.Items {
		if pods.Items[i].Spec.NodeName == nodeName {
			onNode = append(onNode, pods.Items[i])
		}
	}
	return onNode, nil
}

func (r *StandbyFailoverReconciler) effectiveMinWorkloadPriority(policyMin *int32) *int32 {
	if policyMin != nil {
		return policyMin
	}
	return r.MinWorkloadPriority
}

func parseNodeInt32Annotation(node *corev1.Node, key string) (int32, bool) {
	if node == nil {
		return 0, false
	}
	raw := strings.TrimSpace(node.Annotations[key])
	if raw == "" {
		return 0, false
	}
	v, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return 0, false
	}
	return int32(v), true
}

func (r *StandbyFailoverReconciler) resolveVictimEntry(ctx context.Context, badNode *corev1.Node, now time.Time) (NodeVictimEntry, error) {
	annPrio, hasAnnPrio := parseNodeInt32Annotation(badNode, FailoverVictimPriorityAnnotation)
	if r.VictimTracker != nil {
		if entry, ok := r.VictimTracker.VictimDetailForNode(badNode.Name, now); ok && entry.OwnerID != "" {
			if annID := strings.TrimSpace(badNode.Annotations[FailoverVictimAnnotation]); annID != "" && annID != entry.OwnerID {
				return r.enrichVictimPriorityFromNodePods(ctx, badNode.Name, NodeVictimEntry{
					OwnerID:     annID,
					Priority:    annPrio,
					HasPriority: hasAnnPrio,
				})
			}
			if !entry.HasPriority && hasAnnPrio {
				entry.Priority = annPrio
				entry.HasPriority = true
			}
			return entry, nil
		}
	}
	if id := strings.TrimSpace(badNode.Annotations[FailoverVictimAnnotation]); id != "" {
		return r.enrichVictimPriorityFromNodePods(ctx, badNode.Name, NodeVictimEntry{
			OwnerID:     id,
			Priority:    annPrio,
			HasPriority: hasAnnPrio,
		})
	}
	onNode, err := r.listPodsOnNode(ctx, badNode.Name)
	if err != nil {
		return NodeVictimEntry{}, err
	}
	return PrimaryVictimEntryFromPods(onNode, r.targetResources(), r.stableOwnerLabelKeys()), nil
}

func (r *StandbyFailoverReconciler) enrichVictimPriorityFromNodePods(
	ctx context.Context,
	nodeName string,
	entry NodeVictimEntry,
) (NodeVictimEntry, error) {
	if entry.HasPriority || entry.OwnerID == "" {
		return entry, nil
	}
	onNode, err := r.listPodsOnNode(ctx, nodeName)
	if err != nil {
		return entry, nil
	}
	targetRes := r.targetResources()
	stableKeys := r.stableOwnerLabelKeys()
	for i := range onNode {
		p := &onNode[i]
		if p.Status.Phase == corev1.PodSucceeded ||
			p.Labels[ManagedByLabel] == ManagedByValue ||
			IsDaemonSetPod(p) ||
			IsStaticOrMirrorPod(p) ||
			p.Spec.Priority == nil {
			continue
		}
		if PodTargetResourceUnits(p, targetRes) <= 0 {
			continue
		}
		if DeriveFailoverID(p, stableKeys) == entry.OwnerID {
			if !entry.HasPriority || *p.Spec.Priority > entry.Priority {
				entry.Priority = *p.Spec.Priority
				entry.HasPriority = true
			}
		}
	}
	return entry, nil
}

func (r *StandbyFailoverReconciler) isReservationClaimed(ctx context.Context, nodeName, ownerID string) (bool, error) {
	if ownerID == "" {
		return false, nil
	}
	if r.VictimTracker != nil && r.VictimTracker.HasClaimedPod(nodeName, ownerID) {
		return true, nil
	}
	onNode, err := r.listPodsOnNode(ctx, nodeName)
	if err != nil {
		return false, err
	}
	targetRes := r.targetResources()
	stableKeys := r.stableOwnerLabelKeys()
	for i := range onNode {
		p := &onNode[i]
		if p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed ||
			p.Labels[ManagedByLabel] == ManagedByValue ||
			IsDaemonSetPod(p) ||
			IsStaticOrMirrorPod(p) {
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
	for attempt := range maxFailoverMarkAttempts {
		var fresh corev1.Node
		if err := r.Get(ctx, types.NamespacedName{Name: badNode.Name}, &fresh); err != nil {
			return client.IgnoreNotFound(err)
		}
		if allocatedForToken(&fresh, faultToken) {
			return nil
		}
		orig := fresh.DeepCopy()
		if fresh.Annotations == nil {
			fresh.Annotations = make(map[string]string, 2)
		}
		fresh.Annotations[FailoverAllocatedAnnotation] = faultToken + ":" + spareName
		if victimID != "" && strings.TrimSpace(fresh.Annotations[FailoverVictimAnnotation]) == "" {
			fresh.Annotations[FailoverVictimAnnotation] = victimID
		}
		err := patchNodeOptimistic(ctx, r.Client, orig, &fresh)
		if err == nil {
			return nil
		}
		if apierrors.IsConflict(err) && attempt+1 < maxFailoverMarkAttempts {
			continue
		}
		return err
	}
	return nil
}

func (r *StandbyFailoverReconciler) notify(payload notify.EventPayload) {
	if r.Notifier == nil {
		return
	}
	if payload.Timestamp.IsZero() {
		payload.Timestamp = r.now().UTC()
	}
	r.Notifier.Notify(payload)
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
			// Trigger stale failover annotation cleanup when a Node is manually untainted.
			if !HasTaint(newN, susKey) && (HasTaint(oldN, unhKey) || HasTaint(oldN, susKey)) {
				return newN.Annotations[FailoverVictimAnnotation] != "" ||
					newN.Annotations[FailoverVictimPriorityAnnotation] != "" ||
					newN.Annotations[FailoverAllocatedAnnotation] != ""
			}
			return false
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// PodPredicate filters cluster-wide Pod watch events down to non-terminal Pods
// scheduled onto currently reserved standby Nodes owned by this shard.
func (r *StandbyFailoverReconciler) PodPredicate() predicate.Funcs {
	admitPod := func(pod *corev1.Pod) bool {
		if pod == nil || pod.Spec.NodeName == "" || !r.Shard.OwnsNode(pod.Spec.NodeName) {
			return false
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			return false
		}
		if r.NodeIndex != nil && !r.NodeIndex.IsReserved(pod.Spec.NodeName) {
			return false
		}
		return true
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pod, ok := e.Object.(*corev1.Pod)
			return ok && admitPod(pod)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, ok1 := e.ObjectOld.(*corev1.Pod)
			newPod, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 || !admitPod(newPod) {
				return false
			}
			return oldPod.Spec.NodeName != newPod.Spec.NodeName || oldPod.Status.Phase != newPod.Status.Phase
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

// SetupWithManager registers StandbyFailoverReconciler and the Pod spec.nodeName field indexer on mgr.
func (r *StandbyFailoverReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("nodehealth-failover")
	}
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&corev1.Pod{},
		PodNodeNameIndexField,
		ExtractPodNodeName,
	); err != nil {
		return err
	}
	r.UsePodNodeIndex = true

	maxConc := r.MaxConcurrentReconciles
	if maxConc <= 0 {
		maxConc = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}, builder.WithPredicates(r.NodePredicate())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToReservedNode),
			builder.WithPredicates(r.PodPredicate())).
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
		if cand.Labels[k] != refNode.Labels[k] {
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
	if v := strings.TrimSpace(node.Labels["nvidia.com/gpu.product"]); v != "" {
		return v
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
