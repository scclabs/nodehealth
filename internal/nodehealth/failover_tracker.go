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
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
)

const victimPruneMinEntries = 256

// NodeVictimEntry records the primary workload failover identity currently running on,
// or recently abnormally departed from, a Kubernetes Node.
type NodeVictimEntry struct {
	OwnerID     string
	TargetUnits int64
	Priority    int32
	HasPriority bool
	EarliestAt  time.Time
	DepartedAt  time.Time
}

type trackedPodInfo struct {
	nodeName    string
	ownerID     string
	units       int64
	priority    int32
	hasPriority bool
	createdAt   time.Time
}

// NodeVictimTracker maintains an in-memory, O(1)-lookup sliding record of the primary
// workload running on each Node so standby failover can identify the affected workload
// even if the workload controller deleted its Pods before nodehealth confirmed the fault.
type NodeVictimTracker struct {
	mu                   sync.RWMutex
	shardID              atomic.Int64
	shardCount           atomic.Int64
	targetResources      []string
	stableOwnerLabelKeys []string
	retentionWindow      time.Duration
	nowFn                func() time.Time
	lastPruneAt          time.Time

	// activeTargetPods maps nodeName -> podUID -> trackedPodInfo for non-terminal target Pods.
	activeTargetPods map[string]map[types.UID]trackedPodInfo
	// activeWorkloadPods maps nodeName -> set of non-terminal non-DaemonSet non-diagnostic Pod UIDs
	// used to verify that a candidate standby Node is genuinely idle.
	activeWorkloadPods map[string]map[types.UID]struct{}
	// podToNode maps podUID -> nodeName for O(1) cleanup on Pod update/delete.
	podToNode map[types.UID]string
	// lastVictimByNode stores the current active winner or recently abnormally departed winner per Node.
	lastVictimByNode map[string]NodeVictimEntry
}

// NewNodeVictimTracker constructs a NodeVictimTracker with the given resource, label, and retention settings.
func NewNodeVictimTracker(targetResources, stableOwnerLabelKeys []string, retentionWindow time.Duration) *NodeVictimTracker {
	if len(targetResources) == 0 {
		targetResources = DefaultFailoverTargetResources()
	}
	if len(stableOwnerLabelKeys) == 0 {
		stableOwnerLabelKeys = DefaultFailoverStableOwnerLabelKeys()
	}
	if retentionWindow <= 0 {
		retentionWindow = DefaultFailoverVictimRetention
	}
	t := &NodeVictimTracker{
		targetResources:      targetResources,
		stableOwnerLabelKeys: stableOwnerLabelKeys,
		retentionWindow:      retentionWindow,
		nowFn:                time.Now,
		activeTargetPods:     make(map[string]map[types.UID]trackedPodInfo),
		activeWorkloadPods:   make(map[string]map[types.UID]struct{}),
		podToNode:            make(map[types.UID]string),
		lastVictimByNode:     make(map[string]NodeVictimEntry),
	}
	t.shardCount.Store(1)
	return t
}

// SetShard configures deterministic hash sharding so the tracker only retains
// workload Pod state for Nodes owned by this shard.
func (t *NodeVictimTracker) SetShard(shard ShardConfig) {
	if shard.Count <= 0 {
		shard = ShardConfig{ID: 0, Count: 1}
	}
	t.shardID.Store(int64(shard.ID))
	t.shardCount.Store(int64(shard.Count))
}

func (t *NodeVictimTracker) ownsNode(nodeName string) bool {
	if nodeName == "" {
		return false
	}
	count := int(t.shardCount.Load())
	if count <= 1 {
		return true
	}
	return int(fnv32a(nodeName)%uint32(count)) == int(t.shardID.Load())
}

// NodeDeleteHandler returns a ResourceEventHandler suitable for attaching to
// the Node informer so deleted Nodes immediately release all cached victim state.
func (t *NodeVictimTracker) NodeDeleteHandler() toolscache.ResourceEventHandler {
	return toolscache.ResourceEventHandlerFuncs{
		DeleteFunc: func(obj any) {
			if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
				obj = tomb.Obj
			}
			if node, ok := obj.(*corev1.Node); ok && node != nil {
				t.DeleteNode(node.Name)
			}
		},
	}
}

// OnAdd implements toolscache.ResourceEventHandler.
func (t *NodeVictimTracker) OnAdd(obj any, _ bool) {
	if pod, ok := obj.(*corev1.Pod); ok {
		t.ObservePod(pod)
	}
}

// OnUpdate implements toolscache.ResourceEventHandler.
func (t *NodeVictimTracker) OnUpdate(_, newObj any) {
	if pod, ok := newObj.(*corev1.Pod); ok {
		t.ObservePod(pod)
	}
}

// OnDelete implements toolscache.ResourceEventHandler.
func (t *NodeVictimTracker) OnDelete(obj any) {
	if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = tomb.Obj
	}
	if pod, ok := obj.(*corev1.Pod); ok {
		t.DeletePod(pod)
	}
}

// ObservePod updates active workload membership and primary victim tracking for pod.
func (t *NodeVictimTracker) ObservePod(pod *corev1.Pod) {
	if pod == nil || pod.UID == "" {
		return
	}
	nodeName := pod.Spec.NodeName
	if nodeName != "" && !t.ownsNode(nodeName) {
		nodeName = ""
	}
	isDiagnostic := pod.Labels[ManagedByLabel] == ManagedByValue
	isDaemon := IsDaemonSetPod(pod) || IsStaticOrMirrorPod(pod)

	// Lock-free/RLock fast-path for steady-state non-terminal Pod status updates
	// where node assignment, resource units, and failover eligibility are unchanged.
	if nodeName != "" && pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
		if t.isUnchangedActivePod(pod, nodeName, isDiagnostic, isDaemon) {
			return
		}
	}

	ownerID := ""
	var units int64
	if !isDiagnostic && !isDaemon {
		units = PodTargetResourceUnits(pod, t.targetResources)
		if units > 0 {
			ownerID = DeriveFailoverID(pod, t.stableOwnerLabelKeys)
		}
	}

	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()

	if prevNode, existed := t.podToNode[pod.UID]; existed && prevNode != nodeName {
		t.removePodFromNodeLocked(prevNode, pod.UID, false, now)
	}
	if nodeName == "" {
		delete(t.podToNode, pod.UID)
		return
	}

	switch pod.Status.Phase {
	case corev1.PodSucceeded:
		t.removePodFromNodeLocked(nodeName, pod.UID, true, now)
		delete(t.podToNode, pod.UID)
	case corev1.PodFailed:
		if ownerID != "" {
			// Record failed owner if the pod transitioned straight to Failed before we saw it Running.
			t.ensureFailedOwnerLocked(nodeName, pod, ownerID, units, now)
		}
		t.removePodFromNodeLocked(nodeName, pod.UID, false, now)
		delete(t.podToNode, pod.UID)
		t.maybePruneExpiredVictimsLocked(now)
	default:
		t.podToNode[pod.UID] = nodeName
		if !isDiagnostic && !isDaemon {
			if t.activeWorkloadPods[nodeName] == nil {
				t.activeWorkloadPods[nodeName] = make(map[types.UID]struct{}, 4)
			}
			t.activeWorkloadPods[nodeName][pod.UID] = struct{}{}
		}
		if ownerID != "" && units > 0 {
			if t.activeTargetPods[nodeName] == nil {
				t.activeTargetPods[nodeName] = make(map[types.UID]trackedPodInfo, 4)
			}
			createdAt := pod.CreationTimestamp.Time
			if createdAt.IsZero() {
				createdAt = now
			}
			var prio int32
			hasPrio := false
			if pod.Spec.Priority != nil {
				prio = *pod.Spec.Priority
				hasPrio = true
			}
			t.activeTargetPods[nodeName][pod.UID] = trackedPodInfo{
				nodeName:    nodeName,
				ownerID:     ownerID,
				units:       units,
				priority:    prio,
				hasPriority: hasPrio,
				createdAt:   createdAt,
			}
			t.recomputeWinnerLocked(nodeName)
		} else {
			if pods := t.activeTargetPods[nodeName]; pods != nil {
				if _, wasTarget := pods[pod.UID]; wasTarget {
					delete(pods, pod.UID)
					if len(pods) == 0 {
						delete(t.activeTargetPods, nodeName)
						delete(t.lastVictimByNode, nodeName)
					} else {
						t.recomputeWinnerLocked(nodeName)
					}
				}
			}
		}
	}
}

func (t *NodeVictimTracker) isUnchangedActivePod(pod *corev1.Pod, nodeName string, isDiagnostic, isDaemon bool) bool {
	t.mu.RLock()
	prevNode, tracked := t.podToNode[pod.UID]
	if !tracked || prevNode != nodeName {
		t.mu.RUnlock()
		return false
	}
	if isDiagnostic || isDaemon {
		_, inWorkload := t.activeWorkloadPods[nodeName][pod.UID]
		_, inTarget := t.activeTargetPods[nodeName][pod.UID]
		t.mu.RUnlock()
		return !inWorkload && !inTarget
	}
	_, inWorkload := t.activeWorkloadPods[nodeName][pod.UID]
	prevInfo, inTarget := t.activeTargetPods[nodeName][pod.UID]
	t.mu.RUnlock()
	if !inWorkload {
		return false
	}
	units := PodTargetResourceUnits(pod, t.targetResources)
	if units <= 0 {
		return !inTarget
	}
	if !inTarget || prevInfo.units != units {
		return false
	}
	return DeriveFailoverID(pod, t.stableOwnerLabelKeys) == prevInfo.ownerID
}

// DeletePod removes pod from active maps; abnormal (non-Succeeded) departures retain the last winner
// for retentionWindow so failover still resolves the affected workload.
func (t *NodeVictimTracker) DeletePod(pod *corev1.Pod) {
	if pod == nil || pod.UID == "" {
		return
	}
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()

	nodeName := pod.Spec.NodeName
	if nodeName == "" {
		nodeName = t.podToNode[pod.UID]
	}
	delete(t.podToNode, pod.UID)
	if nodeName == "" {
		return
	}
	if !t.ownsNode(nodeName) {
		return
	}
	succeeded := pod.Status.Phase == corev1.PodSucceeded
	if !succeeded && pod.Labels[ManagedByLabel] != ManagedByValue && !IsDaemonSetPod(pod) {
		if units := PodTargetResourceUnits(pod, t.targetResources); units > 0 {
			if ownerID := DeriveFailoverID(pod, t.stableOwnerLabelKeys); ownerID != "" {
				t.ensureFailedOwnerLocked(nodeName, pod, ownerID, units, now)
			}
		}
	}
	t.removePodFromNodeLocked(nodeName, pod.UID, succeeded, now)
	t.maybePruneExpiredVictimsLocked(now)
}

func (t *NodeVictimTracker) maybePruneExpiredVictimsLocked(now time.Time) {
	if len(t.lastVictimByNode) < victimPruneMinEntries {
		return
	}
	if !t.lastPruneAt.IsZero() && now.Sub(t.lastPruneAt) < t.retentionWindow/2 {
		return
	}
	t.lastPruneAt = now
	for n, entry := range t.lastVictimByNode {
		if !entry.DepartedAt.IsZero() && now.Sub(entry.DepartedAt) > t.retentionWindow {
			delete(t.lastVictimByNode, n)
		}
	}
}

// DeleteNode clears all cached state for a deleted Node to prevent memory leaks.
func (t *NodeVictimTracker) DeleteNode(nodeName string) {
	if nodeName == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for uid := range t.activeTargetPods[nodeName] {
		delete(t.podToNode, uid)
	}
	for uid := range t.activeWorkloadPods[nodeName] {
		delete(t.podToNode, uid)
	}
	delete(t.activeTargetPods, nodeName)
	delete(t.activeWorkloadPods, nodeName)
	delete(t.lastVictimByNode, nodeName)
}

// VictimForNode returns the active primary workload ID on nodeName, or the most recent
// abnormally departed workload ID if it departed within retentionWindow of now.
func (t *NodeVictimTracker) VictimForNode(nodeName string, now time.Time) (string, bool) {
	entry, ok := t.VictimDetailForNode(nodeName, now)
	if !ok {
		return "", false
	}
	return entry.OwnerID, true
}

// VictimDetailForNode returns the active or recently departed NodeVictimEntry
// including its Pod priority metadata for priority-aware standby failover gating.
func (t *NodeVictimTracker) VictimDetailForNode(nodeName string, now time.Time) (NodeVictimEntry, bool) {
	if nodeName == "" {
		return NodeVictimEntry{}, false
	}
	if now.IsZero() {
		now = t.now()
	}
	t.mu.RLock()
	entry, ok := t.lastVictimByNode[nodeName]
	t.mu.RUnlock()
	if !ok || entry.OwnerID == "" {
		return NodeVictimEntry{}, false
	}
	if entry.DepartedAt.IsZero() {
		return entry, true
	}
	if now.Sub(entry.DepartedAt) <= t.retentionWindow {
		return entry, true
	}
	return NodeVictimEntry{}, false
}

// HasClaimedPod reports whether nodeName currently hosts at least one non-terminal
// target Pod belonging to ownerID.
func (t *NodeVictimTracker) HasClaimedPod(nodeName, ownerID string) bool {
	if nodeName == "" || ownerID == "" {
		return false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, info := range t.activeTargetPods[nodeName] {
		if info.ownerID == ownerID {
			return true
		}
	}
	return false
}

// HasActiveWorkloadPods reports whether nodeName currently hosts any non-terminal,
// non-DaemonSet, non-diagnostic Pod.
func (t *NodeVictimTracker) HasActiveWorkloadPods(nodeName string) bool {
	if nodeName == "" {
		return false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.activeWorkloadPods[nodeName]) > 0
}

func (t *NodeVictimTracker) ensureFailedOwnerLocked(nodeName string, pod *corev1.Pod, ownerID string, units int64, now time.Time) {
	if len(t.activeTargetPods[nodeName]) > 0 {
		return
	}
	createdAt := pod.CreationTimestamp.Time
	if createdAt.IsZero() {
		createdAt = now
	}
	if cur, exists := t.lastVictimByNode[nodeName]; exists && cur.OwnerID != "" {
		if cur.DepartedAt.IsZero() {
			return
		}
		if now.Sub(cur.DepartedAt) <= t.retentionWindow {
			// Deterministically prefer higher target resource units, tie-breaking by
			// earlier creation timestamp then lexicographical OwnerID (matching
			// PrimaryVictimEntryFromPods) so restart ingestion order is stable.
			if units < cur.TargetUnits {
				return
			}
			if units == cur.TargetUnits {
				if createdAt.After(cur.EarliestAt) || (createdAt.Equal(cur.EarliestAt) && ownerID >= cur.OwnerID) {
					return
				}
			}
		}
	}
	var prio int32
	hasPrio := false
	if pod.Spec.Priority != nil {
		prio = *pod.Spec.Priority
		hasPrio = true
	}
	t.lastVictimByNode[nodeName] = NodeVictimEntry{
		OwnerID:     ownerID,
		TargetUnits: units,
		Priority:    prio,
		HasPriority: hasPrio,
		EarliestAt:  createdAt,
		DepartedAt:  now,
	}
}

func (t *NodeVictimTracker) removePodFromNodeLocked(nodeName string, uid types.UID, succeeded bool, now time.Time) {
	if wk := t.activeWorkloadPods[nodeName]; wk != nil {
		delete(wk, uid)
		if len(wk) == 0 {
			delete(t.activeWorkloadPods, nodeName)
		}
	}

	pods := t.activeTargetPods[nodeName]
	if pods == nil {
		if succeeded {
			if cur, exists := t.lastVictimByNode[nodeName]; exists && cur.DepartedAt.IsZero() {
				delete(t.lastVictimByNode, nodeName)
			}
		}
		return
	}
	_, wasTarget := pods[uid]
	if !wasTarget {
		return
	}
	delete(pods, uid)
	if len(pods) > 0 {
		t.recomputeWinnerLocked(nodeName)
		return
	}
	delete(t.activeTargetPods, nodeName)

	if succeeded {
		delete(t.lastVictimByNode, nodeName)
		return
	}
	if cur, exists := t.lastVictimByNode[nodeName]; exists && cur.OwnerID != "" {
		if cur.DepartedAt.IsZero() {
			cur.DepartedAt = now
			t.lastVictimByNode[nodeName] = cur
		}
	}
}

func (t *NodeVictimTracker) recomputeWinnerLocked(nodeName string) {
	pods := t.activeTargetPods[nodeName]
	if len(pods) == 0 {
		return
	}
	type agg struct {
		units       int64
		priority    int32
		hasPriority bool
		earliest    time.Time
	}
	byOwner := make(map[string]agg, len(pods))
	for _, info := range pods {
		cur, exists := byOwner[info.ownerID]
		if !exists {
			byOwner[info.ownerID] = agg{
				units:       info.units,
				priority:    info.priority,
				hasPriority: info.hasPriority,
				earliest:    info.createdAt,
			}
			continue
		}
		cur.units += info.units
		if info.hasPriority && (!cur.hasPriority || info.priority > cur.priority) {
			cur.priority = info.priority
			cur.hasPriority = true
		}
		if info.createdAt.Before(cur.earliest) {
			cur.earliest = info.createdAt
		}
		byOwner[info.ownerID] = cur
	}

	var best NodeVictimEntry
	hasBest := false
	for ownerID, stats := range byOwner {
		if !hasBest ||
			stats.units > best.TargetUnits ||
			(stats.units == best.TargetUnits && stats.earliest.Before(best.EarliestAt)) ||
			(stats.units == best.TargetUnits && stats.earliest.Equal(best.EarliestAt) && ownerID < best.OwnerID) {
			best = NodeVictimEntry{
				OwnerID:     ownerID,
				TargetUnits: stats.units,
				Priority:    stats.priority,
				HasPriority: stats.hasPriority,
				EarliestAt:  stats.earliest,
			}
			hasBest = true
		}
	}
	if hasBest {
		t.lastVictimByNode[nodeName] = best
	}
}

func (t *NodeVictimTracker) now() time.Time {
	if t.nowFn != nil {
		return t.nowFn()
	}
	return time.Now()
}

// PrimaryVictimFromPods computes the deterministic primary failover ID from a slice of Pods
// (including Running, Pending-scheduled, and Failed Pods while excluding Succeeded/DaemonSet/diagnostic Pods).
func PrimaryVictimFromPods(pods []corev1.Pod, targetResources, stableOwnerLabelKeys []string) string {
	return PrimaryVictimEntryFromPods(pods, targetResources, stableOwnerLabelKeys).OwnerID
}

// PrimaryVictimEntryFromPods computes the full NodeVictimEntry (including Pod Priority)
// from a slice of Pods on a Node.
func PrimaryVictimEntryFromPods(pods []corev1.Pod, targetResources, stableOwnerLabelKeys []string) NodeVictimEntry {
	type agg struct {
		units       int64
		priority    int32
		hasPriority bool
		earliest    time.Time
	}
	byOwner := make(map[string]agg)
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodSucceeded ||
			p.Labels[ManagedByLabel] == ManagedByValue ||
			IsDaemonSetPod(p) ||
			IsStaticOrMirrorPod(p) {
			continue
		}
		units := PodTargetResourceUnits(p, targetResources)
		if units <= 0 {
			continue
		}
		ownerID := DeriveFailoverID(p, stableOwnerLabelKeys)
		if ownerID == "" {
			continue
		}
		created := p.CreationTimestamp.Time
		var prio int32
		hasPrio := false
		if p.Spec.Priority != nil {
			prio = *p.Spec.Priority
			hasPrio = true
		}
		cur, exists := byOwner[ownerID]
		if !exists {
			byOwner[ownerID] = agg{units: units, priority: prio, hasPriority: hasPrio, earliest: created}
			continue
		}
		cur.units += units
		if hasPrio && (!cur.hasPriority || prio > cur.priority) {
			cur.priority = prio
			cur.hasPriority = true
		}
		if !created.IsZero() && (cur.earliest.IsZero() || created.Before(cur.earliest)) {
			cur.earliest = created
		}
		byOwner[ownerID] = cur
	}
	var best NodeVictimEntry
	for id, st := range byOwner {
		if best.OwnerID == "" ||
			st.units > best.TargetUnits ||
			(st.units == best.TargetUnits && st.earliest.Before(best.EarliestAt)) ||
			(st.units == best.TargetUnits && st.earliest.Equal(best.EarliestAt) && id < best.OwnerID) {
			best = NodeVictimEntry{
				OwnerID:     id,
				TargetUnits: st.units,
				Priority:    st.priority,
				HasPriority: st.hasPriority,
				EarliestAt:  st.earliest,
			}
		}
	}
	return best
}
