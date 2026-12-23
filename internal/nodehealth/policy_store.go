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
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/log"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
)

var (
	_ toolscache.ResourceEventHandler = (*PolicyStore)(nil)
	_ metrics.NodeStatsProvider       = (*PolicyStore)(nil)
	_ metrics.PoolCapacityProvider    = (*PolicyStore)(nil)
	_ metrics.PoolBreakdownProvider   = (*PolicyStore)(nil)
	_ metrics.PolicyHealthProvider    = (*PolicyStore)(nil)
)

// PolicyStore maintains compiled NodeHealthPolicies sorted by priority and
// manages isolated per-policy PoolTrackers alongside the default CLI fallback.
type PolicyStore struct {
	mu                   sync.Mutex
	reindexMu            sync.RWMutex
	defaults             ResolvedPolicy
	defaultTracker       *PoolTracker
	security             PolicySecurityConfig
	shardID              atomic.Int64
	shardCount           atomic.Int64
	byName               map[string]*compiledPolicy
	invalidPolicies      map[string]struct{}
	invalidPolicyCount   atomic.Int64
	nodeStore            atomic.Pointer[toolscache.Store]
	snap                 atomic.Pointer[policySnapshot]
	snapSeq              atomic.Uint64
	statsVersion         atomic.Uint64
	policyVersion        atomic.Uint64
	indexedPolicyVersion atomic.Uint64
	ownerShards          [ownerCacheShards]ownerShard
}

// NewStaticPolicyStore constructs a PolicyStore with static CLI/test defaults
// and no dynamic NodeHealthPolicy CRs.
func NewStaticPolicyStore(defaults ResolvedPolicy) *PolicyStore {
	return NewPolicyStore(defaults, nil)
}

// NewPolicyStore constructs a PolicyStore backed by CLI defaults and defaultTracker.
func NewPolicyStore(defaults ResolvedPolicy, defaultTracker *PoolTracker) *PolicyStore {
	if defaultTracker == nil {
		defaultTracker = NewPoolTracker(
			defaults.Budget.PoolSelector,
			defaults.Budget.UnhealthyTaintKey,
			defaults.Budget.SuspectedTaintKey,
		)
	}
	defaultTracker.SetBudgetParams(defaults.Budget.MaxUnhealthyPercent, defaults.Budget.MinAllowed)
	defaultTracker.SetSuspectedBudgetParams(defaults.Budget.effectiveMaxSuspectedPercent(), defaults.Budget.MaxSuspectedMin)
	defaults.Budget.Tracker = defaultTracker
	defaults.PolicyName = ""
	s := &PolicyStore{
		defaults:       defaults,
		defaultTracker: defaultTracker,
		security: PolicySecurityConfig{
			AllowHostNetwork:    defaults.DefaultProfile.HostNetwork,
			AllowIPCLock:        defaults.DefaultProfile.AllowIPCLock,
			EnableDrain:         defaults.DrainEnabled,
			RequireRunAsNonRoot: defaults.DefaultProfile.RunAsNonRoot,
		},
		byName:          make(map[string]*compiledPolicy),
		invalidPolicies: make(map[string]struct{}),
	}
	for i := range s.ownerShards {
		s.ownerShards[i].m = make(map[string]ownerCacheEntry)
	}
	s.shardCount.Store(1)
	s.publishSnapshotLocked()
	return s
}

// SetNodeStore attaches the read-only Node informer store so policy reindexing
// iterates cached *corev1.Node pointers with zero DeepCopy allocations.
func (s *PolicyStore) SetNodeStore(store toolscache.Store) {
	if store == nil {
		s.nodeStore.Store(nil)
		return
	}
	s.nodeStore.Store(&store)
}

// InvalidPolicyCount implements metrics.PolicyHealthProvider in lock-free O(1).
func (s *PolicyStore) InvalidPolicyCount() int {
	return int(s.invalidPolicyCount.Load())
}

func (s *PolicyStore) ownerShardFor(name string) *ownerShard {
	return &s.ownerShards[fnv32a(name)&(ownerCacheShards-1)]
}

func (s *PolicyStore) getOwner(name string) (ownerCacheEntry, bool) {
	sh := s.ownerShardFor(name)
	sh.mu.RLock()
	entry, ok := sh.m[name]
	sh.mu.RUnlock()
	return entry, ok
}

func (s *PolicyStore) setOwner(name string, entry ownerCacheEntry) {
	sh := s.ownerShardFor(name)
	sh.mu.Lock()
	sh.m[name] = entry
	sh.mu.Unlock()
}

func (s *PolicyStore) loadAndDeleteOwner(name string) (ownerCacheEntry, bool) {
	sh := s.ownerShardFor(name)
	sh.mu.Lock()
	entry, ok := sh.m[name]
	if ok {
		delete(sh.m, name)
	}
	sh.mu.Unlock()
	return entry, ok
}

func (s *PolicyStore) replaceAllOwners(next [ownerCacheShards]map[string]ownerCacheEntry) {
	for i := range s.ownerShards {
		m := next[i]
		if m == nil {
			m = make(map[string]ownerCacheEntry)
		}
		sh := &s.ownerShards[i]
		sh.mu.Lock()
		sh.m = m
		sh.mu.Unlock()
	}
}

func (s *PolicyStore) hasCachedOwner(name string) bool {
	_, ok := s.getOwner(name)
	return ok
}

// SetShard configures deterministic hash sharding for node tracking.
func (s *PolicyStore) SetShard(shard ShardConfig) {
	if shard.Count <= 0 {
		shard = ShardConfig{ID: 0, Count: 1}
	}
	s.shardID.Store(int64(shard.ID))
	s.shardCount.Store(int64(shard.Count))
}

// OwnsNode reports whether nodeName belongs to this store's configured shard.
func (s *PolicyStore) OwnsNode(nodeName string) bool {
	count := int(s.shardCount.Load())
	if count <= 1 {
		return true
	}
	return int(fnv32a(nodeName)%uint32(count)) == int(s.shardID.Load())
}

// SetSecurityConfig configures global security ceilings enforced when compiling
// NodeHealthPolicy diagnostic profiles.
func (s *PolicyStore) SetSecurityConfig(cfg PolicySecurityConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg.AllowedImagePrefixes = slices.Clone(cfg.AllowedImagePrefixes)
	cfg.AllowedHostPathPrefixes = slices.Clone(cfg.AllowedHostPathPrefixes)
	s.security = cfg
}

func (s *PolicyStore) loadSnap() *policySnapshot {
	if snap := s.snap.Load(); snap != nil {
		return snap
	}
	return &policySnapshot{}
}

// RelevantLabelsEqual compares only the label keys referenced by active policy
// selectors, default poolSelector, and control-plane guards in O(K) zero-alloc.
// High-churn unrelated labels such as nvidia.com/gfd.timestamp are ignored.
func (s *PolicyStore) RelevantLabelsEqual(oldLabels, newLabels map[string]string) bool {
	snap := s.loadSnap()
	if snap.watchAllLabels {
		return maps.Equal(oldLabels, newLabels)
	}
	for _, k := range snap.watchedLabelKeys {
		ov, oOK := oldLabels[k]
		nv, nOK := newLabels[k]
		if oOK != nOK || ov != nv {
			return false
		}
	}
	return true
}

// RelevantConditionsEqual compares only NodeCondition statuses whose Type is
// monitored by at least one active policy or default unhealthyCondition rule.
func (s *PolicyStore) RelevantConditionsEqual(oldConds, newConds []corev1.NodeCondition) bool {
	snap := s.loadSnap()
	if len(snap.watchedConditions) == 0 {
		return true
	}
	// Fast path: 99.99% of steady-state kubelet heartbeats preserve condition
	// ordering and statuses; scan linearly with zero map lookups.
	if len(oldConds) == len(newConds) {
		same := true
		for i := range newConds {
			if oldConds[i].Type != newConds[i].Type || oldConds[i].Status != newConds[i].Status {
				same = false
				break
			}
		}
		if same {
			return true
		}
	}
	for _, ct := range snap.watchedConditions {
		if findConditionStatus(oldConds, ct) != findConditionStatus(newConds, ct) {
			return false
		}
	}
	return true
}

// RelevantAllocatableEqual compares only Allocatable extended resource quantities
// monitored by at least one active ExpectedAllocatable guard in O(K) zero-alloc.
func (s *PolicyStore) RelevantAllocatableEqual(oldAlloc, newAlloc corev1.ResourceList) bool {
	snap := s.loadSnap()
	if len(snap.watchedAllocatableKeys) == 0 {
		return true
	}
	for _, rk := range snap.watchedAllocatableKeys {
		ov, oOK := oldAlloc[rk]
		nv, nOK := newAlloc[rk]
		if oOK != nOK || ov.Cmp(nv) != 0 {
			return false
		}
	}
	return true
}

// CountDomainPoolNodes counts shard-owned Nodes in the attached informer store
// belonging to policyName (or default pool when policyName == "") that match
// labelKey=labelVal. Used for MaxDomainPercent calculation in O(N) only when
// correlated faults are actively arriving.
func (s *PolicyStore) CountDomainPoolNodes(policyName, labelKey, labelVal string) int {
	if labelKey == "" || labelVal == "" {
		return 0
	}
	storePtr := s.nodeStore.Load()
	if storePtr == nil || *storePtr == nil {
		return 0
	}
	snap := s.loadSnap()
	if policyName != "" {
		if _, ok := snap.byName[policyName]; !ok {
			return 0
		}
	}
	defaultSel := s.defaults.Budget.PoolSelector
	objs := (*storePtr).List()
	count := 0
	for _, obj := range objs {
		node, ok := obj.(*corev1.Node)
		if !ok || node == nil || !s.OwnsNode(node.Name) {
			continue
		}
		if node.Labels[labelKey] != labelVal {
			continue
		}
		owner, _ := matchPolicySnapshotWithIndex(snap, node.Labels)
		if policyName == "" {
			if owner != nil {
				continue
			}
			if defaultSel == nil || defaultSel.Matches(labels.Set(node.Labels)) {
				count++
			}
			continue
		}
		if owner != nil && owner.name == policyName {
			count++
		}
	}
	return count
}

func findConditionStatus(conds []corev1.NodeCondition, condType corev1.NodeConditionType) corev1.ConditionStatus {
	for i := range conds {
		if conds[i].Type == condType {
			return conds[i].Status
		}
	}
	return ""
}

// OnAdd implements toolscache.ResourceEventHandler for NodeHealthPolicy informers.
func (s *PolicyStore) OnAdd(obj any, _ bool) {
	if pol, ok := obj.(*nhv1alpha1.NodeHealthPolicy); ok {
		if err := s.UpsertPolicy(pol); err != nil {
			log.Log.Error(err, "Failed to compile NodeHealthPolicy on add", "policy", pol.Name)
		}
	}
}

// OnUpdate implements toolscache.ResourceEventHandler for NodeHealthPolicy informers.
func (s *PolicyStore) OnUpdate(_, newObj any) {
	if pol, ok := newObj.(*nhv1alpha1.NodeHealthPolicy); ok {
		if err := s.UpsertPolicy(pol); err != nil {
			log.Log.Error(err, "Failed to compile NodeHealthPolicy on update", "policy", pol.Name)
		}
	}
}

// OnDelete implements toolscache.ResourceEventHandler for NodeHealthPolicy informers.
func (s *PolicyStore) OnDelete(obj any) {
	if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = tomb.Obj
	}
	if pol, ok := obj.(*nhv1alpha1.NodeHealthPolicy); ok {
		s.DeletePolicy(pol.Name)
	}
}

// StatsVersion returns a monotonically increasing version incremented whenever
// pool membership, quarantine state, or compiled policies change.
func (s *PolicyStore) StatsVersion() uint64 {
	return s.statsVersion.Load()
}

// NeedsReindex reports whether policy membership or priority has changed since
// the last ReindexNodes call (including changes ingested via informer callbacks).
func (s *PolicyStore) NeedsReindex() bool {
	return s.indexedPolicyVersion.Load() < s.policyVersion.Load()
}

// NodeEventHandler returns a ResourceEventHandler adapter that routes Node
// informer events to UpdateNode and DeleteNode with O(K) lock-free heartbeat
// and GFD-timestamp noise pruning and O(1) taint-only owner routing.
func (s *PolicyStore) NodeEventHandler() toolscache.ResourceEventHandler {
	unhealthyKey := s.defaults.Budget.unhealthyKey()
	suspectedKey := s.defaults.Budget.suspectedKey()
	return toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if node, ok := obj.(*corev1.Node); ok && s.OwnsNode(node.Name) {
				s.UpdateNode(node)
			}
		},
		UpdateFunc: func(oldObj, newObj any) {
			newNode, ok := newObj.(*corev1.Node)
			if !ok || newNode == nil || !s.OwnsNode(newNode.Name) {
				return
			}
			oldNode, ok := oldObj.(*corev1.Node)
			if !ok || oldNode == nil {
				s.UpdateNode(newNode)
				return
			}
			taintsEqual := (len(oldNode.Spec.Taints) == 0 && len(newNode.Spec.Taints) == 0) ||
				(HasTaint(oldNode, unhealthyKey) == HasTaint(newNode, unhealthyKey) &&
					HasTaint(oldNode, suspectedKey) == HasTaint(newNode, suspectedKey))
			labelsEqual := s.RelevantLabelsEqual(oldNode.Labels, newNode.Labels)
			if taintsEqual && labelsEqual {
				return
			}
			if labelsEqual {
				s.updateNodeTaintsOnly(newNode)
				return
			}
			s.UpdateNode(newNode)
		},
		DeleteFunc: func(obj any) {
			if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
				obj = tomb.Obj
			}
			if node, ok := obj.(*corev1.Node); ok && s.OwnsNode(node.Name) {
				s.DeleteNode(node.Name)
			}
		},
	}
}

// UpsertPolicy compiles and stores a NodeHealthPolicy, re-sorting policies by
// descending priority (tie-breaking ascending by name).
func (s *PolicyStore) UpsertPolicy(pol *nhv1alpha1.NodeHealthPolicy) error {
	_, err := s.UpsertPolicyChanged(pol)
	return err
}

// UpsertPolicyChanged compiles and stores a NodeHealthPolicy and reports
// whether callers should reindex cluster Nodes.
func (s *PolicyStore) UpsertPolicyChanged(pol *nhv1alpha1.NodeHealthPolicy) (bool, error) {
	if pol == nil {
		return false, fmt.Errorf("policy is nil")
	}
	if pol.Generation > 0 {
		snap := s.loadSnap()
		if existing, ok := snap.byName[pol.Name]; ok && existing.generation == pol.Generation {
			return false, nil
		}
	}

	s.mu.Lock()

	existing := s.byName[pol.Name]
	if existing != nil && pol.Generation > 0 && existing.generation == pol.Generation {
		s.mu.Unlock()
		return false, nil
	}

	compiled, needsReindex, err := s.compilePolicyLocked(pol, existing)
	if err != nil {
		s.invalidPolicies[pol.Name] = struct{}{}
		s.invalidPolicyCount.Store(int64(len(s.invalidPolicies)))
		s.mu.Unlock()
		return false, err
	}

	if _, wasInvalid := s.invalidPolicies[pol.Name]; wasInvalid {
		delete(s.invalidPolicies, pol.Name)
		s.invalidPolicyCount.Store(int64(len(s.invalidPolicies)))
	}
	s.byName[pol.Name] = compiled
	s.publishSnapshotLocked()
	if needsReindex {
		s.policyVersion.Add(1)
	}
	s.statsVersion.Add(1)
	s.mu.Unlock()

	if needsReindex {
		s.ReindexFromStore()
	}
	return needsReindex, nil
}

// DeletePolicy removes a NodeHealthPolicy by name and publishes a new immutable
// policy snapshot.
func (s *PolicyStore) DeletePolicy(name string) {
	s.mu.Lock()

	if _, wasInvalid := s.invalidPolicies[name]; wasInvalid {
		delete(s.invalidPolicies, name)
		s.invalidPolicyCount.Store(int64(len(s.invalidPolicies)))
	}
	if _, exists := s.byName[name]; !exists {
		s.mu.Unlock()
		return
	}
	delete(s.byName, name)
	s.publishSnapshotLocked()
	s.policyVersion.Add(1)
	s.statsVersion.Add(1)
	s.mu.Unlock()

	s.ReindexFromStore()
}

// ReindexFromStore re-evaluates pool membership directly from the attached
// Node informer store with zero Node.DeepCopy allocations, serialized against
// concurrent Node informer events via reindexMu. Returns false when no store
// is attached (allowing callers to fall back to List + ReindexNodes).
func (s *PolicyStore) ReindexFromStore() bool {
	storePtr := s.nodeStore.Load()
	if storePtr == nil || *storePtr == nil {
		return false
	}
	store := *storePtr
	s.reindexMu.Lock()
	defer s.reindexMu.Unlock()

	objs := store.List()
	s.reindexLocked(len(objs), func(yield func(*corev1.Node)) {
		for _, obj := range objs {
			if node, ok := obj.(*corev1.Node); ok && node != nil {
				yield(node)
			}
		}
	})
	return true
}

// ReindexNodes re-evaluates pool membership for the provided nodes against the
// current policy snapshot, performing exactly one mutex swap per policy tracker
// (O(P) locks total instead of O(N*P)) while preserving active reservations and
// serializing against concurrent UpdateNode/DeleteNode calls.
func (s *PolicyStore) ReindexNodes(nodes []corev1.Node) {
	s.reindexMu.Lock()
	defer s.reindexMu.Unlock()

	s.reindexLocked(len(nodes), func(yield func(*corev1.Node)) {
		for i := range nodes {
			yield(&nodes[i])
		}
	})
}

func (s *PolicyStore) reindexLocked(hint int, iter func(yield func(*corev1.Node))) {
	ver := s.policyVersion.Load()
	snap := s.loadSnap()
	unhealthyKey := s.defaults.Budget.unhealthyKey()
	suspectedKey := s.defaults.Budget.suspectedKey()
	defaultSel := s.defaults.Budget.PoolSelector

	policyMaps := make([]map[string]uint8, len(snap.policies))
	defaultMap := make(map[string]uint8)
	var nextOwners [ownerCacheShards]map[string]ownerCacheEntry
	perShardCap := max(hint/ownerCacheShards, 8)
	for i := range nextOwners {
		nextOwners[i] = make(map[string]ownerCacheEntry, perShardCap)
	}

	hasPolicies := len(snap.policies) > 0
	iter(func(node *corev1.Node) {
		if !s.OwnsNode(node.Name) {
			return
		}
		bits := computeNodeBits(node, unhealthyKey, suspectedKey)
		lblHash := hashWatchedLabels(node.Labels, snap.watchedLabelKeys)
		shardIdx := fnv32a(node.Name) & (ownerCacheShards - 1)

		if hasPolicies {
			if owner, ownerIdx := matchPolicySnapshotWithIndex(snap, node.Labels); owner != nil {
				if policyMaps[ownerIdx] == nil {
					policyMaps[ownerIdx] = make(map[string]uint8)
				}
				policyMaps[ownerIdx][node.Name] = bits
				nextOwners[shardIdx][node.Name] = ownerCacheEntry{
					policyName:  owner.name,
					snapVersion: snap.version,
					labelHash:   lblHash,
				}
				return
			}
		}

		matchesDefault := defaultSel == nil || defaultSel.Matches(labels.Set(node.Labels))
		if matchesDefault {
			defaultMap[node.Name] = bits
		}
		nextOwners[shardIdx][node.Name] = ownerCacheEntry{
			matchesDefault: matchesDefault,
			snapVersion:    snap.version,
			labelHash:      lblHash,
		}
	})

	s.defaultTracker.ReplaceNodes(defaultMap)
	for pIdx, cp := range snap.policies {
		cp.tracker.ReplaceNodes(policyMaps[pIdx])
	}
	s.replaceAllOwners(nextOwners)
	s.markIndexedVersion(ver)
	s.statsVersion.Add(1)
}

func (s *PolicyStore) markIndexedVersion(ver uint64) {
	for {
		cur := s.indexedPolicyVersion.Load()
		if cur >= ver {
			return
		}
		if s.indexedPolicyVersion.CompareAndSwap(cur, ver) {
			return
		}
	}
}

func (s *PolicyStore) updateNodeTaintsOnly(node *corev1.Node) {
	s.reindexMu.RLock()
	snap := s.loadSnap()
	if len(snap.policies) == 0 {
		changed := s.defaultTracker.updateNodeChanged(node)
		s.reindexMu.RUnlock()
		if changed {
			s.statsVersion.Add(1)
		}
		return
	}
	entry, ok := s.getOwner(node.Name)
	if !ok || entry.snapVersion != snap.version {
		s.reindexMu.RUnlock()
		s.UpdateNode(node)
		return
	}
	if entry.policyName == "" {
		changed := s.defaultTracker.updateNodeChanged(node)
		s.reindexMu.RUnlock()
		if changed {
			s.statsVersion.Add(1)
		}
		return
	}
	cp, exists := snap.byName[entry.policyName]
	if !exists {
		s.reindexMu.RUnlock()
		s.UpdateNode(node)
		return
	}
	changed := cp.tracker.updateNodeChanged(node)
	s.reindexMu.RUnlock()
	if changed {
		s.statsVersion.Add(1)
	}
}

// UpdateNode assigns node exclusively to its highest-priority matching policy
// PoolTracker, or to defaultTracker when no policy matches.
func (s *PolicyStore) UpdateNode(node *corev1.Node) {
	if node == nil || !s.OwnsNode(node.Name) {
		return
	}
	s.reindexMu.RLock()
	defer s.reindexMu.RUnlock()

	snap := s.loadSnap()
	lblHash := hashWatchedLabels(node.Labels, snap.watchedLabelKeys)
	if len(snap.policies) == 0 {
		if s.defaultTracker.updateNodeChanged(node) {
			s.statsVersion.Add(1)
		}
		matchesDefault := s.defaults.Budget.PoolSelector == nil || s.defaults.Budget.PoolSelector.Matches(labels.Set(node.Labels))
		s.setOwner(node.Name, ownerCacheEntry{
			matchesDefault: matchesDefault,
			snapVersion:    snap.version,
			labelHash:      lblHash,
		})
		return
	}
	owner, _ := matchPolicySnapshotWithIndex(snap, node.Labels)
	newOwnerName := ""
	matchesDefault := false
	changed := false
	if owner != nil {
		newOwnerName = owner.name
		if s.defaultTracker.deleteNodeChanged(node.Name) {
			changed = true
		}
	} else {
		matchesDefault = s.defaults.Budget.PoolSelector == nil || s.defaults.Budget.PoolSelector.Matches(labels.Set(node.Labels))
		if s.defaultTracker.updateNodeChanged(node) {
			changed = true
		}
	}
	if prevEntry, hasPrev := s.getOwner(node.Name); hasPrev {
		if prevEntry.policyName != newOwnerName && prevEntry.policyName != "" {
			if prevCP, ok := snap.byName[prevEntry.policyName]; ok {
				if prevCP.tracker.deleteNodeChanged(node.Name) {
					changed = true
				}
			}
		}
		if owner != nil {
			if owner.tracker.updateNodeChanged(node) {
				changed = true
			}
		}
	} else {
		for _, cp := range snap.policies {
			if cp == owner {
				if cp.tracker.updateNodeChanged(node) {
					changed = true
				}
			} else if cp.tracker.deleteNodeChanged(node.Name) {
				changed = true
			}
		}
	}
	s.setOwner(node.Name, ownerCacheEntry{
		policyName:     newOwnerName,
		matchesDefault: matchesDefault,
		snapVersion:    snap.version,
		labelHash:      lblHash,
	})
	if changed {
		s.statsVersion.Add(1)
	}
}

// DeleteNode removes a deleted node from defaultTracker and all policy PoolTrackers.
func (s *PolicyStore) DeleteNode(name string) {
	s.reindexMu.RLock()
	defer s.reindexMu.RUnlock()

	changed := s.defaultTracker.deleteNodeChanged(name)

	snap := s.loadSnap()
	if prevEntry, ok := s.loadAndDeleteOwner(name); ok {
		if prevEntry.policyName != "" {
			if cp, exists := snap.byName[prevEntry.policyName]; exists {
				if cp.tracker.deleteNodeChanged(name) {
					changed = true
				}
			}
		}
	} else {
		for _, cp := range snap.policies {
			if cp.tracker.deleteNodeChanged(name) {
				changed = true
			}
		}
	}
	if changed {
		s.statsVersion.Add(1)
	}
}

// ResolveForNode returns the effective ResolvedPolicy for node and whether node
// belongs to a managed pool in O(1) via the versioned, label-hash-verified
// sharded owner cache (falling back to O(1) equality-indexed policy matching on cold cache).
func (s *PolicyStore) ResolveForNode(node *corev1.Node) (ResolvedPolicy, bool) {
	if node == nil {
		return ResolvedPolicy{}, false
	}

	snap := s.loadSnap()
	if len(snap.policies) == 0 {
		matchesDefault := s.defaults.Budget.PoolSelector == nil || s.defaults.Budget.PoolSelector.Matches(labels.Set(node.Labels))
		return s.defaults, matchesDefault
	}

	if !snap.watchAllLabels && node.Name != "" {
		lblHash := hashWatchedLabels(node.Labels, snap.watchedLabelKeys)
		if entry, ok := s.getOwner(node.Name); ok {
			if entry.snapVersion == snap.version && entry.labelHash == lblHash {
				if entry.policyName != "" {
					if cp, exists := snap.byName[entry.policyName]; exists {
						return cp.resolved, true
					}
				} else {
					return s.defaults, entry.matchesDefault
				}
			}
		}
	}

	if owner, _ := matchPolicySnapshotWithIndex(snap, node.Labels); owner != nil {
		return owner.resolved, true
	}
	matchesDefault := s.defaults.Budget.PoolSelector == nil || s.defaults.Budget.PoolSelector.Matches(labels.Set(node.Labels))
	return s.defaults, matchesDefault
}

// PoolDetailedStats reports point-in-time node counts and budget limits for a
// single managed pool.
type PoolDetailedStats struct {
	PoolNodes            int
	Quarantined          int
	Unhealthy            int
	Suspected            int
	BudgetLimit          int
	SuspectedBudgetLimit int
	SuspectedCapped      bool
}

// PolicyPoolStats returns the current pool node count, quarantined node count,
// and quarantine budget limit for a named NodeHealthPolicy in lock-free O(1).
func (s *PolicyStore) PolicyPoolStats(policyName string) (poolNodes, quarantined, budgetLimit int) {
	stats := s.PolicyPoolDetailedStats(policyName)
	return stats.PoolNodes, stats.Quarantined, stats.BudgetLimit
}

// PolicyPoolDetailedStats returns the full pool node, taint breakdown, and
// total/suspected budget limits for a named NodeHealthPolicy in lock-free O(1).
func (s *PolicyStore) PolicyPoolDetailedStats(policyName string) PoolDetailedStats {
	snap := s.loadSnap()
	cp, ok := snap.byName[policyName]
	if !ok {
		return PoolDetailedStats{}
	}
	total, limit := cp.tracker.PoolCapacity()
	suspectedLimit, capped := cp.tracker.SuspectedBudgetCapacity()
	unhealthy, suspected := cp.tracker.QuarantinedNodeCounts()
	return PoolDetailedStats{
		PoolNodes:            total,
		Quarantined:          cp.tracker.PoolQuarantinedCount(),
		Unhealthy:            unhealthy,
		Suspected:            suspected,
		BudgetLimit:          limit,
		SuspectedBudgetLimit: suspectedLimit,
		SuspectedCapped:      capped,
	}
}

// HasPolicy reports whether a compiled NodeHealthPolicy with name is loaded.
func (s *PolicyStore) HasPolicy(name string) bool {
	_, ok := s.loadSnap().byName[name]
	return ok
}

// OwnedNodeNames returns the names of nodes currently assigned to policyName
// in O(|pool|) using its PoolTracker (plus pre-reindex membership captured when
// a policy selector changes) without scanning all 64 owner cache shards.
func (s *PolicyStore) OwnedNodeNames(policyName string) []string {
	cp, ok := s.loadSnap().byName[policyName]
	if !ok {
		return nil
	}
	cur := cp.tracker.NodeNames()
	prevPtr := cp.prevNodes.Load()
	if prevPtr == nil || len(*prevPtr) == 0 {
		return cur
	}
	prev := *prevPtr
	seen := make(map[string]struct{}, len(cur)+len(prev))
	for _, name := range cur {
		seen[name] = struct{}{}
	}
	for _, name := range prev {
		seen[name] = struct{}{}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	return names
}

// ClearPrevNodes drops the temporary pre-reindex node snapshot retained for
// selector-narrowing requeue fan-out once requeue handling completes.
func (s *PolicyStore) ClearPrevNodes(policyName string) {
	if cp, ok := s.loadSnap().byName[policyName]; ok {
		cp.prevNodes.Store(nil)
	}
}

// AllTrackedNodeNames returns the union of every tracker's node names and the
// owner cache, used as a fallback when no Node informer store is attached.
func (s *PolicyStore) AllTrackedNodeNames() []string {
	seen := make(map[string]struct{})
	add := func(names []string) {
		for _, name := range names {
			seen[name] = struct{}{}
		}
	}
	add(s.defaultTracker.NodeNames())
	for _, cp := range s.loadSnap().policies {
		add(cp.tracker.NodeNames())
	}
	for i := range s.ownerShards {
		sh := &s.ownerShards[i]
		sh.mu.RLock()
		for name := range sh.m {
			seen[name] = struct{}{}
		}
		sh.mu.RUnlock()
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	return names
}

// NodeStoreMatchingNames returns names of shard-owned Nodes in the attached
// informer store whose labels match sel. It performs no API calls and returns
// false when no Node store is attached.
func (s *PolicyStore) NodeStoreMatchingNames(sel labels.Selector) ([]string, bool) {
	storePtr := s.nodeStore.Load()
	if storePtr == nil || *storePtr == nil {
		return nil, false
	}
	if sel == nil {
		sel = labels.Everything()
	}
	objs := (*storePtr).List()
	names := make([]string, 0, min(len(objs), 64))
	for _, obj := range objs {
		node, ok := obj.(*corev1.Node)
		if !ok || node == nil || !s.OwnsNode(node.Name) {
			continue
		}
		if sel.Matches(labels.Set(node.Labels)) {
			names = append(names, node.Name)
		}
	}
	return names, true
}

// PolicyCount returns the number of compiled NodeHealthPolicies currently loaded
// in lock-free O(1).
func (s *PolicyStore) PolicyCount() int {
	return len(s.loadSnap().policies)
}

// QuarantinedNodeCounts implements metrics.NodeStatsProvider in lock-free O(P),
// matching PoolCapacity's active-pool scope across policies and any non-empty
// fallback default pool.
func (s *PolicyStore) QuarantinedNodeCounts() (unhealthy, suspected int) {
	snap := s.loadSnap()
	if len(snap.policies) == 0 {
		return s.defaultTracker.QuarantinedNodeCounts()
	}
	for _, cp := range snap.policies {
		u, susp := cp.tracker.QuarantinedNodeCounts()
		unhealthy += u
		suspected += susp
	}
	if s.defaultTracker.PoolSize() > 0 {
		u, susp := s.defaultTracker.QuarantinedNodeCounts()
		unhealthy += u
		suspected += susp
	}
	return unhealthy, suspected
}

// PoolCapacity implements metrics.PoolCapacityProvider in lock-free O(P).
func (s *PolicyStore) PoolCapacity() (totalNodes, budgetLimit int) {
	snap := s.loadSnap()
	if len(snap.policies) == 0 {
		return s.defaultTracker.PoolCapacity()
	}
	for _, cp := range snap.policies {
		n, limit := cp.tracker.PoolCapacity()
		totalNodes += n
		budgetLimit += limit
	}
	if s.defaultTracker.PoolSize() > 0 {
		n, limit := s.defaultTracker.PoolCapacity()
		totalNodes += n
		budgetLimit += limit
	}
	return totalNodes, budgetLimit
}

// PoolSnapshots implements metrics.PoolBreakdownProvider in lock-free O(P),
// exposing per-pool size, quarantined node counts, and budget limits.
func (s *PolicyStore) PoolSnapshots() []metrics.PoolSnapshot {
	snap := s.loadSnap()
	if len(snap.policies) == 0 {
		total, limit := s.defaultTracker.PoolCapacity()
		suspectedLimit, _ := s.defaultTracker.SuspectedBudgetCapacity()
		unhealthy, suspected := s.defaultTracker.QuarantinedNodeCounts()
		return []metrics.PoolSnapshot{{
			Pool:                 defaultPoolLabel,
			TotalNodes:           total,
			BudgetLimit:          limit,
			SuspectedBudgetLimit: suspectedLimit,
			Unhealthy:            unhealthy,
			Suspected:            suspected,
		}}
	}
	out := make([]metrics.PoolSnapshot, 0, len(snap.policies)+1)
	hasDefaultNamedPolicy := false
	for _, cp := range snap.policies {
		if cp.name == defaultPoolLabel {
			hasDefaultNamedPolicy = true
		}
		total, limit := cp.tracker.PoolCapacity()
		suspectedLimit, _ := cp.tracker.SuspectedBudgetCapacity()
		unhealthy, suspected := cp.tracker.QuarantinedNodeCounts()
		out = append(out, metrics.PoolSnapshot{
			Pool:                 cp.name,
			TotalNodes:           total,
			BudgetLimit:          limit,
			SuspectedBudgetLimit: suspectedLimit,
			Unhealthy:            unhealthy,
			Suspected:            suspected,
		})
	}
	if s.defaultTracker.PoolSize() > 0 {
		total, limit := s.defaultTracker.PoolCapacity()
		suspectedLimit, _ := s.defaultTracker.SuspectedBudgetCapacity()
		unhealthy, suspected := s.defaultTracker.QuarantinedNodeCounts()
		fallbackLabel := defaultPoolLabel
		if hasDefaultNamedPolicy {
			fallbackLabel = "_default"
		}
		out = append(out, metrics.PoolSnapshot{
			Pool:                 fallbackLabel,
			TotalNodes:           total,
			BudgetLimit:          limit,
			SuspectedBudgetLimit: suspectedLimit,
			Unhealthy:            unhealthy,
			Suspected:            suspected,
		})
	}
	return out
}

func matchPolicySnapshotWithIndex(snap *policySnapshot, nodeLabels map[string]string) (*compiledPolicy, int) {
	var best *compiledPolicy
	bestIdx := len(snap.policies)

	for i := range snap.eqBuckets {
		b := &snap.eqBuckets[i]
		val, ok := nodeLabels[b.key]
		if !ok {
			continue
		}
		for _, cand := range b.byVal[val] {
			if cand.index >= bestIdx {
				break
			}
			if cand.singleEq || cand.cp.selector.Matches(labels.Set(nodeLabels)) {
				best = cand.cp
				bestIdx = cand.index
				break
			}
		}
	}

	for _, cand := range snap.fallbackPolicies {
		if cand.index >= bestIdx {
			break
		}
		if cand.cp.selector.Matches(labels.Set(nodeLabels)) {
			best = cand.cp
			bestIdx = cand.index
			break
		}
	}

	return best, bestIdx
}

func buildPolicySelectorIndex(list []*compiledPolicy) ([]eqIndexBucket, []indexedPolicy) {
	if len(list) == 0 {
		return nil, nil
	}
	keyFreq := make(map[string]int, len(list))
	type eqChoice struct {
		key      string
		val      string
		singleEq bool
	}
	choices := make([][]eqChoice, len(list))
	for i, cp := range list {
		reqs, selectable := cp.selector.Requirements()
		if !selectable || len(reqs) == 0 {
			continue
		}
		for _, req := range reqs {
			op := req.Operator()
			if op != selection.Equals && op != selection.DoubleEquals {
				continue
			}
			vals := req.Values().UnsortedList()
			if len(vals) != 1 {
				continue
			}
			k := req.Key()
			keyFreq[k]++
			choices[i] = append(choices[i], eqChoice{
				key:      k,
				val:      vals[0],
				singleEq: len(reqs) == 1,
			})
		}
	}

	bucketMap := make(map[string]map[string][]indexedPolicy)
	var fallback []indexedPolicy
	for i, cp := range list {
		cands := choices[i]
		if len(cands) == 0 {
			fallback = append(fallback, indexedPolicy{cp: cp, index: i})
			continue
		}
		chosen := cands[0]
		for _, c := range cands[1:] {
			if keyFreq[c.key] > keyFreq[chosen.key] || (keyFreq[c.key] == keyFreq[chosen.key] && c.key < chosen.key) {
				chosen = c
			}
		}
		byVal := bucketMap[chosen.key]
		if byVal == nil {
			byVal = make(map[string][]indexedPolicy)
			bucketMap[chosen.key] = byVal
		}
		byVal[chosen.val] = append(byVal[chosen.val], indexedPolicy{
			cp:       cp,
			index:    i,
			singleEq: chosen.singleEq,
		})
	}

	if len(bucketMap) == 0 {
		return nil, fallback
	}
	buckets := make([]eqIndexBucket, 0, len(bucketMap))
	for k, byVal := range bucketMap {
		buckets = append(buckets, eqIndexBucket{key: k, byVal: byVal})
	}
	slices.SortFunc(buckets, func(a, b eqIndexBucket) int {
		if fa, fb := keyFreq[a.key], keyFreq[b.key]; fa != fb {
			if fa > fb {
				return -1
			}
			return 1
		}
		return strings.Compare(a.key, b.key)
	})
	return buckets, fallback
}

func collectSelectorKeys(sel labels.Selector, dst map[string]struct{}) bool {
	if sel == nil || sel.Empty() {
		return true
	}
	reqs, selectable := sel.Requirements()
	if !selectable {
		return false
	}
	for _, req := range reqs {
		dst[req.Key()] = struct{}{}
	}
	return true
}

func (s *PolicyStore) publishSnapshotLocked() {
	list := make([]*compiledPolicy, 0, len(s.byName))
	byNameCopy := make(map[string]*compiledPolicy, len(s.byName))
	maps.Copy(byNameCopy, s.byName)

	keySet := map[string]struct{}{
		controlPlaneRoleLabel: {},
		legacyMasterRoleLabel: {},
	}
	watchAll := !collectSelectorKeys(s.defaults.Budget.PoolSelector, keySet)

	condSet := make(map[corev1.NodeConditionType]struct{}, len(s.defaults.UnhealthyConditions))
	for _, rule := range s.defaults.UnhealthyConditions {
		condSet[rule.Type] = struct{}{}
	}
	allocSet := make(map[corev1.ResourceName]struct{})
	for _, k := range s.defaults.DomainCorrelation.TopologyLabels {
		keySet[k] = struct{}{}
	}
	if s.defaults.ExpectedAllocatable.Enabled() {
		condSet[corev1.NodeReady] = struct{}{}
		for rk := range s.defaults.ExpectedAllocatable.Resources {
			allocSet[rk] = struct{}{}
		}
	}

	for _, cp := range s.byName {
		list = append(list, cp)
		if !collectSelectorKeys(cp.selector, keySet) {
			watchAll = true
		}
		for _, k := range cp.resolved.DomainCorrelation.TopologyLabels {
			keySet[k] = struct{}{}
		}
		for _, rule := range cp.resolved.UnhealthyConditions {
			condSet[rule.Type] = struct{}{}
		}
		if cp.resolved.ExpectedAllocatable.Enabled() {
			condSet[corev1.NodeReady] = struct{}{}
			for rk := range cp.resolved.ExpectedAllocatable.Resources {
				allocSet[rk] = struct{}{}
			}
		}
	}
	slices.SortFunc(list, func(a, b *compiledPolicy) int {
		if a.priority != b.priority {
			if a.priority > b.priority {
				return -1
			}
			return 1
		}
		return strings.Compare(a.name, b.name)
	})

	watchedKeys := make([]string, 0, len(keySet))
	for k := range keySet {
		watchedKeys = append(watchedKeys, k)
	}
	slices.Sort(watchedKeys)

	watchedConds := make([]corev1.NodeConditionType, 0, len(condSet))
	for ct := range condSet {
		watchedConds = append(watchedConds, ct)
	}
	slices.Sort(watchedConds)

	watchedAlloc := make([]corev1.ResourceName, 0, len(allocSet))
	for rk := range allocSet {
		watchedAlloc = append(watchedAlloc, rk)
	}
	slices.Sort(watchedAlloc)

	eqBuckets, fallbackPolicies := buildPolicySelectorIndex(list)

	s.snap.Store(&policySnapshot{
		version:                s.snapSeq.Add(1),
		policies:               list,
		byName:                 byNameCopy,
		eqBuckets:              eqBuckets,
		fallbackPolicies:       fallbackPolicies,
		watchedLabelKeys:       watchedKeys,
		watchAllLabels:         watchAll,
		watchedConditions:      watchedConds,
		watchedAllocatableKeys: watchedAlloc,
	})
}
