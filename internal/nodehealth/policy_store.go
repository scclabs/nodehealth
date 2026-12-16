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
)

// PolicyStore maintains compiled NodeHealthPolicies sorted by priority and
// manages isolated per-policy PoolTrackers alongside the default CLI fallback.
type PolicyStore struct {
	mu                   sync.Mutex
	defaults             ResolvedPolicy
	defaultTracker       *PoolTracker
	security             PolicySecurityConfig
	shardID              atomic.Int64
	shardCount           atomic.Int64
	byName               map[string]*compiledPolicy
	snap                 atomic.Pointer[policySnapshot]
	snapSeq              atomic.Uint64
	statsVersion         atomic.Uint64
	policyVersion        atomic.Uint64
	indexedPolicyVersion atomic.Uint64
	nodeOwners           sync.Map // nodeName (string) -> ownerCacheEntry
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
		byName: make(map[string]*compiledPolicy),
	}
	s.shardCount.Store(1)
	s.publishSnapshotLocked()
	return s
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
	defer s.mu.Unlock()

	existing := s.byName[pol.Name]
	if existing != nil && pol.Generation > 0 && existing.generation == pol.Generation {
		return false, nil
	}

	compiled, needsReindex, err := s.compilePolicyLocked(pol, existing)
	if err != nil {
		return false, err
	}

	s.byName[pol.Name] = compiled
	s.publishSnapshotLocked()
	if needsReindex {
		s.policyVersion.Add(1)
	}
	s.statsVersion.Add(1)
	return needsReindex, nil
}

// DeletePolicy removes a NodeHealthPolicy by name and publishes a new immutable
// policy snapshot.
func (s *PolicyStore) DeletePolicy(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.byName[name]; !exists {
		return
	}
	delete(s.byName, name)
	if len(s.byName) == 0 {
		s.nodeOwners.Clear()
	}
	s.policyVersion.Add(1)
	s.publishSnapshotLocked()
	s.statsVersion.Add(1)
}

// ReindexNodes re-evaluates pool membership for the provided nodes against the
// current policy snapshot, performing exactly one mutex swap per policy tracker
// (O(P) locks total instead of O(N*P)) while preserving active reservations.
func (s *PolicyStore) ReindexNodes(nodes []corev1.Node) {
	ver := s.policyVersion.Load()
	snap := s.loadSnap()
	unhealthyKey := s.defaults.Budget.unhealthyKey()
	suspectedKey := s.defaults.Budget.suspectedKey()
	defaultSel := s.defaults.Budget.PoolSelector

	policyMaps := make([]map[string]uint8, len(snap.policies))
	defaultMap := make(map[string]uint8)
	seen := make(map[string]struct{}, len(nodes))

	for i := range nodes {
		node := &nodes[i]
		if !s.OwnsNode(node.Name) {
			continue
		}
		seen[node.Name] = struct{}{}
		bits := computeNodeBits(node, unhealthyKey, suspectedKey)
		lblHash := hashWatchedLabels(node.Labels, snap.watchedLabelKeys)

		ownerIdx := -1
		if len(snap.policies) > 0 {
			lbls := labels.Set(node.Labels)
			for pIdx, cp := range snap.policies {
				if cp.selector.Matches(lbls) {
					ownerIdx = pIdx
					break
				}
			}
		}

		if ownerIdx >= 0 {
			if policyMaps[ownerIdx] == nil {
				policyMaps[ownerIdx] = make(map[string]uint8)
			}
			policyMaps[ownerIdx][node.Name] = bits
			s.nodeOwners.Store(node.Name, ownerCacheEntry{
				policyName:  snap.policies[ownerIdx].name,
				snapVersion: snap.version,
				labelHash:   lblHash,
			})
			continue
		}

		matchesDefault := defaultSel == nil || defaultSel.Matches(labels.Set(node.Labels))
		if matchesDefault {
			defaultMap[node.Name] = bits
		}
		s.nodeOwners.Store(node.Name, ownerCacheEntry{
			matchesDefault: matchesDefault,
			snapVersion:    snap.version,
			labelHash:      lblHash,
		})
	}

	s.defaultTracker.ReplaceNodes(defaultMap)
	for pIdx, cp := range snap.policies {
		cp.tracker.ReplaceNodes(policyMaps[pIdx])
	}
	s.pruneStaleNodeOwners(seen)
	s.markIndexedVersion(ver)
	s.statsVersion.Add(1)
}

func (s *PolicyStore) pruneStaleNodeOwners(seen map[string]struct{}) {
	s.nodeOwners.Range(func(k, _ any) bool {
		if name, ok := k.(string); ok {
			if _, exists := seen[name]; !exists {
				s.nodeOwners.Delete(name)
			}
		}
		return true
	})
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
	snap := s.loadSnap()
	if len(snap.policies) == 0 {
		if s.defaultTracker.updateNodeChanged(node) {
			s.statsVersion.Add(1)
		}
		return
	}
	ownerVal, ok := s.nodeOwners.Load(node.Name)
	if !ok {
		s.UpdateNode(node)
		return
	}
	entry := ownerVal.(ownerCacheEntry)
	if entry.snapVersion != snap.version {
		s.UpdateNode(node)
		return
	}
	if entry.policyName == "" {
		if s.defaultTracker.updateNodeChanged(node) {
			s.statsVersion.Add(1)
		}
		return
	}
	cp, exists := snap.byName[entry.policyName]
	if !exists {
		s.UpdateNode(node)
		return
	}
	if cp.tracker.updateNodeChanged(node) {
		s.statsVersion.Add(1)
	}
}

// UpdateNode assigns node exclusively to its highest-priority matching policy
// PoolTracker, or to defaultTracker when no policy matches.
func (s *PolicyStore) UpdateNode(node *corev1.Node) {
	if node == nil || !s.OwnsNode(node.Name) {
		return
	}
	snap := s.loadSnap()
	lblHash := hashWatchedLabels(node.Labels, snap.watchedLabelKeys)
	if len(snap.policies) == 0 {
		if s.defaultTracker.updateNodeChanged(node) {
			s.statsVersion.Add(1)
		}
		matchesDefault := s.defaults.Budget.PoolSelector == nil || s.defaults.Budget.PoolSelector.Matches(labels.Set(node.Labels))
		s.nodeOwners.Store(node.Name, ownerCacheEntry{
			matchesDefault: matchesDefault,
			snapVersion:    snap.version,
			labelHash:      lblHash,
		})
		return
	}
	owner := matchPolicy(snap.policies, node)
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
	if prevVal, hasPrev := s.nodeOwners.Load(node.Name); hasPrev {
		prevEntry := prevVal.(ownerCacheEntry)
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
	s.nodeOwners.Store(node.Name, ownerCacheEntry{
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
	changed := s.defaultTracker.deleteNodeChanged(name)

	snap := s.loadSnap()
	if prevVal, ok := s.nodeOwners.LoadAndDelete(name); ok {
		prevEntry := prevVal.(ownerCacheEntry)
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
// belongs to a managed pool in lock-free O(1) via the versioned, label-hash-verified
// owner cache (falling back to O(P) matching only on cold cache or label/policy change).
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
		if cached, ok := s.nodeOwners.Load(node.Name); ok {
			entry := cached.(ownerCacheEntry)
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

	if owner := matchPolicy(snap.policies, node); owner != nil {
		return owner.resolved, true
	}
	matchesDefault := s.defaults.Budget.PoolSelector == nil || s.defaults.Budget.PoolSelector.Matches(labels.Set(node.Labels))
	return s.defaults, matchesDefault
}

// PolicyPoolStats returns the current pool node count, quarantined node count,
// and quarantine budget limit for a named NodeHealthPolicy in lock-free O(1).
func (s *PolicyStore) PolicyPoolStats(policyName string) (poolNodes, quarantined, budgetLimit int) {
	snap := s.loadSnap()
	cp, ok := snap.byName[policyName]
	if !ok {
		return 0, 0, 0
	}
	total, limit := cp.tracker.PoolCapacity()
	return total, cp.tracker.PoolQuarantinedCount(), limit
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
		unhealthy, suspected := s.defaultTracker.QuarantinedNodeCounts()
		return []metrics.PoolSnapshot{{
			Pool:        defaultPoolLabel,
			TotalNodes:  total,
			BudgetLimit: limit,
			Unhealthy:   unhealthy,
			Suspected:   suspected,
		}}
	}
	out := make([]metrics.PoolSnapshot, 0, len(snap.policies)+1)
	for _, cp := range snap.policies {
		total, limit := cp.tracker.PoolCapacity()
		unhealthy, suspected := cp.tracker.QuarantinedNodeCounts()
		out = append(out, metrics.PoolSnapshot{
			Pool:        cp.name,
			TotalNodes:  total,
			BudgetLimit: limit,
			Unhealthy:   unhealthy,
			Suspected:   suspected,
		})
	}
	if s.defaultTracker.PoolSize() > 0 {
		total, limit := s.defaultTracker.PoolCapacity()
		unhealthy, suspected := s.defaultTracker.QuarantinedNodeCounts()
		out = append(out, metrics.PoolSnapshot{
			Pool:        defaultPoolLabel,
			TotalNodes:  total,
			BudgetLimit: limit,
			Unhealthy:   unhealthy,
			Suspected:   suspected,
		})
	}
	return out
}

func matchPolicy(policies []*compiledPolicy, node *corev1.Node) *compiledPolicy {
	lbls := labels.Set(node.Labels)
	for _, cp := range policies {
		if cp.selector.Matches(lbls) {
			return cp
		}
	}
	return nil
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

	for _, cp := range s.byName {
		list = append(list, cp)
		if !collectSelectorKeys(cp.selector, keySet) {
			watchAll = true
		}
		for _, rule := range cp.resolved.UnhealthyConditions {
			condSet[rule.Type] = struct{}{}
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

	s.snap.Store(&policySnapshot{
		version:           s.snapSeq.Add(1),
		policies:          list,
		byName:            byNameCopy,
		watchedLabelKeys:  watchedKeys,
		watchAllLabels:    watchAll,
		watchedConditions: watchedConds,
	})
}
