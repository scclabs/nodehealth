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
	byName               map[string]*compiledPolicy
	snap                 atomic.Pointer[policySnapshot]
	statsVersion         atomic.Uint64
	policyVersion        atomic.Uint64
	indexedPolicyVersion atomic.Uint64
	nodeOwners           sync.Map // nodeName (string) -> policyName (string)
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
	s.snap.Store(&policySnapshot{byName: make(map[string]*compiledPolicy)})
	return s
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
// informer events to UpdateNode and DeleteNode with O(1) lock-free heartbeat
// pruning and O(1) taint-only owner routing.
func (s *PolicyStore) NodeEventHandler() toolscache.ResourceEventHandler {
	unhealthyKey := s.defaults.Budget.unhealthyKey()
	suspectedKey := s.defaults.Budget.suspectedKey()
	return toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if node, ok := obj.(*corev1.Node); ok {
				s.UpdateNode(node)
			}
		},
		UpdateFunc: func(oldObj, newObj any) {
			newNode, ok := newObj.(*corev1.Node)
			if !ok || newNode == nil {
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
			labelsEqual := maps.Equal(oldNode.Labels, newNode.Labels)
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
			if node, ok := obj.(*corev1.Node); ok {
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
// whether callers should reindex cluster Nodes (when a new policy is added or
// an existing policy's selector or priority changed).
// When pol.Generation > 0 matches the already-compiled generation, it skips
// recompilation in lock-free O(1).
// When only non-selector fields change, the existing PoolTracker (including
// active optimistic reservations) is preserved.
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
// current policy snapshot, assigning each node exclusively to its highest-priority
// matching policy pool or the fallback default pool when unmatched.
func (s *PolicyStore) ReindexNodes(nodes []corev1.Node) {
	ver := s.policyVersion.Load()
	snap := s.loadSnap()
	seen := make(map[string]struct{}, len(nodes))
	if len(snap.policies) == 0 {
		for i := range nodes {
			node := &nodes[i]
			seen[node.Name] = struct{}{}
			s.defaultTracker.UpdateNode(node)
		}
		s.pruneStaleNodeOwners(seen)
		s.markIndexedVersion(ver)
		s.statsVersion.Add(1)
		return
	}
	for i := range nodes {
		node := &nodes[i]
		seen[node.Name] = struct{}{}
		owner := matchPolicy(snap.policies, node)
		ownerName := ""
		if owner != nil {
			ownerName = owner.name
			s.defaultTracker.DeleteNode(node.Name)
		} else {
			s.defaultTracker.UpdateNode(node)
		}
		s.nodeOwners.Store(node.Name, ownerName)
		for _, cp := range snap.policies {
			if cp == owner {
				cp.tracker.UpdateNode(node)
			} else {
				cp.tracker.DeleteNode(node.Name)
			}
		}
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
	ownerName := ownerVal.(string)
	if ownerName == "" {
		if s.defaultTracker.updateNodeChanged(node) {
			s.statsVersion.Add(1)
		}
		return
	}
	cp, exists := snap.byName[ownerName]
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
	if node == nil {
		return
	}
	snap := s.loadSnap()
	if len(snap.policies) == 0 {
		if s.defaultTracker.updateNodeChanged(node) {
			s.statsVersion.Add(1)
		}
		return
	}
	owner := matchPolicy(snap.policies, node)
	newOwnerName := ""
	changed := false
	if owner != nil {
		newOwnerName = owner.name
		if s.defaultTracker.deleteNodeChanged(node.Name) {
			changed = true
		}
	} else if s.defaultTracker.updateNodeChanged(node) {
		changed = true
	}
	if prevVal, hasPrev := s.nodeOwners.Load(node.Name); hasPrev {
		prevOwnerName := prevVal.(string)
		if prevOwnerName != newOwnerName && prevOwnerName != "" {
			if prevCP, ok := snap.byName[prevOwnerName]; ok {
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
	s.nodeOwners.Store(node.Name, newOwnerName)
	if changed {
		s.statsVersion.Add(1)
	}
}

// DeleteNode removes a deleted node from defaultTracker and all policy PoolTrackers.
func (s *PolicyStore) DeleteNode(name string) {
	changed := s.defaultTracker.deleteNodeChanged(name)

	snap := s.loadSnap()
	if prevVal, ok := s.nodeOwners.LoadAndDelete(name); ok {
		prevOwnerName := prevVal.(string)
		if prevOwnerName != "" {
			if cp, exists := snap.byName[prevOwnerName]; exists {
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
// belongs to a managed pool in lock-free O(P). When no NodeHealthPolicy objects
// exist, it behaves identically to single-pool CLI mode.
func (s *PolicyStore) ResolveForNode(node *corev1.Node) (ResolvedPolicy, bool) {
	if node == nil {
		return ResolvedPolicy{}, false
	}

	snap := s.loadSnap()
	if len(snap.policies) > 0 {
		if owner := matchPolicy(snap.policies, node); owner != nil {
			return owner.resolved, true
		}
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

func (s *PolicyStore) publishSnapshotLocked() {
	list := make([]*compiledPolicy, 0, len(s.byName))
	byNameCopy := make(map[string]*compiledPolicy, len(s.byName))
	maps.Copy(byNameCopy, s.byName)
	for _, cp := range s.byName {
		list = append(list, cp)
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
	s.snap.Store(&policySnapshot{
		policies: list,
		byName:   byNameCopy,
	})
}
