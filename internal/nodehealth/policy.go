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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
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

const (
	// DefaultAcceleratorResource is the default device-plugin resource name
	// requested by diagnostic Jobs when not overridden.
	DefaultAcceleratorResource = "nvidia.com/gpu"

	defaultPoolLabel = "default"
	maxEnvKeyLen     = 256
	maxEnvValueLen   = 2048
)

// PolicySecurityConfig enforces global security ceilings that NodeHealthPolicy
// CRs may not exceed.
type PolicySecurityConfig struct {
	AllowHostNetwork     bool
	AllowIPCLock         bool
	EnableDrain          bool
	RequireRunAsNonRoot  bool
	MaxCPULimit          string
	MaxMemoryLimit       string
	MaxTmpSizeLimit      string
	MaxShmSize           string
	AllowedImagePrefixes []string
}

// SecurityPolicyError indicates that a NodeHealthPolicy violated the global
// security ceiling configured on the controller.
type SecurityPolicyError struct {
	Message string
}

// Error implements the error interface.
func (e *SecurityPolicyError) Error() string {
	return e.Message
}

// CompiledMetricRule holds one validated named metric threshold rule.
type CompiledMetricRule struct {
	Name      string
	Operator  string
	Threshold float64
	Required  bool
}

// DiagnosticProfileConfig holds the compiled configuration for one diagnostic
// benchmark profile.
type DiagnosticProfileConfig struct {
	Name                string
	MatchReasons        []string
	Image               string
	Command             []string
	Args                []string
	GPUCount            int32
	AcceleratorResource string
	RuntimeClassName    string
	CPULimit            string
	MemoryLimit         string
	TmpSizeLimit        string
	ShmSize             string
	Env                 map[string]string
	ExtraResources      corev1.ResourceList
	AllowIPCLock        bool
	HostNetwork         bool
	RunAsNonRoot        bool
	RunAsUser           *int64
	ImagePullSecrets    []string
	TimeoutSeconds      int64
	MetricRules         []CompiledMetricRule
	MinMetricValue      float64
	MetricOperator      string
}

// ResolvedPolicy holds all effective node health settings for a node, derived
// either from a matching NodeHealthPolicy or the CLI default fallback.
type ResolvedPolicy struct {
	PolicyName              string
	UnhealthyConditions     []ConditionRule
	ConditionHoldDuration   time.Duration
	AutoClearHealthy        bool
	DryRun                  bool
	DrainEnabled            bool
	DrainTimeout            time.Duration
	DrainSkipNamespaces     []string
	Budget                  QuarantineBudget
	MinDistinctTasks        int
	AggregationWindow       time.Duration
	DiagnosticCooldown      time.Duration
	FlappingWindow          time.Duration
	MaxDiagnosticsPerWindow int
	DefaultProfile          DiagnosticProfileConfig
	Profiles                []DiagnosticProfileConfig
}

// SelectDiagnosticProfile returns the first profile whose MatchReasons contains
// reason (exact match), else the profile matching DefaultProfile.Name, else DefaultProfile.
func (p ResolvedPolicy) SelectDiagnosticProfile(reason string) DiagnosticProfileConfig {
	if reason != "" {
		for _, prof := range p.Profiles {
			if slices.Contains(prof.MatchReasons, reason) {
				return prof
			}
		}
	}
	if p.DefaultProfile.Name != "" {
		for _, prof := range p.Profiles {
			if prof.Name == p.DefaultProfile.Name {
				return prof
			}
		}
	}
	return p.DefaultProfile
}

type compiledPolicy struct {
	name        string
	priority    int32
	generation  int64
	selectorKey string
	selector    labels.Selector
	tracker     *PoolTracker
	resolved    ResolvedPolicy
}

type policySnapshot struct {
	policies []*compiledPolicy
	byName   map[string]*compiledPolicy
}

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
// whether callers should reindex cluster Nodes (when a new policy is added,
// an existing policy's selector or priority changed, or an earlier informer
// event has not yet been reindexed).
// When pol.Generation > 0 matches the already-compiled generation, it skips
// recompilation in lock-free O(1) while still reporting pending reindex work.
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

func (s *PolicyStore) compilePolicyLocked(pol *nhv1alpha1.NodeHealthPolicy, existing *compiledPolicy) (*compiledPolicy, bool, error) {
	selector := labels.Everything()
	if pol.Spec.NodeSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(pol.Spec.NodeSelector)
		if err != nil {
			return nil, false, fmt.Errorf("invalid nodeSelector in policy %q: %w", pol.Name, err)
		}
		selector = sel
	}
	selectorKey := selector.String()

	resolved := s.defaults
	resolved.PolicyName = pol.Name

	if err := applyPolicyGeneralSpecs(pol, &resolved, s.security); err != nil {
		return nil, false, err
	}

	budget := resolvePolicyBudget(pol, s.defaults.Budget, selector)

	if err := compilePolicyDiagnostics(pol, &resolved, s.defaults.DefaultProfile, s.security); err != nil {
		return nil, false, err
	}

	var tracker *PoolTracker
	var needsReindex bool
	if existing != nil && existing.selectorKey == selectorKey {
		tracker = existing.tracker
		tracker.SetBudgetParams(budget.MaxUnhealthyPercent, budget.MinAllowed)
		needsReindex = existing.priority != pol.Spec.Priority
	} else {
		tracker = NewPoolTracker(selector, budget.UnhealthyTaintKey, budget.SuspectedTaintKey)
		tracker.SetBudgetParams(budget.MaxUnhealthyPercent, budget.MinAllowed)
		needsReindex = true
	}
	budget.Tracker = tracker
	resolved.Budget = budget

	return &compiledPolicy{
		name:        pol.Name,
		priority:    pol.Spec.Priority,
		generation:  pol.Generation,
		selectorKey: selectorKey,
		selector:    selector,
		tracker:     tracker,
		resolved:    resolved,
	}, needsReindex, nil
}

func applyPolicyGeneralSpecs(pol *nhv1alpha1.NodeHealthPolicy, resolved *ResolvedPolicy, sec PolicySecurityConfig) error {
	if len(pol.Spec.UnhealthyConditions) > 0 {
		rules, err := ParseConditionRules(pol.Spec.UnhealthyConditions)
		if err != nil {
			return fmt.Errorf("invalid unhealthyConditions in policy %q: %w", pol.Name, err)
		}
		resolved.UnhealthyConditions = rules
	}
	if pol.Spec.ConditionHoldDuration != nil {
		resolved.ConditionHoldDuration = pol.Spec.ConditionHoldDuration.Duration
	}
	if pol.Spec.AutoClearHealthy != nil {
		resolved.AutoClearHealthy = *pol.Spec.AutoClearHealthy
	}
	if pol.Spec.DryRun != nil {
		resolved.DryRun = *pol.Spec.DryRun
	}
	if pol.Spec.Drain != nil {
		if err := applyPolicyDrainSpec(pol.Name, pol.Spec.Drain, resolved, sec); err != nil {
			return err
		}
	}
	if pol.Spec.Aggregation != nil {
		if pol.Spec.Aggregation.MinDistinctTasks != nil {
			resolved.MinDistinctTasks = int(*pol.Spec.Aggregation.MinDistinctTasks)
		}
		if pol.Spec.Aggregation.Window != nil {
			resolved.AggregationWindow = pol.Spec.Aggregation.Window.Duration
		}
	}
	if pol.Spec.Cooldown != nil {
		if pol.Spec.Cooldown.DiagnosticCooldown != nil {
			resolved.DiagnosticCooldown = pol.Spec.Cooldown.DiagnosticCooldown.Duration
		}
		if pol.Spec.Cooldown.FlappingWindow != nil {
			resolved.FlappingWindow = pol.Spec.Cooldown.FlappingWindow.Duration
		}
		if pol.Spec.Cooldown.MaxDiagnosticsPerWindow != nil {
			resolved.MaxDiagnosticsPerWindow = int(*pol.Spec.Cooldown.MaxDiagnosticsPerWindow)
		}
	}
	return nil
}

func applyPolicyDrainSpec(policyName string, drain *nhv1alpha1.DrainSpec, resolved *ResolvedPolicy, sec PolicySecurityConfig) error {
	if drain.Enabled != nil {
		if *drain.Enabled && !sec.EnableDrain {
			return &SecurityPolicyError{
				Message: fmt.Sprintf("policy %q requests drain.enabled=true, which is disabled by controller security policy", policyName),
			}
		}
		resolved.DrainEnabled = *drain.Enabled
	}
	if drain.Timeout != nil {
		if drain.Timeout.Duration <= 0 {
			return fmt.Errorf("invalid drain.timeout in policy %q: must be > 0", policyName)
		}
		resolved.DrainTimeout = drain.Timeout.Duration
	}
	if len(drain.SkipNamespaces) > 0 {
		resolved.DrainSkipNamespaces = slices.Clone(drain.SkipNamespaces)
	}
	return nil
}

func resolvePolicyBudget(pol *nhv1alpha1.NodeHealthPolicy, base QuarantineBudget, selector labels.Selector) QuarantineBudget {
	budget := base
	budget.PoolSelector = selector
	if pol.Spec.Budget != nil {
		if pol.Spec.Budget.MaxUnhealthyPercent != nil {
			budget.MaxUnhealthyPercent = int(*pol.Spec.Budget.MaxUnhealthyPercent)
		}
		if pol.Spec.Budget.MinAllowed != nil {
			budget.MinAllowed = int(*pol.Spec.Budget.MinAllowed)
		}
	}
	return budget
}

func compilePolicyDiagnostics(
	pol *nhv1alpha1.NodeHealthPolicy,
	resolved *ResolvedPolicy,
	fallback DiagnosticProfileConfig,
	sec PolicySecurityConfig,
) error {
	if pol.Spec.Diagnostics == nil {
		return nil
	}
	profiles := make([]DiagnosticProfileConfig, 0, len(pol.Spec.Diagnostics.Profiles))
	seenNames := make(map[string]struct{}, len(pol.Spec.Diagnostics.Profiles))
	for _, prof := range pol.Spec.Diagnostics.Profiles {
		if _, dup := seenNames[prof.Name]; dup {
			return fmt.Errorf("duplicate diagnostic profile name %q in policy %q", prof.Name, pol.Name)
		}
		seenNames[prof.Name] = struct{}{}
		cfg, err := compileDiagnosticProfile(prof, fallback, sec)
		if err != nil {
			return fmt.Errorf("invalid diagnostic profile %q in policy %q: %w", prof.Name, pol.Name, err)
		}
		profiles = append(profiles, cfg)
	}
	resolved.Profiles = profiles
	if pol.Spec.Diagnostics.DefaultProfile == "" {
		return nil
	}
	for _, cfg := range profiles {
		if cfg.Name == pol.Spec.Diagnostics.DefaultProfile {
			resolved.DefaultProfile = cfg
			return nil
		}
	}
	return fmt.Errorf("diagnostics.defaultProfile %q not found in profiles of policy %q",
		pol.Spec.Diagnostics.DefaultProfile, pol.Name)
}

func compileDiagnosticProfile(prof nhv1alpha1.DiagnosticProfile, fallback DiagnosticProfileConfig, sec PolicySecurityConfig) (DiagnosticProfileConfig, error) {
	if err := validateProfileSecurity(prof, sec); err != nil {
		return DiagnosticProfileConfig{}, err
	}

	extraResources, err := parseProfileExtraResources(prof.ExtraResources)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}

	cpuLimit, err := resolveProfileQuantity("cpuLimit", prof.CPULimit, fallback.CPULimit)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}
	memoryLimit, err := resolveProfileQuantity("memoryLimit", prof.MemoryLimit, fallback.MemoryLimit)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}
	tmpSizeLimit, err := resolveProfileQuantity("tmpSizeLimit", prof.TmpSizeLimit, fallback.TmpSizeLimit)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}
	shmSize, err := resolveProfileQuantity("shmSize", prof.ShmSize, fallback.ShmSize)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}
	if err := enforceProfileResourceCeilings(prof.Name, cpuLimit, memoryLimit, tmpSizeLimit, shmSize, extraResources, sec); err != nil {
		return DiagnosticProfileConfig{}, err
	}

	envMap, err := compileProfileEnv(prof.Env)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}
	metricRules, err := compileMetricRules(prof.MetricRules)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}
	minVal, op, err := parseLegacyProfileThreshold(prof, fallback)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}

	timeout := prof.TimeoutSeconds
	if timeout <= 0 {
		timeout = fallback.TimeoutSeconds
	}

	accelRes := strings.TrimSpace(prof.AcceleratorResource)
	if accelRes == "" {
		accelRes = strings.TrimSpace(fallback.AcceleratorResource)
	}
	if accelRes == "" {
		accelRes = DefaultAcceleratorResource
	}

	runtimeClassName := strings.TrimSpace(prof.RuntimeClassName)
	if runtimeClassName == "" {
		runtimeClassName = strings.TrimSpace(fallback.RuntimeClassName)
	}
	if runtimeClassName != "" {
		if errs := validation.IsDNS1123Subdomain(runtimeClassName); len(errs) > 0 {
			return DiagnosticProfileConfig{}, fmt.Errorf("invalid runtimeClassName %q: %s",
				runtimeClassName, strings.Join(errs, "; "))
		}
	}

	runAsNonRoot := fallback.RunAsNonRoot || sec.RequireRunAsNonRoot
	if prof.RunAsNonRoot != nil {
		runAsNonRoot = *prof.RunAsNonRoot
	}
	var runAsUser *int64
	if fallback.RunAsUser != nil {
		uid := *fallback.RunAsUser
		runAsUser = &uid
	}

	return DiagnosticProfileConfig{
		Name:                prof.Name,
		MatchReasons:        slices.Clone(prof.MatchReasons),
		Image:               prof.Image,
		Command:             slices.Clone(prof.Command),
		Args:                slices.Clone(prof.Args),
		GPUCount:            prof.GPUCount,
		AcceleratorResource: accelRes,
		RuntimeClassName:    runtimeClassName,
		CPULimit:            cpuLimit,
		MemoryLimit:         memoryLimit,
		TmpSizeLimit:        tmpSizeLimit,
		ShmSize:             shmSize,
		Env:                 envMap,
		ExtraResources:      extraResources,
		AllowIPCLock:        prof.AllowIPCLock,
		HostNetwork:         prof.HostNetwork,
		RunAsNonRoot:        runAsNonRoot,
		RunAsUser:           runAsUser,
		ImagePullSecrets:    slices.Clone(prof.ImagePullSecrets),
		TimeoutSeconds:      timeout,
		MetricRules:         metricRules,
		MinMetricValue:      minVal,
		MetricOperator:      op,
	}, nil
}

func validateProfileSecurity(prof nhv1alpha1.DiagnosticProfile, sec PolicySecurityConfig) error {
	if prof.HostNetwork && !sec.AllowHostNetwork {
		return &SecurityPolicyError{
			Message: fmt.Sprintf("diagnostic profile %q requests hostNetwork=true, which is disabled by controller security policy", prof.Name),
		}
	}
	if prof.AllowIPCLock && !sec.AllowIPCLock {
		return &SecurityPolicyError{
			Message: fmt.Sprintf("diagnostic profile %q requests allowIPCLock=true, which is disabled by controller security policy", prof.Name),
		}
	}
	if sec.RequireRunAsNonRoot && prof.RunAsNonRoot != nil && !*prof.RunAsNonRoot {
		return &SecurityPolicyError{
			Message: fmt.Sprintf("diagnostic profile %q requests runAsNonRoot=false, which is forbidden by controller security policy", prof.Name),
		}
	}
	if len(sec.AllowedImagePrefixes) > 0 && prof.Image != "" {
		allowed := false
		for _, prefix := range sec.AllowedImagePrefixes {
			if prefix != "" && strings.HasPrefix(prof.Image, prefix) {
				allowed = true
				break
			}
		}
		if !allowed {
			return &SecurityPolicyError{
				Message: fmt.Sprintf("diagnostic profile %q image %q does not match any allowed image prefix", prof.Name, prof.Image),
			}
		}
	}
	return nil
}

func enforceProfileResourceCeilings(
	profileName, cpuLimit, memoryLimit, tmpSizeLimit, shmSize string,
	extraResources corev1.ResourceList,
	sec PolicySecurityConfig,
) error {
	if err := checkQuantityCeiling(profileName, "cpuLimit", cpuLimit, sec.MaxCPULimit, false); err != nil {
		return err
	}
	if err := checkQuantityCeiling(profileName, "memoryLimit", memoryLimit, sec.MaxMemoryLimit, false); err != nil {
		return err
	}
	if err := checkQuantityCeiling(profileName, "tmpSizeLimit", tmpSizeLimit, sec.MaxTmpSizeLimit, true); err != nil {
		return err
	}
	if err := checkQuantityCeiling(profileName, "shmSize", shmSize, sec.MaxShmSize, true); err != nil {
		return err
	}
	if cpuQty, ok := extraResources[corev1.ResourceCPU]; ok {
		if err := checkQuantityCeiling(profileName, "extraResources.cpu", cpuQty.String(), sec.MaxCPULimit, false); err != nil {
			return err
		}
	}
	if memQty, ok := extraResources[corev1.ResourceMemory]; ok {
		if err := checkQuantityCeiling(profileName, "extraResources.memory", memQty.String(), sec.MaxMemoryLimit, false); err != nil {
			return err
		}
	}
	return nil
}

func checkQuantityCeiling(profileName, field, requested, ceiling string, allowZero bool) error {
	ceilStr := strings.TrimSpace(ceiling)
	if ceilStr == "" || ceilStr == "0" {
		return nil
	}
	ceilQty, err := resource.ParseQuantity(ceilStr)
	if err != nil || ceilQty.Sign() <= 0 {
		return nil
	}
	reqStr := strings.TrimSpace(requested)
	if reqStr == "" {
		return nil
	}
	if reqStr == "0" {
		if allowZero {
			return nil
		}
		return &SecurityPolicyError{
			Message: fmt.Sprintf("diagnostic profile %q sets %s=%q, which would disable the controller resource ceiling (%s)",
				profileName, field, requested, ceilStr),
		}
	}
	reqQty, err := resource.ParseQuantity(reqStr)
	if err != nil {
		return err
	}
	if reqQty.Cmp(ceilQty) > 0 {
		return &SecurityPolicyError{
			Message: fmt.Sprintf("diagnostic profile %q requests %s=%s, exceeding controller ceiling %s",
				profileName, field, reqStr, ceilStr),
		}
	}
	return nil
}

func parseProfileExtraResources(raw map[string]string) (corev1.ResourceList, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	extraResources := make(corev1.ResourceList, len(raw))
	for k, v := range raw {
		key := strings.TrimSpace(k)
		val := strings.TrimSpace(v)
		if key == "" || val == "" {
			return nil, fmt.Errorf("empty extraResource key or value")
		}
		qty, err := resource.ParseQuantity(val)
		if err != nil {
			return nil, fmt.Errorf("invalid extraResource quantity for %q: %w", key, err)
		}
		if qty.Sign() < 0 {
			return nil, fmt.Errorf("invalid extraResource quantity for %q: must be non-negative", key)
		}
		extraResources[corev1.ResourceName(key)] = qty
	}
	return extraResources, nil
}

//nolint:staticcheck // Backward-compatible v1alpha1 MinMetricValue/MetricOperator fields consolidated in v1beta1.
func parseLegacyProfileThreshold(prof nhv1alpha1.DiagnosticProfile, fallback DiagnosticProfileConfig) (float64, string, error) {
	var minVal float64
	if raw := strings.TrimSpace(prof.MinMetricValue); raw != "" {
		v, ok := ParseFloat(raw)
		if !ok {
			return 0, "", fmt.Errorf("invalid minMetricValue %q", prof.MinMetricValue)
		}
		minVal = v
	}

	op := strings.ToLower(strings.TrimSpace(prof.MetricOperator))
	switch op {
	case "":
		op = fallback.MetricOperator
		if op == "" {
			op = MetricOperatorGTE
		}
	case MetricOperatorGTE, MetricOperatorLTE:
	default:
		return 0, "", fmt.Errorf("invalid metricOperator %q: must be %q or %q", prof.MetricOperator, MetricOperatorGTE, MetricOperatorLTE)
	}
	return minVal, op, nil
}

func resolveProfileQuantity(field, raw, fallback string) (string, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return fallback, nil
	}
	if v == "0" {
		return "0", nil
	}
	qty, err := resource.ParseQuantity(v)
	if err != nil {
		return "", fmt.Errorf("invalid %s %q: %w", field, raw, err)
	}
	if qty.Sign() < 0 {
		return "", fmt.Errorf("invalid %s %q: must be non-negative", field, raw)
	}
	return v, nil
}

func compileProfileEnv(raw map[string]string) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		key := strings.TrimSpace(k)
		if key == "" || len(key) > maxEnvKeyLen || strings.ContainsRune(key, '=') {
			return nil, fmt.Errorf("invalid env key %q", k)
		}
		for i := range len(key) {
			if key[i] < 0x20 || key[i] >= 0x7f {
				return nil, fmt.Errorf("invalid env key %q: contains control character", k)
			}
		}
		if len(v) > maxEnvValueLen {
			return nil, fmt.Errorf("env %q value exceeds max length %d", key, maxEnvValueLen)
		}
		out[key] = v
	}
	return out, nil
}

func compileMetricRules(rules []nhv1alpha1.MetricRule) ([]CompiledMetricRule, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	out := make([]CompiledMetricRule, 0, len(rules))
	for _, r := range rules {
		name := SanitizeMetricField(r.Name, maxMetricNameLen)
		if name == "" {
			return nil, fmt.Errorf("metricRule name must not be empty")
		}
		op := strings.ToLower(strings.TrimSpace(r.Operator))
		switch op {
		case "":
			op = MetricOperatorGTE
		case MetricOperatorGTE, MetricOperatorLTE, MetricOperatorEQ:
		default:
			return nil, fmt.Errorf("invalid metricRule %q operator %q: must be gte, lte, or eq", name, r.Operator)
		}
		threshold, ok := ParseFloat(r.Threshold)
		if !ok {
			return nil, fmt.Errorf("invalid metricRule %q threshold %q", name, r.Threshold)
		}
		required := true
		if r.Required != nil {
			required = *r.Required
		}
		out = append(out, CompiledMetricRule{
			Name:      name,
			Operator:  op,
			Threshold: threshold,
			Required:  required,
		})
	}
	return out, nil
}
