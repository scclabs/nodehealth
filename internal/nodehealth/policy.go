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
)

// DefaultAcceleratorResource is the default device-plugin resource name
// requested by diagnostic Jobs when not overridden.
const DefaultAcceleratorResource = "nvidia.com/gpu"

// PolicySecurityConfig enforces global security ceilings that NodeHealthPolicy
// CRs may not exceed.
type PolicySecurityConfig struct {
	AllowHostNetwork     bool
	AllowIPCLock         bool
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
	ShmSize             string
	ExtraResources      corev1.ResourceList
	AllowIPCLock        bool
	HostNetwork         bool
	ImagePullSecrets    []string
	TimeoutSeconds      int64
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
			AllowHostNetwork: defaults.DefaultProfile.HostNetwork,
			AllowIPCLock:     defaults.DefaultProfile.AllowIPCLock,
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

// NeedsReindex reports whether policy membership/priority has changed since the
// last ReindexNodes call (including changes ingested via informer callbacks).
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
	} else {
		s.policyVersion.Add(1)
	}
	s.publishSnapshotLocked()
	s.statsVersion.Add(1)
}

// ReindexNodes re-evaluates pool membership for the provided nodes against the
// current policy snapshot, assigning each node exclusively to its highest-priority
// matching policy pool.
func (s *PolicyStore) ReindexNodes(nodes []corev1.Node) {
	ver := s.policyVersion.Load()
	snap := s.loadSnap()
	if len(snap.policies) == 0 {
		s.markIndexedVersion(ver)
		return
	}
	for i := range nodes {
		node := &nodes[i]
		owner := matchPolicy(snap.policies, node)
		ownerName := ""
		if owner != nil {
			ownerName = owner.name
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
	changed := s.defaultTracker.updateNodeChanged(node)
	if cp.tracker.updateNodeChanged(node) {
		changed = true
	}
	if changed {
		s.statsVersion.Add(1)
	}
}

// UpdateNode updates defaultTracker and every policy's PoolTracker, assigning
// node exclusively to its highest-priority matching policy pool.
func (s *PolicyStore) UpdateNode(node *corev1.Node) {
	if node == nil {
		return
	}
	changed := s.defaultTracker.updateNodeChanged(node)

	snap := s.loadSnap()
	if len(snap.policies) == 0 {
		if changed {
			s.statsVersion.Add(1)
		}
		return
	}
	owner := matchPolicy(snap.policies, node)
	newOwnerName := ""
	if owner != nil {
		newOwnerName = owner.name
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
// matching PoolCapacity's active-pool scope.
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
	return totalNodes, budgetLimit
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

	if len(pol.Spec.UnhealthyConditions) > 0 {
		rules, err := ParseConditionRules(pol.Spec.UnhealthyConditions)
		if err != nil {
			return nil, false, fmt.Errorf("invalid unhealthyConditions in policy %q: %w", pol.Name, err)
		}
		resolved.UnhealthyConditions = rules
	}
	if pol.Spec.ConditionHoldDuration != nil {
		resolved.ConditionHoldDuration = pol.Spec.ConditionHoldDuration.Duration
	}
	if pol.Spec.AutoClearHealthy != nil {
		resolved.AutoClearHealthy = *pol.Spec.AutoClearHealthy
	}

	budget := s.defaults.Budget
	budget.PoolSelector = selector
	if pol.Spec.Budget != nil {
		if pol.Spec.Budget.MaxUnhealthyPercent != nil {
			budget.MaxUnhealthyPercent = int(*pol.Spec.Budget.MaxUnhealthyPercent)
		}
		if pol.Spec.Budget.MinAllowed != nil {
			budget.MinAllowed = int(*pol.Spec.Budget.MinAllowed)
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

	if pol.Spec.Diagnostics != nil {
		profiles := make([]DiagnosticProfileConfig, 0, len(pol.Spec.Diagnostics.Profiles))
		for _, prof := range pol.Spec.Diagnostics.Profiles {
			cfg, err := compileDiagnosticProfile(prof, s.defaults.DefaultProfile, s.security)
			if err != nil {
				return nil, false, fmt.Errorf("invalid diagnostic profile %q in policy %q: %w", prof.Name, pol.Name, err)
			}
			profiles = append(profiles, cfg)
		}
		resolved.Profiles = profiles
		if pol.Spec.Diagnostics.DefaultProfile != "" {
			resolved.DefaultProfile.Name = pol.Spec.Diagnostics.DefaultProfile
			for _, cfg := range profiles {
				if cfg.Name == pol.Spec.Diagnostics.DefaultProfile {
					resolved.DefaultProfile = cfg
					break
				}
			}
		}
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

func compileDiagnosticProfile(prof nhv1alpha1.DiagnosticProfile, fallback DiagnosticProfileConfig, sec PolicySecurityConfig) (DiagnosticProfileConfig, error) {
	if prof.HostNetwork && !sec.AllowHostNetwork {
		return DiagnosticProfileConfig{}, &SecurityPolicyError{
			Message: fmt.Sprintf("diagnostic profile %q requests hostNetwork=true, which is disabled by controller security policy", prof.Name),
		}
	}
	if prof.AllowIPCLock && !sec.AllowIPCLock {
		return DiagnosticProfileConfig{}, &SecurityPolicyError{
			Message: fmt.Sprintf("diagnostic profile %q requests allowIPCLock=true, which is disabled by controller security policy", prof.Name),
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
			return DiagnosticProfileConfig{}, &SecurityPolicyError{
				Message: fmt.Sprintf("diagnostic profile %q image %q does not match any allowed image prefix", prof.Name, prof.Image),
			}
		}
	}

	var extraResources corev1.ResourceList
	if len(prof.ExtraResources) > 0 {
		extraResources = make(corev1.ResourceList, len(prof.ExtraResources))
		for k, v := range prof.ExtraResources {
			key := strings.TrimSpace(k)
			val := strings.TrimSpace(v)
			if key == "" || val == "" {
				return DiagnosticProfileConfig{}, fmt.Errorf("empty extraResource key or value")
			}
			qty, err := resource.ParseQuantity(val)
			if err != nil {
				return DiagnosticProfileConfig{}, fmt.Errorf("invalid extraResource quantity for %q: %w", key, err)
			}
			if qty.Sign() < 0 {
				return DiagnosticProfileConfig{}, fmt.Errorf("invalid extraResource quantity for %q: must be non-negative", key)
			}
			extraResources[corev1.ResourceName(key)] = qty
		}
	}

	var minVal float64
	if raw := strings.TrimSpace(prof.MinMetricValue); raw != "" {
		v, ok := ParseFloat(raw)
		if !ok {
			return DiagnosticProfileConfig{}, fmt.Errorf("invalid minMetricValue %q", prof.MinMetricValue)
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
		return DiagnosticProfileConfig{}, fmt.Errorf("invalid metricOperator %q: must be %q or %q", prof.MetricOperator, MetricOperatorGTE, MetricOperatorLTE)
	}

	timeout := prof.TimeoutSeconds
	if timeout <= 0 {
		timeout = fallback.TimeoutSeconds
	}

	accelRes := strings.TrimSpace(fallback.AcceleratorResource)
	if accelRes == "" {
		accelRes = DefaultAcceleratorResource
	}

	runtimeClass, err := resolveRuntimeClassName(prof.RuntimeClassName, fallback.RuntimeClassName)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}
	cpuLimit, err := resolveProfileResourceLimit("cpuLimit", prof.CPULimit, fallback.CPULimit)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}
	memLimit, err := resolveProfileResourceLimit("memoryLimit", prof.MemoryLimit, fallback.MemoryLimit)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}

	return DiagnosticProfileConfig{
		Name:                prof.Name,
		MatchReasons:        slices.Clone(prof.MatchReasons),
		Image:               prof.Image,
		Command:             slices.Clone(prof.Command),
		Args:                slices.Clone(prof.Args),
		GPUCount:            prof.GPUCount,
		AcceleratorResource: accelRes,
		RuntimeClassName:    runtimeClass,
		CPULimit:            cpuLimit,
		MemoryLimit:         memLimit,
		ShmSize:             prof.ShmSize,
		ExtraResources:      extraResources,
		AllowIPCLock:        prof.AllowIPCLock,
		HostNetwork:         prof.HostNetwork,
		ImagePullSecrets:    slices.Clone(prof.ImagePullSecrets),
		TimeoutSeconds:      timeout,
		MinMetricValue:      minVal,
		MetricOperator:      op,
	}, nil
}

func resolveRuntimeClassName(raw, fallback string) (string, error) {
	rc := strings.TrimSpace(raw)
	if rc == "" {
		rc = strings.TrimSpace(fallback)
	}
	if rc != "" {
		if errs := validation.IsDNS1123Subdomain(rc); len(errs) > 0 {
			return "", fmt.Errorf("invalid runtimeClassName %q: %s", rc, strings.Join(errs, "; "))
		}
	}
	return rc, nil
}

func resolveProfileResourceLimit(fieldName, raw, fallback string) (string, error) {
	limit := strings.TrimSpace(raw)
	if limit == "" {
		return fallback, nil
	}
	if limit == "0" {
		return limit, nil
	}
	qty, err := resource.ParseQuantity(limit)
	if err != nil {
		return "", fmt.Errorf("invalid %s %q: %w", fieldName, raw, err)
	}
	if qty.Sign() < 0 {
		return "", fmt.Errorf("invalid %s %q: must be non-negative", fieldName, raw)
	}
	return limit, nil
}
