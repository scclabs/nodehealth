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
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
)

// DiagnosticProfileConfig holds the compiled configuration for one diagnostic
// benchmark profile.
type DiagnosticProfileConfig struct {
	Name             string
	MatchReasons     []string
	Image            string
	Command          []string
	GPUCount         int32
	ShmSize          string
	ExtraResources   corev1.ResourceList
	AllowIPCLock     bool
	HostNetwork      bool
	ImagePullSecrets []string
	TimeoutSeconds   int64
	MinMetricValue   float64
	MetricOperator   string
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
	name     string
	priority int32
	selector labels.Selector
	tracker  *PoolTracker
	resolved ResolvedPolicy
}

// PolicyStore maintains compiled NodeHealthPolicies sorted by priority and
// manages isolated per-policy PoolTrackers alongside the default CLI fallback.
type PolicyStore struct {
	mu             sync.RWMutex
	defaults       ResolvedPolicy
	defaultTracker *PoolTracker
	policies       []*compiledPolicy
	byName         map[string]*compiledPolicy
	knownNodes     map[string]*corev1.Node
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
	return &PolicyStore{
		defaults:       defaults,
		defaultTracker: defaultTracker,
		byName:         make(map[string]*compiledPolicy),
		knownNodes:     make(map[string]*corev1.Node),
	}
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

// NodeEventHandler returns a ResourceEventHandler adapter that routes Node
// informer events to UpdateNode and DeleteNode.
func (s *PolicyStore) NodeEventHandler() toolscache.ResourceEventHandler {
	return toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if node, ok := obj.(*corev1.Node); ok {
				s.UpdateNode(node)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if node, ok := newObj.(*corev1.Node); ok {
				s.UpdateNode(node)
			}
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
// descending priority (tie-breaking ascending by name) and re-indexing known nodes.
func (s *PolicyStore) UpsertPolicy(pol *nhv1alpha1.NodeHealthPolicy) error {
	if pol == nil {
		return fmt.Errorf("policy is nil")
	}
	compiled, err := s.compilePolicy(pol)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.byName[pol.Name] = compiled
	s.rebuildSortedLocked()
	s.reindexNodesLocked()
	return nil
}

// DeletePolicy removes a NodeHealthPolicy by name and re-indexes known nodes.
func (s *PolicyStore) DeletePolicy(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.byName[name]; !exists {
		return
	}
	delete(s.byName, name)
	s.rebuildSortedLocked()
	s.reindexNodesLocked()
}

// UpdateNode updates defaultTracker and every policy's PoolTracker, assigning
// node exclusively to its highest-priority matching policy pool.
func (s *PolicyStore) UpdateNode(node *corev1.Node) {
	if node == nil {
		return
	}
	s.defaultTracker.UpdateNode(node)

	s.mu.Lock()
	defer s.mu.Unlock()

	s.knownNodes[node.Name] = node
	owner := s.matchPolicyLocked(node)
	for _, cp := range s.policies {
		if cp == owner {
			cp.tracker.UpdateNode(node)
		} else {
			cp.tracker.DeleteNode(node.Name)
		}
	}
}

// DeleteNode removes a deleted node from defaultTracker and all policy PoolTrackers.
func (s *PolicyStore) DeleteNode(name string) {
	s.defaultTracker.DeleteNode(name)

	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.knownNodes, name)
	for _, cp := range s.policies {
		cp.tracker.DeleteNode(name)
	}
}

// ResolveForNode returns the effective ResolvedPolicy for node and whether node
// belongs to a managed pool. When no NodeHealthPolicy objects exist, it behaves
// identically to single-pool CLI mode.
func (s *PolicyStore) ResolveForNode(node *corev1.Node) (ResolvedPolicy, bool) {
	if node == nil {
		return ResolvedPolicy{}, false
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.policies) > 0 {
		if owner := s.matchPolicyLocked(node); owner != nil {
			return owner.resolved, true
		}
	}
	matchesDefault := s.defaults.Budget.PoolSelector == nil || s.defaults.Budget.PoolSelector.Matches(labels.Set(node.Labels))
	return s.defaults, matchesDefault
}

// PolicyPoolStats returns the current pool node count, quarantined node count,
// and quarantine budget limit for a named NodeHealthPolicy.
func (s *PolicyStore) PolicyPoolStats(policyName string) (poolNodes, quarantined, budgetLimit int) {
	s.mu.RLock()
	cp, ok := s.byName[policyName]
	s.mu.RUnlock()
	if !ok {
		return 0, 0, 0
	}
	total, limit := cp.tracker.PoolCapacity()
	return total, cp.tracker.PoolQuarantinedCount(), limit
}

// PolicyCount returns the number of compiled NodeHealthPolicies currently loaded.
func (s *PolicyStore) PolicyCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.policies)
}

// QuarantinedNodeCounts implements metrics.NodeStatsProvider in O(1).
func (s *PolicyStore) QuarantinedNodeCounts() (unhealthy, suspected int) {
	return s.defaultTracker.QuarantinedNodeCounts()
}

// PoolCapacity implements metrics.PoolCapacityProvider.
func (s *PolicyStore) PoolCapacity() (totalNodes, budgetLimit int) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.policies) == 0 {
		return s.defaultTracker.PoolCapacity()
	}
	for _, cp := range s.policies {
		n, limit := cp.tracker.PoolCapacity()
		totalNodes += n
		budgetLimit += limit
	}
	return totalNodes, budgetLimit
}

func (s *PolicyStore) matchPolicyLocked(node *corev1.Node) *compiledPolicy {
	lbls := labels.Set(node.Labels)
	for _, cp := range s.policies {
		if cp.selector.Matches(lbls) {
			return cp
		}
	}
	return nil
}

func (s *PolicyStore) rebuildSortedLocked() {
	list := make([]*compiledPolicy, 0, len(s.byName))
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
	s.policies = list
}

func (s *PolicyStore) reindexNodesLocked() {
	for _, node := range s.knownNodes {
		owner := s.matchPolicyLocked(node)
		for _, cp := range s.policies {
			if cp == owner {
				cp.tracker.UpdateNode(node)
			} else {
				cp.tracker.DeleteNode(node.Name)
			}
		}
	}
}

func (s *PolicyStore) compilePolicy(pol *nhv1alpha1.NodeHealthPolicy) (*compiledPolicy, error) {
	selector := labels.Everything()
	if pol.Spec.NodeSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(pol.Spec.NodeSelector)
		if err != nil {
			return nil, fmt.Errorf("invalid nodeSelector in policy %q: %w", pol.Name, err)
		}
		selector = sel
	}

	resolved := s.defaults
	resolved.PolicyName = pol.Name

	if len(pol.Spec.UnhealthyConditions) > 0 {
		rules, err := ParseConditionRules(pol.Spec.UnhealthyConditions)
		if err != nil {
			return nil, fmt.Errorf("invalid unhealthyConditions in policy %q: %w", pol.Name, err)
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

	tracker := NewPoolTracker(selector, budget.UnhealthyTaintKey, budget.SuspectedTaintKey)
	tracker.SetBudgetParams(budget.MaxUnhealthyPercent, budget.MinAllowed)
	budget.Tracker = tracker
	resolved.Budget = budget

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
			cfg, err := compileDiagnosticProfile(prof, s.defaults.DefaultProfile)
			if err != nil {
				return nil, fmt.Errorf("invalid diagnostic profile %q in policy %q: %w", prof.Name, pol.Name, err)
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

	return &compiledPolicy{
		name:     pol.Name,
		priority: pol.Spec.Priority,
		selector: selector,
		tracker:  tracker,
		resolved: resolved,
	}, nil
}

func compileDiagnosticProfile(prof nhv1alpha1.DiagnosticProfile, fallback DiagnosticProfileConfig) (DiagnosticProfileConfig, error) {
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

	return DiagnosticProfileConfig{
		Name:             prof.Name,
		MatchReasons:     slices.Clone(prof.MatchReasons),
		Image:            prof.Image,
		Command:          slices.Clone(prof.Command),
		GPUCount:         prof.GPUCount,
		ShmSize:          prof.ShmSize,
		ExtraResources:   extraResources,
		AllowIPCLock:     prof.AllowIPCLock,
		HostNetwork:      prof.HostNetwork,
		ImagePullSecrets: slices.Clone(prof.ImagePullSecrets),
		TimeoutSeconds:   timeout,
		MinMetricValue:   minVal,
		MetricOperator:   op,
	}, nil
}
