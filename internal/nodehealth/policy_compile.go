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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	defaultDomainCorrelationWindow   = 2 * time.Minute
	defaultDomainCorrelationMinNodes = 3
	defaultDomainCorrelationCooldown = 10 * time.Minute
	defaultExpectedAllocatableHold   = 2 * time.Minute
	defaultRemediationStepTimeout    = 10 * time.Minute
	defaultRemediationMaxConcurrent  = 1
	defaultRemediationMaxAttempts    = 2
	defaultRemediationWindow         = 24 * time.Hour
)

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

	budget, err := resolvePolicyBudget(pol, s.defaults.Budget, selector)
	if err != nil {
		return nil, false, err
	}

	if err := compilePolicyDiagnostics(pol, &resolved, s.defaults.DefaultProfile, s.security); err != nil {
		return nil, false, err
	}

	var tracker *PoolTracker
	var prevNodes []string
	var needsReindex bool
	if existing != nil && existing.selectorKey == selectorKey {
		tracker = existing.tracker
		tracker.SetBudgetParams(budget.MaxUnhealthyPercent, budget.MinAllowed)
		tracker.SetSuspectedBudgetParams(budget.effectiveMaxSuspectedPercent(), budget.MaxSuspectedMin)
		needsReindex = existing.priority != pol.Spec.Priority
	} else {
		if existing != nil && existing.tracker != nil {
			prevNodes = existing.tracker.NodeNames()
		}
		tracker = NewPoolTracker(selector, budget.UnhealthyTaintKey, budget.SuspectedTaintKey)
		tracker.SetBudgetParams(budget.MaxUnhealthyPercent, budget.MinAllowed)
		tracker.SetSuspectedBudgetParams(budget.effectiveMaxSuspectedPercent(), budget.MaxSuspectedMin)
		needsReindex = true
	}
	budget.Tracker = tracker
	resolved.Budget = budget

	cp := &compiledPolicy{
		name:        pol.Name,
		priority:    pol.Spec.Priority,
		generation:  pol.Generation,
		selectorKey: selectorKey,
		selector:    selector,
		tracker:     tracker,
		resolved:    resolved,
	}
	if len(prevNodes) > 0 {
		cp.prevNodes.Store(&prevNodes)
	}
	return cp, needsReindex, nil
}

func applyPolicyGeneralSpecs(pol *nhv1alpha1.NodeHealthPolicy, resolved *ResolvedPolicy, sec PolicySecurityConfig) error {
	if len(pol.Spec.UnhealthyConditions) > 0 || len(pol.Spec.ConditionRules) > 0 {
		merged, err := compileMergedPolicyConditions(pol.Name, pol.Spec.UnhealthyConditions, pol.Spec.ConditionRules)
		if err != nil {
			return err
		}
		resolved.UnhealthyConditions = merged
	}
	if pol.Spec.ConditionHoldDuration != nil {
		if pol.Spec.ConditionHoldDuration.Duration < 0 {
			return fmt.Errorf("invalid conditionHoldDuration in policy %q: must be >= 0", pol.Name)
		}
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
	if err := applyPolicyAggregationAndCooldown(pol, resolved); err != nil {
		return err
	}
	return applyPolicyFailoverAndGuards(pol, resolved, sec)
}

func applyPolicyAggregationAndCooldown(pol *nhv1alpha1.NodeHealthPolicy, resolved *ResolvedPolicy) error {
	if pol.Spec.Aggregation != nil {
		if pol.Spec.Aggregation.MinDistinctTasks != nil {
			if *pol.Spec.Aggregation.MinDistinctTasks < 1 {
				return fmt.Errorf("invalid aggregation.minDistinctTasks in policy %q: must be >= 1", pol.Name)
			}
			resolved.MinDistinctTasks = int(*pol.Spec.Aggregation.MinDistinctTasks)
		}
		if pol.Spec.Aggregation.Window != nil {
			if pol.Spec.Aggregation.Window.Duration <= 0 {
				return fmt.Errorf("invalid aggregation.window in policy %q: must be > 0", pol.Name)
			}
			resolved.AggregationWindow = pol.Spec.Aggregation.Window.Duration
		}
		if pol.Spec.Aggregation.RequireDistinctNamespaces != nil {
			resolved.RequireDistinctNamespaces = *pol.Spec.Aggregation.RequireDistinctNamespaces
		}
		if len(pol.Spec.Aggregation.TrustedSources) > 0 {
			sources, err := compileTrustedSources(pol.Name, pol.Spec.Aggregation.TrustedSources)
			if err != nil {
				return err
			}
			resolved.TrustedSources = sources
		}
	}
	if pol.Spec.Cooldown != nil {
		if pol.Spec.Cooldown.DiagnosticCooldown != nil {
			if pol.Spec.Cooldown.DiagnosticCooldown.Duration < 0 {
				return fmt.Errorf("invalid cooldown.diagnosticCooldown in policy %q: must be >= 0", pol.Name)
			}
			resolved.DiagnosticCooldown = pol.Spec.Cooldown.DiagnosticCooldown.Duration
		}
		if pol.Spec.Cooldown.FlappingWindow != nil {
			if pol.Spec.Cooldown.FlappingWindow.Duration < 0 {
				return fmt.Errorf("invalid cooldown.flappingWindow in policy %q: must be >= 0", pol.Name)
			}
			resolved.FlappingWindow = pol.Spec.Cooldown.FlappingWindow.Duration
		}
		if pol.Spec.Cooldown.MaxDiagnosticsPerWindow != nil {
			if *pol.Spec.Cooldown.MaxDiagnosticsPerWindow < 0 {
				return fmt.Errorf("invalid cooldown.maxDiagnosticsPerWindow in policy %q: must be >= 0", pol.Name)
			}
			resolved.MaxDiagnosticsPerWindow = int(*pol.Spec.Cooldown.MaxDiagnosticsPerWindow)
		}
	}
	return nil
}

func applyPolicyFailoverAndGuards(pol *nhv1alpha1.NodeHealthPolicy, resolved *ResolvedPolicy, sec PolicySecurityConfig) error {
	if pol.Spec.Failover != nil {
		if pol.Spec.Failover.StandbyTargetPerTopology != nil {
			if *pol.Spec.Failover.StandbyTargetPerTopology < 0 || *pol.Spec.Failover.StandbyTargetPerTopology > 100 {
				return fmt.Errorf("invalid failover.standbyTargetPerTopology in policy %q: must be between 0 and 100", pol.Name)
			}
			resolved.StandbyTargetPerTopology = int(*pol.Spec.Failover.StandbyTargetPerTopology)
		}
		if pol.Spec.Failover.MinWorkloadPriority != nil {
			v := *pol.Spec.Failover.MinWorkloadPriority
			resolved.FailoverMinWorkloadPriority = &v
		}
	}
	if pol.Spec.Budget != nil && pol.Spec.Budget.DomainCorrelation != nil {
		dc, err := compileDomainCorrelation(pol.Name, pol.Spec.Budget.DomainCorrelation)
		if err != nil {
			return err
		}
		resolved.DomainCorrelation = dc
	}
	if pol.Spec.ExpectedAllocatable != nil {
		ea, err := compileExpectedAllocatable(pol.Name, pol.Spec.ExpectedAllocatable)
		if err != nil {
			return err
		}
		resolved.ExpectedAllocatable = ea
	}
	if pol.Spec.Remediation != nil {
		rem, err := compilePolicyRemediation(pol.Name, pol.Spec.Remediation, resolved.DrainEnabled, sec)
		if err != nil {
			return err
		}
		resolved.Remediation = rem
	}
	return nil
}

func compileDomainCorrelation(policyName string, spec *nhv1alpha1.DomainCorrelationSpec) (DomainCorrelationConfig, error) {
	if len(spec.TopologyLabels) == 0 {
		return DomainCorrelationConfig{}, fmt.Errorf("invalid budget.domainCorrelation in policy %q: topologyLabels must not be empty", policyName)
	}
	labelsList := make([]string, 0, len(spec.TopologyLabels))
	seen := make(map[string]struct{}, len(spec.TopologyLabels))
	for _, raw := range spec.TopologyLabels {
		k := strings.TrimSpace(raw)
		if errs := validation.IsQualifiedName(k); len(errs) > 0 {
			return DomainCorrelationConfig{}, fmt.Errorf("invalid budget.domainCorrelation.topologyLabels entry %q in policy %q: %s",
				raw, policyName, strings.Join(errs, "; "))
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		labelsList = append(labelsList, k)
	}
	window := defaultDomainCorrelationWindow
	if spec.Window != nil {
		if spec.Window.Duration <= 0 {
			return DomainCorrelationConfig{}, fmt.Errorf("invalid budget.domainCorrelation.window in policy %q: must be > 0", policyName)
		}
		window = spec.Window.Duration
	}
	minNodes := defaultDomainCorrelationMinNodes
	if spec.MinAffectedNodes != nil {
		if *spec.MinAffectedNodes < 2 || *spec.MinAffectedNodes > 1000 {
			return DomainCorrelationConfig{}, fmt.Errorf("invalid budget.domainCorrelation.minAffectedNodes=%d in policy %q: must be between 2 and 1000",
				*spec.MinAffectedNodes, policyName)
		}
		minNodes = int(*spec.MinAffectedNodes)
	}
	maxPct := 0
	if spec.MaxDomainPercent != nil {
		if *spec.MaxDomainPercent < 0 || *spec.MaxDomainPercent > 100 {
			return DomainCorrelationConfig{}, fmt.Errorf("invalid budget.domainCorrelation.maxDomainPercent=%d in policy %q: must be between 0 and 100",
				*spec.MaxDomainPercent, policyName)
		}
		maxPct = int(*spec.MaxDomainPercent)
	}
	cooldown := defaultDomainCorrelationCooldown
	if spec.Cooldown != nil {
		if spec.Cooldown.Duration <= 0 {
			return DomainCorrelationConfig{}, fmt.Errorf("invalid budget.domainCorrelation.cooldown in policy %q: must be > 0", policyName)
		}
		cooldown = spec.Cooldown.Duration
	}
	return DomainCorrelationConfig{
		TopologyLabels:   labelsList,
		Window:           window,
		MinAffectedNodes: minNodes,
		MaxDomainPercent: maxPct,
		Cooldown:         cooldown,
	}, nil
}

func compileExpectedAllocatable(policyName string, spec *nhv1alpha1.ExpectedAllocatableSpec) (ExpectedAllocatableConfig, error) {
	if len(spec.Resources) == 0 {
		return ExpectedAllocatableConfig{}, fmt.Errorf("invalid expectedAllocatable in policy %q: resources must not be empty", policyName)
	}
	resList := make(corev1.ResourceList, len(spec.Resources))
	for k, v := range spec.Resources {
		key := strings.TrimSpace(k)
		val := strings.TrimSpace(v)
		if key == "" || val == "" {
			return ExpectedAllocatableConfig{}, fmt.Errorf("invalid expectedAllocatable in policy %q: empty resource name or quantity", policyName)
		}
		if errs := validation.IsQualifiedName(key); len(errs) > 0 {
			return ExpectedAllocatableConfig{}, fmt.Errorf("invalid expectedAllocatable resource name %q in policy %q: %s",
				key, policyName, strings.Join(errs, "; "))
		}
		if !strings.Contains(key, "/") {
			return ExpectedAllocatableConfig{}, fmt.Errorf(
				"invalid expectedAllocatable resource %q in policy %q: only extended device resources containing '/' are supported",
				key, policyName)
		}
		qty, err := resource.ParseQuantity(val)
		if err != nil {
			return ExpectedAllocatableConfig{}, fmt.Errorf("invalid expectedAllocatable quantity %q for %q in policy %q: %w", val, key, policyName, err)
		}
		if qty.Sign() <= 0 {
			return ExpectedAllocatableConfig{}, fmt.Errorf("invalid expectedAllocatable quantity %q for %q in policy %q: must be > 0", val, key, policyName)
		}
		resList[corev1.ResourceName(key)] = qty
	}
	action := spec.Action
	switch action {
	case "":
		action = nhv1alpha1.ConditionActionUnhealthy
	case nhv1alpha1.ConditionActionUnhealthy, nhv1alpha1.ConditionActionSuspected:
	default:
		return ExpectedAllocatableConfig{}, fmt.Errorf("invalid expectedAllocatable.action %q in policy %q", action, policyName)
	}
	hold := defaultExpectedAllocatableHold
	if spec.HoldDuration != nil {
		if spec.HoldDuration.Duration < 0 {
			return ExpectedAllocatableConfig{}, fmt.Errorf("invalid expectedAllocatable.holdDuration in policy %q: must be >= 0", policyName)
		}
		hold = spec.HoldDuration.Duration
	}
	return ExpectedAllocatableConfig{
		Resources:    resList,
		Action:       action,
		HoldDuration: hold,
	}, nil
}

func compilePolicyRemediation(
	policyName string,
	spec *nhv1alpha1.RemediationSpec,
	drainEnabled bool,
	sec PolicySecurityConfig,
) (RemediationConfig, error) {
	enabled := spec.Enabled != nil && *spec.Enabled
	if enabled && !sec.EnableRemediation {
		return RemediationConfig{}, &SecurityPolicyError{
			Message: fmt.Sprintf("policy %q requests remediation.enabled=true, which is disabled by controller security policy", policyName),
		}
	}
	steps := make([]RemediationStepConfig, 0, len(spec.Steps))
	for _, st := range spec.Steps {
		switch st.Action {
		case nhv1alpha1.RemediationActionGPUReset,
			nhv1alpha1.RemediationActionRestartRuntime,
			nhv1alpha1.RemediationActionNodeReboot:
		default:
			return RemediationConfig{}, fmt.Errorf("invalid remediation step action %q in policy %q", st.Action, policyName)
		}
		timeout := defaultRemediationStepTimeout
		if st.Timeout != nil {
			if st.Timeout.Duration <= 0 {
				return RemediationConfig{}, fmt.Errorf("invalid remediation step %q timeout in policy %q: must be > 0", st.Action, policyName)
			}
			timeout = st.Timeout.Duration
		}
		steps = append(steps, RemediationStepConfig{Action: st.Action, Timeout: timeout})
	}
	if enabled && len(steps) == 0 {
		steps = []RemediationStepConfig{
			{Action: nhv1alpha1.RemediationActionGPUReset, Timeout: defaultRemediationStepTimeout},
			{Action: nhv1alpha1.RemediationActionNodeReboot, Timeout: defaultRemediationStepTimeout},
		}
	}
	reasons := make([]string, 0, len(spec.MatchReasons))
	for _, r := range spec.MatchReasons {
		if trimmed := strings.TrimSpace(r); trimmed != "" {
			reasons = append(reasons, trimmed)
		}
	}
	requireDrained := drainEnabled
	if spec.RequireDrained != nil {
		requireDrained = *spec.RequireDrained
	}
	maxConc := defaultRemediationMaxConcurrent
	if spec.MaxConcurrent != nil {
		if *spec.MaxConcurrent < 1 || *spec.MaxConcurrent > 100 {
			return RemediationConfig{}, fmt.Errorf("invalid remediation.maxConcurrent=%d in policy %q: must be between 1 and 100",
				*spec.MaxConcurrent, policyName)
		}
		maxConc = int(*spec.MaxConcurrent)
	}
	maxAttempts := defaultRemediationMaxAttempts
	if spec.MaxAttemptsPerWindow != nil {
		if *spec.MaxAttemptsPerWindow < 1 || *spec.MaxAttemptsPerWindow > 10 {
			return RemediationConfig{}, fmt.Errorf("invalid remediation.maxAttemptsPerWindow=%d in policy %q: must be between 1 and 10",
				*spec.MaxAttemptsPerWindow, policyName)
		}
		maxAttempts = int(*spec.MaxAttemptsPerWindow)
	}
	window := defaultRemediationWindow
	if spec.Window != nil {
		if spec.Window.Duration <= 0 {
			return RemediationConfig{}, fmt.Errorf("invalid remediation.window in policy %q: must be > 0", policyName)
		}
		window = spec.Window.Duration
	}
	triggerVerify := true
	if spec.TriggerVerifyAfterRemediation != nil {
		triggerVerify = *spec.TriggerVerifyAfterRemediation
	}
	return RemediationConfig{
		Enabled:                       enabled,
		Steps:                         steps,
		MatchReasons:                  reasons,
		RequireDrained:                requireDrained,
		MaxConcurrent:                 maxConc,
		MaxAttemptsPerWindow:          maxAttempts,
		Window:                        window,
		TriggerVerifyAfterRemediation: triggerVerify,
	}, nil
}

func compileMergedPolicyConditions(
	policyName string,
	unhealthyConditions []string,
	conditionRules []nhv1alpha1.ConditionPolicyRule,
) ([]ConditionRule, error) {
	legacyRules, err := ParseConditionRules(unhealthyConditions)
	if err != nil {
		return nil, fmt.Errorf("invalid unhealthyConditions in policy %q: %w", policyName, err)
	}
	structuredRules, err := CompileConditionPolicyRules(conditionRules)
	if err != nil {
		return nil, fmt.Errorf("invalid conditionRules in policy %q: %w", policyName, err)
	}
	merged := make([]ConditionRule, 0, len(legacyRules)+len(structuredRules))
	type condKey struct {
		condType corev1.NodeConditionType
		status   corev1.ConditionStatus
	}
	seenLegacy := make(map[condKey]struct{}, len(legacyRules))
	seenTypes := make(map[corev1.NodeConditionType]struct{}, len(legacyRules)+len(structuredRules))
	for _, r := range legacyRules {
		ck := condKey{condType: r.Type, status: r.UnhealthyStatus}
		if _, dup := seenLegacy[ck]; dup {
			continue
		}
		seenLegacy[ck] = struct{}{}
		seenTypes[r.Type] = struct{}{}
		merged = append(merged, r)
	}
	for _, r := range structuredRules {
		if _, conflict := seenTypes[r.Type]; conflict {
			return nil, fmt.Errorf(
				"condition type %q is specified in both unhealthyConditions and conditionRules of policy %q",
				r.Type, policyName)
		}
		seenTypes[r.Type] = struct{}{}
		merged = append(merged, r)
	}
	return merged, nil
}

func compileTrustedSources(policyName string, raw []string) ([]string, error) {
	out := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, entry := range raw {
		s := strings.TrimSpace(entry)
		if s == "" {
			return nil, fmt.Errorf("invalid aggregation.trustedSources in policy %q: empty source", policyName)
		}
		if len(s) > maxReportSourceLen {
			return nil, fmt.Errorf("invalid aggregation.trustedSources entry %q in policy %q: exceeds max length %d",
				s, policyName, maxReportSourceLen)
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out, nil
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
	if drain.PreDrainGracePeriod != nil {
		if drain.PreDrainGracePeriod.Duration < 0 {
			return fmt.Errorf("invalid drain.preDrainGracePeriod in policy %q: must be >= 0", policyName)
		}
		resolved.DrainPreGracePeriod = drain.PreDrainGracePeriod.Duration
		resolved.DrainPreGraceSet = true
	}
	if len(drain.SkipNamespaces) > 0 {
		skipNS := make([]string, 0, len(drain.SkipNamespaces))
		for _, ns := range drain.SkipNamespaces {
			trimmed := strings.TrimSpace(ns)
			if errs := validation.IsDNS1123Label(trimmed); len(errs) > 0 {
				return fmt.Errorf("invalid drain.skipNamespaces entry %q in policy %q: %s",
					ns, policyName, strings.Join(errs, "; "))
			}
			skipNS = append(skipNS, trimmed)
		}
		resolved.DrainSkipNamespaces = skipNS
	}
	return nil
}

func resolvePolicyBudget(pol *nhv1alpha1.NodeHealthPolicy, base QuarantineBudget, selector labels.Selector) (QuarantineBudget, error) {
	budget := base
	budget.PoolSelector = selector
	if base.MaxSuspectedPercent != nil {
		v := *base.MaxSuspectedPercent
		budget.MaxSuspectedPercent = &v
	}
	if pol.Spec.Budget != nil {
		if pol.Spec.Budget.MaxUnhealthyPercent != nil {
			v := int(*pol.Spec.Budget.MaxUnhealthyPercent)
			if v < 0 || v > 100 {
				return QuarantineBudget{}, fmt.Errorf(
					"invalid budget.maxUnhealthyPercent=%d in policy %q: must be between 0 and 100", v, pol.Name)
			}
			budget.MaxUnhealthyPercent = v
		}
		if pol.Spec.Budget.MinAllowed != nil {
			v := int(*pol.Spec.Budget.MinAllowed)
			if v < 0 {
				return QuarantineBudget{}, fmt.Errorf(
					"invalid budget.minAllowed=%d in policy %q: must be >= 0", v, pol.Name)
			}
			budget.MinAllowed = v
		}
		if pol.Spec.Budget.MaxSuspectedPercent != nil {
			v := int(*pol.Spec.Budget.MaxSuspectedPercent)
			if v < 0 || v > 100 {
				return QuarantineBudget{}, fmt.Errorf(
					"invalid budget.maxSuspectedPercent=%d in policy %q: must be between 0 and 100", v, pol.Name)
			}
			budget.MaxSuspectedPercent = &v
			if pol.Spec.Budget.MaxSuspectedMin == nil {
				// Reset inherited global floor when policy overrides maxSuspectedPercent explicitly.
				budget.MaxSuspectedMin = 0
			}
		}
		if pol.Spec.Budget.MaxSuspectedMin != nil {
			v := int(*pol.Spec.Budget.MaxSuspectedMin)
			if v < 0 {
				return QuarantineBudget{}, fmt.Errorf(
					"invalid budget.maxSuspectedMin=%d in policy %q: must be >= 0", v, pol.Name)
			}
			if budget.MaxSuspectedPercent == nil {
				return QuarantineBudget{}, fmt.Errorf(
					"invalid budget.maxSuspectedMin=%d in policy %q: requires budget.maxSuspectedPercent (or global --max-suspected-percent) to be set",
					v, pol.Name)
			}
			budget.MaxSuspectedMin = v
		}
		if pol.Spec.Budget.MaxSuspectedPercent != nil && budget.MaxUnhealthyPercent > 0 {
			susPct := int(*pol.Spec.Budget.MaxSuspectedPercent)
			if susPct > budget.MaxUnhealthyPercent && susPct != 100 {
				return QuarantineBudget{}, fmt.Errorf(
					"invalid budget.maxSuspectedPercent=%d in policy %q: must be <= effective maxUnhealthyPercent (%d) or 100",
					susPct, pol.Name, budget.MaxUnhealthyPercent)
			}
		}
	}
	return budget, nil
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

	timeout, pendingTimeout, startTimeout, imagePullGrace, err := compileDiagnosticTimeouts(prof, fallback)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}

	if prof.GPUCount < 0 {
		return DiagnosticProfileConfig{}, fmt.Errorf("invalid gpuCount %d: must be >= 0", prof.GPUCount)
	}

	priorityClassName, accelRes, runtimeClassName, pullSecrets, err := compileProfilePodSettings(prof, fallback)
	if err != nil {
		return DiagnosticProfileConfig{}, err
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

	peerMode, peerFallback, peerPort, err := compileProfilePeerSettings(prof)
	if err != nil {
		return DiagnosticProfileConfig{}, err
	}

	return DiagnosticProfileConfig{
		Name:                  prof.Name,
		MatchReasons:          slices.Clone(prof.MatchReasons),
		Image:                 prof.Image,
		Command:               slices.Clone(prof.Command),
		Args:                  slices.Clone(prof.Args),
		GPUCount:              prof.GPUCount,
		AcceleratorResource:   accelRes,
		RuntimeClassName:      runtimeClassName,
		CPULimit:              cpuLimit,
		MemoryLimit:           memoryLimit,
		TmpSizeLimit:          tmpSizeLimit,
		ShmSize:               shmSize,
		StorageTestPath:       prof.StorageTestPath,
		Env:                   envMap,
		ExtraResources:        extraResources,
		AllowIPCLock:          prof.AllowIPCLock,
		HostNetwork:           prof.HostNetwork,
		RunAsNonRoot:          runAsNonRoot,
		RunAsUser:             runAsUser,
		ImagePullSecrets:      pullSecrets,
		PriorityClassName:     priorityClassName,
		PendingTimeoutSeconds: pendingTimeout,
		StartTimeoutSeconds:   startTimeout,
		ImagePullGraceSeconds: imagePullGrace,
		TimeoutSeconds:        timeout,
		MetricRules:           metricRules,
		MinMetricValue:        minVal,
		MetricOperator:        op,
		PeerMode:              peerMode,
		PeerFallbackMode:      peerFallback,
		PeerPort:              peerPort,
	}, nil
}

func compileProfilePodSettings(
	prof nhv1alpha1.DiagnosticProfile,
	fallback DiagnosticProfileConfig,
) (priorityClassName, accelRes, runtimeClassName string, pullSecrets []string, err error) {
	priorityClassName = strings.TrimSpace(prof.PriorityClassName)
	if priorityClassName == "" {
		priorityClassName = strings.TrimSpace(fallback.PriorityClassName)
	}
	if priorityClassName != "" {
		if errs := validation.IsDNS1123Subdomain(priorityClassName); len(errs) > 0 {
			return "", "", "", nil, fmt.Errorf("invalid priorityClassName %q: %s",
				priorityClassName, strings.Join(errs, "; "))
		}
		if priorityClassName == "system-node-critical" || priorityClassName == "system-cluster-critical" {
			return "", "", "", nil, &SecurityPolicyError{
				Message: fmt.Sprintf("diagnostic profile %q requests forbidden critical priorityClassName %q",
					prof.Name, priorityClassName),
			}
		}
	}

	accelRes = strings.TrimSpace(prof.AcceleratorResource)
	if accelRes == "" {
		accelRes = strings.TrimSpace(fallback.AcceleratorResource)
	}
	if accelRes == "" {
		accelRes = DefaultAcceleratorResource
	}
	if errs := validation.IsQualifiedName(accelRes); len(errs) > 0 {
		return "", "", "", nil, fmt.Errorf("invalid acceleratorResource %q: %s",
			accelRes, strings.Join(errs, "; "))
	}
	if !strings.Contains(accelRes, "/") {
		return "", "", "", nil, &SecurityPolicyError{
			Message: fmt.Sprintf(
				"diagnostic profile %q requests non-extended acceleratorResource %q, which is forbidden by controller security policy",
				prof.Name, accelRes),
		}
	}

	runtimeClassName = strings.TrimSpace(prof.RuntimeClassName)
	if runtimeClassName == "" {
		runtimeClassName = strings.TrimSpace(fallback.RuntimeClassName)
	}
	if runtimeClassName != "" {
		if errs := validation.IsDNS1123Subdomain(runtimeClassName); len(errs) > 0 {
			return "", "", "", nil, fmt.Errorf("invalid runtimeClassName %q: %s",
				runtimeClassName, strings.Join(errs, "; "))
		}
	}

	if len(prof.ImagePullSecrets) > 0 {
		pullSecrets = make([]string, 0, len(prof.ImagePullSecrets))
		for _, secretName := range prof.ImagePullSecrets {
			trimmed := strings.TrimSpace(secretName)
			if errs := validation.IsDNS1123Subdomain(trimmed); len(errs) > 0 {
				return "", "", "", nil, fmt.Errorf("invalid imagePullSecret %q: %s",
					secretName, strings.Join(errs, "; "))
			}
			pullSecrets = append(pullSecrets, trimmed)
		}
	} else if len(fallback.ImagePullSecrets) > 0 {
		pullSecrets = slices.Clone(fallback.ImagePullSecrets)
	}
	return priorityClassName, accelRes, runtimeClassName, pullSecrets, nil
}

func compileProfilePeerSettings(prof nhv1alpha1.DiagnosticProfile) (mode, fallback string, port int32, err error) {
	mode = strings.TrimSpace(prof.PeerMode)
	switch mode {
	case "", DiagnosticPeerModeSingleNode:
		mode = DiagnosticPeerModeSingleNode
	case DiagnosticPeerModeGoldenPeer:
	default:
		return "", "", 0, fmt.Errorf("invalid peerMode %q: must be %q or %q",
			mode, DiagnosticPeerModeSingleNode, DiagnosticPeerModeGoldenPeer)
	}
	fallback = strings.TrimSpace(prof.PeerFallbackMode)
	switch fallback {
	case "", PeerFallbackModeLocal:
		fallback = PeerFallbackModeLocal
	case PeerFallbackModeInconclusive:
	default:
		return "", "", 0, fmt.Errorf("invalid peerFallbackMode %q: must be %q or %q",
			fallback, PeerFallbackModeLocal, PeerFallbackModeInconclusive)
	}
	port = prof.PeerPort
	if port < 0 || port > 65535 {
		return "", "", 0, fmt.Errorf("invalid peerPort %d: must be between 0 and 65535", port)
	}
	if port == 0 {
		port = DefaultGoldenPeerPort
	}
	return mode, fallback, port, nil
}

func compileDiagnosticTimeouts(
	prof nhv1alpha1.DiagnosticProfile,
	fallback DiagnosticProfileConfig,
) (timeout, pendingTimeout, startTimeout, imagePullGrace int64, err error) {
	timeout = prof.TimeoutSeconds
	if timeout < 0 || timeout > 86400 {
		return 0, 0, 0, 0, fmt.Errorf("invalid timeoutSeconds %d: must be between 0 and 86400", timeout)
	}
	if timeout == 0 {
		timeout = fallback.TimeoutSeconds
	}
	pendingTimeout = prof.PendingTimeoutSeconds
	if pendingTimeout < 0 || pendingTimeout > 3600 {
		return 0, 0, 0, 0, fmt.Errorf("invalid pendingTimeoutSeconds %d: must be between 0 and 3600", pendingTimeout)
	}
	if pendingTimeout == 0 {
		pendingTimeout = fallback.PendingTimeoutSeconds
	}
	startTimeout = fallback.StartTimeoutSeconds
	if prof.StartTimeoutSeconds != nil {
		if *prof.StartTimeoutSeconds < 0 || *prof.StartTimeoutSeconds > 86400 {
			return 0, 0, 0, 0, fmt.Errorf("invalid startTimeoutSeconds %d: must be between 0 and 86400", *prof.StartTimeoutSeconds)
		}
		startTimeout = *prof.StartTimeoutSeconds
	}
	imagePullGrace = fallback.ImagePullGraceSeconds
	if prof.ImagePullGraceSeconds != nil {
		if *prof.ImagePullGraceSeconds < 0 || *prof.ImagePullGraceSeconds > 3600 {
			return 0, 0, 0, 0, fmt.Errorf("invalid imagePullGraceSeconds %d: must be between 0 and 3600", *prof.ImagePullGraceSeconds)
		}
		imagePullGrace = *prof.ImagePullGraceSeconds
	}
	return timeout, pendingTimeout, startTimeout, imagePullGrace, nil
}

func validateProfileSecurity(prof nhv1alpha1.DiagnosticProfile, sec PolicySecurityConfig) error {
	if prof.Image != "" {
		if err := ValidateDiagnosticImage(prof.Image); err != nil {
			return err
		}
	}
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
		if !MatchesAllowedImagePrefix(prof.Image, sec.AllowedImagePrefixes) {
			return &SecurityPolicyError{
				Message: fmt.Sprintf("diagnostic profile %q image %q does not match any allowed image prefix", prof.Name, prof.Image),
			}
		}
	}
	if prof.StorageTestPath != "" {
		if err := ValidateDiagnosticHostPath(prof.StorageTestPath); err != nil {
			return err
		}
		if !MatchesAllowedHostPathPrefix(prof.StorageTestPath, sec.AllowedHostPathPrefixes) {
			return &SecurityPolicyError{
				Message: fmt.Sprintf("diagnostic profile %q storageTestPath %q is not permitted by controller allowed hostPath prefixes",
					prof.Name, prof.StorageTestPath),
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
	reqQty, err := resource.ParseQuantity(reqStr)
	if err != nil {
		return err
	}
	if reqQty.Sign() == 0 {
		if allowZero {
			return nil
		}
		return &SecurityPolicyError{
			Message: fmt.Sprintf("diagnostic profile %q sets %s=%q, which would disable the controller resource ceiling (%s)",
				profileName, field, requested, ceilStr),
		}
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
		if errs := validation.IsQualifiedName(key); len(errs) > 0 {
			return nil, fmt.Errorf("invalid extraResource key %q: %s", key, strings.Join(errs, "; "))
		}
		if !strings.Contains(key, "/") &&
			corev1.ResourceName(key) != corev1.ResourceCPU &&
			corev1.ResourceName(key) != corev1.ResourceMemory {
			return nil, &SecurityPolicyError{
				Message: fmt.Sprintf("extraResource %q must be an extended resource (containing '/') or ceiling-checked cpu/memory", key),
			}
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
		if v < 0 {
			return 0, "", fmt.Errorf("invalid minMetricValue %q: must be >= 0", prof.MinMetricValue)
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
		if key == "" || len(key) > maxEnvKeyLen || len(validation.IsEnvVarName(key)) > 0 {
			return nil, fmt.Errorf("invalid env key %q", k)
		}
		if len(v) > maxEnvValueLen {
			return nil, fmt.Errorf("env %q value exceeds max length %d", key, maxEnvValueLen)
		}
		if strings.IndexByte(v, 0) >= 0 {
			return nil, fmt.Errorf("env %q value contains NUL byte", key)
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
