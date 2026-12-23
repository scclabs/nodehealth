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

// Package nodehealth implements the standalone cluster-level node health
// controller (L1 deterministic NPD/DCGM quarantine, L2 suspected report
// aggregation with blast-radius cap, and L3 active diagnostic benchmark
// verification).
package nodehealth

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	// DefaultAnnotationPrefix is the common label/annotation prefix owned by nodehealth.
	DefaultAnnotationPrefix = "nodehealth.scclabs.dev/"

	// DefaultUnhealthyTaintKey is applied to confirmed unhealthy nodes.
	DefaultUnhealthyTaintKey = "scclabs.dev/node-unhealthy"

	// DefaultSuspectedTaintKey is applied while a suspected node undergoes diagnostic verification.
	DefaultSuspectedTaintKey = "scclabs.dev/node-suspected"

	// ReportLabel links a diagnostic batch Job and its Pod back to the owning NodeReport.
	ReportLabel = DefaultAnnotationPrefix + "report"

	// NodeLabel identifies the target Node of a diagnostic batch Job for per-node deduplication.
	NodeLabel = DefaultAnnotationPrefix + "node"

	// ManagedByLabel scopes the controller-runtime cache for diagnostic Jobs and Pods.
	ManagedByLabel = DefaultAnnotationPrefix + "managed-by"

	// ManagedByValue is the value of ManagedByLabel on controller-owned diagnostic objects.
	ManagedByValue = "nodehealth-controller"

	// ReportFinalizer ensures suspected taints are cleaned up if an active report is deleted.
	ReportFinalizer = DefaultAnnotationPrefix + "finalizer"

	// TaintValueTrue is the default value written to quarantine taints.
	TaintValueTrue = "true"

	// ExemptAnnotation exempts a node from automatic L1/L2/L3 quarantine when set to "true".
	ExemptAnnotation = DefaultAnnotationPrefix + "exempt"

	// AutoVerifyAnnotation requests an automatic post-onboarding Verify NodeReport
	// when a node joins with the permanent unhealthy taint and --enable-auto-verify is set.
	AutoVerifyAnnotation = DefaultAnnotationPrefix + "auto-verify"

	// QuarantineReasonAnnotation records the fault reason that triggered node quarantine.
	QuarantineReasonAnnotation = DefaultAnnotationPrefix + "quarantine-reason"

	// QuarantineSourceAnnotation records the controller layer or report that triggered quarantine.
	QuarantineSourceAnnotation = DefaultAnnotationPrefix + "quarantine-source"

	// QuarantinedAtAnnotation records the RFC3339 timestamp when quarantine was applied.
	QuarantinedAtAnnotation = DefaultAnnotationPrefix + "quarantined-at"

	// LastClearedAtAnnotation records the RFC3339 timestamp of the last Cleared diagnostic verdict.
	LastClearedAtAnnotation = DefaultAnnotationPrefix + "last-cleared-at"

	// DiagHistoryAnnotation stores comma-separated RFC3339 timestamps of recent diagnostic clearances.
	DiagHistoryAnnotation = DefaultAnnotationPrefix + "diag-history"

	// LastPatrolledAtAnnotation records the RFC3339 timestamp of the last Cleared idle-node Patrol run.
	LastPatrolledAtAnnotation = DefaultAnnotationPrefix + "last-patrolled-at"

	// EvidenceSourceAnnotation records the evidence provenance forwarded onto a bridged NodeReport
	// (e.g. "tenant-pod" from training.scclabs.dev/evidence-source).
	EvidenceSourceAnnotation = DefaultAnnotationPrefix + "evidence-source"

	// ManualInterventionAnnotation records why a suspected node requires operator
	// intervention (e.g. DiagnosticImagePullFailed or DiagnosticPendingTimeout)
	// after a diagnostic Job could not run, preventing repeated failed Job loops.
	ManualInterventionAnnotation = DefaultAnnotationPrefix + "manual-intervention-reason"

	// L1ConditionReportSource identifies Suspected NodeReports created by L1
	// NodeConditionReconciler for QuarantineSuspected condition rules.
	L1ConditionReportSource = "nodehealth-l1-condition"

	// StragglerDetectorReportSource identifies Suspected NodeReports created by
	// the optional nodehealth-straggler peer-group outlier detector.
	StragglerDetectorReportSource = "nodehealth-straggler"

	// RemediationReportSource identifies post-remediation Verify NodeReports
	// created automatically by NodeRemediationReconciler.
	RemediationReportSource = "nodehealth-remediation"

	// RemediationActionAnnotation communicates the requested remediation step
	// action (GPUReset, RestartRuntime, NodeReboot) to external remediation agents.
	RemediationActionAnnotation = DefaultAnnotationPrefix + "remediation-action"

	// RemediationStateAnnotation tracks the decoupled remediation lifecycle state
	// (Requested, InProgress, Succeeded, Failed, Verifying, Exhausted).
	RemediationStateAnnotation = DefaultAnnotationPrefix + "remediation-state"

	// RemediationStepAnnotation records the zero-based ladder index of the active remediation step.
	RemediationStepAnnotation = DefaultAnnotationPrefix + "remediation-step"

	// RemediationRequestedAtAnnotation records the RFC3339 timestamp when the active step was requested.
	RemediationRequestedAtAnnotation = DefaultAnnotationPrefix + "remediation-requested-at"

	// RemediationHistoryAnnotation stores comma-separated RFC3339 timestamps of recent
	// remediation attempts within the anti-loop window (preserved across taint clears).
	RemediationHistoryAnnotation = DefaultAnnotationPrefix + "remediation-history"

	// RemediationVerifyReportAnnotation links an in-flight Verifying state to its Verify NodeReport name.
	RemediationVerifyReportAnnotation = DefaultAnnotationPrefix + "remediation-verify-report"

	// RepairRequiredAnnotation marks an unhealthy Node whose automated remediation
	// ladder was exhausted and now requires physical hardware repair / RMA.
	RepairRequiredAnnotation = DefaultAnnotationPrefix + "repair-required"

	controlPlaneRoleLabel = "node-role.kubernetes.io/control-plane"
	legacyMasterRoleLabel = "node-role.kubernetes.io/master"
)

// ResolveTaintKey returns key when non-empty, otherwise fallback.
func ResolveTaintKey(key, fallback string) string {
	if key != "" {
		return key
	}
	return fallback
}

// IsControlPlaneNode reports whether node carries a Kubernetes control-plane or master role label.
func IsControlPlaneNode(node *corev1.Node) bool {
	if node == nil || len(node.Labels) == 0 {
		return false
	}
	if _, ok := node.Labels[controlPlaneRoleLabel]; ok {
		return true
	}
	_, ok := node.Labels[legacyMasterRoleLabel]
	return ok
}

// IsExemptNode reports whether node carries the quarantine exemption annotation set to "true".
func IsExemptNode(node *corev1.Node) bool {
	if node == nil || len(node.Annotations) == 0 {
		return false
	}
	return node.Annotations[ExemptAnnotation] == annotationValueTrue
}

// IsAutoVerifyNode reports whether node carries the onboarding auto-verify annotation set to "true".
func IsAutoVerifyNode(node *corev1.Node) bool {
	if node == nil || len(node.Annotations) == 0 {
		return false
	}
	return node.Annotations[AutoVerifyAnnotation] == annotationValueTrue
}

// ManualInterventionReason returns the non-empty manual intervention reason
// annotation recorded on node, or empty string when absent.
func ManualInterventionReason(node *corev1.Node) string {
	if node == nil || len(node.Annotations) == 0 {
		return ""
	}
	return strings.TrimSpace(node.Annotations[ManualInterventionAnnotation])
}

// NeedsManualIntervention reports whether node is flagged for manual operator intervention.
func NeedsManualIntervention(node *corev1.Node) bool {
	return ManualInterventionReason(node) != ""
}

// SetManualInterventionAnnotation records reason in ManualInterventionAnnotation,
// returning true if the annotation value changed.
func SetManualInterventionAnnotation(node *corev1.Node, reason string) bool {
	if node == nil {
		return false
	}
	trimmed := strings.TrimSpace(reason)
	if trimmed == "" {
		return false
	}
	if node.Annotations == nil {
		node.Annotations = make(map[string]string, 1)
	}
	if node.Annotations[ManualInterventionAnnotation] == trimmed {
		return false
	}
	node.Annotations[ManualInterventionAnnotation] = trimmed
	return true
}

// ClearManualInterventionAnnotation removes ManualInterventionAnnotation from node,
// returning true if it was present.
func ClearManualInterventionAnnotation(node *corev1.Node) bool {
	if node == nil || len(node.Annotations) == 0 {
		return false
	}
	if _, exists := node.Annotations[ManualInterventionAnnotation]; !exists {
		return false
	}
	delete(node.Annotations, ManualInterventionAnnotation)
	return true
}

// SetQuarantineAnnotations writes quarantine provenance annotations on node,
// returning true if any annotation was added or modified.
func SetQuarantineAnnotations(node *corev1.Node, reason, source string, now time.Time) bool {
	if node == nil {
		return false
	}
	if node.Annotations == nil {
		node.Annotations = make(map[string]string, 3)
	}
	changed := false
	if node.Annotations[QuarantineReasonAnnotation] != reason {
		node.Annotations[QuarantineReasonAnnotation] = reason
		changed = true
	}
	if node.Annotations[QuarantineSourceAnnotation] != source {
		node.Annotations[QuarantineSourceAnnotation] = source
		changed = true
	}
	ts := now.UTC().Format(time.RFC3339)
	if node.Annotations[QuarantinedAtAnnotation] == "" || changed {
		if node.Annotations[QuarantinedAtAnnotation] != ts {
			node.Annotations[QuarantinedAtAnnotation] = ts
			changed = true
		}
	}
	return changed
}

// ClearQuarantineAnnotations removes quarantine provenance annotations from node,
// returning true if any annotation was removed.
func ClearQuarantineAnnotations(node *corev1.Node) bool {
	if node == nil || len(node.Annotations) == 0 {
		return false
	}
	changed := false
	for _, key := range []string{
		QuarantineReasonAnnotation,
		QuarantineSourceAnnotation,
		QuarantinedAtAnnotation,
		ManualInterventionAnnotation,
		FailoverVictimAnnotation,
		FailoverVictimPriorityAnnotation,
		FailoverAllocatedAnnotation,
		RemediationActionAnnotation,
		RemediationStateAnnotation,
		RemediationStepAnnotation,
		RemediationRequestedAtAnnotation,
		RemediationVerifyReportAnnotation,
		RepairRequiredAnnotation,
	} {
		if _, exists := node.Annotations[key]; exists {
			delete(node.Annotations, key)
			changed = true
		}
	}
	return changed
}

// ClearRemediationTransientAnnotations removes active remediation state annotations
// while preserving RemediationHistoryAnnotation for anti-loop accounting.
func ClearRemediationTransientAnnotations(node *corev1.Node) bool {
	if node == nil || len(node.Annotations) == 0 {
		return false
	}
	changed := false
	for _, key := range []string{
		RemediationActionAnnotation,
		RemediationStateAnnotation,
		RemediationStepAnnotation,
		RemediationRequestedAtAnnotation,
		RemediationVerifyReportAnnotation,
		RepairRequiredAnnotation,
	} {
		if _, exists := node.Annotations[key]; exists {
			delete(node.Annotations, key)
			changed = true
		}
	}
	return changed
}

// RecordRemediationAttempt appends now to RemediationHistoryAnnotation, pruning
// timestamps older than window.
func RecordRemediationAttempt(node *corev1.Node, now time.Time, window time.Duration, maxKeep int) {
	if node == nil {
		return
	}
	if node.Annotations == nil {
		node.Annotations = make(map[string]string, 1)
	}
	nowUTC := now.UTC()
	nowStr := nowUTC.Format(time.RFC3339)
	var kept []string
	if raw := strings.TrimSpace(node.Annotations[RemediationHistoryAnnotation]); raw != "" {
		for entry := range strings.SplitSeq(raw, ",") {
			s := strings.TrimSpace(entry)
			if s == "" {
				continue
			}
			ts, err := time.Parse(time.RFC3339, s)
			if err != nil {
				continue
			}
			if window > 0 && nowUTC.Sub(ts) > window {
				continue
			}
			kept = append(kept, ts.UTC().Format(time.RFC3339))
		}
	}
	kept = append(kept, nowStr)
	if maxKeep > 0 && len(kept) > maxKeep {
		kept = kept[len(kept)-maxKeep:]
	}
	node.Annotations[RemediationHistoryAnnotation] = strings.Join(kept, ",")
}

// RecentRemediationCount counts timestamps in RemediationHistoryAnnotation within window of now.
func RecentRemediationCount(node *corev1.Node, now time.Time, window time.Duration) int {
	if node == nil || len(node.Annotations) == 0 {
		return 0
	}
	raw := strings.TrimSpace(node.Annotations[RemediationHistoryAnnotation])
	if raw == "" {
		return 0
	}
	nowUTC := now.UTC()
	count := 0
	for entry := range strings.SplitSeq(raw, ",") {
		s := strings.TrimSpace(entry)
		if s == "" {
			continue
		}
		ts, err := time.Parse(time.RFC3339, s)
		if err != nil {
			continue
		}
		if window <= 0 || nowUTC.Sub(ts) <= window {
			count++
		}
	}
	return count
}

// RecordDiagnosticClear records the clearance timestamp in LastClearedAtAnnotation
// and appends it to the pruned comma-separated DiagHistoryAnnotation.
func RecordDiagnosticClear(node *corev1.Node, now time.Time, window time.Duration, maxKeep int) {
	if node == nil {
		return
	}
	if node.Annotations == nil {
		node.Annotations = make(map[string]string, 2)
	}
	nowUTC := now.UTC()
	nowStr := nowUTC.Format(time.RFC3339)
	node.Annotations[LastClearedAtAnnotation] = nowStr

	var kept []string
	if raw := strings.TrimSpace(node.Annotations[DiagHistoryAnnotation]); raw != "" {
		for entry := range strings.SplitSeq(raw, ",") {
			s := strings.TrimSpace(entry)
			if s == "" {
				continue
			}
			ts, err := time.Parse(time.RFC3339, s)
			if err != nil {
				continue
			}
			if window > 0 && nowUTC.Sub(ts) > window {
				continue
			}
			kept = append(kept, ts.UTC().Format(time.RFC3339))
		}
	}
	kept = append(kept, nowStr)
	if maxKeep > 0 && len(kept) > maxKeep {
		kept = kept[len(kept)-maxKeep:]
	}
	node.Annotations[DiagHistoryAnnotation] = strings.Join(kept, ",")
}

// RecentDiagnosticCount counts timestamps in DiagHistoryAnnotation within window of now.
func RecentDiagnosticCount(node *corev1.Node, now time.Time, window time.Duration) int {
	if node == nil || len(node.Annotations) == 0 {
		return 0
	}
	raw := strings.TrimSpace(node.Annotations[DiagHistoryAnnotation])
	if raw == "" {
		return 0
	}
	nowUTC := now.UTC()
	count := 0
	for entry := range strings.SplitSeq(raw, ",") {
		s := strings.TrimSpace(entry)
		if s == "" {
			continue
		}
		ts, err := time.Parse(time.RFC3339, s)
		if err != nil {
			continue
		}
		if window <= 0 || nowUTC.Sub(ts) <= window {
			count++
		}
	}
	return count
}

// LastClearedAt parses LastClearedAtAnnotation on node, if present and valid.
func LastClearedAt(node *corev1.Node) (time.Time, bool) {
	if node == nil || len(node.Annotations) == 0 {
		return time.Time{}, false
	}
	raw := strings.TrimSpace(node.Annotations[LastClearedAtAnnotation])
	if raw == "" {
		return time.Time{}, false
	}
	ts, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}
	return ts, true
}

// LastPatrolledAt parses LastPatrolledAtAnnotation on node, if present and valid.
func LastPatrolledAt(node *corev1.Node) (time.Time, bool) {
	if node == nil || len(node.Annotations) == 0 {
		return time.Time{}, false
	}
	raw := strings.TrimSpace(node.Annotations[LastPatrolledAtAnnotation])
	if raw == "" {
		return time.Time{}, false
	}
	ts, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}
	return ts, true
}

// RecordPatrolPass writes only LastPatrolledAtAnnotation on node without
// modifying DiagHistoryAnnotation so routine idle patrols never trigger
// flapping protection.
func RecordPatrolPass(node *corev1.Node, now time.Time) {
	if node == nil {
		return
	}
	if node.Annotations == nil {
		node.Annotations = make(map[string]string, 1)
	}
	node.Annotations[LastPatrolledAtAnnotation] = now.UTC().Format(time.RFC3339)
}

// BudgetLimit computes the maximum number of nodes allowed to be quarantined for a pool of size total.
// An explicit maxPercent of 0 permits 0% (honoring only minAllowed, enabling either a complete
// quarantine freeze with minAllowed=0 or an exact fixed node cap). Negative maxPercent falls back to 5%.
func BudgetLimit(total, maxPercent, minAllowed int) (allowed, pct int) {
	pct = maxPercent
	if pct < 0 {
		pct = 5
	}
	if pct > 100 {
		pct = 100
	}
	floor := max(minAllowed, 0)
	if pct == 0 {
		return floor, 0
	}
	// Ceiling division ensures a non-zero percentage always permits at least 1
	// node in a non-empty pool even when MinAllowed is 0.
	return max((total*pct+99)/100, floor), pct
}

// SuspectedBudgetLimit computes the effective maximum number of nodes that may
// hold the suspected taint simultaneously within a pool whose overall
// quarantine cap is totalLimit.
//
// A negative maxSuspectedPercent disables the separate suspected sub-cap so
// suspected nodes share totalLimit (capped=false). Non-negative values (0..100)
// compute a ceiling/floor sub-cap using BudgetLimit semantics and clamp the
// result to totalLimit so suspected quota can never exceed the overall
// blast-radius budget.
func SuspectedBudgetLimit(total, totalLimit, maxSuspectedPercent, maxSuspectedMin int) (allowed int, capped bool) {
	if totalLimit <= 0 {
		return 0, maxSuspectedPercent >= 0
	}
	if maxSuspectedPercent < 0 {
		return totalLimit, false
	}
	raw, _ := BudgetLimit(total, maxSuspectedPercent, maxSuspectedMin)
	if raw > totalLimit {
		return totalLimit, true
	}
	return raw, true
}

// QuarantineTier distinguishes permanent confirmed-unhealthy quarantines
// (L1 deterministic conditions, L2 Confirmed reports, L3 Patrol failure) from
// temporary suspected quarantines (L2 Suspected reports awaiting active
// diagnostic verification) when enforcing per-pool suspected sub-budgets.
type QuarantineTier uint8

const (
	// QuarantineTierUnhealthy represents a high-priority confirmed/L1 quarantine,
	// bounded only by the pool's overall quarantine budget.
	QuarantineTierUnhealthy QuarantineTier = iota
	// QuarantineTierSuspected represents a temporary L2 suspected quarantine,
	// bounded by both the pool's overall budget and its optional suspected sub-cap.
	QuarantineTierSuspected
)

const (
	budgetBlockScopeTotal     = "total"
	budgetBlockScopeSuspected = "suspected"
)

// ConditionRule matches a deterministic NodeCondition marking a node unhealthy
// or suspected. Format: "ConditionType" (unhealthy when True) or
// "ConditionType=True|False|Unknown".
type ConditionRule struct {
	Type            corev1.NodeConditionType
	UnhealthyStatus corev1.ConditionStatus
	Action          nhv1alpha1.ConditionAction
	HoldDuration    *time.Duration
	ReportReason    string
}

// EffectiveAction returns ConditionActionSuspected only when explicitly set,
// otherwise ConditionActionUnhealthy.
func (r ConditionRule) EffectiveAction() nhv1alpha1.ConditionAction {
	if r.Action == nhv1alpha1.ConditionActionSuspected {
		return nhv1alpha1.ConditionActionSuspected
	}
	return nhv1alpha1.ConditionActionUnhealthy
}

// EffectiveHoldDuration returns the per-rule hold duration if configured, else fallback.
func (r ConditionRule) EffectiveHoldDuration(fallback time.Duration) time.Duration {
	if r.HoldDuration != nil {
		return *r.HoldDuration
	}
	return fallback
}

// EffectiveReportReason returns ReportReason when set, otherwise string(Type).
func (r ConditionRule) EffectiveReportReason() string {
	if trimmed := strings.TrimSpace(r.ReportReason); trimmed != "" {
		return trimmed
	}
	return string(r.Type)
}

// ParseConditionRules parses comma-split rule entries with strict status validation.
func ParseConditionRules(entries []string) ([]ConditionRule, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	rules := make([]ConditionRule, 0, len(entries))
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		condType, statusStr, hasEq := strings.Cut(s, "=")
		condType = strings.TrimSpace(condType)
		if condType == "" {
			return nil, fmt.Errorf("invalid condition rule %q: empty condition type", raw)
		}
		status := corev1.ConditionTrue
		if hasEq {
			var err error
			status, err = parseConditionStatus(statusStr, raw)
			if err != nil {
				return nil, err
			}
		}
		rules = append(rules, ConditionRule{
			Type:            corev1.NodeConditionType(condType),
			UnhealthyStatus: status,
			Action:          nhv1alpha1.ConditionActionUnhealthy,
		})
	}
	return rules, nil
}

func parseConditionStatus(statusStr, raw string) (corev1.ConditionStatus, error) {
	switch strings.ToLower(strings.TrimSpace(statusStr)) {
	case "", "true":
		return corev1.ConditionTrue, nil
	case "false":
		return corev1.ConditionFalse, nil
	case "unknown":
		return corev1.ConditionUnknown, nil
	default:
		return "", fmt.Errorf("invalid condition rule %q: status must be True, False, or Unknown", raw)
	}
}

// CompileConditionPolicyRules compiles structured NodeHealthPolicy conditionRules.
func CompileConditionPolicyRules(policyRules []nhv1alpha1.ConditionPolicyRule) ([]ConditionRule, error) {
	if len(policyRules) == 0 {
		return nil, nil
	}
	rules := make([]ConditionRule, 0, len(policyRules))
	seen := make(map[corev1.NodeConditionType]struct{}, len(policyRules))
	for _, pr := range policyRules {
		condType := corev1.NodeConditionType(strings.TrimSpace(pr.Type))
		if condType == "" {
			return nil, fmt.Errorf("invalid conditionRule: empty condition type")
		}
		if _, dup := seen[condType]; dup {
			return nil, fmt.Errorf("duplicate conditionRule for type %q", condType)
		}
		seen[condType] = struct{}{}

		status, err := parseConditionStatus(pr.UnhealthyStatus, pr.Type)
		if err != nil {
			return nil, err
		}

		action := pr.Action
		switch action {
		case "":
			action = nhv1alpha1.ConditionActionUnhealthy
		case nhv1alpha1.ConditionActionUnhealthy, nhv1alpha1.ConditionActionSuspected:
		default:
			return nil, fmt.Errorf("invalid conditionRule %q action %q: must be %q or %q",
				condType, action, nhv1alpha1.ConditionActionUnhealthy, nhv1alpha1.ConditionActionSuspected)
		}

		var hold *time.Duration
		if pr.HoldDuration != nil {
			if pr.HoldDuration.Duration < 0 {
				return nil, fmt.Errorf("invalid conditionRule %q holdDuration: must be >= 0", condType)
			}
			d := pr.HoldDuration.Duration
			hold = &d
		}

		reason := sanitizeSingleLine(pr.ReportReason, maxReportReasonLen)
		rules = append(rules, ConditionRule{
			Type:            condType,
			UnhealthyStatus: status,
			Action:          action,
			HoldDuration:    hold,
			ReportReason:    reason,
		})
	}
	return rules, nil
}

// MatchedCondition pairs a matched ConditionRule with the triggering NodeCondition.
type MatchedCondition struct {
	Rule ConditionRule
	Cond corev1.NodeCondition
}

// ConditionEvaluation summarizes all matched L1 rules on a Node, separating
// ready-to-act QuarantineUnhealthy and QuarantineSuspected rules from rules
// still waiting for their holdDuration to elapse.
type ConditionEvaluation struct {
	ReadyUnhealthy    *MatchedCondition
	UnhealthyWait     time.Duration
	ReadySuspected    *MatchedCondition
	ReadySuspectedAll []MatchedCondition
	SuspectedWait     time.Duration
}

// AnyMatched reports whether any configured condition rule matched the Node.
func (e ConditionEvaluation) AnyMatched() bool {
	return e.ReadyUnhealthy != nil || e.UnhealthyWait > 0 ||
		e.ReadySuspected != nil || e.SuspectedWait > 0
}

// HasUnhealthyMatch reports whether any QuarantineUnhealthy rule matched the Node.
func (e ConditionEvaluation) HasUnhealthyMatch() bool {
	return e.ReadyUnhealthy != nil || e.UnhealthyWait > 0
}

func earlierCondition(a, b corev1.NodeCondition) bool {
	if b.LastTransitionTime.IsZero() {
		return false
	}
	if a.LastTransitionTime.IsZero() {
		return true
	}
	return a.LastTransitionTime.Time.Before(b.LastTransitionTime.Time)
}

func minPositiveDuration(a, b time.Duration) time.Duration {
	if a <= 0 {
		return b
	}
	if b <= 0 || a < b {
		return a
	}
	return b
}

// EvaluateConditionRules inspects all configured L1 rules on node at time now,
// computing independently whether any QuarantineUnhealthy or QuarantineSuspected
// rule has exceeded its effective HoldDuration and the shortest remaining hold
// wait per tier so long soft-condition holds never delay immediate hard faults.
func EvaluateConditionRules(
	node *corev1.Node,
	rules []ConditionRule,
	defaultHold time.Duration,
	now time.Time,
) ConditionEvaluation {
	var res ConditionEvaluation
	if node == nil || len(rules) == 0 {
		return res
	}
	for _, rule := range rules {
		for _, c := range node.Status.Conditions {
			if c.Type != rule.Type || c.Status != rule.UnhealthyStatus {
				continue
			}
			hold := rule.EffectiveHoldDuration(defaultHold)
			var remaining time.Duration
			if hold > 0 && !c.LastTransitionTime.IsZero() {
				elapsed := max(now.Sub(c.LastTransitionTime.Time), 0)
				if elapsed < hold {
					remaining = hold - elapsed
				}
			}
			if rule.EffectiveAction() == nhv1alpha1.ConditionActionSuspected {
				if remaining > 0 {
					res.SuspectedWait = minPositiveDuration(res.SuspectedWait, remaining)
				} else {
					matched := MatchedCondition{Rule: rule, Cond: c}
					res.ReadySuspectedAll = append(res.ReadySuspectedAll, matched)
					if res.ReadySuspected == nil || earlierCondition(c, res.ReadySuspected.Cond) {
						res.ReadySuspected = &MatchedCondition{Rule: rule, Cond: c}
					}
				}
			} else {
				if remaining > 0 {
					res.UnhealthyWait = minPositiveDuration(res.UnhealthyWait, remaining)
				} else if res.ReadyUnhealthy == nil || earlierCondition(c, res.ReadyUnhealthy.Cond) {
					res.ReadyUnhealthy = &MatchedCondition{Rule: rule, Cond: c}
				}
			}
		}
	}
	if len(res.ReadySuspectedAll) > 1 {
		slices.SortStableFunc(res.ReadySuspectedAll, func(a, b MatchedCondition) int {
			if earlierCondition(a.Cond, b.Cond) {
				return -1
			}
			if earlierCondition(b.Cond, a.Cond) {
				return 1
			}
			return strings.Compare(string(a.Rule.Type), string(b.Rule.Type))
		})
	}
	return res
}

// MatchesUnhealthyConditionWithDetail returns the matching unhealthy condition
// rule together with its NodeCondition. When multiple rules match, it selects
// the condition with the earliest LastTransitionTime (longest active duration,
// or a zero timestamp when transition time is unset) so a newly flipped
// condition cannot reset or delay ConditionHoldDuration for an older fault.
func MatchesUnhealthyConditionWithDetail(node *corev1.Node, rules []ConditionRule) (ConditionRule, corev1.NodeCondition, bool) {
	if node == nil {
		return ConditionRule{}, corev1.NodeCondition{}, false
	}
	var (
		bestRule ConditionRule
		bestCond corev1.NodeCondition
		matched  bool
	)
	for _, rule := range rules {
		for _, c := range node.Status.Conditions {
			if c.Type != rule.Type || c.Status != rule.UnhealthyStatus {
				continue
			}
			if !matched {
				bestRule, bestCond, matched = rule, c, true
				continue
			}
			if bestCond.LastTransitionTime.IsZero() {
				continue
			}
			if c.LastTransitionTime.IsZero() || c.LastTransitionTime.Time.Before(bestCond.LastTransitionTime.Time) {
				bestRule, bestCond = rule, c
			}
		}
	}
	return bestRule, bestCond, matched
}

// MatchesUnhealthyCondition returns the first matching unhealthy condition rule, if any.
func MatchesUnhealthyCondition(node *corev1.Node, rules []ConditionRule) (ConditionRule, bool) {
	rule, _, ok := MatchesUnhealthyConditionWithDetail(node, rules)
	return rule, ok
}

// QuarantineBudget bounds the fraction of pool nodes that may be automatically
// quarantined at once, preventing cascading false-positive outages.
type QuarantineBudget struct {
	// MaxUnhealthyPercent caps quarantined nodes as a percentage of pool size (default 5).
	MaxUnhealthyPercent int
	// MinAllowed is the floor on allowed quarantined nodes so small pools (e.g. 3 nodes)
	// can still isolate at least 1 faulty node (default 1). Set 0 to disable the floor.
	MinAllowed int
	// MaxSuspectedPercent optionally caps suspected nodes as a percentage of pool
	// size (0-100), reserving remaining budget headroom for L1/confirmed faults.
	// Nil disables the separate suspected sub-cap (suspected shares total budget).
	MaxSuspectedPercent *int
	// MaxSuspectedMin is the floor on allowed suspected nodes when
	// MaxSuspectedPercent is set (or exact fixed suspected cap when
	// MaxSuspectedPercent is 0). Clamped to the overall budget limit.
	MaxSuspectedMin int
	// PoolSelector optionally restricts the pool to matching nodes (e.g. GPU nodes).
	PoolSelector labels.Selector
	// UnhealthyTaintKey and SuspectedTaintKey count toward the quarantined total.
	UnhealthyTaintKey string
	SuspectedTaintKey string
	// Tracker optionally backs O(1) budget checks and optimistic reservations
	// across concurrent reconcilers without scanning all cluster Nodes.
	Tracker *PoolTracker
}

func (b QuarantineBudget) effectiveMaxSuspectedPercent() int {
	if b.MaxSuspectedPercent == nil {
		return -1
	}
	return *b.MaxSuspectedPercent
}

func (b QuarantineBudget) unhealthyKey() string {
	return ResolveTaintKey(b.UnhealthyTaintKey, DefaultUnhealthyTaintKey)
}

func (b QuarantineBudget) suspectedKey() string {
	return ResolveTaintKey(b.SuspectedTaintKey, DefaultSuspectedTaintKey)
}

// IsQuarantined reports whether the node already holds either quarantine taint.
func (b QuarantineBudget) IsQuarantined(n *corev1.Node) bool {
	return HasTaint(n, b.unhealthyKey()) || HasTaint(n, b.suspectedKey())
}

// ReleaseReservation releases an optimistic budget reservation when a node patch fails.
func (b QuarantineBudget) ReleaseReservation(nodeName string) {
	if b.Tracker != nil {
		b.Tracker.ReleaseReservation(nodeName)
	}
}

// CanQuarantine checks whether quarantining targetNode at the high-priority
// unhealthy tier stays within budget in O(1) via Tracker. Already-quarantined
// nodes always pass (escalating suspected -> unhealthy does not consume an
// additional slot). Fails closed if Tracker is nil rather than scanning
// cluster-wide Nodes.
func (b QuarantineBudget) CanQuarantine(targetNode *corev1.Node) (bool, string, error) {
	return b.CanQuarantineFor(targetNode, QuarantineTierUnhealthy)
}

// CanQuarantineFor checks whether quarantining targetNode at the specified tier
// stays within the pool's total quarantine budget (and optional suspected
// sub-cap when tier is QuarantineTierSuspected) in O(1) via Tracker.
func (b QuarantineBudget) CanQuarantineFor(targetNode *corev1.Node, tier QuarantineTier) (bool, string, error) {
	ok, _, reason, err := b.canQuarantineWithScope(targetNode, tier)
	return ok, reason, err
}

func (b QuarantineBudget) canQuarantineWithScope(
	targetNode *corev1.Node,
	tier QuarantineTier,
) (bool, string, string, error) {
	if targetNode == nil {
		return false, budgetBlockScopeTotal, "target node is nil", nil
	}
	if b.IsQuarantined(targetNode) {
		return true, "", "", nil
	}
	if b.PoolSelector != nil && !b.PoolSelector.Matches(labels.Set(targetNode.Labels)) {
		return false, budgetBlockScopeTotal, fmt.Sprintf("node %s does not match pool selector", targetNode.Name), nil
	}
	if b.Tracker == nil {
		return false, budgetBlockScopeTotal, "", fmt.Errorf("quarantine budget tracker is nil; refusing to bypass blast-radius protection")
	}
	ok, scope, reason := b.Tracker.reserveWithScope(
		targetNode,
		tier,
		b.MaxUnhealthyPercent,
		b.MinAllowed,
		b.effectiveMaxSuspectedPercent(),
		b.MaxSuspectedMin,
	)
	return ok, scope, reason, nil
}

// HasTaint reports whether node has a taint with the given key.
func HasTaint(node *corev1.Node, key string) bool {
	for _, t := range node.Spec.Taints {
		if t.Key == key {
			return true
		}
	}
	return false
}

// EnsureTaint adds a NoSchedule taint with key=value if absent, returning true if mutated.
func EnsureTaint(node *corev1.Node, key, value string) bool {
	for i := range node.Spec.Taints {
		if node.Spec.Taints[i].Key == key {
			if node.Spec.Taints[i].Value == value && node.Spec.Taints[i].Effect == corev1.TaintEffectNoSchedule {
				return false
			}
			node.Spec.Taints[i].Value = value
			node.Spec.Taints[i].Effect = corev1.TaintEffectNoSchedule
			return true
		}
	}
	node.Spec.Taints = append(node.Spec.Taints, corev1.Taint{
		Key:    key,
		Value:  value,
		Effect: corev1.TaintEffectNoSchedule,
	})
	return true
}

// patchNodeOptimistic patches a Node with an optimistic resourceVersion lock so
// concurrent mutations to Spec.Taints or Annotations fail with Conflict and
// retry cleanly instead of silently overwriting another controller's update.
func patchNodeOptimistic(ctx context.Context, c client.Client, orig, modified *corev1.Node) error {
	return c.Patch(ctx, modified, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
}

// RemoveTaint removes all taints matching key, returning true if mutated.
func RemoveTaint(node *corev1.Node, key string) bool {
	out := node.Spec.Taints[:0]
	removed := false
	for _, t := range node.Spec.Taints {
		if t.Key == key {
			removed = true
			continue
		}
		out = append(out, t)
	}
	if removed {
		node.Spec.Taints = out
	}
	return removed
}
