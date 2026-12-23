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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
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

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// NodeConditionReconciler (Layer 1 / L1) watches deterministic NodeConditions
// populated by NPD/DCGM and applies the unhealthy quarantine taint within the
// configured blast-radius budget.
type NodeConditionReconciler struct {
	client.Client
	Recorder recorder.EventRecorder

	// Policies resolves per-pool NodeHealthPolicy overrides and CLI defaults.
	Policies *PolicyStore

	// Shard restricts reconciliation to nodes hashing to this shard when Count > 1.
	Shard ShardConfig

	// UnhealthyTaintKey defaults to DefaultUnhealthyTaintKey.
	UnhealthyTaintKey string

	// SuspectedTaintKey defaults to DefaultSuspectedTaintKey.
	SuspectedTaintKey string

	// AllowControlPlane allows tainting control-plane/master nodes when true.
	// Defaults to false to protect cluster control-plane availability.
	AllowControlPlane bool

	// MaxConcurrentReconciles controls worker concurrency (defaults to 4 when <= 0).
	MaxConcurrentReconciles int

	// DryRun globally enforces shadow mode without patching Nodes (cannot be
	// overridden to false by individual NodeHealthPolicies).
	DryRun bool

	// EnableAutoVerify automatically creates an action=Verify NodeReport when a
	// node carries UnhealthyTaintKey, AutoVerifyAnnotation=true, and no active
	// L1 unhealthy NodeConditions.
	EnableAutoVerify bool

	// Notifier optionally dispatches asynchronous webhook notifications.
	Notifier notify.Notifier

	// VictimTracker optionally snapshots the primary workload failover ID onto
	// quarantined Nodes when L1 applies the permanent unhealthy taint.
	VictimTracker *NodeVictimTracker

	// DomainTracker detects correlated multi-node faults within shared topology
	// domains (ToR/rack/CDU/storage) to suppress cascading quarantines.
	DomainTracker *DomainCorrelationTracker

	// Now returns the current time; defaults to time.Now when nil.
	Now func() time.Time

	// exemptNotified deduplicates NodeQuarantineExempted events per node while
	// the node remains both unhealthy and exempt.
	exemptNotified sync.Map

	// capacityDeficitSince tracks when an ExpectedAllocatable deficit was first
	// observed on each Ready Node to enforce HoldDuration without Node patch churn.
	capacityDeficitSince sync.Map

	domainTrackerMu sync.Mutex
}

const (
	// CapacityDeficitConditionType is the synthetic condition type reported when
	// a Ready Node's allocatable GPU/RDMA devices fall below ExpectedAllocatable.
	CapacityDeficitConditionType corev1.NodeConditionType = "CapacityDeficit"
)

func (r *NodeConditionReconciler) domainTracker() *DomainCorrelationTracker {
	r.domainTrackerMu.Lock()
	defer r.domainTrackerMu.Unlock()
	if r.DomainTracker == nil {
		r.DomainTracker = NewDomainCorrelationTracker()
	}
	return r.DomainTracker
}

// Reconcile inspects one Node's deterministic hardware conditions.
func (r *NodeConditionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Policies == nil {
		return ctrl.Result{}, fmt.Errorf("NodeConditionReconciler Policies store must not be nil")
	}
	if !r.Shard.OwnsNode(req.Name) {
		return ctrl.Result{}, nil
	}
	logger := log.FromContext(ctx)

	var node corev1.Node
	if err := r.Get(ctx, req.NamespacedName, &node); err != nil {
		if client.IgnoreNotFound(err) == nil {
			r.exemptNotified.Delete(req.Name)
			r.capacityDeficitSince.Delete(req.Name)
			r.domainTracker().ForgetNode(req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	eff, matched := r.Policies.ResolveForNode(&node)
	if !matched {
		r.capacityDeficitSince.Delete(node.Name)
		return ctrl.Result{}, nil
	}
	if !r.AllowControlPlane && IsControlPlaneNode(&node) {
		return ctrl.Result{}, nil
	}

	taintKey := r.unhealthyKey()
	dryRun := r.DryRun || eff.DryRun
	now := r.now()

	var eval ConditionEvaluation
	if len(eff.UnhealthyConditions) > 0 {
		eval = EvaluateConditionRules(&node, eff.UnhealthyConditions, eff.ConditionHoldDuration, now)
	}
	capEval := r.evaluateExpectedAllocatable(&node, eff.ExpectedAllocatable, now)
	if eval.ReadyUnhealthy == nil {
		eval.ReadyUnhealthy = capEval.ReadyUnhealthy
	}
	eval.UnhealthyWait = minPositiveDuration(eval.UnhealthyWait, capEval.UnhealthyWait)
	if capEval.ReadySuspected != nil {
		eval.ReadySuspectedAll = append(eval.ReadySuspectedAll, *capEval.ReadySuspected)
		if eval.ReadySuspected == nil {
			eval.ReadySuspected = capEval.ReadySuspected
		}
	}
	eval.SuspectedWait = minPositiveDuration(eval.SuspectedWait, capEval.SuspectedWait)

	if eval.ReadyUnhealthy != nil {
		return r.reconcileUnhealthy(ctx, &node, eff, eval.ReadyUnhealthy.Rule, eval.ReadyUnhealthy.Cond, taintKey, dryRun)
	}
	if len(eval.ReadySuspectedAll) > 0 {
		var requeueAfter time.Duration
		for _, matched := range eval.ReadySuspectedAll {
			acted, nextWait, err := r.reconcileSuspectedCondition(ctx, &node, eff, matched.Rule, matched.Cond, dryRun)
			if err != nil {
				return ctrl.Result{}, err
			}
			requeueAfter = minPositiveDuration(requeueAfter, nextWait)
			if acted {
				break
			}
		}
		waitDur := minPositiveDuration(eval.UnhealthyWait, minPositiveDuration(eval.SuspectedWait, requeueAfter))
		if waitDur > 0 {
			return ctrl.Result{RequeueAfter: waitDur}, nil
		}
		return ctrl.Result{}, nil
	}
	if waitDur := minPositiveDuration(eval.UnhealthyWait, eval.SuspectedWait); waitDur > 0 {
		logger.Info("Delaying Node condition action until hold duration elapses",
			"node", node.Name, "remaining", waitDur)
		return ctrl.Result{RequeueAfter: waitDur}, nil
	}

	r.exemptNotified.Delete(node.Name)

	if eff.AutoClearHealthy && HasTaint(&node, taintKey) && canAutoClearHealthy(&node) {
		if err := r.reconcileAutoClear(ctx, &node, eff, taintKey, dryRun); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	if r.EnableAutoVerify && HasTaint(&node, taintKey) && IsAutoVerifyNode(&node) && !IsExemptNode(&node) {
		if err := r.reconcileAutoVerify(ctx, &node, eff, dryRun); err != nil {
			logger.Error(err, "Failed to trigger onboarding verification for Node", "node", node.Name)
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, nil
}

func (r *NodeConditionReconciler) reconcileUnhealthy(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	rule ConditionRule,
	cond corev1.NodeCondition,
	taintKey string,
	dryRun bool,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	if IsExemptNode(node) {
		if _, already := r.exemptNotified.LoadOrStore(node.Name, struct{}{}); !already {
			logger.Info("Skipping Node quarantine due to exemption annotation",
				"node", node.Name, "condition", rule.Type, "status", rule.UnhealthyStatus)
			r.event(node, corev1.EventTypeNormal, "NodeQuarantineExempted",
				fmt.Sprintf("skipped quarantine on condition %s=%s because annotation %s=true is set",
					rule.Type, rule.UnhealthyStatus, ExemptAnnotation))
		}
		return ctrl.Result{}, nil
	}
	r.exemptNotified.Delete(node.Name)
	if HasTaint(node, taintKey) {
		return ctrl.Result{}, nil
	}

	now := r.now()
	hold := rule.EffectiveHoldDuration(eff.ConditionHoldDuration)
	if hold > 0 && !cond.LastTransitionTime.IsZero() {
		elapsed := max(now.Sub(cond.LastTransitionTime.Time), 0)
		if elapsed < hold {
			remaining := hold - elapsed
			logger.Info("Delaying Node quarantine until condition hold duration elapses",
				"node", node.Name, "condition", rule.Type, "remaining", remaining)
			return ctrl.Result{RequeueAfter: remaining}, nil
		}
	}

	if eff.DomainCorrelation.Enabled() {
		dec := r.domainTracker().CheckAndRecord(
			eff.PolicyName,
			eff.DomainCorrelation,
			node,
			string(rule.Type),
			r.Policies.CountDomainPoolNodes,
			now,
		)
		if dec.Suppressed {
			metrics.RecordDomainCorrelationBlock(dec.DomainLabel, string(rule.Type))
			metrics.RecordL1ConditionAction(string(rule.Type), "unhealthy", "domain_suppressed")
			logger.Info("Suppressed Node quarantine due to correlated topology domain fault",
				"node", node.Name, "domainLabel", dec.DomainLabel, "domainValue", dec.DomainValue,
				"condition", rule.Type, "affectedCount", len(dec.AffectedNodes))
			r.event(node, corev1.EventTypeWarning, "DomainFaultCorrelated", dec.Message)
			if dec.NewlyTripped {
				r.notify(notify.EventPayload{
					Event:   notify.EventDomainFaultDetected,
					Policy:  eff.PolicyName,
					Node:    node.Name,
					Layer:   "L1",
					Reason:  string(rule.Type),
					Message: dec.Message,
				})
			}
			return ctrl.Result{RequeueAfter: min(dec.CooldownRemaining, budgetRetryRequeue)}, nil
		}
	}

	ok, scope, reason, err := eff.Budget.canQuarantineWithScope(node, QuarantineTierUnhealthy)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ok {
		metrics.RecordBudgetBlock("L1", scope)
		metrics.RecordL1ConditionAction(string(rule.Type), "unhealthy", "budget_blocked")
		logger.Info("Skipping Node quarantine due to budget", "node", node.Name, "scope", scope, "reason", reason)
		r.event(node, corev1.EventTypeWarning, "QuarantineBlockedByBudget", reason)
		r.notify(notify.EventPayload{
			Event:   notify.EventQuarantineBlockedByBudget,
			Policy:  eff.PolicyName,
			Node:    node.Name,
			Layer:   "L1",
			Reason:  string(rule.Type),
			Message: reason,
		})
		return ctrl.Result{RequeueAfter: budgetRetryRequeue}, nil
	}

	if dryRun {
		eff.Budget.ReleaseReservation(node.Name)
		metrics.RecordQuarantineAction("L1", "taint_unhealthy", string(rule.Type), true)
		metrics.RecordL1ConditionAction(string(rule.Type), "unhealthy", "dry_run")
		logger.Info("Dry-run: would quarantine Node on unhealthy condition",
			"node", node.Name, "condition", rule.Type, "status", rule.UnhealthyStatus)
		r.event(node, corev1.EventTypeWarning, "DryRunNodeQuarantine",
			fmt.Sprintf("dry-run: would apply taint %s because condition %s=%s", taintKey, rule.Type, rule.UnhealthyStatus))
		return ctrl.Result{}, nil
	}

	orig := node.DeepCopy()
	taintChanged := EnsureTaint(node, taintKey, TaintValueTrue)
	suspectedRemoved := RemoveTaint(node, r.suspectedKey())
	annChanged := SetQuarantineAnnotations(node, fmt.Sprintf("%s=%s", rule.Type, rule.UnhealthyStatus), "L1/condition", now)
	clearedManual := ClearManualInterventionAnnotation(node)
	if r.VictimTracker != nil && node.Annotations[FailoverVictimAnnotation] == "" {
		if victim, ok := r.VictimTracker.VictimDetailForNode(node.Name, now); ok && victim.OwnerID != "" {
			if node.Annotations == nil {
				node.Annotations = make(map[string]string, 2)
			}
			node.Annotations[FailoverVictimAnnotation] = victim.OwnerID
			if victim.HasPriority {
				node.Annotations[FailoverVictimPriorityAnnotation] = strconv.FormatInt(int64(victim.Priority), 10)
			}
			annChanged = true
		}
	}
	if taintChanged || suspectedRemoved || annChanged || clearedManual {
		if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
			eff.Budget.ReleaseReservation(node.Name)
			return ctrl.Result{}, err
		}
		metrics.RecordQuarantineAction("L1", "taint_unhealthy", string(rule.Type), false)
		metrics.RecordL1ConditionAction(string(rule.Type), "unhealthy", "applied")
		msg := fmt.Sprintf("applied taint %s because condition %s=%s", taintKey, rule.Type, rule.UnhealthyStatus)
		logger.Info("Quarantined Node on unhealthy condition",
			"node", node.Name, "condition", rule.Type, "status", rule.UnhealthyStatus)
		r.event(node, corev1.EventTypeWarning, "NodeQuarantined", msg)
		r.notify(notify.EventPayload{
			Event:   notify.EventNodeQuarantined,
			Policy:  eff.PolicyName,
			Node:    node.Name,
			Layer:   "L1",
			Reason:  string(rule.Type),
			Message: msg,
		})
	} else {
		eff.Budget.ReleaseReservation(node.Name)
	}
	return ctrl.Result{}, nil
}

// canAutoClearHealthy reports whether a Node's unhealthy taint is eligible for
// L1 automatic clearance when conditions recover. L2/L3 confirmed quarantines,
// onboarding auto-verify holds, active remediation states, and RMA repair holds
// must never be silently cleared by L1 AutoClearHealthy.
func canAutoClearHealthy(node *corev1.Node) bool {
	if node == nil || IsAutoVerifyNode(node) {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(node.Annotations[RepairRequiredAnnotation]), annotationValueTrue) {
		return false
	}
	if strings.TrimSpace(node.Annotations[RemediationStateAnnotation]) != "" {
		return false
	}
	if src := strings.TrimSpace(node.Annotations[QuarantineSourceAnnotation]); src != "" && !strings.HasPrefix(src, "L1/") {
		return false
	}
	return true
}

func (r *NodeConditionReconciler) reconcileAutoClear(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	taintKey string,
	dryRun bool,
) error {
	logger := log.FromContext(ctx)
	if dryRun {
		metrics.RecordQuarantineAction("L1", "clear_taint", "recovered", true)
		logger.Info("Dry-run: would clear unhealthy taint on Node after conditions recovered", "node", node.Name)
		r.event(node, corev1.EventTypeNormal, "DryRunNodeRecovered",
			fmt.Sprintf("dry-run: would remove taint %s after unhealthy conditions cleared", taintKey))
		return nil
	}
	orig := node.DeepCopy()
	taintChanged := RemoveTaint(node, taintKey)
	annChanged := ClearQuarantineAnnotations(node)
	if taintChanged || annChanged {
		if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
			return err
		}
		metrics.RecordQuarantineAction("L1", "clear_taint", "recovered", false)
		msg := fmt.Sprintf("removed taint %s after unhealthy conditions cleared", taintKey)
		logger.Info("Cleared unhealthy taint on Node after conditions recovered", "node", node.Name)
		r.event(node, corev1.EventTypeNormal, "NodeRecovered", msg)
		r.notify(notify.EventPayload{
			Event:   notify.EventNodeRecovered,
			Policy:  eff.PolicyName,
			Node:    node.Name,
			Layer:   "L1",
			Reason:  "recovered",
			Message: msg,
		})
	}
	return nil
}

func sanitizeDNS1123Slug(s string, maxLen int) string {
	var b strings.Builder
	b.Grow(min(len(s), maxLen))
	for i := range len(s) {
		if b.Len() >= maxLen {
			break
		}
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}

// L1ConditionReportName returns a deterministic <=63 char DNS-1123 NodeReport
// name for a QuarantineSuspected L1 condition rule firing on nodeName at transitionUnix.
func L1ConditionReportName(nodeName, condType string, transitionUnix int64) string {
	nodeSlug := sanitizeDNS1123Slug(nodeName, 24)
	if nodeSlug == "" {
		nodeSlug = "host"
	}
	condSlug := sanitizeDNS1123Slug(condType, 16)
	if condSlug == "" {
		condSlug = "cond"
	}
	key := "l1-cond/" + nodeName + "/" + condType + "/" + strconv.FormatInt(transitionUnix, 10)
	sum := sha256.Sum256([]byte(key))
	return "l1-" + nodeSlug + "-" + condSlug + "-" + hex.EncodeToString(sum[:])[:10]
}

func (r *NodeConditionReconciler) evaluateExpectedAllocatable(
	node *corev1.Node,
	cfg ExpectedAllocatableConfig,
	now time.Time,
) ConditionEvaluation {
	if !cfg.Enabled() || node == nil {
		if node != nil {
			r.capacityDeficitSince.Delete(node.Name)
		}
		return ConditionEvaluation{}
	}
	if !isNodeReady(node) {
		// Do not misclassify booting or unreachable nodes as hardware capacity drift.
		r.capacityDeficitSince.Delete(node.Name)
		return ConditionEvaluation{}
	}
	deficitMsg, hasDeficit := checkExpectedAllocatableDeficit(node, cfg)
	if !hasDeficit {
		r.capacityDeficitSince.Delete(node.Name)
		return ConditionEvaluation{}
	}
	firstSeenAny, _ := r.capacityDeficitSince.LoadOrStore(node.Name, now)
	firstSeen, ok := firstSeenAny.(time.Time)
	if !ok || firstSeen.IsZero() {
		firstSeen = now
		r.capacityDeficitSince.Store(node.Name, now)
	}
	hold := cfg.HoldDuration
	var remaining time.Duration
	if hold > 0 {
		if elapsed := now.Sub(firstSeen); elapsed < hold {
			remaining = hold - elapsed
		}
	}
	rule := ConditionRule{
		Type:            CapacityDeficitConditionType,
		UnhealthyStatus: corev1.ConditionTrue,
		Action:          cfg.Action,
		HoldDuration:    &hold,
		ReportReason:    string(CapacityDeficitConditionType),
	}
	cond := corev1.NodeCondition{
		Type:               CapacityDeficitConditionType,
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(firstSeen),
		Message:            deficitMsg,
	}
	var out ConditionEvaluation
	if rule.EffectiveAction() == nhv1alpha1.ConditionActionSuspected {
		if remaining > 0 {
			out.SuspectedWait = remaining
		} else {
			out.ReadySuspected = &MatchedCondition{Rule: rule, Cond: cond}
		}
	} else {
		if remaining > 0 {
			out.UnhealthyWait = remaining
		} else {
			out.ReadyUnhealthy = &MatchedCondition{Rule: rule, Cond: cond}
		}
	}
	return out
}

func checkExpectedAllocatableDeficit(node *corev1.Node, cfg ExpectedAllocatableConfig) (string, bool) {
	if node == nil || !cfg.Enabled() {
		return "", false
	}
	keys := make([]corev1.ResourceName, 0, len(cfg.Resources))
	for rk := range cfg.Resources {
		keys = append(keys, rk)
	}
	slices.Sort(keys)
	var deficits []string
	for _, rk := range keys {
		want := cfg.Resources[rk]
		got := node.Status.Allocatable[rk]
		if got.Cmp(want) < 0 {
			deficits = append(deficits, fmt.Sprintf("%s=%s<%s", rk, got.String(), want.String()))
		}
	}
	if len(deficits) == 0 {
		return "", false
	}
	return "allocatable capacity below expected baseline (" + strings.Join(deficits, ", ") + ")", true
}

func (r *NodeConditionReconciler) reconcileSuspectedCondition(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	rule ConditionRule,
	cond corev1.NodeCondition,
	dryRun bool,
) (bool, time.Duration, error) {
	logger := log.FromContext(ctx)
	if IsExemptNode(node) {
		if _, already := r.exemptNotified.LoadOrStore(node.Name, struct{}{}); !already {
			logger.Info("Skipping suspected Node condition report due to exemption annotation",
				"node", node.Name, "condition", rule.Type, "status", rule.UnhealthyStatus)
			r.event(node, corev1.EventTypeNormal, "NodeQuarantineExempted",
				fmt.Sprintf("skipped suspected condition %s=%s because annotation %s=true is set",
					rule.Type, rule.UnhealthyStatus, ExemptAnnotation))
		}
		return true, 0, nil
	}
	r.exemptNotified.Delete(node.Name)

	if HasTaint(node, r.unhealthyKey()) || HasTaint(node, r.suspectedKey()) || NeedsManualIntervention(node) {
		return true, 0, nil
	}

	now := r.now()
	if eff.DiagnosticCooldown > 0 {
		if lastCleared, ok := LastClearedAt(node); ok && now.Sub(lastCleared) < eff.DiagnosticCooldown {
			metrics.RecordL1ConditionAction(string(rule.Type), "suspected", "cooldown")
			rem := max(eff.DiagnosticCooldown-now.Sub(lastCleared), time.Second)
			return true, rem, nil
		}
	}
	if eff.MaxDiagnosticsPerWindow > 0 && eff.FlappingWindow > 0 {
		if RecentDiagnosticCount(node, now, eff.FlappingWindow) >= eff.MaxDiagnosticsPerWindow {
			metrics.RecordL1ConditionAction(string(rule.Type), "suspected", "flapping")
			return true, 0, nil
		}
	}

	if eff.DomainCorrelation.Enabled() {
		dec := r.domainTracker().CheckAndRecord(
			eff.PolicyName,
			eff.DomainCorrelation,
			node,
			string(rule.Type),
			r.Policies.CountDomainPoolNodes,
			now,
		)
		if dec.Suppressed {
			metrics.RecordDomainCorrelationBlock(dec.DomainLabel, string(rule.Type))
			metrics.RecordL1ConditionAction(string(rule.Type), "suspected", "domain_suppressed")
			logger.Info("Suppressed suspected Node report due to correlated topology domain fault",
				"node", node.Name, "domainLabel", dec.DomainLabel, "domainValue", dec.DomainValue,
				"condition", rule.Type, "affectedCount", len(dec.AffectedNodes))
			r.event(node, corev1.EventTypeWarning, "DomainFaultCorrelated", dec.Message)
			if dec.NewlyTripped {
				r.notify(notify.EventPayload{
					Event:   notify.EventDomainFaultDetected,
					Policy:  eff.PolicyName,
					Node:    node.Name,
					Layer:   "L1",
					Reason:  string(rule.Type),
					Message: dec.Message,
				})
			}
			return true, min(dec.CooldownRemaining, budgetRetryRequeue), nil
		}
	}

	reason := rule.EffectiveReportReason()
	if dryRun {
		metrics.RecordL1ConditionAction(string(rule.Type), "suspected", "dry_run")
		logger.Info("Dry-run: would create suspected NodeReport on degraded condition",
			"node", node.Name, "condition", rule.Type, "status", rule.UnhealthyStatus, "reason", reason)
		r.event(node, corev1.EventTypeWarning, "DryRunNodeSuspectedCondition",
			fmt.Sprintf("dry-run: would create suspected NodeReport (reason=%s) because condition %s=%s",
				reason, rule.Type, rule.UnhealthyStatus))
		return true, 0, nil
	}

	var transitionUnix int64
	if !cond.LastTransitionTime.IsZero() {
		transitionUnix = cond.LastTransitionTime.Unix()
	}
	reportName := L1ConditionReportName(node.Name, string(rule.Type), transitionUnix)
	var existing nhv1alpha1.NodeReport
	if err := r.Get(ctx, types.NamespacedName{Name: reportName}, &existing); err == nil {
		return false, 0, nil
	} else if !apierrors.IsNotFound(err) {
		return false, 0, err
	}

	evidence := fmt.Sprintf("L1 degraded condition %s=%s", rule.Type, rule.UnhealthyStatus)
	if !cond.LastTransitionTime.IsZero() {
		elapsed := max(now.Sub(cond.LastTransitionTime.Time), 0)
		evidence = fmt.Sprintf("%s persisted %s", evidence, elapsed.Truncate(time.Second))
	}
	if msg := sanitizeEvidence(cond.Message, 512); msg != "" {
		evidence = evidence + ": " + msg
	}

	var annotations map[string]string
	if r.VictimTracker != nil {
		if victimID, ok := r.VictimTracker.VictimForNode(node.Name, now); ok && victimID != "" {
			annotations = map[string]string{FailoverVictimAnnotation: victimID}
		}
	}
	rep := &nhv1alpha1.NodeReport{
		Name:        reportName,
		Annotations: annotations,
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: node.Name,
			Severity: nhv1alpha1.SeveritySuspected,
			Action:   nhv1alpha1.ActionReport,
			Source:   L1ConditionReportSource,
			Reason:   reason,
			Evidence: evidence,
		},
	}
	if err := r.Create(ctx, rep); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return false, 0, nil
		}
		return false, 0, err
	}

	metrics.RecordL1ConditionAction(string(rule.Type), "suspected", "report_created")
	msg := fmt.Sprintf("created suspected NodeReport %s (reason=%s) because condition %s=%s",
		reportName, reason, rule.Type, rule.UnhealthyStatus)
	logger.Info("Created suspected NodeReport for degraded Node condition",
		"node", node.Name, "report", reportName, "condition", rule.Type, "reason", reason)
	r.event(node, corev1.EventTypeWarning, "NodeSuspectedConditionReported", msg)
	return true, 0, nil
}

// AutoVerifyReportName returns a deterministic <=63 char NodeReport name for
// onboarding auto-verification of nodeName.
func AutoVerifyReportName(nodeName string) string {
	return truncateWithHash("verify-onboard-"+nodeName, "onboard/"+nodeName, "verify-onboard", true)
}

func (r *NodeConditionReconciler) reconcileAutoVerify(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	dryRun bool,
) error {
	logger := log.FromContext(ctx)
	if dryRun {
		logger.Info("Dry-run: would trigger onboarding verification NodeReport for Node", "node", node.Name)
		r.event(node, corev1.EventTypeNormal, "DryRunAutoVerify",
			fmt.Sprintf("dry-run: would create onboarding Verify NodeReport for node %s", node.Name))
		return nil
	}

	reportName := AutoVerifyReportName(node.Name)
	var existing nhv1alpha1.NodeReport
	err := r.Get(ctx, types.NamespacedName{Name: reportName}, &existing)
	if err == nil {
		if existing.Status.Phase.IsTerminal() {
			ts := strconv.FormatInt(r.now().Unix(), 36)
			reportName = truncateWithHash("verify-onboard-"+node.Name+"-"+ts, "onboard/"+node.Name+"/"+ts, "verify-onboard", true)
		} else {
			return r.clearAutoVerifyAnnotation(ctx, node)
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	rep := &nhv1alpha1.NodeReport{
		Name: reportName,
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: node.Name,
			Action:   nhv1alpha1.ActionVerify,
			Reason:   "OnboardingVerify",
			Source:   "nodehealth-onboarding",
		},
	}
	if err := r.Create(ctx, rep); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	if err := r.clearAutoVerifyAnnotation(ctx, node); err != nil {
		return err
	}
	msg := fmt.Sprintf("created onboarding Verify NodeReport %s for node %s", reportName, node.Name)
	logger.Info("Triggered onboarding verification NodeReport for Node",
		"node", node.Name, "report", reportName, "policy", eff.PolicyName)
	r.event(node, corev1.EventTypeNormal, "AutoVerifyTriggered", msg)
	return nil
}

func (r *NodeConditionReconciler) clearAutoVerifyAnnotation(ctx context.Context, node *corev1.Node) error {
	if !IsAutoVerifyNode(node) {
		return nil
	}
	const maxClearAttempts = 5
	cur := node
	for attempt := range maxClearAttempts {
		orig := cur.DeepCopy()
		delete(cur.Annotations, AutoVerifyAnnotation)
		// Preserve non-L1 provenance so AutoClearHealthy cannot strip the
		// unhealthy taint before the onboarding Verify diagnostic finishes.
		if strings.TrimSpace(cur.Annotations[QuarantineSourceAnnotation]) == "" {
			if cur.Annotations == nil {
				cur.Annotations = make(map[string]string, 1)
			}
			cur.Annotations[QuarantineSourceAnnotation] = "L3/onboarding"
		}
		err := patchNodeOptimistic(ctx, r.Client, orig, cur)
		if err == nil {
			return nil
		}
		if !apierrors.IsConflict(err) || attempt+1 >= maxClearAttempts {
			return err
		}
		var fresh corev1.Node
		if getErr := r.Get(ctx, types.NamespacedName{Name: node.Name}, &fresh); getErr != nil {
			return client.IgnoreNotFound(getErr)
		}
		if !IsAutoVerifyNode(&fresh) {
			return nil
		}
		cur = &fresh
	}
	return nil
}

func (r *NodeConditionReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *NodeConditionReconciler) notify(payload notify.EventPayload) {
	if r.Notifier == nil {
		return
	}
	if payload.Timestamp.IsZero() {
		payload.Timestamp = r.now().UTC()
	}
	r.Notifier.Notify(payload)
}

func (r *NodeConditionReconciler) unhealthyKey() string {
	return ResolveTaintKey(r.UnhealthyTaintKey, DefaultUnhealthyTaintKey)
}

func (r *NodeConditionReconciler) suspectedKey() string {
	return ResolveTaintKey(r.SuspectedTaintKey, DefaultSuspectedTaintKey)
}

func (r *NodeConditionReconciler) event(node *corev1.Node, eventType, reason, msg string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(node, nil, eventType, reason, reason, "%s", msg)
}

func (r *NodeConditionReconciler) matchesPoolAndScope(node *corev1.Node) bool {
	if node == nil || r.Policies == nil || !r.Shard.OwnsNode(node.Name) {
		return false
	}
	if !r.AllowControlPlane && IsControlPlaneNode(node) {
		return false
	}
	_, matched := r.Policies.ResolveForNode(node)
	return matched
}

// EventPredicate filters out steady-state Node heartbeats, GFD timestamp label
// noise, unwatched condition updates, deletions, and out-of-pool/out-of-shard
// nodes to avoid reconcile storms at 100k+ scale.
func (r *NodeConditionReconciler) EventPredicate() predicate.Funcs {
	taintKey := r.unhealthyKey()
	suspectedKey := r.suspectedKey()
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			node, ok := e.Object.(*corev1.Node)
			if !ok || !r.matchesPoolAndScope(node) {
				return false
			}
			eff, matched := r.Policies.ResolveForNode(node)
			if !matched {
				return false
			}
			_, unhealthy := MatchesUnhealthyCondition(node, eff.UnhealthyConditions)
			if unhealthy || (eff.AutoClearHealthy && HasTaint(node, taintKey)) {
				return true
			}
			if _, deficit := checkExpectedAllocatableDeficit(node, eff.ExpectedAllocatable); deficit && isNodeReady(node) {
				return true
			}
			return r.EnableAutoVerify && HasTaint(node, taintKey) && IsAutoVerifyNode(node)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 || !r.Shard.OwnsNode(newNode.Name) {
				return false
			}
			condsEqual := r.Policies.RelevantConditionsEqual(oldNode.Status.Conditions, newNode.Status.Conditions)
			labelsEqual := r.Policies.RelevantLabelsEqual(oldNode.Labels, newNode.Labels)
			allocEqual := r.Policies.RelevantAllocatableEqual(oldNode.Status.Allocatable, newNode.Status.Allocatable)
			if condsEqual &&
				allocEqual &&
				HasTaint(oldNode, taintKey) == HasTaint(newNode, taintKey) &&
				HasTaint(oldNode, suspectedKey) == HasTaint(newNode, suspectedKey) &&
				IsExemptNode(oldNode) == IsExemptNode(newNode) &&
				IsAutoVerifyNode(oldNode) == IsAutoVerifyNode(newNode) &&
				labelsEqual {
				return false
			}
			if !r.matchesPoolAndScope(newNode) {
				return false
			}
			if !labelsEqual || !condsEqual || !allocEqual {
				return true
			}
			if IsExemptNode(oldNode) != IsExemptNode(newNode) {
				return true
			}
			if r.EnableAutoVerify && IsAutoVerifyNode(oldNode) != IsAutoVerifyNode(newNode) {
				return true
			}
			return HasTaint(oldNode, taintKey) != HasTaint(newNode, taintKey) ||
				HasTaint(oldNode, suspectedKey) != HasTaint(newNode, suspectedKey)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if node, ok := e.Object.(*corev1.Node); ok {
				r.exemptNotified.Delete(node.Name)
				r.capacityDeficitSince.Delete(node.Name)
				r.domainTracker().ForgetNode(node.Name)
			}
			return false
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// PolicyEventPredicate admits NodeHealthPolicy create/delete events and
// spec-changing updates only, ignoring status-only refresh writes.
func (r *NodeConditionReconciler) PolicyEventPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			if e.IsInInitialList {
				// Avoid an O(N) selector fan-out for every existing policy at startup.
				return false
			}
			_, ok := e.Object.(*nhv1alpha1.NodeHealthPolicy)
			return ok
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPol, ok1 := e.ObjectOld.(*nhv1alpha1.NodeHealthPolicy)
			newPol, ok2 := e.ObjectNew.(*nhv1alpha1.NodeHealthPolicy)
			return ok1 && ok2 && oldPol.Generation != newPol.Generation
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			_, ok := e.Object.(*nhv1alpha1.NodeHealthPolicy)
			return ok
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// policyNodeSelector converts a NodeHealthPolicy's nodeSelector into a labels
// selector. A nil selector means all nodes; an invalid selector is rejected by
// compile and returns nil so callers skip label matching.
func policyNodeSelector(pol *nhv1alpha1.NodeHealthPolicy) labels.Selector {
	if pol == nil {
		return nil
	}
	if pol.Spec.NodeSelector == nil {
		return labels.Everything()
	}
	sel, err := metav1.LabelSelectorAsSelector(pol.Spec.NodeSelector)
	if err != nil {
		return nil
	}
	return sel
}

func selectorStringsEqual(a, b labels.Selector) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.String() == b.String()
}

// mapPolicyToNodeRequests syncs PolicyStore with the live NodeHealthPolicy and
// returns reconcile requests for Nodes affected by the change within this
// shard. It reuses PolicyStore node indexes (owner cache, per-policy trackers,
// and the cached Node informer store) without listing Nodes from the API server.
func (r *NodeConditionReconciler) mapPolicyToNodeRequests(ctx context.Context, obj client.Object) []reconcile.Request {
	pol, ok := obj.(*nhv1alpha1.NodeHealthPolicy)
	if !ok || pol == nil || r.Policies == nil {
		return nil
	}
	logger := log.FromContext(ctx)
	affected := make(map[string]struct{})
	addOwned := func() {
		for _, name := range r.Policies.OwnedNodeNames(pol.Name) {
			affected[name] = struct{}{}
		}
	}
	addOwned()
	wasLoaded := r.Policies.HasPolicy(pol.Name)
	eventSelector := policyNodeSelector(pol)

	var live nhv1alpha1.NodeHealthPolicy
	err := r.Get(ctx, types.NamespacedName{Name: pol.Name}, &live)
	deleted := false
	needsReindex := false
	var liveSelector labels.Selector
	switch {
	case apierrors.IsNotFound(err):
		deleted = true
		r.Policies.DeletePolicy(pol.Name)
	case err != nil:
		logger.Error(err, "Failed to get NodeHealthPolicy for node requeue", "policy", pol.Name)
		return r.requestsForNodes(affected)
	default:
		var upsertErr error
		needsReindex, upsertErr = r.Policies.UpsertPolicyChanged(&live)
		if upsertErr != nil {
			logger.Error(upsertErr, "Failed to compile NodeHealthPolicy for node requeue", "policy", live.Name)
		}
		liveSelector = policyNodeSelector(&live)
	}
	if needsReindex || deleted || r.Policies.NeedsReindex() {
		r.Policies.ReindexFromStore()
	}
	addOwned()
	r.Policies.ClearPrevNodes(pol.Name)

	switch {
	case deleted:
		r.addSelectorTargets(affected, eventSelector)
	case !wasLoaded || needsReindex || len(affected) == 0 || live.Spec.Priority != pol.Spec.Priority ||
		!selectorStringsEqual(liveSelector, eventSelector):
		r.addSelectorTargets(affected, liveSelector)
		if !selectorStringsEqual(liveSelector, eventSelector) {
			r.addSelectorTargets(affected, eventSelector)
		}
	}
	return r.requestsForNodes(affected)
}

// addSelectorTargets adds cached Nodes matching sel, falling back to PolicyStore
// tracked membership when no Node informer store is attached.
func (r *NodeConditionReconciler) addSelectorTargets(affected map[string]struct{}, sel labels.Selector) {
	if sel == nil {
		return
	}
	if names, ok := r.Policies.NodeStoreMatchingNames(sel); ok {
		for _, name := range names {
			affected[name] = struct{}{}
		}
		return
	}
	for _, name := range r.Policies.AllTrackedNodeNames() {
		affected[name] = struct{}{}
	}
}

func (r *NodeConditionReconciler) requestsForNodes(affected map[string]struct{}) []reconcile.Request {
	reqs := make([]reconcile.Request, 0, len(affected))
	for name := range affected {
		if r.Shard.OwnsNode(name) {
			reqs = append(reqs, reconcile.Request{Name: name})
		}
	}
	return reqs
}

// SetupWithManager registers the NodeConditionReconciler.
func (r *NodeConditionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Policies == nil {
		return fmt.Errorf("NodeConditionReconciler Policies store must not be nil")
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("nodehealth-conditions")
	}
	maxConc := r.MaxConcurrentReconciles
	if maxConc <= 0 {
		maxConc = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}, builder.WithPredicates(r.EventPredicate())).
		Watches(&nhv1alpha1.NodeHealthPolicy{},
			handler.EnqueueRequestsFromMapFunc(r.mapPolicyToNodeRequests),
			builder.WithPredicates(r.PolicyEventPredicate())).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: maxConc,
			RateLimiter:             DefaultControllerRateLimiter(),
		}).
		Named("nodehealth-conditions").
		Complete(r)
}
