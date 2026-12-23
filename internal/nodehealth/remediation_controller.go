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
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

const (
	// Remediation states written to RemediationStateAnnotation.
	RemediationStateRequested  = "Requested"
	RemediationStateInProgress = "InProgress"
	RemediationStateSucceeded  = "Succeeded"
	RemediationStateFailed     = "Failed"
	RemediationStateVerifying  = "Verifying"
	RemediationStateExhausted  = "Exhausted"

	remediationSlotRequeue   = 30 * time.Second
	remediationPollRequeue   = 15 * time.Second
	remediationDrainRequeue  = 15 * time.Second
	remediationSlotLease     = 5 * time.Minute
	remediationHistoryMaxCap = 20
)

// NodeRemediationReconciler drives a zero-privilege, decoupled tiered
// auto-remediation state machine (e.g. GPUReset -> NodeReboot -> Verify -> RMA)
// exclusively for confirmed unhealthy Nodes (scclabs.dev/node-unhealthy).
// It never executes privileged host operations directly; instead it publishes
// standardized remediation annotations, Events, and Webhooks consumed by
// external remediation agents or BMC/CAPI operators.
type NodeRemediationReconciler struct {
	client.Client
	// APIReader optionally reads directly from the API server to confirm NotFound
	// on newly created Verify NodeReports before advancing the remediation ladder.
	APIReader client.Reader
	Recorder  recorder.EventRecorder

	Policies *PolicyStore
	Shard    ShardConfig

	UnhealthyTaintKey       string
	AllowControlPlane       bool
	DryRun                  bool
	Notifier                notify.Notifier
	MaxConcurrentReconciles int
	Now                     func() time.Time

	mu                sync.Mutex
	activeByPool      map[string]map[string]time.Time
	slotsSeeded       bool
	recordedSucceeded map[string]string
}

var _ metrics.RemediationStatsProvider = (*NodeRemediationReconciler)(nil)

// ActiveRemediationCount implements metrics.RemediationStatsProvider in O(R).
func (r *NodeRemediationReconciler) ActiveRemediationCount() int {
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	total := 0
	for pool, nodes := range r.activeByPool {
		for n, lastSeen := range nodes {
			if now.Sub(lastSeen) > remediationSlotLease {
				delete(nodes, n)
				continue
			}
			total++
		}
		if len(nodes) == 0 {
			delete(r.activeByPool, pool)
		}
	}
	return total
}

// Reconcile advances the decoupled tiered remediation state machine for one Node.
func (r *NodeRemediationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Policies == nil {
		return ctrl.Result{}, fmt.Errorf("NodeRemediationReconciler Policies store must not be nil")
	}
	if !r.Shard.OwnsNode(req.Name) {
		return ctrl.Result{}, nil
	}

	var node corev1.Node
	if err := r.Get(ctx, req.NamespacedName, &node); err != nil {
		if apierrors.IsNotFound(err) {
			r.releaseSlot(req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !HasTaint(&node, r.unhealthyKey()) {
		r.releaseSlot(node.Name)
		if err := r.clearTransientAnnotations(ctx, &node); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	eff, eligible := r.resolveRemediationPolicy(&node)
	if !eligible {
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	}

	state := strings.TrimSpace(node.Annotations[RemediationStateAnnotation])
	if state == RemediationStateExhausted || node.Annotations[RepairRequiredAnnotation] == annotationValueTrue {
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	}

	if !matchesRemediationReasons(&node, eff.Remediation.MatchReasons) {
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	}

	if eff.Remediation.RequireDrained && node.Annotations[DrainStateAnnotation] != DrainStateDrained {
		r.releaseSlot(node.Name)
		return ctrl.Result{RequeueAfter: remediationDrainRequeue}, nil
	}

	if r.DryRun || eff.DryRun {
		r.releaseSlot(node.Name)
		stepIdx := parseStepIndex(node.Annotations[RemediationStepAnnotation])
		if stepIdx >= len(eff.Remediation.Steps) {
			stepIdx = 0
		}
		action := string(eff.Remediation.Steps[stepIdx].Action)
		metrics.RecordRemediationAction(action, "dry_run")
		msg := fmt.Sprintf("dry-run: would request remediation step %d (%s) on unhealthy node %s",
			stepIdx, action, node.Name)
		log.FromContext(ctx).Info("Dry-run: would request remediation on unhealthy Node",
			"node", node.Name, "policy", eff.PolicyName, "step", stepIdx, "action", action)
		r.event(&node, corev1.EventTypeNormal, "DryRunNodeRemediation", msg)
		return ctrl.Result{}, nil
	}

	now := r.now().UTC()
	poolKey := eff.PolicyName
	if poolKey == "" {
		poolKey = defaultPoolLabel
	}

	switch state {
	case "":
		return r.requestStep(ctx, &node, eff, poolKey, 0, now)
	case RemediationStateRequested, RemediationStateInProgress:
		return r.reconcileInFlightStep(ctx, &node, eff, poolKey, now)
	case RemediationStateFailed:
		return r.advanceOrExhaust(ctx, &node, eff, poolKey, "agent_failed", now)
	case RemediationStateSucceeded:
		return r.reconcileStepSucceeded(ctx, &node, eff, poolKey, now)
	case RemediationStateVerifying:
		return r.reconcileVerifying(ctx, &node, eff, poolKey, now)
	default:
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	}
}

func (r *NodeRemediationReconciler) requestStep(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	poolKey string,
	stepIdx int,
	now time.Time,
) (ctrl.Result, error) {
	rem := eff.Remediation
	if stepIdx < 0 || stepIdx >= len(rem.Steps) {
		return r.markExhausted(ctx, node, eff, "ladder_exhausted", now)
	}
	recent := RecentRemediationCount(node, now, rem.Window)
	if recent >= rem.MaxAttemptsPerWindow {
		return r.markExhausted(ctx, node, eff, fmt.Sprintf("max attempts reached (%d/%d within %s)",
			recent, rem.MaxAttemptsPerWindow, rem.Window), now)
	}
	r.seedSlotsOnce(ctx, now)
	if !r.acquireSlot(poolKey, node.Name, rem.MaxConcurrent) {
		log.FromContext(ctx).Info("Deferring Node remediation due to concurrency limit",
			"node", node.Name, "pool", poolKey, "maxConcurrent", rem.MaxConcurrent)
		return ctrl.Result{RequeueAfter: remediationSlotRequeue}, nil
	}

	step := rem.Steps[stepIdx]
	orig := node.DeepCopy()
	if node.Annotations == nil {
		node.Annotations = make(map[string]string, 6)
	}
	node.Annotations[RemediationActionAnnotation] = string(step.Action)
	node.Annotations[RemediationStateAnnotation] = RemediationStateRequested
	node.Annotations[RemediationStepAnnotation] = strconv.Itoa(stepIdx)
	node.Annotations[RemediationRequestedAtAnnotation] = now.Format(time.RFC3339)
	delete(node.Annotations, RemediationVerifyReportAnnotation)
	RecordRemediationAttempt(node, now, rem.Window, max(rem.MaxAttemptsPerWindow*2, remediationHistoryMaxCap))

	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		r.releaseSlot(node.Name)
		return ctrl.Result{}, err
	}

	metrics.RecordRemediationAction(string(step.Action), "requested")
	msg := fmt.Sprintf("requested remediation step %d (%s) on unhealthy node %s (timeout=%s)",
		stepIdx, step.Action, node.Name, step.Timeout)
	log.FromContext(ctx).Info("Requested tiered remediation step on unhealthy Node",
		"node", node.Name, "policy", eff.PolicyName, "step", stepIdx, "action", step.Action, "timeout", step.Timeout)
	r.event(node, corev1.EventTypeNormal, "NodeRemediationRequested", msg)
	r.notify(notify.EventPayload{
		Event:     notify.EventNodeRemediationRequested,
		Timestamp: now,
		Policy:    eff.PolicyName,
		Node:      node.Name,
		Layer:     "L3",
		Reason:    string(step.Action),
		Message:   msg,
	})
	return ctrl.Result{RequeueAfter: min(step.Timeout, remediationPollRequeue)}, nil
}

func (r *NodeRemediationReconciler) reconcileInFlightStep(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	poolKey string,
	now time.Time,
) (ctrl.Result, error) {
	stepIdx := parseStepIndex(node.Annotations[RemediationStepAnnotation])
	if stepIdx >= len(eff.Remediation.Steps) {
		return r.markExhausted(ctx, node, eff, "invalid_step_index", now)
	}
	r.refreshSlot(poolKey, node.Name)
	step := eff.Remediation.Steps[stepIdx]
	reqAt, hasReqAt := parseNodeTimeAnnotation(node, RemediationRequestedAtAnnotation)
	if !hasReqAt {
		// Backfill missing/malformed timestamp so the step timeout always makes
		// forward progress instead of holding the pool concurrency slot forever.
		orig := node.DeepCopy()
		if node.Annotations == nil {
			node.Annotations = make(map[string]string, 1)
		}
		node.Annotations[RemediationRequestedAtAnnotation] = now.Format(time.RFC3339)
		if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: min(step.Timeout, remediationPollRequeue)}, nil
	}
	elapsed := now.Sub(reqAt)
	if elapsed >= step.Timeout {
		metrics.RecordRemediationAction(string(step.Action), "timeout")
		log.FromContext(ctx).Info("Timed out waiting for Node remediation step; advancing ladder",
			"node", node.Name, "step", stepIdx, "action", step.Action, "timeout", step.Timeout)
		r.event(node, corev1.EventTypeWarning, "NodeRemediationStepTimeout",
			fmt.Sprintf("remediation step %d (%s) timed out after %s", stepIdx, step.Action, step.Timeout))
		return r.advanceOrExhaust(ctx, node, eff, poolKey, "step_timeout", now)
	}
	rem := max(step.Timeout-elapsed, time.Second)
	return ctrl.Result{RequeueAfter: min(rem, remediationPollRequeue)}, nil
}

func (r *NodeRemediationReconciler) reconcileStepSucceeded(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	poolKey string,
	now time.Time,
) (ctrl.Result, error) {
	stepIdx := parseStepIndex(node.Annotations[RemediationStepAnnotation])
	action := node.Annotations[RemediationActionAnnotation]
	r.refreshSlot(poolKey, node.Name)

	// Wait for node readiness and hard L1 condition recovery (e.g. after NodeReboot)
	// before creating the post-remediation Verify NodeReport.
	condActive := false
	if len(eff.UnhealthyConditions) > 0 {
		eval := EvaluateConditionRules(node, eff.UnhealthyConditions, 0, now)
		condActive = eval.HasUnhealthyMatch()
	}
	if !isNodeReady(node) || condActive {
		reqAt, hasReqAt := parseNodeTimeAnnotation(node, RemediationRequestedAtAnnotation)
		if !hasReqAt {
			orig := node.DeepCopy()
			if node.Annotations == nil {
				node.Annotations = make(map[string]string, 1)
			}
			node.Annotations[RemediationRequestedAtAnnotation] = now.Format(time.RFC3339)
			if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: remediationPollRequeue}, nil
		}
		stepTimeout := defaultRemediationStepTimeout
		if stepIdx >= 0 && stepIdx < len(eff.Remediation.Steps) {
			stepTimeout = eff.Remediation.Steps[stepIdx].Timeout
		}
		if now.Sub(reqAt) >= stepTimeout*2 {
			metrics.RecordRemediationAction(action, "recovery_timeout")
			return r.advanceOrExhaust(ctx, node, eff, poolKey, "node_not_recovered_after_remediation", now)
		}
		return ctrl.Result{RequeueAfter: remediationPollRequeue}, nil
	}

	succeededToken := strconv.Itoa(stepIdx) + "|" + node.Annotations[RemediationRequestedAtAnnotation]
	if r.markSucceededMetricOnce(node.Name, succeededToken) {
		metrics.RecordRemediationAction(action, "succeeded")
	}
	if !eff.Remediation.TriggerVerifyAfterRemediation {
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	}

	reqUnix := now.Unix()
	if reqAt, ok := parseNodeTimeAnnotation(node, RemediationRequestedAtAnnotation); ok {
		reqUnix = reqAt.Unix()
	}
	verifyName := RemediationVerifyReportName(node.Name, stepIdx, reqUnix)
	var existing nhv1alpha1.NodeReport
	if err := r.Get(ctx, types.NamespacedName{Name: verifyName}, &existing); apierrors.IsNotFound(err) {
		rep := &nhv1alpha1.NodeReport{
			Name: verifyName,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: node.Name,
				Action:   nhv1alpha1.ActionVerify,
				Reason:   "PostRepairVerify",
				Source:   RemediationReportSource,
				Evidence: fmt.Sprintf("Post-remediation verification after step %d (%s)", stepIdx, action),
			},
		}
		if err := r.Create(ctx, rep); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}
	} else if err != nil {
		return ctrl.Result{}, err
	}

	orig := node.DeepCopy()
	if node.Annotations == nil {
		node.Annotations = make(map[string]string, 2)
	}
	node.Annotations[RemediationStateAnnotation] = RemediationStateVerifying
	node.Annotations[RemediationVerifyReportAnnotation] = verifyName
	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		return ctrl.Result{}, err
	}
	log.FromContext(ctx).Info("Triggered post-remediation verification NodeReport for Node",
		"node", node.Name, "step", stepIdx, "action", action, "report", verifyName)
	r.event(node, corev1.EventTypeNormal, "NodeRemediationVerifying",
		fmt.Sprintf("remediation step %d (%s) succeeded; verifying via NodeReport %s", stepIdx, action, verifyName))
	return ctrl.Result{RequeueAfter: diagPollRequeue}, nil
}

func (r *NodeRemediationReconciler) reconcileVerifying(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	poolKey string,
	now time.Time,
) (ctrl.Result, error) {
	verifyName := strings.TrimSpace(node.Annotations[RemediationVerifyReportAnnotation])
	if verifyName == "" {
		return r.advanceOrExhaust(ctx, node, eff, poolKey, "missing_verify_report", now)
	}
	var rep nhv1alpha1.NodeReport
	if err := r.Get(ctx, types.NamespacedName{Name: verifyName}, &rep); err != nil {
		if apierrors.IsNotFound(err) && r.APIReader != nil {
			err = r.APIReader.Get(ctx, types.NamespacedName{Name: verifyName}, &rep)
		}
		if err != nil {
			if apierrors.IsNotFound(err) {
				return r.advanceOrExhaust(ctx, node, eff, poolKey, "verify_report_deleted", now)
			}
			return ctrl.Result{}, err
		}
	}
	if !rep.Status.Phase.IsTerminal() {
		r.refreshSlot(poolKey, node.Name)
		return ctrl.Result{RequeueAfter: diagPollRequeue}, nil
	}
	switch rep.Status.Phase {
	case nhv1alpha1.ReportPhaseCleared:
		// Unhealthy taint removal will clear transient annotations on the next reconcile.
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	case nhv1alpha1.ReportPhaseInconclusive:
		// Diagnostic could not run (e.g. image pull error); hold for manual operator review.
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	default:
		action := node.Annotations[RemediationActionAnnotation]
		metrics.RecordRemediationAction(action, "verify_failed")
		log.FromContext(ctx).Info("Post-remediation verification failed on Node; advancing ladder",
			"node", node.Name, "action", action, "report", verifyName)
		return r.advanceOrExhaust(ctx, node, eff, poolKey, "verify_failed", now)
	}
}

func (r *NodeRemediationReconciler) advanceOrExhaust(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	poolKey, failureReason string,
	now time.Time,
) (ctrl.Result, error) {
	stepIdx := parseStepIndex(node.Annotations[RemediationStepAnnotation])
	nextStep := stepIdx + 1
	if nextStep < len(eff.Remediation.Steps) {
		return r.requestStep(ctx, node, eff, poolKey, nextStep, now)
	}
	return r.markExhausted(ctx, node, eff, failureReason, now)
}

func (r *NodeRemediationReconciler) markExhausted(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	reason string,
	now time.Time,
) (ctrl.Result, error) {
	r.releaseSlot(node.Name)
	orig := node.DeepCopy()
	if node.Annotations == nil {
		node.Annotations = make(map[string]string, 2)
	}
	node.Annotations[RemediationStateAnnotation] = RemediationStateExhausted
	node.Annotations[RepairRequiredAnnotation] = annotationValueTrue
	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		return ctrl.Result{}, err
	}
	action := node.Annotations[RemediationActionAnnotation]
	metrics.RecordRemediationAction(action, "exhausted")
	msg := fmt.Sprintf("auto-remediation exhausted on node %s (%s); physical repair/RMA required", node.Name, reason)
	log.FromContext(ctx).Info("Marked Node as repair-required after remediation ladder exhausted",
		"node", node.Name, "policy", eff.PolicyName, "reason", reason)
	r.event(node, corev1.EventTypeWarning, "NodeRepairRequired", msg)
	r.notify(notify.EventPayload{
		Event:     notify.EventNodeRepairRequired,
		Timestamp: now,
		Policy:    eff.PolicyName,
		Node:      node.Name,
		Layer:     "L3",
		Reason:    reason,
		Message:   msg,
	})
	return ctrl.Result{}, nil
}

// RemediationVerifyReportName returns a deterministic <=63 char DNS-1123 name
// for an automatic post-remediation Verify NodeReport.
func RemediationVerifyReportName(nodeName string, stepIdx int, reqUnix int64) string {
	base := fmt.Sprintf("verify-rem-%s-s%d-%s", nodeName, stepIdx, strconv.FormatInt(reqUnix, 36))
	key := fmt.Sprintf("rem-verify/%s/%d/%d", nodeName, stepIdx, reqUnix)
	return truncateWithHash(base, key, "verify-rem", true)
}

func (r *NodeRemediationReconciler) clearTransientAnnotations(ctx context.Context, node *corev1.Node) error {
	orig := node.DeepCopy()
	if !ClearRemediationTransientAnnotations(node) {
		return nil
	}
	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		return err
	}
	log.FromContext(ctx).Info("Cleared remediation annotations on Node after unhealthy taint removed", "node", node.Name)
	return nil
}

func (r *NodeRemediationReconciler) resolveRemediationPolicy(node *corev1.Node) (ResolvedPolicy, bool) {
	if node == nil || r.Policies == nil || !r.Shard.OwnsNode(node.Name) {
		return ResolvedPolicy{}, false
	}
	if !r.AllowControlPlane && IsControlPlaneNode(node) {
		return ResolvedPolicy{}, false
	}
	if IsExemptNode(node) {
		return ResolvedPolicy{}, false
	}
	eff, matched := r.Policies.ResolveForNode(node)
	if !matched || !eff.Remediation.Enabled || len(eff.Remediation.Steps) == 0 {
		return ResolvedPolicy{}, false
	}
	return eff, true
}

func matchesRemediationReasons(node *corev1.Node, matchReasons []string) bool {
	if len(matchReasons) == 0 {
		return true
	}
	raw := strings.TrimSpace(node.Annotations[QuarantineReasonAnnotation])
	if raw == "" {
		return false
	}
	if slices.Contains(matchReasons, raw) {
		return true
	}
	// Strip "=True"/"=False" condition status suffix so MatchReasons can list "GPUXidResettable".
	if prefix, _, ok := strings.Cut(raw, "="); ok {
		return slices.Contains(matchReasons, strings.TrimSpace(prefix))
	}
	return false
}

func parseStepIndex(raw string) int {
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || v < 0 {
		return 0
	}
	return v
}

func (r *NodeRemediationReconciler) markSucceededMetricOnce(nodeName, token string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.recordedSucceeded == nil {
		r.recordedSucceeded = make(map[string]string)
	}
	if r.recordedSucceeded[nodeName] == token {
		return false
	}
	r.recordedSucceeded[nodeName] = token
	return true
}

func (r *NodeRemediationReconciler) seedSlotsOnce(ctx context.Context, now time.Time) {
	r.mu.Lock()
	already := r.slotsSeeded
	r.mu.Unlock()
	if already || r.Client == nil || r.Policies == nil {
		return
	}
	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList); err != nil {
		return
	}
	unhKey := r.unhealthyKey()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.slotsSeeded {
		return
	}
	if r.activeByPool == nil {
		r.activeByPool = make(map[string]map[string]time.Time)
	}
	for i := range nodeList.Items {
		n := &nodeList.Items[i]
		if !r.Shard.OwnsNode(n.Name) || !HasTaint(n, unhKey) {
			continue
		}
		switch n.Annotations[RemediationStateAnnotation] {
		case RemediationStateRequested, RemediationStateInProgress, RemediationStateSucceeded, RemediationStateVerifying:
			eff, matched := r.Policies.ResolveForNode(n)
			if !matched {
				continue
			}
			pk := eff.PolicyName
			if pk == "" {
				pk = defaultPoolLabel
			}
			if r.activeByPool[pk] == nil {
				r.activeByPool[pk] = make(map[string]time.Time)
			}
			if _, exists := r.activeByPool[pk][n.Name]; !exists {
				r.activeByPool[pk][n.Name] = now
			}
		}
	}
	r.slotsSeeded = true
}

func (r *NodeRemediationReconciler) acquireSlot(poolKey, nodeName string, maxConc int) bool {
	if maxConc <= 0 {
		maxConc = defaultRemediationMaxConcurrent
	}
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.activeByPool == nil {
		r.activeByPool = make(map[string]map[string]time.Time)
	}
	nodes := r.activeByPool[poolKey]
	if nodes == nil {
		nodes = make(map[string]time.Time)
		r.activeByPool[poolKey] = nodes
	}
	for n, lastSeen := range nodes {
		if now.Sub(lastSeen) > remediationSlotLease {
			delete(nodes, n)
		}
	}
	if _, ok := nodes[nodeName]; ok {
		nodes[nodeName] = now
		return true
	}
	if len(nodes) >= maxConc {
		return false
	}
	nodes[nodeName] = now
	return true
}

func (r *NodeRemediationReconciler) refreshSlot(poolKey, nodeName string) {
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.activeByPool == nil {
		r.activeByPool = make(map[string]map[string]time.Time)
	}
	if r.activeByPool[poolKey] == nil {
		r.activeByPool[poolKey] = make(map[string]time.Time)
	}
	r.activeByPool[poolKey][nodeName] = now
}

func (r *NodeRemediationReconciler) releaseSlot(nodeName string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.recordedSucceeded, nodeName)
	for pool, nodes := range r.activeByPool {
		delete(nodes, nodeName)
		if len(nodes) == 0 {
			delete(r.activeByPool, pool)
		}
	}
}

func (r *NodeRemediationReconciler) unhealthyKey() string {
	return ResolveTaintKey(r.UnhealthyTaintKey, DefaultUnhealthyTaintKey)
}

func (r *NodeRemediationReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *NodeRemediationReconciler) event(node *corev1.Node, eventType, reason, msg string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(node, nil, eventType, reason, reason, "%s", msg)
}

func (r *NodeRemediationReconciler) notify(payload notify.EventPayload) {
	if r.Notifier == nil {
		return
	}
	if payload.Timestamp.IsZero() {
		payload.Timestamp = r.now().UTC()
	}
	r.Notifier.Notify(payload)
}

// EventPredicate filters Node events so only confirmed unhealthy Nodes with
// remediation enabled or needing remediation annotation cleanup are queued.
func (r *NodeRemediationReconciler) EventPredicate() predicate.Funcs {
	unhealthyKey := r.unhealthyKey()
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			node, ok := e.Object.(*corev1.Node)
			if !ok || !r.Shard.OwnsNode(node.Name) {
				return false
			}
			if HasTaint(node, unhealthyKey) {
				_, eligible := r.resolveRemediationPolicy(node)
				return eligible
			}
			return node.Annotations[RemediationStateAnnotation] != "" ||
				node.Annotations[RemediationActionAnnotation] != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 || !r.Shard.OwnsNode(newNode.Name) {
				return false
			}
			oldHas := HasTaint(oldNode, unhealthyKey)
			newHas := HasTaint(newNode, unhealthyKey)
			if !oldHas && !newHas {
				return newNode.Annotations[RemediationStateAnnotation] != "" ||
					newNode.Annotations[RemediationActionAnnotation] != "" ||
					newNode.Annotations[RepairRequiredAnnotation] != ""
			}
			if oldHas != newHas {
				return true
			}
			if oldNode.Annotations[RemediationStateAnnotation] != newNode.Annotations[RemediationStateAnnotation] ||
				oldNode.Annotations[DrainStateAnnotation] != newNode.Annotations[DrainStateAnnotation] ||
				oldNode.Annotations[ExemptAnnotation] != newNode.Annotations[ExemptAnnotation] ||
				oldNode.Annotations[RepairRequiredAnnotation] != newNode.Annotations[RepairRequiredAnnotation] ||
				oldNode.Annotations[QuarantineReasonAnnotation] != newNode.Annotations[QuarantineReasonAnnotation] ||
				isNodeReady(oldNode) != isNodeReady(newNode) ||
				!r.Policies.RelevantConditionsEqual(oldNode.Status.Conditions, newNode.Status.Conditions) {
				return true
			}
			return !r.Policies.RelevantLabelsEqual(oldNode.Labels, newNode.Labels)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if node, ok := e.Object.(*corev1.Node); ok && r.Shard.OwnsNode(node.Name) {
				r.releaseSlot(node.Name)
			}
			return false
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func (r *NodeRemediationReconciler) verifyReportPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRep, ok1 := e.ObjectOld.(*nhv1alpha1.NodeReport)
			newRep, ok2 := e.ObjectNew.(*nhv1alpha1.NodeReport)
			if !ok1 || !ok2 {
				return false
			}
			if newRep.Spec.Action != nhv1alpha1.ActionVerify || newRep.Spec.Source != RemediationReportSource {
				return false
			}
			return !oldRep.Status.Phase.IsTerminal() && newRep.Status.Phase.IsTerminal()
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// SetupWithManager registers NodeRemediationReconciler on mgr.
func (r *NodeRemediationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Policies == nil {
		return fmt.Errorf("NodeRemediationReconciler Policies store must not be nil")
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("nodehealth-remediation")
	}
	maxConc := r.MaxConcurrentReconciles
	if maxConc <= 0 {
		maxConc = 2
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}, builder.WithPredicates(r.EventPredicate())).
		Watches(&nhv1alpha1.NodeReport{},
			handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
				rep, ok := obj.(*nhv1alpha1.NodeReport)
				if !ok || rep.Spec.NodeName == "" || !r.Shard.OwnsNode(rep.Spec.NodeName) {
					return nil
				}
				return []reconcile.Request{{Name: rep.Spec.NodeName}}
			}),
			builder.WithPredicates(r.verifyReportPredicate())).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: maxConc,
			RateLimiter:             DefaultControllerRateLimiter(),
		}).
		Named("nodehealth-remediation").
		Complete(r)
}
