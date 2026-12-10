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
	"strings"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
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
	// NodeNameIndexField indexes NodeReport objects by spec.nodeName.
	NodeNameIndexField = "spec.nodeName"

	// HostnameLabel pins diagnostic Jobs to the target Node via NodeAffinity.
	HostnameLabel = "kubernetes.io/hostname"

	// NodeNameAnnotation records the untruncated target node name on diagnostic Jobs.
	NodeNameAnnotation = "nodehealth.scclabs.dev/node-name"

	// ReportUIDAnnotation records the owning NodeReport UID on diagnostic Jobs.
	ReportUIDAnnotation = "nodehealth.scclabs.dev/report-uid"

	diagnosticContainerName = "diagnostic"
	defaultDiagNamespace    = "nodehealth-system"
	defaultDiagTimeoutSec   = int64(300)
	defaultAggregationWin   = 30 * time.Minute
	defaultMinDistinctTasks = 2
	budgetRetryRequeue      = time.Minute
	diagPollRequeue         = 30 * time.Second
	conditionTypeReady      = "Ready"
)

// +kubebuilder:rbac:groups=nodehealth.scclabs.dev,resources=nodereports,verbs=get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups=nodehealth.scclabs.dev,resources=nodereports/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nodehealth.scclabs.dev,resources=nodereports/finalizers,verbs=update
// +kubebuilder:rbac:namespace=nodehealth-system,groups=batch,resources=jobs,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:namespace=nodehealth-system,groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:namespace=nodehealth-system,groups="",resources=pods/log,verbs=get

// PodLogReader reads raw container logs for a diagnostic pod.
type PodLogReader func(ctx context.Context, namespace, podName, container string) (string, error)

// ExtractNodeReportNodeName extracts spec.nodeName for field indexing.
func ExtractNodeReportNodeName(rawObj client.Object) []string {
	rep, ok := rawObj.(*nhv1alpha1.NodeReport)
	if !ok || rep.Spec.NodeName == "" {
		return nil
	}
	return []string{rep.Spec.NodeName}
}

// NodeReportReconciler (Layer 2 + Layer 3 / L2/L3) aggregates suspected node
// reports, enforces the blast-radius budget, runs a single NodeAffinity-pinned
// diagnostic Job per node, and either clears the node or escalates to
// permanent quarantine.
type NodeReportReconciler struct {
	client.Client
	Scheme    *runtime.Scheme
	Recorder  recorder.EventRecorder
	LogReader PodLogReader

	// Aggregation settings for Suspected reports.
	MinDistinctTasks  int
	AggregationWindow time.Duration

	// Taint keys, pool scope, and blast-radius budget.
	UnhealthyTaintKey string
	SuspectedTaintKey string
	PoolSelector      labels.Selector
	AllowControlPlane bool
	Budget            QuarantineBudget

	// Diagnostic Job template settings.
	DiagnosticNamespace           string
	DiagnosticImage               string
	DiagnosticCommand             []string
	DiagnosticGPUCount            int32
	DiagnosticAcceleratorResource string
	DiagnosticShmSize             string
	DiagnosticExtraResources      corev1.ResourceList
	DiagnosticAllowIPCLock        bool
	DiagnosticHostNetwork         bool
	DiagnosticImagePullSecrets    []string
	DiagnosticTimeoutSeconds      int64
	ExtraTolerationKeys           []string

	// MinMetricValue asserts that the parsed benchmark metric meets this threshold
	// when > 0. Zero skips threshold checking and treats Job exit 0 as Pass.
	MinMetricValue float64

	// MetricOperator controls threshold comparison ("gte" default, or "lte").
	MetricOperator string

	// ReportTTL controls garbage collection of terminal NodeReports (0 = disabled).
	ReportTTL time.Duration

	// DryRun logs and records events/metrics without mutating Nodes or creating Jobs.
	DryRun bool

	// Cooldown and flapping protection for suspected diagnostics.
	DiagnosticCooldown      time.Duration
	FlappingWindow          time.Duration
	MaxDiagnosticsPerWindow int

	// Policies optionally resolves per-pool NodeHealthPolicy overrides.
	Policies *PolicyStore

	// Notifier optionally dispatches asynchronous webhook notifications.
	Notifier notify.Notifier

	// UnhealthyConditions is checked by ActionVerify before uncordoning a node.
	UnhealthyConditions []ConditionRule

	// MaxConcurrentReconciles controls worker concurrency (defaults to 4 when <= 0).
	MaxConcurrentReconciles int

	// UseNodeIndex enables O(1) indexed NodeReport lookups by spec.nodeName.
	// Enabled automatically by SetupWithManager.
	UseNodeIndex bool

	// Now is overridable for tests.
	Now func() time.Time

	// nodeDiagLocks serializes per-node diagnostic Job lookup and creation
	// across concurrent workers to prevent duplicate Jobs on the same node.
	nodeDiagLocks sync.Map

	// activeNodeJobs tracks the in-flight diagnostic Job ("ns/name") per node
	// so concurrent reconcilers immediately reuse it even before informer sync.
	activeNodeJobs sync.Map
}

// Reconcile drives one NodeReport through aggregation, quarantine, diagnostic Job, and verdict.
func (r *NodeReportReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var report nhv1alpha1.NodeReport
	if err := r.Get(ctx, req.NamespacedName, &report); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !report.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.handleDeletion(ctx, &report)
	}

	if report.Status.Phase.IsTerminal() {
		return r.reconcileTerminal(ctx, &report)
	}

	beforeStatus := report.Status.DeepCopy()
	now := r.now()
	report.Status.ObservedGeneration = report.Generation

	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: report.Spec.NodeName}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, r.finishReport(ctx, &report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy,
				"NodeNotFound", fmt.Sprintf("Node %s no longer exists", report.Spec.NodeName), now, false)
		}
		return ctrl.Result{}, err
	}

	if !r.AllowControlPlane && IsControlPlaneNode(&node) {
		msg := fmt.Sprintf("Node %s is a control-plane node; automatic quarantine disabled", node.Name)
		return ctrl.Result{}, r.finishReport(ctx, &report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
			"ControlPlaneProtected", msg, now, false)
	}

	action := report.Spec.Action
	if action == "" {
		action = nhv1alpha1.ActionReport
	}

	if action != nhv1alpha1.ActionVerify && IsExemptNode(&node) {
		msg := fmt.Sprintf("Node %s is exempt from automatic quarantine (%s=true)", node.Name, ExemptAnnotation)
		r.event(&report, corev1.EventTypeNormal, "NodeExempted", msg)
		return ctrl.Result{}, r.finishReport(ctx, &report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
			"NodeExempted", msg, now, false)
	}

	eff, inPool := r.resolvePolicy(&node)
	if !inPool {
		msg := fmt.Sprintf("Node %s does not match configured pool selector; report ignored", node.Name)
		return ctrl.Result{}, r.finishReport(ctx, &report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
			"OutOfPool", msg, now, false)
	}

	prof := eff.SelectDiagnosticProfile(report.Spec.Reason)

	if action == nhv1alpha1.ActionVerify {
		return r.reconcileVerify(ctx, &report, beforeStatus, &node, eff, prof, now)
	}

	// If the node already holds a permanent unhealthy taint, settle immediately
	// rather than running a diagnostic Job and falsely reporting Cleared.
	if HasTaint(&node, r.unhealthyKey()) {
		return ctrl.Result{}, r.finishReport(ctx, &report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy,
			"AlreadyUnhealthy", fmt.Sprintf("Node %s already holds permanent taint %s", node.Name, r.unhealthyKey()), now, true)
	}

	severity := report.Spec.Severity
	if severity == "" {
		severity = nhv1alpha1.SeveritySuspected
	}

	// Step 1: Multi-task aggregation, window expiry, cooldown, and flapping checks for Suspected reports.
	if severity == nhv1alpha1.SeveritySuspected && report.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
		done, res, err := r.reconcileSuspectedPreflight(ctx, &report, beforeStatus, &node, eff, now)
		if done || err != nil {
			return res, err
		}
	}

	// Step 2: Refuse to permanently quarantine a Suspected node when no
	// diagnostic image is configured.
	if severity == nhv1alpha1.SeveritySuspected && prof.Image == "" {
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = "Diagnostic image not configured; suspected node not quarantined"
		r.setReadyCondition(&report, metav1.ConditionFalse, "DiagnosticImageNotConfigured", report.Status.Message)
		r.event(&report, corev1.EventTypeWarning, "DiagnosticImageNotConfigured", report.Status.Message)
		return ctrl.Result{}, r.updateStatusIfChanged(ctx, beforeStatus, &report)
	}

	// Step 3: Enforce blast-radius circuit breaker and dry-run before adding any new quarantine taint.
	done, res, err := r.checkBudgetAndDryRun(ctx, &report, beforeStatus, &node, eff, now)
	if done || err != nil {
		return res, err
	}

	// Step 4: Confirmed + (SkipDiagnostic or no DiagnosticImage) -> immediate permanent quarantine.
	if severity == nhv1alpha1.SeverityConfirmed && (report.Spec.SkipDiagnostic || prof.Image == "") {
		return r.reconcileConfirmedImmediate(ctx, &report, beforeStatus, &node, eff, now)
	}

	// Step 5: Attach finalizer before tainting so deleting the report mid-diagnosis
	// cleans up the temporary suspected taint.
	if !controllerutil.ContainsFinalizer(&report, ReportFinalizer) {
		controllerutil.AddFinalizer(&report, ReportFinalizer)
		if err := r.Update(ctx, &report); err != nil {
			eff.Budget.ReleaseReservation(node.Name)
			return ctrl.Result{}, err
		}
	}

	taintAdded, err := r.ensureSuspectedTaint(ctx, &node, &report, now)
	if err != nil {
		eff.Budget.ReleaseReservation(node.Name)
		return ctrl.Result{}, err
	}
	if taintAdded {
		metrics.RecordQuarantineAction("L2", "taint_suspected", report.Spec.Reason, false)
	}

	// Step 6: Deduplicated per-node diagnostic Job and verdict.
	return r.reconcileDiagnosticJob(ctx, &report, beforeStatus, &node, eff, prof, now)
}

func (r *NodeReportReconciler) reconcileTerminal(ctx context.Context, report *nhv1alpha1.NodeReport) (ctrl.Result, error) {
	if err := r.removeFinalizer(ctx, report); err != nil {
		return ctrl.Result{}, err
	}
	if r.ReportTTL <= 0 {
		return ctrl.Result{}, nil
	}
	now := r.now()
	base := report.CreationTimestamp.Time
	if report.Status.CompletedAt != nil && !report.Status.CompletedAt.IsZero() {
		base = report.Status.CompletedAt.Time
	}
	if now.Sub(base) >= r.ReportTTL {
		if err := r.Delete(ctx, report); err != nil {
			if apierrors.IsNotFound(err) {
				return ctrl.Result{}, nil
			}
			return ctrl.Result{}, err
		}
		metrics.ReportsGCTotal.WithLabelValues(string(report.Status.Phase)).Inc()
		log.FromContext(ctx).Info("Deleted expired terminal NodeReport",
			"report", report.Name, "phase", report.Status.Phase)
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: base.Add(r.ReportTTL).Sub(now)}, nil
}

func (r *NodeReportReconciler) reconcileSuspectedPreflight(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	now time.Time,
) (bool, ctrl.Result, error) {
	done, res, err := r.reconcileAggregation(ctx, report, beforeStatus, eff, now)
	if done || err != nil {
		return true, res, err
	}

	if eff.DiagnosticCooldown > 0 {
		if lastCleared, ok := LastClearedAt(node); ok && now.Sub(lastCleared) < eff.DiagnosticCooldown {
			msg := fmt.Sprintf("Node %s is in diagnostic cooldown (%s remaining)", node.Name, eff.DiagnosticCooldown-now.Sub(lastCleared))
			return true, ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
				"InCooldown", msg, now, false)
		}
	}

	if eff.MaxDiagnosticsPerWindow > 0 && eff.FlappingWindow > 0 {
		recent := RecentDiagnosticCount(node, now, eff.FlappingWindow)
		if recent >= eff.MaxDiagnosticsPerWindow {
			metrics.NodeFlappingTotal.Inc()
			msg := fmt.Sprintf("Node %s reached flapping threshold (%d diagnostics within %s); skipping automatic quarantine",
				node.Name, recent, eff.FlappingWindow)
			r.event(report, corev1.EventTypeWarning, "NodeFlappingDetected", msg)
			log.FromContext(ctx).Info("Detected flapping Node diagnostics",
				"node", node.Name, "report", report.Name, "recentDiagnostics", recent, "window", eff.FlappingWindow)
			return true, ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
				"FlappingDetected", msg, now, false)
		}
	}

	return false, ctrl.Result{}, nil
}

func (r *NodeReportReconciler) checkBudgetAndDryRun(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	now time.Time,
) (bool, ctrl.Result, error) {
	ok, budgetReason, err := eff.Budget.CanQuarantine(ctx, r.Client, node)
	if err != nil {
		return true, ctrl.Result{}, err
	}
	if !ok {
		metrics.BudgetBlocksTotal.Inc()
		report.Status.Phase = nhv1alpha1.ReportPhaseBlockedByBudget
		report.Status.Message = budgetReason
		r.setReadyCondition(report, metav1.ConditionFalse, "BlockedByBudget", budgetReason)
		r.event(report, corev1.EventTypeWarning, "QuarantineBlockedByBudget", budgetReason)
		r.notify(notify.EventPayload{
			Event:     notify.EventQuarantineBlockedByBudget,
			Timestamp: now.UTC(),
			Node:      node.Name,
			Layer:     "L2",
			Reason:    report.Spec.Reason,
			Report:    report.Name,
			Message:   budgetReason,
		})
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return true, ctrl.Result{}, err
		}
		return true, ctrl.Result{RequeueAfter: budgetRetryRequeue}, nil
	}

	if r.DryRun {
		eff.Budget.ReleaseReservation(node.Name)
		metrics.RecordQuarantineAction("L2", "taint_suspected", report.Spec.Reason, true)
		msg := fmt.Sprintf("Dry-run: would quarantine node %s (reason=%s)", node.Name, report.Spec.Reason)
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = msg
		r.setReadyCondition(report, metav1.ConditionFalse, "DryRun", msg)
		r.event(report, corev1.EventTypeNormal, "DryRunNodeQuarantine", msg)
		log.FromContext(ctx).Info("Dry-run skipping quarantine mutation on Node",
			"node", node.Name, "report", report.Name, "reason", report.Spec.Reason)
		return true, ctrl.Result{}, r.updateStatusIfChanged(ctx, beforeStatus, report)
	}

	return false, ctrl.Result{}, nil
}

func (r *NodeReportReconciler) reconcileConfirmedImmediate(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	now time.Time,
) (ctrl.Result, error) {
	if err := r.escalateNode(ctx, node, report.Spec.Reason, "L2/nodereport/"+report.Name, now); err != nil {
		eff.Budget.ReleaseReservation(node.Name)
		return ctrl.Result{}, err
	}
	metrics.RecordQuarantineAction("L2", "escalate_unhealthy", report.Spec.Reason, false)
	msg := fmt.Sprintf("Confirmed fault (%s); applied %s taint", report.Spec.Reason, r.unhealthyKey())
	r.notify(notify.EventPayload{
		Event:     notify.EventNodeQuarantined,
		Timestamp: now.UTC(),
		Node:      node.Name,
		Layer:     "L3",
		Reason:    report.Spec.Reason,
		Report:    report.Name,
		Message:   msg,
	})
	return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "ConfirmedUnhealthy", msg, now, true)
}

func (r *NodeReportReconciler) reconcileVerify(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	prof DiagnosticProfileConfig,
	now time.Time,
) (ctrl.Result, error) {
	if !HasTaint(node, r.unhealthyKey()) {
		msg := fmt.Sprintf("Node %s does not hold permanent taint %s; verification not needed", node.Name, r.unhealthyKey())
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
			"NotQuarantined", msg, now, false)
	}

	if len(eff.UnhealthyConditions) > 0 {
		if rule, ok := MatchesUnhealthyCondition(node, eff.UnhealthyConditions); ok {
			msg := fmt.Sprintf("Node %s still matches unhealthy condition %s=%s; refusing verification uncordon",
				node.Name, rule.Type, rule.UnhealthyStatus)
			return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy,
				"UnhealthyConditionActive", msg, now, false)
		}
	}

	if prof.Image == "" {
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = "Diagnostic image not configured; node verification deferred"
		r.setReadyCondition(report, metav1.ConditionFalse, "DiagnosticImageNotConfigured", report.Status.Message)
		r.event(report, corev1.EventTypeWarning, "DiagnosticImageNotConfigured", report.Status.Message)
		return ctrl.Result{}, r.updateStatusIfChanged(ctx, beforeStatus, report)
	}

	if r.DryRun {
		msg := fmt.Sprintf("Dry-run: would verify quarantined node %s (reason=%s)", node.Name, report.Spec.Reason)
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = msg
		r.setReadyCondition(report, metav1.ConditionFalse, "DryRun", msg)
		r.event(report, corev1.EventTypeNormal, "DryRunVerify", msg)
		log.FromContext(ctx).Info("Dry-run skipping diagnostic verification on Node",
			"node", node.Name, "report", report.Name, "reason", report.Spec.Reason)
		return ctrl.Result{}, r.updateStatusIfChanged(ctx, beforeStatus, report)
	}

	if !controllerutil.ContainsFinalizer(report, ReportFinalizer) {
		controllerutil.AddFinalizer(report, ReportFinalizer)
		if err := r.Update(ctx, report); err != nil {
			return ctrl.Result{}, err
		}
	}

	return r.reconcileDiagnosticJob(ctx, report, beforeStatus, node, eff, prof, now)
}

func (r *NodeReportReconciler) listReportsForNode(ctx context.Context, nodeName string) ([]nhv1alpha1.NodeReport, error) {
	var list nhv1alpha1.NodeReportList
	if r.UseNodeIndex {
		if err := r.List(ctx, &list, client.MatchingFields{NodeNameIndexField: nodeName}); err != nil {
			return nil, err
		}
		return list.Items, nil
	}
	if err := r.List(ctx, &list); err != nil {
		return nil, err
	}
	out := make([]nhv1alpha1.NodeReport, 0, len(list.Items))
	for i := range list.Items {
		if list.Items[i].Spec.NodeName == nodeName {
			out = append(out, list.Items[i])
		}
	}
	return out, nil
}

func (r *NodeReportReconciler) reconcileAggregation(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	eff ResolvedPolicy,
	now time.Time,
) (bool, ctrl.Result, error) {
	win := r.effectiveAggregationWindow(eff)
	if !report.CreationTimestamp.IsZero() && now.Sub(report.CreationTimestamp.Time) > win {
		err := r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "AggregationExpired",
			fmt.Sprintf("Aggregation window (%s) elapsed without reaching distinct task threshold", win), now, false)
		return true, ctrl.Result{}, err
	}
	distinct, err := r.countDistinctTasks(ctx, report.Spec.NodeName, win, now)
	if err != nil {
		return true, ctrl.Result{}, err
	}
	report.Status.DistinctTasks = int32(distinct)
	minTasks := r.effectiveMinDistinctTasks(eff)
	if distinct < minTasks {
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = fmt.Sprintf("Waiting for %d distinct task reports (%d/%d within %s)",
			minTasks, distinct, minTasks, win)
		r.setReadyCondition(report, metav1.ConditionFalse, "AwaitingAggregation", report.Status.Message)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return true, ctrl.Result{}, err
		}
		requeue := win
		if !report.CreationTimestamp.IsZero() {
			if rem := report.CreationTimestamp.Add(win).Sub(now); rem > 0 {
				requeue = rem
			} else {
				requeue = time.Second
			}
		}
		return true, ctrl.Result{RequeueAfter: requeue}, nil
	}
	return false, ctrl.Result{}, nil
}

func (r *NodeReportReconciler) handleDeletion(ctx context.Context, report *nhv1alpha1.NodeReport) error {
	if !controllerutil.ContainsFinalizer(report, ReportFinalizer) {
		return nil
	}
	if !report.Status.Phase.IsTerminal() {
		otherActive, err := r.hasOtherActiveDiagnosingReport(ctx, report.Spec.NodeName, report.Name)
		if err != nil {
			return err
		}
		if !otherActive {
			var node corev1.Node
			if err := r.Get(ctx, types.NamespacedName{Name: report.Spec.NodeName}, &node); err == nil {
				orig := node.DeepCopy()
				if RemoveTaint(&node, r.suspectedKey()) {
					if !HasTaint(&node, r.unhealthyKey()) {
						ClearQuarantineAnnotations(&node)
					}
					if patchErr := r.Patch(ctx, &node, client.MergeFrom(orig)); patchErr != nil {
						return patchErr
					}
				}
			} else if !apierrors.IsNotFound(err) {
				return err
			}
			if report.Status.DiagnosticJob != "" {
				if ns, name, ok := strings.Cut(report.Status.DiagnosticJob, "/"); ok {
					prop := metav1.DeletePropagationBackground
					_ = r.Delete(ctx, &batchv1.Job{
						Name: name, Namespace: ns,
					}, &client.DeleteOptions{PropagationPolicy: &prop})
					r.clearActiveNodeJob(report.Spec.NodeName, report.Status.DiagnosticJob)
				}
			}
		}
	}
	return r.removeFinalizer(ctx, report)
}

func (r *NodeReportReconciler) removeFinalizer(ctx context.Context, report *nhv1alpha1.NodeReport) error {
	if !controllerutil.ContainsFinalizer(report, ReportFinalizer) {
		return nil
	}
	controllerutil.RemoveFinalizer(report, ReportFinalizer)
	return r.Update(ctx, report)
}

func (r *NodeReportReconciler) hasOtherActiveDiagnosingReport(ctx context.Context, nodeName, excludeName string) (bool, error) {
	items, err := r.listReportsForNode(ctx, nodeName)
	if err != nil {
		return false, err
	}
	for i := range items {
		item := &items[i]
		if item.Name == excludeName || !item.DeletionTimestamp.IsZero() {
			continue
		}
		if item.Status.Phase == nhv1alpha1.ReportPhaseDiagnosing {
			return true, nil
		}
	}
	return false, nil
}

func (r *NodeReportReconciler) ensureSuspectedTaint(ctx context.Context, node *corev1.Node, report *nhv1alpha1.NodeReport, now time.Time) (bool, error) {
	if HasTaint(node, r.unhealthyKey()) || HasTaint(node, r.suspectedKey()) {
		return false, nil
	}
	orig := node.DeepCopy()
	taintAdded := EnsureTaint(node, r.suspectedKey(), TaintValueTrue)
	annChanged := SetQuarantineAnnotations(node, report.Spec.Reason, "L2/nodereport/"+report.Name, now)
	if !taintAdded && !annChanged {
		return false, nil
	}
	if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
		return false, err
	}
	log.FromContext(ctx).Info("Applied suspected taint on Node for diagnostic verification", "node", node.Name, "report", report.Name)
	return taintAdded, nil
}

func (r *NodeReportReconciler) lockNodeDiag(nodeName string) func() {
	v, _ := r.nodeDiagLocks.LoadOrStore(nodeName, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

func (r *NodeReportReconciler) clearActiveNodeJob(nodeName, jobRef string) {
	if jobRef != "" {
		r.activeNodeJobs.CompareAndDelete(nodeName, jobRef)
		return
	}
	r.activeNodeJobs.Delete(nodeName)
}

func (r *NodeReportReconciler) reconcileDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	prof DiagnosticProfileConfig,
	now time.Time,
) (ctrl.Result, error) {
	diagNS := r.diagnosticNamespace()
	unlock := r.lockNodeDiag(node.Name)
	job, err := r.findOrAttachDiagnosticJob(ctx, report, node.Name, diagNS)
	if err == nil && job == nil {
		job, err = r.createDiagnosticJob(ctx, report, diagNS, prof)
	}
	unlock()
	if err != nil {
		return ctrl.Result{}, err
	}
	if job == nil {
		jobName := DiagnosticJobName(report.Name)
		if report.Status.DiagnosticJob != "" {
			_, jobName, _ = strings.Cut(report.Status.DiagnosticJob, "/")
		}
		report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
		report.Status.DiagnosticJob = diagNS + "/" + jobName
		report.Status.Message = fmt.Sprintf("Diagnostic job %s/%s running on node %s", diagNS, jobName, node.Name)
		r.setReadyCondition(report, metav1.ConditionFalse, "Diagnosing", report.Status.Message)
		r.event(report, corev1.EventTypeNormal, "DiagnosticStarted", report.Status.Message)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: diagPollRequeue}, nil
	}

	jobRef := job.Namespace + "/" + job.Name
	report.Status.DiagnosticJob = jobRef
	succeeded, failed := jobOutcome(job)
	if !succeeded && !failed {
		report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
		report.Status.Message = fmt.Sprintf("Waiting for diagnostic job %s/%s", job.Namespace, job.Name)
		r.setReadyCondition(report, metav1.ConditionFalse, "Diagnosing", report.Status.Message)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: diagPollRequeue}, nil
	}

	r.clearActiveNodeJob(node.Name, jobRef)

	if failed {
		isVerify := report.Spec.Action == nhv1alpha1.ActionVerify
		if !isVerify {
			if err := r.escalateNode(ctx, node, report.Spec.Reason, "L3/nodereport/"+report.Name, now); err != nil {
				return ctrl.Result{}, err
			}
			metrics.RecordQuarantineAction("L3", "escalate_unhealthy", report.Spec.Reason, false)
		}
		metrics.DiagnosticsTotal.WithLabelValues("confirmed_unhealthy").Inc()
		if !job.CreationTimestamp.IsZero() {
			metrics.DiagnosticDurationSeconds.WithLabelValues("confirmed_unhealthy").Observe(now.Sub(job.CreationTimestamp.Time).Seconds())
		}
		msg := fmt.Sprintf("Diagnostic job %s/%s failed; node permanently quarantined", job.Namespace, job.Name)
		r.notify(notify.EventPayload{
			Event:     notify.EventDiagnosticFailed,
			Timestamp: now.UTC(),
			Node:      node.Name,
			Layer:     "L3",
			Reason:    report.Spec.Reason,
			Report:    report.Name,
			Message:   msg,
		})
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "DiagnosticFailed", msg, now, !isVerify)
	}

	return r.applyDiagnosticVerdict(ctx, report, beforeStatus, node, job, eff, prof, now)
}

// createDiagnosticJob creates a diagnostic Job for report. Returns (nil, nil) when
// newly created (setting report.Status.DiagnosticJob), or (&existing, nil) when an
// active compatible Job already existed.
func (r *NodeReportReconciler) createDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	diagNS string,
	prof DiagnosticProfileConfig,
) (*batchv1.Job, error) {
	jobName := DiagnosticJobName(report.Name)
	desired := r.buildDiagnosticJob(report, diagNS, jobName, prof)
	if err := r.Create(ctx, desired); err == nil {
		jobRef := diagNS + "/" + jobName
		report.Status.DiagnosticJob = jobRef
		r.activeNodeJobs.Store(report.Spec.NodeName, jobRef)
		return nil, nil
	} else if !apierrors.IsAlreadyExists(err) {
		return nil, err
	}

	var existing batchv1.Job
	if err := r.Get(ctx, types.NamespacedName{Namespace: diagNS, Name: jobName}, &existing); err != nil {
		return nil, err
	}
	succeeded, failed := jobOutcome(&existing)
	uidMismatch := report.UID != "" && existing.Annotations[ReportUIDAnnotation] != "" &&
		existing.Annotations[ReportUIDAnnotation] != string(report.UID)
	if jobTargetsNode(&existing, report.Spec.NodeName) && (!succeeded && !failed) && !uidMismatch {
		r.activeNodeJobs.Store(report.Spec.NodeName, existing.Namespace+"/"+existing.Name)
		return &existing, nil
	}

	// Stale finished or mismatched Job occupies the base name; disambiguate with UID.
	if report.UID != "" {
		uidJobName := DiagnosticJobNameWithUID(report.Name, string(report.UID))
		if uidJobName != jobName {
			uidDesired := r.buildDiagnosticJob(report, diagNS, uidJobName, prof)
			if err := r.Create(ctx, uidDesired); err == nil {
				jobRef := diagNS + "/" + uidJobName
				report.Status.DiagnosticJob = jobRef
				r.activeNodeJobs.Store(report.Spec.NodeName, jobRef)
				return nil, nil
			} else if !apierrors.IsAlreadyExists(err) {
				return nil, err
			}
			var existingUID batchv1.Job
			if err := r.Get(ctx, types.NamespacedName{Namespace: diagNS, Name: uidJobName}, &existingUID); err != nil {
				return nil, err
			}
			if s, f := jobOutcome(&existingUID); !s && !f {
				r.activeNodeJobs.Store(report.Spec.NodeName, existingUID.Namespace+"/"+existingUID.Name)
			}
			return &existingUID, nil
		}
	}
	return &existing, nil
}

// findOrAttachDiagnosticJob returns the report's bound Job, or reuses an already
// active diagnostic Job running on the same node to prevent duplicate GPU contention.
func (r *NodeReportReconciler) findOrAttachDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	nodeName, diagNS string,
) (*batchv1.Job, error) {
	if report.Status.DiagnosticJob != "" {
		if ns, name, ok := strings.Cut(report.Status.DiagnosticJob, "/"); ok {
			var bound batchv1.Job
			err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &bound)
			if err == nil {
				if jobTargetsNode(&bound, nodeName) {
					return &bound, nil
				}
				// Mismatched node binding (e.g. tampering attempt): detach and re-evaluate.
				report.Status.DiagnosticJob = ""
			} else if !apierrors.IsNotFound(err) {
				return nil, err
			}
		}
	}

	if v, ok := r.activeNodeJobs.Load(nodeName); ok {
		if cachedRef, ok := v.(string); ok {
			if ns, name, cutOK := strings.Cut(cachedRef, "/"); cutOK {
				var cached batchv1.Job
				err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &cached)
				if err == nil {
					succeeded, failed := jobOutcome(&cached)
					if cached.DeletionTimestamp.IsZero() && jobTargetsNode(&cached, nodeName) && !succeeded && !failed {
						return &cached, nil
					}
					r.clearActiveNodeJob(nodeName, cachedRef)
				} else if !apierrors.IsNotFound(err) {
					return nil, err
				}
			}
		}
	}

	var jobs batchv1.JobList
	if err := r.List(ctx, &jobs, client.InNamespace(diagNS), client.MatchingLabels{
		ManagedByLabel: ManagedByValue,
		NodeLabel:      SafeLabelValue(nodeName),
	}); err != nil {
		return nil, err
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if !j.DeletionTimestamp.IsZero() || !jobTargetsNode(j, nodeName) {
			continue
		}
		succeeded, failed := jobOutcome(j)
		if !succeeded && !failed {
			r.activeNodeJobs.Store(nodeName, j.Namespace+"/"+j.Name)
			return j, nil
		}
	}
	return nil, nil
}

func jobTargetsNode(job *batchv1.Job, nodeName string) bool {
	if job == nil || nodeName == "" {
		return false
	}
	if ann := job.Annotations[NodeNameAnnotation]; ann != "" {
		return ann == nodeName
	}
	if aff := job.Spec.Template.Spec.Affinity; aff != nil && aff.NodeAffinity != nil &&
		aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		for _, term := range aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
			for _, expr := range term.MatchExpressions {
				if expr.Key == HostnameLabel && slices.Contains(expr.Values, nodeName) {
					return true
				}
			}
		}
		return false
	}
	return job.Labels[NodeLabel] == SafeLabelValue(nodeName)
}

func (r *NodeReportReconciler) applyDiagnosticVerdict(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	job *batchv1.Job,
	eff ResolvedPolicy,
	prof DiagnosticProfileConfig,
	now time.Time,
) (ctrl.Result, error) {
	isVerify := report.Spec.Action == nhv1alpha1.ActionVerify
	passed, metric, allMetrics, evalMsg, evalErr := r.evaluateDiagnosticOutput(ctx, job.Namespace, job.Name, prof, isVerify)
	if evalErr != nil {
		return ctrl.Result{}, evalErr
	}
	report.Status.Metric = metric
	report.Status.Metrics = allMetrics

	observeDuration := func(verdict string) {
		if job != nil && !job.CreationTimestamp.IsZero() {
			metrics.DiagnosticDurationSeconds.WithLabelValues(verdict).Observe(now.Sub(job.CreationTimestamp.Time).Seconds())
		}
	}

	// Re-check node in case Layer 1 applied a permanent unhealthy taint mid-diagnosis.
	var freshNode corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: node.Name}, &freshNode); err == nil {
		node = &freshNode
	} else if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	if isVerify {
		if passed {
			orig := node.DeepCopy()
			removedUnhealthy := RemoveTaint(node, r.unhealthyKey())
			removedSuspected := RemoveTaint(node, r.suspectedKey())
			clearedAnn := ClearQuarantineAnnotations(node)
			if removedUnhealthy || removedSuspected || clearedAnn {
				if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
					return ctrl.Result{}, err
				}
			}
			metrics.RecordQuarantineAction("L3", "clear_taint", report.Spec.Reason, false)
			metrics.DiagnosticsTotal.WithLabelValues("cleared").Inc()
			observeDuration("cleared")
			return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "VerifiedCleared", evalMsg, now, false)
		}
		metrics.DiagnosticsTotal.WithLabelValues("confirmed_unhealthy").Inc()
		observeDuration("confirmed_unhealthy")
		r.notify(notify.EventPayload{
			Event:     notify.EventDiagnosticFailed,
			Timestamp: now.UTC(),
			Node:      node.Name,
			Layer:     "L3",
			Reason:    report.Spec.Reason,
			Report:    report.Name,
			Metric:    report.Status.Metric,
			Message:   evalMsg,
		})
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "ThresholdFailed", evalMsg, now, false)
	}

	if passed && !HasTaint(node, r.unhealthyKey()) {
		orig := node.DeepCopy()
		removed := RemoveTaint(node, r.suspectedKey())
		clearedAnn := ClearQuarantineAnnotations(node)
		RecordDiagnosticClear(node, now, eff.FlappingWindow, max(eff.MaxDiagnosticsPerWindow, 10))
		if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
			return ctrl.Result{}, err
		}
		if removed || clearedAnn {
			metrics.RecordQuarantineAction("L3", "clear_taint", report.Spec.Reason, false)
		}
		metrics.DiagnosticsTotal.WithLabelValues("cleared").Inc()
		observeDuration("cleared")
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "Cleared", evalMsg, now, true)
	}

	if passed && HasTaint(node, r.unhealthyKey()) {
		orig := node.DeepCopy()
		if RemoveTaint(node, r.suspectedKey()) {
			if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
				return ctrl.Result{}, err
			}
		}
		metrics.DiagnosticsTotal.WithLabelValues("confirmed_unhealthy").Inc()
		observeDuration("confirmed_unhealthy")
		msg := fmt.Sprintf("Diagnostic passed, but node %s holds permanent taint %s", node.Name, r.unhealthyKey())
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "AlreadyUnhealthy", msg, now, true)
	}

	if err := r.escalateNode(ctx, node, report.Spec.Reason, "L3/nodereport/"+report.Name, now); err != nil {
		return ctrl.Result{}, err
	}
	metrics.RecordQuarantineAction("L3", "escalate_unhealthy", report.Spec.Reason, false)
	metrics.DiagnosticsTotal.WithLabelValues("confirmed_unhealthy").Inc()
	observeDuration("confirmed_unhealthy")
	r.notify(notify.EventPayload{
		Event:     notify.EventDiagnosticFailed,
		Timestamp: now.UTC(),
		Node:      node.Name,
		Layer:     "L3",
		Reason:    report.Spec.Reason,
		Report:    report.Name,
		Metric:    report.Status.Metric,
		Message:   evalMsg,
	})
	return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "ThresholdFailed", evalMsg, now, true)
}

func (r *NodeReportReconciler) finishReport(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	phase nhv1alpha1.NodeReportPhase,
	reason, msg string,
	now time.Time,
	settleSiblings bool,
) error {
	report.Status.Phase = phase
	report.Status.Message = msg
	report.Status.CompletedAt = &metav1.Time{Time: now}
	r.setReadyCondition(report, metav1.ConditionTrue, reason, msg)
	eventType := corev1.EventTypeNormal
	eventReason := "NodeCleared"
	if phase == nhv1alpha1.ReportPhaseConfirmedUnhealthy {
		eventType = corev1.EventTypeWarning
		eventReason = "NodeConfirmedUnhealthy"
	}
	r.event(report, eventType, eventReason, msg)
	if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
		return err
	}
	if err := r.removeFinalizer(ctx, report); err != nil {
		return err
	}
	if settleSiblings {
		return r.settleSiblingReports(ctx, report, reason, now)
	}
	return nil
}

// settleSiblingReports resolves all non-terminal Pending/Diagnosing reports for
// the same node so earlier reports never stay stuck or re-quarantine a cleared node.
func (r *NodeReportReconciler) settleSiblingReports(
	ctx context.Context,
	settled *nhv1alpha1.NodeReport,
	reason string,
	now time.Time,
) error {
	items, err := r.listReportsForNode(ctx, settled.Spec.NodeName)
	if err != nil {
		return err
	}
	for i := range items {
		sib := &items[i]
		if sib.Name == settled.Name {
			continue
		}
		if sib.Status.Phase.IsTerminal() || !sib.DeletionTimestamp.IsZero() {
			continue
		}
		sib.Status.Phase = settled.Status.Phase
		sib.Status.Message = fmt.Sprintf("Settled with report %s: %s", settled.Name, settled.Status.Message)
		sib.Status.DiagnosticJob = settled.Status.DiagnosticJob
		sib.Status.Metric = settled.Status.Metric
		sib.Status.Metrics = settled.Status.Metrics
		sib.Status.CompletedAt = &metav1.Time{Time: now}
		r.setReadyCondition(sib, metav1.ConditionTrue, reason, sib.Status.Message)
		if err := r.Status().Update(ctx, sib); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
				continue
			}
			return err
		}
		_ = r.removeFinalizer(ctx, sib)
	}
	return nil
}

func (r *NodeReportReconciler) countDistinctTasks(ctx context.Context, nodeName string, win time.Duration, now time.Time) (int, error) {
	items, err := r.listReportsForNode(ctx, nodeName)
	if err != nil {
		return 0, err
	}
	cutoff := now.Add(-win)
	seen := map[string]struct{}{}
	for i := range items {
		item := &items[i]
		if item.Status.Phase == nhv1alpha1.ReportPhaseCleared || !item.DeletionTimestamp.IsZero() {
			continue
		}
		if !item.CreationTimestamp.IsZero() && item.CreationTimestamp.Time.Before(cutoff) {
			continue
		}
		key := strings.TrimSpace(item.Spec.TaskRef)
		if key == "" {
			// Collapse reports without a TaskRef into a single bucket so
			// empty-TaskRef reports cannot bypass MinDistinctTasks >= 2.
			key = "_unspecified"
		}
		seen[key] = struct{}{}
	}
	return len(seen), nil
}

func (r *NodeReportReconciler) escalateNode(ctx context.Context, node *corev1.Node, reason, source string, now time.Time) error {
	orig := node.DeepCopy()
	removed := RemoveTaint(node, r.suspectedKey())
	added := EnsureTaint(node, r.unhealthyKey(), TaintValueTrue)
	annChanged := SetQuarantineAnnotations(node, reason, source, now)
	if !removed && !added && !annChanged {
		return nil
	}
	return r.Patch(ctx, node, client.MergeFrom(orig))
}

// buildDiagnosticJob renders a Job pinned to the target Node via required
// NodeAffinity (rather than PodSpec.NodeName) so kube-scheduler queues the Pod
// cleanly until existing workloads finish releasing GPUs.
func (r *NodeReportReconciler) buildDiagnosticJob(report *nhv1alpha1.NodeReport, namespace, name string, profiles ...DiagnosticProfileConfig) *batchv1.Job {
	prof := r.defaultProfileConfig()
	if len(profiles) > 0 {
		prof = profiles[0]
	}
	var containerCmd, containerArgs []string
	if len(prof.Args) > 0 || len(prof.Command) > 1 {
		containerCmd = prof.Command
		containerArgs = prof.Args
	} else {
		cmd := prof.Command
		if len(cmd) == 0 {
			cmd = DefaultDiagnosticCommand()
		}
		containerCmd = []string{"/bin/sh", "-c", strings.Join(cmd, "\n")}
	}
	timeout := prof.TimeoutSeconds
	if timeout <= 0 {
		timeout = defaultDiagTimeoutSec
	}
	tolerations := make([]corev1.Toleration, 0, 2+len(r.ExtraTolerationKeys))
	tolerations = append(tolerations,
		corev1.Toleration{Key: r.suspectedKey(), Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
		corev1.Toleration{Key: r.unhealthyKey(), Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
	)
	for _, k := range r.ExtraTolerationKeys {
		tolerations = append(tolerations, corev1.Toleration{
			Key: k, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
		})
	}
	resources := corev1.ResourceRequirements{}
	if prof.GPUCount > 0 || len(prof.ExtraResources) > 0 {
		resources.Requests = corev1.ResourceList{}
		resources.Limits = corev1.ResourceList{}
	}
	if prof.GPUCount > 0 {
		accelRes := prof.AcceleratorResource
		if accelRes == "" {
			accelRes = DefaultAcceleratorResource
		}
		resName := corev1.ResourceName(accelRes)
		qty := *resource.NewQuantity(int64(prof.GPUCount), resource.DecimalSI)
		resources.Requests[resName] = qty
		resources.Limits[resName] = qty.DeepCopy()
	}
	for k, v := range prof.ExtraResources {
		resources.Requests[k] = v.DeepCopy()
		resources.Limits[k] = v.DeepCopy()
	}

	var volumes []corev1.Volume
	var volumeMounts []corev1.VolumeMount
	if prof.ShmSize != "" {
		if shmQty, err := resource.ParseQuantity(prof.ShmSize); err == nil {
			volumes = append(volumes, corev1.Volume{
				Name: "dshm",
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium:    corev1.StorageMediumMemory,
					SizeLimit: &shmQty,
				},
			})
			volumeMounts = append(volumeMounts, corev1.VolumeMount{
				Name:      "dshm",
				MountPath: "/dev/shm",
			})
		}
	}

	capabilities := &corev1.Capabilities{
		Drop: []corev1.Capability{"ALL"},
	}
	if prof.AllowIPCLock {
		capabilities.Add = []corev1.Capability{"IPC_LOCK"}
	}

	var pullSecrets []corev1.LocalObjectReference
	for _, secretName := range prof.ImagePullSecrets {
		if trimmed := strings.TrimSpace(secretName); trimmed != "" {
			pullSecrets = append(pullSecrets, corev1.LocalObjectReference{Name: trimmed})
		}
	}

	backoff := int32(0)
	ttl := int32(3600)
	jobLabels := map[string]string{
		ManagedByLabel: ManagedByValue,
		NodeLabel:      SafeLabelValue(report.Spec.NodeName),
		ReportLabel:    SafeLabelValue(report.Name),
	}
	jobAnnotations := map[string]string{
		NodeNameAnnotation:  report.Spec.NodeName,
		ReportUIDAnnotation: string(report.UID),
	}
	return &batchv1.Job{
		Name:        name,
		Namespace:   namespace,
		Labels:      jobLabels,
		Annotations: jobAnnotations,
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			ActiveDeadlineSeconds:   &timeout,
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: jobLabels,
				},
				Spec: corev1.PodSpec{
					AutomountServiceAccountToken: new(false),
					HostNetwork:                  prof.HostNetwork,
					ImagePullSecrets:             pullSecrets,
					SecurityContext: &corev1.PodSecurityContext{
						SeccompProfile: &corev1.SeccompProfile{
							Type: corev1.SeccompProfileTypeRuntimeDefault,
						},
					},
					Affinity: &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{{
									MatchExpressions: []corev1.NodeSelectorRequirement{{
										Key:      HostnameLabel,
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{report.Spec.NodeName},
									}},
								}},
							},
						},
					},
					RestartPolicy: corev1.RestartPolicyNever,
					Tolerations:   tolerations,
					Volumes:       volumes,
					Containers: []corev1.Container{{
						Name:         diagnosticContainerName,
						Image:        prof.Image,
						Command:      containerCmd,
						Args:         containerArgs,
						Resources:    resources,
						VolumeMounts: volumeMounts,
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false),
							ReadOnlyRootFilesystem:   new(true),
							Capabilities:             capabilities,
						},
					}},
				},
			},
		},
	}
}

func (r *NodeReportReconciler) evaluateDiagnosticOutput(
	ctx context.Context,
	namespace, jobName string,
	prof DiagnosticProfileConfig,
	isVerify bool,
) (bool, *nhv1alpha1.DiagnosticMetric, []nhv1alpha1.DiagnosticMetric, string, error) {
	var parsed *nhv1alpha1.DiagnosticMetric
	var allMetrics []nhv1alpha1.DiagnosticMetric
	if r.LogReader != nil {
		var pods corev1.PodList
		if err := r.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{
			ManagedByLabel: ManagedByValue,
			"job-name":     jobName,
		}); err != nil {
			if prof.MinMetricValue > 0 {
				return false, nil, nil, "", err
			}
		} else if len(pods.Items) > 0 {
			podName := selectDiagnosticPod(pods.Items)
			raw, logErr := r.LogReader(ctx, namespace, podName, diagnosticContainerName)
			if logErr != nil {
				if prof.MinMetricValue > 0 && !apierrors.IsNotFound(logErr) {
					return false, nil, nil, "", logErr
				}
			} else if raw != "" {
				allMetrics = ParseAllDiagnosticMetrics(raw)
				if len(allMetrics) > 0 {
					m := allMetrics[len(allMetrics)-1]
					parsed = &m
				}
			}
		}
	}
	clearDesc := "suspected taint cleared"
	if isVerify {
		clearDesc = "unhealthy taint cleared"
	}
	if prof.MinMetricValue <= 0 {
		return true, parsed, allMetrics, fmt.Sprintf("Diagnostic job passed; %s", clearDesc), nil
	}
	opSymbol := ">="
	if strings.EqualFold(strings.TrimSpace(prof.MetricOperator), MetricOperatorLTE) {
		opSymbol = "<="
	}
	if parsed == nil {
		return false, nil, allMetrics, fmt.Sprintf("Diagnostic job produced no parseable metric (required %s %.2f)", opSymbol, prof.MinMetricValue), nil
	}
	val, ok := ParseFloat(parsed.Value)
	if !ok || !CompareMetric(val, prof.MinMetricValue, prof.MetricOperator) {
		return false, parsed, allMetrics, fmt.Sprintf("Diagnostic metric %s=%s %s failed threshold (%s %.2f); node quarantined",
			parsed.Name, parsed.Value, parsed.Unit, opSymbol, prof.MinMetricValue), nil
	}
	return true, parsed, allMetrics, fmt.Sprintf("Diagnostic metric %s=%s %s met threshold (%s %.2f); %s",
		parsed.Name, parsed.Value, parsed.Unit, opSymbol, prof.MinMetricValue, clearDesc), nil
}

func selectDiagnosticPod(pods []corev1.Pod) string {
	best := &pods[0]
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodSucceeded && best.Status.Phase != corev1.PodSucceeded {
			best = p
			continue
		}
		if p.Status.Phase == best.Status.Phase && p.CreationTimestamp.After(best.CreationTimestamp.Time) {
			best = p
		}
	}
	return best.Name
}

func jobOutcome(job *batchv1.Job) (succeeded, failed bool) {
	for _, c := range job.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		if c.Type == batchv1.JobComplete {
			return true, false
		}
		if c.Type == batchv1.JobFailed {
			return false, true
		}
	}
	if job.Status.Succeeded > 0 {
		return true, false
	}
	if job.Status.Failed > 0 {
		return false, true
	}
	return false, false
}

func (r *NodeReportReconciler) updateStatusIfChanged(
	ctx context.Context,
	before *nhv1alpha1.NodeReportStatus,
	report *nhv1alpha1.NodeReport,
) error {
	if before != nil && equality.Semantic.DeepEqual(before, &report.Status) {
		return nil
	}
	return r.Status().Update(ctx, report)
}

func (r *NodeReportReconciler) unhealthyKey() string {
	return ResolveTaintKey(r.UnhealthyTaintKey, DefaultUnhealthyTaintKey)
}

func (r *NodeReportReconciler) suspectedKey() string {
	return ResolveTaintKey(r.SuspectedTaintKey, DefaultSuspectedTaintKey)
}

func (r *NodeReportReconciler) diagnosticNamespace() string {
	if r.DiagnosticNamespace != "" {
		return r.DiagnosticNamespace
	}
	return defaultDiagNamespace
}

func (r *NodeReportReconciler) minDistinctTasks() int {
	if r.MinDistinctTasks > 0 {
		return r.MinDistinctTasks
	}
	return defaultMinDistinctTasks
}

func (r *NodeReportReconciler) aggregationWindow() time.Duration {
	if r.AggregationWindow > 0 {
		return r.AggregationWindow
	}
	return defaultAggregationWin
}

func (r *NodeReportReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *NodeReportReconciler) setReadyCondition(report *nhv1alpha1.NodeReport,
	status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&report.Status.Conditions, metav1.Condition{
		Type:               conditionTypeReady,
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: report.Generation,
		LastTransitionTime: metav1.NewTime(r.now()),
	})
}

func (r *NodeReportReconciler) defaultProfileConfig() DiagnosticProfileConfig {
	op := r.MetricOperator
	if op == "" {
		op = MetricOperatorGTE
	}
	accelRes := r.DiagnosticAcceleratorResource
	if accelRes == "" {
		accelRes = DefaultAcceleratorResource
	}
	return DiagnosticProfileConfig{
		Image:               r.DiagnosticImage,
		Command:             r.DiagnosticCommand,
		GPUCount:            r.DiagnosticGPUCount,
		AcceleratorResource: accelRes,
		ShmSize:             r.DiagnosticShmSize,
		ExtraResources:      r.DiagnosticExtraResources,
		AllowIPCLock:        r.DiagnosticAllowIPCLock,
		HostNetwork:         r.DiagnosticHostNetwork,
		ImagePullSecrets:    r.DiagnosticImagePullSecrets,
		TimeoutSeconds:      r.DiagnosticTimeoutSeconds,
		MinMetricValue:      r.MinMetricValue,
		MetricOperator:      op,
	}
}

func (r *NodeReportReconciler) resolvePolicy(node *corev1.Node) (ResolvedPolicy, bool) {
	if r.Policies != nil {
		return r.Policies.ResolveForNode(node)
	}
	inPool := r.PoolSelector == nil || r.PoolSelector.Matches(labels.Set(node.Labels))
	return ResolvedPolicy{
		UnhealthyConditions:     r.UnhealthyConditions,
		Budget:                  r.Budget,
		MinDistinctTasks:        r.minDistinctTasks(),
		AggregationWindow:       r.aggregationWindow(),
		DiagnosticCooldown:      r.DiagnosticCooldown,
		FlappingWindow:          r.FlappingWindow,
		MaxDiagnosticsPerWindow: r.MaxDiagnosticsPerWindow,
		DefaultProfile:          r.defaultProfileConfig(),
	}, inPool
}

func (r *NodeReportReconciler) effectiveMinDistinctTasks(eff ResolvedPolicy) int {
	if eff.MinDistinctTasks > 0 {
		return eff.MinDistinctTasks
	}
	return r.minDistinctTasks()
}

func (r *NodeReportReconciler) effectiveAggregationWindow(eff ResolvedPolicy) time.Duration {
	if eff.AggregationWindow > 0 {
		return eff.AggregationWindow
	}
	return r.aggregationWindow()
}

func (r *NodeReportReconciler) notify(payload notify.EventPayload) {
	if r.Notifier == nil {
		return
	}
	r.Notifier.Notify(payload)
}

func (r *NodeReportReconciler) event(report *nhv1alpha1.NodeReport, eventType, reason, msg string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(report, nil, eventType, reason, reason, "%s", msg)
}

// EventPredicate filters out pure status self-updates on NodeReports while
// allowing terminal-phase GC scheduling when ReportTTL is enabled.
func (r *NodeReportReconciler) EventPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			rep, ok := e.Object.(*nhv1alpha1.NodeReport)
			if !ok {
				return false
			}
			if r.ReportTTL > 0 && rep.Status.Phase.IsTerminal() {
				return true
			}
			return !rep.Status.Phase.IsTerminal() || controllerutil.ContainsFinalizer(rep, ReportFinalizer)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRep, ok1 := e.ObjectOld.(*nhv1alpha1.NodeReport)
			newRep, ok2 := e.ObjectNew.(*nhv1alpha1.NodeReport)
			if !ok1 || !ok2 {
				return false
			}
			if oldRep.Generation != newRep.Generation || oldRep.DeletionTimestamp.IsZero() != newRep.DeletionTimestamp.IsZero() {
				return true
			}
			if r.ReportTTL > 0 && !oldRep.Status.Phase.IsTerminal() && newRep.Status.Phase.IsTerminal() {
				return true
			}
			return newRep.Status.Phase.IsTerminal() && controllerutil.ContainsFinalizer(newRep, ReportFinalizer)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// ReportEventPredicate filters out pure status self-updates on NodeReports
// to avoid unnecessary reconcile loops.
func ReportEventPredicate() predicate.Funcs {
	return (&NodeReportReconciler{}).EventPredicate()
}

// DiagnosticJobPredicate triggers NodeReport reconciliation only when a
// diagnostic Job finishes or is deleted.
func DiagnosticJobPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			job, ok := e.Object.(*batchv1.Job)
			if !ok {
				return false
			}
			s, f := jobOutcome(job)
			return s || f
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldJob, ok1 := e.ObjectOld.(*batchv1.Job)
			newJob, ok2 := e.ObjectNew.(*batchv1.Job)
			if !ok1 || !ok2 {
				return false
			}
			if oldJob.DeletionTimestamp.IsZero() != newJob.DeletionTimestamp.IsZero() {
				return true
			}
			oldS, oldF := jobOutcome(oldJob)
			newS, newF := jobOutcome(newJob)
			return oldS != newS || oldF != newF
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// SetupWithManager registers the field index and NodeReportReconciler.
func (r *NodeReportReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("nodehealth-reports")
	}
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&nhv1alpha1.NodeReport{},
		NodeNameIndexField,
		ExtractNodeReportNodeName,
	); err != nil {
		return err
	}
	r.UseNodeIndex = true

	maxConc := r.MaxConcurrentReconciles
	if maxConc <= 0 {
		maxConc = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&nhv1alpha1.NodeReport{}, builder.WithPredicates(r.EventPredicate())).
		Watches(&batchv1.Job{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
			nodeName := obj.GetAnnotations()[NodeNameAnnotation]
			if nodeName == "" {
				nodeName = obj.GetLabels()[NodeLabel]
			}
			if nodeName == "" {
				if name := obj.GetLabels()[ReportLabel]; name != "" {
					return []reconcile.Request{{Name: name}}
				}
				return nil
			}
			items, err := r.listReportsForNode(ctx, nodeName)
			if err != nil {
				return nil
			}
			var reqs []reconcile.Request
			for i := range items {
				if !items[i].Status.Phase.IsTerminal() {
					reqs = append(reqs, reconcile.Request{Name: items[i].Name})
				}
			}
			return reqs
		}), builder.WithPredicates(DiagnosticJobPredicate())).
		WithOptions(controller.Options{MaxConcurrentReconciles: maxConc}).
		Named("nodehealth-reports").
		Complete(r)
}
