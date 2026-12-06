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
)

// +kubebuilder:rbac:groups=nodehealth.scclabs.dev,resources=nodereports,verbs=get;list;watch;update;patch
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

// NodeReportReconciler (Layer 2 + Layer 3 / P2) aggregates suspected node
// reports, enforces the blast-radius budget, runs a single NodeAffinity-pinned
// diagnostic Job per node bypassing Kueue, and either clears the node or
// escalates to permanent quarantine.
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
	DiagnosticNamespace      string
	DiagnosticImage          string
	DiagnosticCommand        []string
	DiagnosticGPUCount       int32
	DiagnosticTimeoutSeconds int64
	ExtraTolerationKeys      []string

	// MinMetricValue asserts that the parsed benchmark metric meets this threshold
	// when > 0. Zero skips threshold checking and treats Job exit 0 as Pass.
	MinMetricValue float64

	// MaxConcurrentReconciles controls worker concurrency (defaults to 4 when <= 0).
	MaxConcurrentReconciles int

	// UseNodeIndex enables O(1) indexed NodeReport lookups by spec.nodeName.
	// Enabled automatically by SetupWithManager.
	UseNodeIndex bool

	// Now is overridable for tests.
	Now func() time.Time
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
		return ctrl.Result{}, r.removeFinalizer(ctx, &report)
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

	if r.PoolSelector != nil && !r.PoolSelector.Matches(labels.Set(node.Labels)) {
		msg := fmt.Sprintf("Node %s does not match configured pool selector; report ignored", node.Name)
		return ctrl.Result{}, r.finishReport(ctx, &report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
			"OutOfPool", msg, now, false)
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

	// Step 1: Multi-task aggregation and window expiry for Suspected reports.
	if severity == nhv1alpha1.SeveritySuspected && report.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
		done, res, err := r.reconcileAggregation(ctx, &report, beforeStatus, now)
		if done || err != nil {
			return res, err
		}
	}

	// Step 2: Refuse to permanently quarantine a Suspected node when no
	// diagnostic image is configured.
	if severity == nhv1alpha1.SeveritySuspected && r.DiagnosticImage == "" {
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = "Diagnostic image not configured; suspected node not quarantined"
		r.setReadyCondition(&report, metav1.ConditionFalse, "DiagnosticImageNotConfigured", report.Status.Message)
		r.event(&report, corev1.EventTypeWarning, "DiagnosticImageNotConfigured", report.Status.Message)
		return ctrl.Result{}, r.updateStatusIfChanged(ctx, beforeStatus, &report)
	}

	// Step 3: Enforce blast-radius circuit breaker before adding any new quarantine taint.
	ok, budgetReason, err := r.Budget.CanQuarantine(ctx, r.Client, &node)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ok {
		metrics.BudgetBlocksTotal.Inc()
		report.Status.Phase = nhv1alpha1.ReportPhaseBlockedByBudget
		report.Status.Message = budgetReason
		r.setReadyCondition(&report, metav1.ConditionFalse, "BlockedByBudget", budgetReason)
		r.event(&report, corev1.EventTypeWarning, "QuarantineBlockedByBudget", budgetReason)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, &report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: budgetRetryRequeue}, nil
	}

	// Step 4: Confirmed + (SkipDiagnostic or no DiagnosticImage) -> immediate permanent quarantine.
	if severity == nhv1alpha1.SeverityConfirmed && (report.Spec.SkipDiagnostic || r.DiagnosticImage == "") {
		if err := r.escalateNode(ctx, &node); err != nil {
			r.Budget.ReleaseReservation(node.Name)
			return ctrl.Result{}, err
		}
		msg := fmt.Sprintf("Confirmed fault (%s); applied %s taint", report.Spec.Reason, r.unhealthyKey())
		return ctrl.Result{}, r.finishReport(ctx, &report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "ConfirmedUnhealthy", msg, now, true)
	}

	// Step 5: Attach finalizer before tainting so deleting the report mid-diagnosis
	// cleans up the temporary suspected taint.
	if !controllerutil.ContainsFinalizer(&report, ReportFinalizer) {
		controllerutil.AddFinalizer(&report, ReportFinalizer)
		if err := r.Update(ctx, &report); err != nil {
			r.Budget.ReleaseReservation(node.Name)
			return ctrl.Result{}, err
		}
	}

	if err := r.ensureSuspectedTaint(ctx, &node, report.Name); err != nil {
		r.Budget.ReleaseReservation(node.Name)
		return ctrl.Result{}, err
	}

	// Step 6: Deduplicated per-node diagnostic Job and verdict.
	return r.reconcileDiagnosticJob(ctx, &report, beforeStatus, &node, now)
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
	now time.Time,
) (bool, ctrl.Result, error) {
	win := r.aggregationWindow()
	if !report.CreationTimestamp.IsZero() && now.Sub(report.CreationTimestamp.Time) > win {
		err := r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "AggregationExpired",
			fmt.Sprintf("Aggregation window (%s) elapsed without reaching distinct task threshold", win), now, false)
		return true, ctrl.Result{}, err
	}
	distinct, err := r.countDistinctTasks(ctx, report.Spec.NodeName, now)
	if err != nil {
		return true, ctrl.Result{}, err
	}
	report.Status.DistinctTasks = int32(distinct)
	minTasks := r.minDistinctTasks()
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

func (r *NodeReportReconciler) ensureSuspectedTaint(ctx context.Context, node *corev1.Node, reportName string) error {
	if HasTaint(node, r.unhealthyKey()) || HasTaint(node, r.suspectedKey()) {
		return nil
	}
	orig := node.DeepCopy()
	if !EnsureTaint(node, r.suspectedKey(), TaintValueTrue) {
		return nil
	}
	if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
		return err
	}
	log.FromContext(ctx).Info("Applied suspected taint on Node for diagnostic verification", "node", node.Name, "report", reportName)
	return nil
}

func (r *NodeReportReconciler) reconcileDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	now time.Time,
) (ctrl.Result, error) {
	diagNS := r.diagnosticNamespace()
	job, err := r.findOrAttachDiagnosticJob(ctx, report, node.Name, diagNS)
	if err != nil {
		return ctrl.Result{}, err
	}
	if job == nil {
		job, err = r.createDiagnosticJob(ctx, report, diagNS)
		if err != nil {
			return ctrl.Result{}, err
		}
		if job == nil {
			// Created a brand-new job; status already updated? Update status and return poll requeue.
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
	}

	report.Status.DiagnosticJob = job.Namespace + "/" + job.Name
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

	if failed {
		if err := r.escalateNode(ctx, node); err != nil {
			return ctrl.Result{}, err
		}
		metrics.DiagnosticsTotal.WithLabelValues("confirmed_unhealthy").Inc()
		msg := fmt.Sprintf("Diagnostic job %s/%s failed; node permanently quarantined", job.Namespace, job.Name)
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "DiagnosticFailed", msg, now, true)
	}

	return r.applyDiagnosticVerdict(ctx, report, beforeStatus, node, job.Namespace, job.Name, now)
}

// createDiagnosticJob creates a diagnostic Job for report. Returns (nil, nil) when
// newly created (setting report.Status.DiagnosticJob), or (&existing, nil) when an
// active compatible Job already existed.
func (r *NodeReportReconciler) createDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	diagNS string,
) (*batchv1.Job, error) {
	jobName := DiagnosticJobName(report.Name)
	desired := r.buildDiagnosticJob(report, diagNS, jobName)
	if err := r.Create(ctx, desired); err == nil {
		report.Status.DiagnosticJob = diagNS + "/" + jobName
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
		return &existing, nil
	}

	// Stale finished or mismatched Job occupies the base name; disambiguate with UID.
	if report.UID != "" {
		uidJobName := DiagnosticJobNameWithUID(report.Name, string(report.UID))
		if uidJobName != jobName {
			uidDesired := r.buildDiagnosticJob(report, diagNS, uidJobName)
			if err := r.Create(ctx, uidDesired); err == nil {
				report.Status.DiagnosticJob = diagNS + "/" + uidJobName
				return nil, nil
			} else if !apierrors.IsAlreadyExists(err) {
				return nil, err
			}
			var existingUID batchv1.Job
			if err := r.Get(ctx, types.NamespacedName{Namespace: diagNS, Name: uidJobName}, &existingUID); err != nil {
				return nil, err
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
	diagNS, jobName string,
	now time.Time,
) (ctrl.Result, error) {
	passed, metric, evalMsg, evalErr := r.evaluateDiagnosticOutput(ctx, diagNS, jobName)
	if evalErr != nil {
		return ctrl.Result{}, evalErr
	}
	report.Status.Metric = metric

	// Re-check node in case Layer 1 applied a permanent unhealthy taint mid-diagnosis.
	var freshNode corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: node.Name}, &freshNode); err == nil {
		node = &freshNode
	} else if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	if passed && !HasTaint(node, r.unhealthyKey()) {
		orig := node.DeepCopy()
		if RemoveTaint(node, r.suspectedKey()) {
			if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
				return ctrl.Result{}, err
			}
		}
		metrics.DiagnosticsTotal.WithLabelValues("cleared").Inc()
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
		msg := fmt.Sprintf("Diagnostic passed, but node %s holds permanent taint %s", node.Name, r.unhealthyKey())
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "AlreadyUnhealthy", msg, now, true)
	}

	if err := r.escalateNode(ctx, node); err != nil {
		return ctrl.Result{}, err
	}
	metrics.DiagnosticsTotal.WithLabelValues("confirmed_unhealthy").Inc()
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

func (r *NodeReportReconciler) countDistinctTasks(ctx context.Context, nodeName string, now time.Time) (int, error) {
	items, err := r.listReportsForNode(ctx, nodeName)
	if err != nil {
		return 0, err
	}
	cutoff := now.Add(-r.aggregationWindow())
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

func (r *NodeReportReconciler) escalateNode(ctx context.Context, node *corev1.Node) error {
	orig := node.DeepCopy()
	removed := RemoveTaint(node, r.suspectedKey())
	added := EnsureTaint(node, r.unhealthyKey(), TaintValueTrue)
	if !removed && !added {
		return nil
	}
	return r.Patch(ctx, node, client.MergeFrom(orig))
}

// buildDiagnosticJob renders a Job pinned to the target Node via required
// NodeAffinity (rather than PodSpec.NodeName) so kube-scheduler queues the Pod
// cleanly until existing workloads finish releasing GPUs.
func (r *NodeReportReconciler) buildDiagnosticJob(report *nhv1alpha1.NodeReport, namespace, name string) *batchv1.Job {
	cmd := r.DiagnosticCommand
	if len(cmd) == 0 {
		cmd = DefaultDiagnosticCommand()
	}
	timeout := r.DiagnosticTimeoutSeconds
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
	if r.DiagnosticGPUCount > 0 {
		qty := *resource.NewQuantity(int64(r.DiagnosticGPUCount), resource.DecimalSI)
		resources.Requests = corev1.ResourceList{"nvidia.com/gpu": qty}
		resources.Limits = corev1.ResourceList{"nvidia.com/gpu": qty.DeepCopy()}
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
					Containers: []corev1.Container{{
						Name:      diagnosticContainerName,
						Image:     r.DiagnosticImage,
						Command:   []string{"/bin/sh", "-c", strings.Join(cmd, "\n")},
						Resources: resources,
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false),
							Capabilities: &corev1.Capabilities{
								Drop: []corev1.Capability{"ALL"},
							},
						},
					}},
				},
			},
		},
	}
}

func (r *NodeReportReconciler) evaluateDiagnosticOutput(ctx context.Context, namespace, jobName string) (bool, *nhv1alpha1.DiagnosticMetric, string, error) {
	var parsed *nhv1alpha1.DiagnosticMetric
	if r.LogReader != nil {
		var pods corev1.PodList
		if err := r.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{
			ManagedByLabel: ManagedByValue,
			"job-name":     jobName,
		}); err != nil {
			if r.MinMetricValue > 0 {
				return false, nil, "", err
			}
		} else if len(pods.Items) > 0 {
			podName := selectDiagnosticPod(pods.Items)
			raw, logErr := r.LogReader(ctx, namespace, podName, diagnosticContainerName)
			if logErr != nil {
				if r.MinMetricValue > 0 && !apierrors.IsNotFound(logErr) {
					return false, nil, "", logErr
				}
			} else if raw != "" {
				if m, ok := ParseDiagnosticMetric(raw); ok {
					parsed = m
				}
			}
		}
	}
	if r.MinMetricValue <= 0 {
		return true, parsed, "Diagnostic job passed; suspected taint cleared", nil
	}
	if parsed == nil {
		return false, nil, fmt.Sprintf("Diagnostic job produced no parseable metric (required >= %.2f)", r.MinMetricValue), nil
	}
	val, ok := ParseFloat(parsed.Value)
	if !ok || val < r.MinMetricValue {
		return false, parsed, fmt.Sprintf("Diagnostic metric %s=%s %s below threshold %.2f; node quarantined",
			parsed.Name, parsed.Value, parsed.Unit, r.MinMetricValue), nil
	}
	return true, parsed, fmt.Sprintf("Diagnostic metric %s=%s %s met threshold %.2f; suspected taint cleared",
		parsed.Name, parsed.Value, parsed.Unit, r.MinMetricValue), nil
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
		Type:               "Ready",
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: report.Generation,
		LastTransitionTime: metav1.NewTime(r.now()),
	})
}

func (r *NodeReportReconciler) event(report *nhv1alpha1.NodeReport, eventType, reason, msg string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(report, nil, eventType, reason, reason, "%s", msg)
}

// ReportEventPredicate filters out pure status self-updates on NodeReports
// to avoid unnecessary reconcile loops.
func ReportEventPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			rep, ok := e.Object.(*nhv1alpha1.NodeReport)
			if !ok {
				return false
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
			return newRep.Status.Phase.IsTerminal() && controllerutil.ContainsFinalizer(newRep, ReportFinalizer)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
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
		For(&nhv1alpha1.NodeReport{}, builder.WithPredicates(ReportEventPredicate())).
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
