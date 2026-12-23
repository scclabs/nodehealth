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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	diagCacheSyncGrace   = 15 * time.Second
	diagCacheSyncRequeue = 2 * time.Second
	maxDiagDeadlineSec   = int64(86400)
	minDiagCPUReqMilli   = int64(100)
	minDiagMemReqBytes   = int64(128 * 1024 * 1024)
)

// activeJobEntry records an in-flight diagnostic Job reference ("ns/name") and
// its creation timestamp so concurrent reconcilers can detect informer cache lag.
type activeJobEntry struct {
	ref       string
	createdAt time.Time
}

// fnv32a computes a 32-bit FNV-1a hash with zero heap allocations.
func fnv32a(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	var h uint32 = offset32
	for i := range len(s) {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}

func (r *NodeReportReconciler) lockNodeDiag(nodeName string) func() {
	mu := &r.nodeDiagShards[fnv32a(nodeName)&255]
	mu.Lock()
	return mu.Unlock
}

func (r *NodeReportReconciler) recordActiveNodeJob(nodeName, jobRef string) {
	r.activeNodeJobs.Store(nodeName, activeJobEntry{
		ref:       jobRef,
		createdAt: r.now(),
	})
}

func (r *NodeReportReconciler) clearActiveNodeJob(nodeName, jobRef string) {
	if jobRef == "" {
		r.activeNodeJobs.Delete(nodeName)
		return
	}
	if v, ok := r.activeNodeJobs.Load(nodeName); ok {
		if entry, ok := v.(activeJobEntry); ok && entry.ref == jobRef {
			r.activeNodeJobs.CompareAndDelete(nodeName, entry)
		}
	}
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
	prevJobRef := report.Status.DiagnosticJob
	unlock := r.lockNodeDiag(node.Name)
	job, waitingCacheSync, waitingIncompatible, err := r.findOrAttachDiagnosticJob(ctx, report, node.Name, diagNS, prof)
	var waitingPeer bool
	var peerInconclusive *diagnosticNotExecutedResult
	if err == nil && job == nil && !waitingCacheSync && !waitingIncompatible {
		var effProf DiagnosticProfileConfig
		effProf, waitingPeer, peerInconclusive, err = r.prepareGoldenPeerProfile(ctx, report, node, diagNS, prof, now)
		if err == nil && !waitingPeer && peerInconclusive == nil {
			job, err = r.createDiagnosticJob(ctx, report, diagNS, effProf)
		}
	}
	unlock()
	if err != nil {
		if isDeterministicJobCreateRejection(err) {
			if !eff.Budget.IsQuarantined(node) {
				eff.Budget.ReleaseReservation(node.Name)
			}
			return r.finishDiagnosticInconclusive(ctx, report, beforeStatus, node, eff, prof.Name, nil, diagnosticNotExecutedResult{
				Matched:         true,
				ConditionReason: ReasonDiagnosticJobCreateRejected,
				MetricReason:    metricReasonJobCreateRejected,
				Detail:          err.Error(),
			}, false, now)
		}
		return ctrl.Result{}, err
	}
	if peerInconclusive != nil {
		return r.finishDiagnosticInconclusive(ctx, report, beforeStatus, node, eff, prof.Name, nil, *peerInconclusive, false, now)
	}
	if waitingIncompatible {
		report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
		report.Status.Message = fmt.Sprintf("Waiting for another active diagnostic job on node %s to finish", node.Name)
		r.setReadyCondition(report, metav1.ConditionFalse, "WaitingActiveDiagnostic", report.Status.Message)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: min(diagPollRequeue, 5*time.Second)}, nil
	}
	if waitingPeer {
		report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
		report.Status.Message = fmt.Sprintf("Waiting for golden peer responder to become ready for node %s", node.Name)
		r.setReadyCondition(report, metav1.ConditionFalse, "WaitingGoldenPeer", report.Status.Message)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: goldenPeerWaitRequeue}, nil
	}
	if waitingCacheSync {
		report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
		report.Status.Message = fmt.Sprintf("Waiting for diagnostic job %s cache sync on node %s", report.Status.DiagnosticJob, node.Name)
		r.setReadyCondition(report, metav1.ConditionFalse, "Diagnosing", report.Status.Message)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: diagCacheSyncRequeue}, nil
	}
	if job == nil {
		jobName := DiagnosticJobName(report.Name)
		if report.Status.DiagnosticJob != "" {
			_, jobName, _ = strings.Cut(report.Status.DiagnosticJob, "/")
		}
		report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
		report.Status.DiagnosticJob = diagNS + "/" + jobName
		report.Status.DiagnosticStartedAt = nil
		report.Status.Message = fmt.Sprintf("Diagnostic job %s/%s running on node %s", diagNS, jobName, node.Name)
		r.setReadyCondition(report, metav1.ConditionFalse, "Diagnosing", report.Status.Message)
		r.event(report, corev1.EventTypeNormal, "DiagnosticStarted", report.Status.Message)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: nextActiveDiagRequeue(report.Spec.Action, prof)}, nil
	}

	jobRef := job.Namespace + "/" + job.Name
	if prevJobRef != "" && prevJobRef != jobRef {
		report.Status.DiagnosticStartedAt = nil
	}
	report.Status.DiagnosticJob = jobRef
	succeeded, failed := jobOutcome(job)
	if !succeeded && !failed {
		return r.reconcileActiveDiagnosticJob(ctx, report, beforeStatus, node, job, eff, prof, now)
	}

	r.clearActiveNodeJob(node.Name, jobRef)

	if failed {
		pods, podErr := r.listDiagnosticPodsForJobFresh(ctx, job.Namespace, job.Name)
		if podErr != nil {
			return ctrl.Result{}, podErr
		}
		if notExec, res := classifyFailedDiagnosticJob(report, job, pods, now); notExec {
			return r.finishDiagnosticInconclusive(ctx, report, beforeStatus, node, eff, prof.Name, job, res, false, now)
		}
		failedMetric, failedMetrics := r.collectDiagnosticMetricsBestEffort(ctx, job.Namespace, job.Name, pods)
		if len(failedMetrics) > 0 {
			report.Status.Metric = failedMetric //nolint:staticcheck // Backward-compatible v1alpha1 mirror of Metrics[last].
			report.Status.Metrics = failedMetrics
		}
		msg := fmt.Sprintf("Diagnostic job %s/%s failed; node permanently quarantined", job.Namespace, job.Name)
		if report.Spec.Action == nhv1alpha1.ActionPatrol {
			msg = fmt.Sprintf("Patrol diagnostic job %s/%s failed; node permanently quarantined", job.Namespace, job.Name)
		}
		return r.handleDiagnosticExecutionFailed(
			ctx, report, beforeStatus, node, eff, prof.Name, job, "DiagnosticFailed", "job_failed", msg, failedMetric, failedMetrics, false, now)
	}

	return r.applyDiagnosticVerdict(ctx, report, beforeStatus, node, job, eff, prof, now)
}

func effectiveExecTimeout(prof DiagnosticProfileConfig) time.Duration {
	if prof.TimeoutSeconds > 0 {
		return time.Duration(prof.TimeoutSeconds) * time.Second
	}
	return time.Duration(defaultDiagTimeoutSec) * time.Second
}

func nextActiveDiagRequeue(action nhv1alpha1.NodeReportAction, prof DiagnosticProfileConfig) time.Duration {
	requeue := diagPollRequeue
	if action == nhv1alpha1.ActionPatrol && prof.PendingTimeoutSeconds > 0 {
		requeue = min(requeue, time.Duration(prof.PendingTimeoutSeconds)*time.Second)
	} else if prof.StartTimeoutSeconds > 0 {
		requeue = min(requeue, time.Duration(prof.StartTimeoutSeconds)*time.Second)
	}
	if prof.ImagePullGraceSeconds > 0 {
		requeue = min(requeue, time.Duration(prof.ImagePullGraceSeconds)*time.Second)
	}
	if execTimeout := effectiveExecTimeout(prof); execTimeout > 0 {
		requeue = min(requeue, execTimeout)
	}
	return max(requeue, time.Second)
}

func (r *NodeReportReconciler) reconcileActiveDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	job *batchv1.Job,
	eff ResolvedPolicy,
	prof DiagnosticProfileConfig,
	now time.Time,
) (ctrl.Result, error) {
	requeue := diagPollRequeue
	pods, err := r.listDiagnosticPodsForJob(ctx, job.Namespace, job.Name)
	if err != nil {
		return ctrl.Result{}, err
	}

	if startedAt, ran := diagnosticExecutionObservedAt(pods); ran && report.Status.DiagnosticStartedAt == nil {
		if startedAt.IsZero() {
			startedAt = now
		}
		report.Status.DiagnosticStartedAt = &metav1.Time{Time: startedAt}
	}

	if report.Status.DiagnosticStartedAt != nil {
		execTimeout := effectiveExecTimeout(prof)
		elapsed := now.Sub(report.Status.DiagnosticStartedAt.Time)
		if elapsed >= execTimeout {
			failedMetric, failedMetrics := r.collectDiagnosticMetricsBestEffort(ctx, job.Namespace, job.Name, pods)
			if len(failedMetrics) > 0 {
				report.Status.Metric = failedMetric //nolint:staticcheck // Backward-compatible v1alpha1 mirror of Metrics[last].
				report.Status.Metrics = failedMetrics
			}
			msg := fmt.Sprintf("Diagnostic job %s/%s exceeded execution timeout (%s) after starting; node permanently quarantined",
				job.Namespace, job.Name, execTimeout)
			if report.Spec.Action == nhv1alpha1.ActionPatrol {
				msg = fmt.Sprintf("Patrol diagnostic job %s/%s exceeded execution timeout (%s) after starting; node permanently quarantined",
					job.Namespace, job.Name, execTimeout)
			}
			return r.handleDiagnosticExecutionFailed(
				ctx, report, beforeStatus, node, eff, prof.Name, job, ReasonDiagnosticExecutionTimeout, "execution_timeout", msg, failedMetric, failedMetrics, true, now)
		}
		requeue = min(requeue, execTimeout-elapsed)
		report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
		report.Status.Message = fmt.Sprintf("Waiting for diagnostic job %s/%s", job.Namespace, job.Name)
		r.setReadyCondition(report, metav1.ConditionFalse, "Diagnosing", report.Status.Message)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: max(requeue, time.Second)}, nil
	}

	imagePullGrace := time.Duration(prof.ImagePullGraceSeconds) * time.Second
	if res, graceRem := classifyActivePodNotExecuted(pods, imagePullGrace, now); res.Matched {
		return r.finishDiagnosticInconclusive(ctx, report, beforeStatus, node, eff, prof.Name, job, res, true, now)
	} else if graceRem > 0 {
		requeue = min(requeue, graceRem)
	}

	if report.Spec.Action == nhv1alpha1.ActionPatrol && prof.PendingTimeoutSeconds > 0 {
		yielded, rem, yieldErr := r.reconcilePatrolPendingTimeoutWithPods(
			ctx, report, beforeStatus, node, eff, prof.Name, job, pods, prof.PendingTimeoutSeconds, now)
		if yielded || yieldErr != nil {
			return ctrl.Result{}, yieldErr
		}
		if rem > 0 {
			requeue = min(requeue, rem)
		}
	} else if prof.StartTimeoutSeconds > 0 && !job.CreationTimestamp.IsZero() {
		startTimeout := time.Duration(prof.StartTimeoutSeconds) * time.Second
		elapsed := now.Sub(job.CreationTimestamp.Time)
		if elapsed >= startTimeout {
			res := classifyPendingTimeout(pods, elapsed)
			return r.finishDiagnosticInconclusive(ctx, report, beforeStatus, node, eff, prof.Name, job, res, true, now)
		}
		requeue = min(requeue, startTimeout-elapsed)
	}

	report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
	report.Status.Message = fmt.Sprintf("Waiting for diagnostic job %s/%s", job.Namespace, job.Name)
	r.setReadyCondition(report, metav1.ConditionFalse, "Diagnosing", report.Status.Message)
	if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: max(requeue, time.Second)}, nil
}

func (r *NodeReportReconciler) deleteDiagnosticJob(ctx context.Context, nodeName string, job *batchv1.Job) error {
	if job == nil {
		return nil
	}
	jobRef := job.Namespace + "/" + job.Name
	prop := metav1.DeletePropagationBackground
	if err := r.Delete(ctx, job, &client.DeleteOptions{PropagationPolicy: &prop}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	r.clearActiveNodeJob(nodeName, jobRef)
	return nil
}

func jobDurationSeconds(job *batchv1.Job, now time.Time) (float64, bool) {
	if job == nil || job.CreationTimestamp.IsZero() {
		return 0, false
	}
	return now.Sub(job.CreationTimestamp.Time).Seconds(), true
}

func (r *NodeReportReconciler) handleDiagnosticExecutionFailed(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	profileName string,
	job *batchv1.Job,
	condReason, metricReason, msg string,
	failedMetric *nhv1alpha1.DiagnosticMetric,
	failedMetrics []nhv1alpha1.DiagnosticMetric,
	deleteHungJob bool,
	now time.Time,
) (ctrl.Result, error) {
	if report.Spec.Action == nhv1alpha1.ActionPatrol {
		// Escalate (or persist BlockedByBudget) BEFORE deleting a hung Job so a
		// transient Conflict on the Node patch never spawns a duplicate Patrol Job.
		res, err := r.escalatePatrolFailure(
			ctx, report, beforeStatus, node, eff, profileName, condReason, metricReason, msg, failedMetric, failedMetrics, job, now)
		if err != nil {
			return ctrl.Result{}, err
		}
		if deleteHungJob && job != nil && report.Status.Phase.IsTerminal() {
			if delErr := r.deleteDiagnosticJob(ctx, node.Name, job); delErr != nil {
				return ctrl.Result{}, delErr
			}
		}
		return res, nil
	}
	isVerify := report.Spec.Action == nhv1alpha1.ActionVerify
	if !isVerify {
		var freshNode corev1.Node
		if err := r.Get(ctx, types.NamespacedName{Name: node.Name}, &freshNode); err == nil {
			node = &freshNode
		} else if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		if HasTaint(node, r.unhealthyKey()) {
			orig := node.DeepCopy()
			if RemoveTaint(node, r.suspectedKey()) {
				if patchErr := patchNodeOptimistic(ctx, r.Client, orig, node); patchErr != nil {
					return ctrl.Result{}, patchErr
				}
			}
			if deleteHungJob && job != nil {
				if delErr := r.deleteDiagnosticJob(ctx, node.Name, job); delErr != nil {
					return ctrl.Result{}, delErr
				}
			}
			dur, hasDur := jobDurationSeconds(job, now)
			metrics.RecordDiagnosticOutcome(eff.PolicyName, profileName, "confirmed_unhealthy", "already_unhealthy", dur, hasDur)
			alreadyMsg := fmt.Sprintf("Diagnostic failed, and node %s already holds permanent taint %s", node.Name, r.unhealthyKey())
			return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "AlreadyUnhealthy", alreadyMsg, now, true)
		}
		ok, scope, budgetReason, err := eff.Budget.canQuarantineWithScope(node, QuarantineTierUnhealthy)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !ok {
			return r.blockL3EscalationByBudget(
				ctx, report, beforeStatus, node, eff, scope, budgetReason, failedMetric, failedMetrics, now)
		}
		victimID := r.resolveReportVictimID(report, node, now)
		if err := r.escalateNodeWithVictim(ctx, node, report.Spec.Reason, "L3/nodereport/"+report.Name, victimID, now); err != nil {
			eff.Budget.ReleaseReservation(node.Name)
			return ctrl.Result{}, err
		}
		metrics.RecordQuarantineAction("L3", "escalate_unhealthy", report.Spec.Reason, false)
	}
	if deleteHungJob && job != nil {
		if err := r.deleteDiagnosticJob(ctx, node.Name, job); err != nil {
			return ctrl.Result{}, err
		}
	}
	dur, hasDur := jobDurationSeconds(job, now)
	metrics.RecordDiagnosticOutcome(eff.PolicyName, profileName, "confirmed_unhealthy", metricReason, dur, hasDur)
	r.notify(notify.EventPayload{
		Event:     notify.EventDiagnosticFailed,
		Timestamp: now.UTC(),
		Policy:    eff.PolicyName,
		Node:      node.Name,
		Layer:     "L3",
		Reason:    report.Spec.Reason,
		Report:    report.Name,
		Metric:    failedMetric,
		Metrics:   failedMetrics,
		Message:   msg,
	})
	return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, condReason, msg, now, !isVerify)
}

func (r *NodeReportReconciler) blockL3EscalationByBudget(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	scope, budgetReason string,
	metric *nhv1alpha1.DiagnosticMetric,
	allMetrics []nhv1alpha1.DiagnosticMetric,
	now time.Time,
) (ctrl.Result, error) {
	metrics.RecordBudgetBlock("L3", scope)
	report.Status.Phase = nhv1alpha1.ReportPhaseBlockedByBudget
	report.Status.Message = budgetReason
	r.setReadyCondition(report, metav1.ConditionFalse, "BlockedByBudget", budgetReason)
	r.event(report, corev1.EventTypeWarning, "QuarantineBlockedByBudget", budgetReason)
	r.notify(notify.EventPayload{
		Event:     notify.EventQuarantineBlockedByBudget,
		Timestamp: now.UTC(),
		Policy:    eff.PolicyName,
		Node:      node.Name,
		Layer:     "L3",
		Reason:    report.Spec.Reason,
		Report:    report.Name,
		Metric:    metric,
		Metrics:   allMetrics,
		Message:   budgetReason,
	})
	if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: budgetRetryRequeue}, nil
}

// finishDiagnosticInconclusive handles any diagnostic Job that could not execute
// (queue timeout, image pull failure, container startup error, etc.). It keeps
// suspected nodes suspected without escalating to unhealthy, records a manual
// intervention annotation to prevent retry storms, and alerts operators.
func (r *NodeReportReconciler) finishDiagnosticInconclusive(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	profileName string,
	job *batchv1.Job,
	res diagnosticNotExecutedResult,
	deleteJob bool,
	now time.Time,
) (ctrl.Result, error) {
	var freshNode corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: node.Name}, &freshNode); err == nil {
		node = &freshNode
	} else if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	// Persist manual-intervention hold BEFORE deleting the diagnostic Job so a
	// transient Conflict on the Node patch never leaves the report without a Job
	// and causes a duplicate failing Job to be spawned on retry.
	isNonFault := isNonFaultAction(report.Spec.Action)
	if !isNonFault && !HasTaint(node, r.unhealthyKey()) {
		orig := node.DeepCopy()
		if SetManualInterventionAnnotation(node, res.ConditionReason) {
			if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
				return ctrl.Result{}, err
			}
		}
	}

	if !isNonFault && deleteJob && job != nil {
		if err := r.deleteDiagnosticJob(ctx, node.Name, job); err != nil {
			return ctrl.Result{}, err
		}
	} else if job != nil {
		r.clearActiveNodeJob(node.Name, job.Namespace+"/"+job.Name)
	}

	dur, hasDur := jobDurationSeconds(job, now)
	metrics.RecordDiagnosticOutcome(eff.PolicyName, profileName, "inconclusive", res.MetricReason, dur, hasDur)
	metrics.DiagnosticInconclusiveTotal.WithLabelValues(res.MetricReason).Inc()

	stateDesc := "node remains suspected for manual intervention"
	switch report.Spec.Action {
	case nhv1alpha1.ActionVerify:
		stateDesc = "node remains unhealthy for manual intervention"
	case nhv1alpha1.ActionPatrol:
		stateDesc = "node taints left unchanged for manual intervention"
	}
	jobDesc := report.Status.DiagnosticJob
	if job != nil {
		jobDesc = job.Namespace + "/" + job.Name
	}
	var msg string
	if jobDesc != "" {
		msg = fmt.Sprintf("Diagnostic job %s did not execute (%s: %s); %s",
			jobDesc, res.ConditionReason, res.Detail, stateDesc)
	} else {
		msg = fmt.Sprintf("Diagnostic job could not start (%s: %s); %s",
			res.ConditionReason, res.Detail, stateDesc)
	}

	log.FromContext(ctx).Info("Diagnostic Job did not execute; keeping Node state for manual intervention",
		"node", node.Name, "report", report.Name, "action", report.Spec.Action,
		"job", jobDesc, "reason", res.ConditionReason, "detail", res.Detail)

	r.notify(notify.EventPayload{
		Event:     notify.EventDiagnosticInconclusive,
		Timestamp: now.UTC(),
		Policy:    eff.PolicyName,
		Node:      node.Name,
		Layer:     "L3",
		Reason:    report.Spec.Reason,
		Report:    report.Name,
		Message:   msg,
	})

	if err := r.finishReport(
		ctx, report, beforeStatus, nhv1alpha1.ReportPhaseInconclusive, res.ConditionReason, msg, now, !isNonFault); err != nil {
		return ctrl.Result{}, err
	}
	// For Patrol/Verify (which do not write ManualInterventionAnnotation on the
	// Node), delete the Job AFTER persisting terminal report status so a status
	// update conflict cannot spawn a duplicate failing Job.
	if isNonFault && deleteJob && job != nil {
		_ = r.deleteDiagnosticJob(ctx, node.Name, job)
	}
	return ctrl.Result{}, nil
}

// reconcilePatrolPendingTimeoutWithPods yields a Patrol diagnostic Job when it has
// remained Pending beyond pendingTimeoutSeconds so formal workloads are never
// obstructed. Returns yielded=true if the report was finished as Cleared(NodeBusy),
// otherwise returns the remaining time until the pending deadline.
func (r *NodeReportReconciler) reconcilePatrolPendingTimeoutWithPods(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	profileName string,
	job *batchv1.Job,
	pods []corev1.Pod,
	pendingTimeoutSeconds int64,
	now time.Time,
) (bool, time.Duration, error) {
	if job.CreationTimestamp.IsZero() {
		return false, time.Duration(pendingTimeoutSeconds) * time.Second, nil
	}
	pendingTimeout := time.Duration(pendingTimeoutSeconds) * time.Second
	elapsed := now.Sub(job.CreationTimestamp.Time)
	if elapsed < pendingTimeout {
		return false, pendingTimeout - elapsed, nil
	}
	if !isDiagnosticPodsPending(job, pods) {
		return false, 0, nil
	}
	jobRef := job.Namespace + "/" + job.Name
	metrics.RecordDiagnosticOutcome(eff.PolicyName, profileName, "patrol_busy", "node_busy", 0, false)
	log.FromContext(ctx).Info("Patrol diagnostic Job yielded because Node is busy",
		"node", node.Name, "report", report.Name, "job", jobRef, "pendingTimeoutSeconds", pendingTimeoutSeconds)
	msg := fmt.Sprintf("Patrol diagnostic job %s remained pending for %s; node is busy, yielding", jobRef, pendingTimeout)
	// Persist terminal report status BEFORE deleting the Job so a status update
	// conflict cannot respawn a duplicate Patrol Job on retry.
	if err := r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "NodeBusy", msg, now, false); err != nil {
		return false, 0, err
	}
	_ = r.deleteDiagnosticJob(ctx, node.Name, job)
	return true, 0, nil
}

func isDiagnosticPodsPending(job *batchv1.Job, pods []corev1.Pod) bool {
	for i := range pods {
		switch pods[i].Status.Phase {
		case corev1.PodRunning, corev1.PodSucceeded, corev1.PodFailed:
			return false
		}
	}
	return job.Status.Active == 0 || len(pods) > 0 || (job.Status.Succeeded == 0 && job.Status.Failed == 0)
}

// getJobDirectFallback tries the informer cache first and falls back to the
// direct APIReader on NotFound to handle informer propagation lag.
func (r *NodeReportReconciler) getJobDirectFallback(ctx context.Context, key types.NamespacedName, out *batchv1.Job) error {
	err := r.Get(ctx, key, out)
	if err != nil && apierrors.IsNotFound(err) && r.APIReader != nil {
		return r.APIReader.Get(ctx, key, out)
	}
	return err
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
		report.Status.DiagnosticStartedAt = nil
		r.recordActiveNodeJob(report.Spec.NodeName, jobRef)
		return nil, nil
	} else if !apierrors.IsAlreadyExists(err) {
		return nil, err
	}

	var existing batchv1.Job
	if err := r.getJobDirectFallback(ctx, types.NamespacedName{Namespace: diagNS, Name: jobName}, &existing); err != nil {
		return nil, err
	}
	succeeded, failed := jobOutcome(&existing)
	uidMismatch := report.UID != "" && existing.Annotations[ReportUIDAnnotation] != "" &&
		existing.Annotations[ReportUIDAnnotation] != string(report.UID)
	if jobTargetsNode(&existing, report.Spec.NodeName) && (!succeeded && !failed) && !uidMismatch &&
		isCompatibleDiagnosticJob(&existing, report, prof) {
		r.recordActiveNodeJob(report.Spec.NodeName, existing.Namespace+"/"+existing.Name)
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
				report.Status.DiagnosticStartedAt = nil
				r.recordActiveNodeJob(report.Spec.NodeName, jobRef)
				return nil, nil
			} else if !apierrors.IsAlreadyExists(err) {
				return nil, err
			}
			var existingUID batchv1.Job
			if err := r.getJobDirectFallback(ctx, types.NamespacedName{Namespace: diagNS, Name: uidJobName}, &existingUID); err != nil {
				return nil, err
			}
			if s, f := jobOutcome(&existingUID); !s && !f {
				r.recordActiveNodeJob(report.Spec.NodeName, existingUID.Namespace+"/"+existingUID.Name)
			}
			return &existingUID, nil
		}
	}
	return &existing, nil
}

func normalizeReportAction(a nhv1alpha1.NodeReportAction) nhv1alpha1.NodeReportAction {
	if a == "" {
		return nhv1alpha1.ActionReport
	}
	return a
}

func isCompatibleDiagnosticJob(job *batchv1.Job, report *nhv1alpha1.NodeReport, prof DiagnosticProfileConfig) bool {
	if job == nil || report == nil {
		return false
	}
	jobAction := normalizeReportAction(nhv1alpha1.NodeReportAction(job.Annotations[ReportActionAnnotation]))
	repAction := normalizeReportAction(report.Spec.Action)
	if jobAction != repAction {
		return false
	}
	if jobProf := strings.TrimSpace(job.Annotations[DiagnosticProfileAnnotation]); jobProf != "" && prof.Name != "" && jobProf != prof.Name {
		return false
	}
	return true
}

func isActiveJobForNode(job *batchv1.Job, nodeName string) bool {
	if job == nil || !job.DeletionTimestamp.IsZero() || isGoldenPeerResponderJob(job) || !jobTargetsNode(job, nodeName) {
		return false
	}
	succeeded, failed := jobOutcome(job)
	return !succeeded && !failed
}

func (r *NodeReportReconciler) findActiveNodeJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	nodeName string,
	prof DiagnosticProfileConfig,
) (*batchv1.Job, bool, bool, error) {
	v, ok := r.activeNodeJobs.Load(nodeName)
	if !ok {
		return nil, false, false, nil
	}
	entry, ok := v.(activeJobEntry)
	if !ok {
		return nil, false, false, nil
	}
	ns, name, cutOK := strings.Cut(entry.ref, "/")
	if !cutOK {
		return nil, false, false, nil
	}
	key := types.NamespacedName{Namespace: ns, Name: name}

	var cached batchv1.Job
	err := r.Get(ctx, key, &cached)
	if err == nil {
		if isActiveJobForNode(&cached, nodeName) {
			if isCompatibleDiagnosticJob(&cached, report, prof) {
				return &cached, false, false, nil
			}
			return nil, false, true, nil
		}
		r.clearActiveNodeJob(nodeName, entry.ref)
		return nil, false, false, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, false, false, err
	}

	// Cache returned NotFound: verify against API server directly if available,
	// or honor the cache-sync grace window so we never create a duplicate Job.
	if r.APIReader != nil {
		var direct batchv1.Job
		directErr := r.APIReader.Get(ctx, key, &direct)
		if directErr == nil {
			if isActiveJobForNode(&direct, nodeName) {
				if isCompatibleDiagnosticJob(&direct, report, prof) {
					return &direct, false, false, nil
				}
				return nil, false, true, nil
			}
			r.clearActiveNodeJob(nodeName, entry.ref)
			return nil, false, false, nil
		}
		if apierrors.IsNotFound(directErr) {
			r.clearActiveNodeJob(nodeName, entry.ref)
			return nil, false, false, nil
		}
		return nil, false, false, directErr
	}

	if r.now().Sub(entry.createdAt) < diagCacheSyncGrace {
		report.Status.DiagnosticJob = entry.ref
		return nil, true, false, nil
	}
	r.clearActiveNodeJob(nodeName, entry.ref)
	return nil, false, false, nil
}

// findOrAttachDiagnosticJob returns the report's bound Job, or reuses an already
// active compatible diagnostic Job running on the same node to prevent duplicate
// GPU contention. When waitingCacheSync is true, an in-flight Job has not yet
// appeared in the informer cache; when waitingIncompatible is true, another
// diagnostic Job with a different action or profile currently owns the node.
func (r *NodeReportReconciler) findOrAttachDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	nodeName, diagNS string,
	prof DiagnosticProfileConfig,
) (*batchv1.Job, bool, bool, error) {
	if report.Status.DiagnosticJob != "" {
		ns, name, ok := strings.Cut(report.Status.DiagnosticJob, "/")
		if !ok || ns != diagNS || name == "" {
			report.Status.DiagnosticJob = ""
			report.Status.DiagnosticStartedAt = nil
		} else {
			var bound batchv1.Job
			err := r.getJobDirectFallback(ctx, types.NamespacedName{Namespace: ns, Name: name}, &bound)
			if err == nil {
				if bound.Labels[ManagedByLabel] == ManagedByValue &&
					!isGoldenPeerResponderJob(&bound) &&
					jobTargetsNode(&bound, nodeName) {
					return &bound, false, false, nil
				}
				// Mismatched or unmanaged binding (e.g. tampering attempt): detach and re-evaluate.
				report.Status.DiagnosticJob = ""
				report.Status.DiagnosticStartedAt = nil
			} else if apierrors.IsNotFound(err) {
				report.Status.DiagnosticJob = ""
				report.Status.DiagnosticStartedAt = nil
			} else {
				return nil, false, false, err
			}
		}
	}

	if job, waiting, waitingIncompat, err := r.findActiveNodeJob(ctx, report, nodeName, prof); job != nil || waiting || waitingIncompat || err != nil {
		return job, waiting, waitingIncompat, err
	}

	var jobs batchv1.JobList
	var listOpts []client.ListOption
	if r.UseJobIndex {
		listOpts = []client.ListOption{
			client.InNamespace(diagNS),
			client.MatchingFields{JobNodeLabelIndexField: SafeLabelValue(nodeName)},
		}
	} else {
		listOpts = []client.ListOption{
			client.InNamespace(diagNS),
			client.MatchingLabels{
				ManagedByLabel: ManagedByValue,
				NodeLabel:      SafeLabelValue(nodeName),
			},
		}
	}
	if err := r.List(ctx, &jobs, listOpts...); err != nil {
		return nil, false, false, err
	}
	hasIncompatibleActive := false
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if !isActiveJobForNode(j, nodeName) {
			continue
		}
		if isCompatibleDiagnosticJob(j, report, prof) {
			r.recordActiveNodeJob(nodeName, j.Namespace+"/"+j.Name)
			return j, false, false, nil
		}
		hasIncompatibleActive = true
	}
	if hasIncompatibleActive {
		return nil, false, true, nil
	}
	finished, err := r.findFinishedSiblingDiagnosticJob(ctx, report, nodeName, prof, jobs.Items)
	if err != nil {
		return nil, false, false, err
	}
	return finished, false, false, nil
}

// findFinishedSiblingDiagnosticJob attaches an unbound Pending sibling fault report
// to a compatible diagnostic Job that already finished on or after the report's
// creation time while its owning report is still settling, preventing duplicate Jobs.
// Never attaches to finished Patrol, Verify, different-profile Jobs, or to Jobs whose
// owning report already completed settlement when timestamps collide within 1s.
func (r *NodeReportReconciler) findFinishedSiblingDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	nodeName string,
	prof DiagnosticProfileConfig,
	jobs []batchv1.Job,
) (*batchv1.Job, error) {
	if isNonFaultAction(report.Spec.Action) || report.CreationTimestamp.IsZero() {
		return nil, nil
	}
	var nodeReports []nhv1alpha1.NodeReport
	reportsLoaded := false
	for i := range jobs {
		j := &jobs[i]
		if isGoldenPeerResponderJob(j) || !isCompatibleDiagnosticJob(j, report, prof) {
			continue
		}
		if !j.DeletionTimestamp.IsZero() || !jobTargetsNode(j, nodeName) ||
			j.CreationTimestamp.IsZero() || j.CreationTimestamp.Time.Before(report.CreationTimestamp.Time) {
			continue
		}
		if j.CreationTimestamp.Time.Equal(report.CreationTimestamp.Time) {
			if !reportsLoaded {
				var listErr error
				nodeReports, listErr = r.listReportsForNode(ctx, nodeName)
				if listErr != nil {
					return nil, listErr
				}
				reportsLoaded = true
			}
			if isFinishedJobOwnerAlreadySettled(j, nodeReports) {
				continue
			}
		}
		return j, nil
	}
	return nil, nil
}

// isFinishedJobOwnerAlreadySettled reports whether job belongs to an earlier
// incident whose owning NodeReport(s) have already reached a terminal phase and
// released ReportFinalizer (i.e. settleSiblingReports has already completed).
func isFinishedJobOwnerAlreadySettled(job *batchv1.Job, nodeReports []nhv1alpha1.NodeReport) bool {
	if job == nil {
		return false
	}
	jobRef := job.Namespace + "/" + job.Name
	ownerUID := strings.TrimSpace(job.Annotations[ReportUIDAnnotation])
	ownerLabel := strings.TrimSpace(job.Labels[ReportLabel])

	matchedAny := false
	for i := range nodeReports {
		rep := &nodeReports[i]
		isOwner := (ownerUID != "" && string(rep.UID) == ownerUID) ||
			(ownerUID == "" && ownerLabel != "" && SafeLabelValue(rep.Name) == ownerLabel) ||
			rep.Status.DiagnosticJob == jobRef
		if !isOwner {
			continue
		}
		matchedAny = true
		if !rep.Status.Phase.IsTerminal() || controllerutil.ContainsFinalizer(rep, ReportFinalizer) {
			return false
		}
	}
	if matchedAny {
		return true
	}
	return ownerUID != "" || ownerLabel != ""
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
