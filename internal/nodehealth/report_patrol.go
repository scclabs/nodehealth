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
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

func (r *NodeReportReconciler) reconcilePatrol(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	prof DiagnosticProfileConfig,
	now time.Time,
) (ctrl.Result, error) {
	// A Patrol report in BlockedByBudget already ran and failed its diagnostic
	// Job; retry budget-gated quarantine escalation without creating a second Job.
	if report.Status.Phase == nhv1alpha1.ReportPhaseBlockedByBudget {
		failReason := "DiagnosticFailed"
		metricReason := "job_failed"
		if len(report.Status.Metrics) > 0 || report.Status.Metric != nil { //nolint:staticcheck // Backward-compatible v1alpha1 metric mirror.
			failReason = "ThresholdFailed"
			if len(prof.MetricRules) > 0 {
				metricReason = "metric_rule_failed"
			} else {
				metricReason = "threshold_failed"
			}
		}
		msg := fmt.Sprintf("Patrol diagnostic on node %s failed; node permanently quarantined", node.Name)
		if report.Status.DiagnosticJob != "" {
			msg = fmt.Sprintf("Patrol diagnostic job %s failed; node permanently quarantined", report.Status.DiagnosticJob)
		}
		return r.escalatePatrolFailure(
			ctx, report, beforeStatus, node, eff, prof.Name, failReason, metricReason, msg,
			report.Status.Metric, report.Status.Metrics, nil, now) //nolint:staticcheck // Backward-compatible v1alpha1 metric mirror.
	}

	if report.Status.DiagnosticJob == "" {
		done, err := r.reconcilePatrolPrechecks(ctx, report, beforeStatus, node, eff, prof, now)
		if done || err != nil {
			return ctrl.Result{}, err
		}
	}

	// Attach finalizer before launching the diagnostic Job so report deletion
	// cleans up the Job cleanly (without stripping suspected taint, which Patrol never adds).
	if !controllerutil.ContainsFinalizer(report, ReportFinalizer) {
		savedStatus := report.Status.DeepCopy()
		controllerutil.AddFinalizer(report, ReportFinalizer)
		if err := r.Update(ctx, report); err != nil {
			return ctrl.Result{}, err
		}
		report.Status = *savedStatus
	}

	// Patrol intentionally does NOT apply scclabs.dev/node-suspected before
	// launching the diagnostic Job so healthy idle nodes remain schedulable.
	return r.reconcileDiagnosticJob(ctx, report, beforeStatus, node, eff, prof, now)
}

func (r *NodeReportReconciler) reconcilePatrolPrechecks(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	prof DiagnosticProfileConfig,
	now time.Time,
) (bool, error) {
	if HasTaint(node, r.unhealthyKey()) || HasTaint(node, r.suspectedKey()) {
		msg := fmt.Sprintf("Node %s already holds a quarantine taint; skipping idle patrol", node.Name)
		return true, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
			"AlreadyQuarantined", msg, now, false)
	}

	if len(eff.UnhealthyConditions) > 0 {
		if rule, ok := MatchesUnhealthyCondition(node, eff.UnhealthyConditions); ok {
			msg := fmt.Sprintf("Node %s matches unhealthy condition %s=%s; skipping idle patrol",
				node.Name, rule.Type, rule.UnhealthyStatus)
			return true, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
				"UnhealthyConditionActive", msg, now, false)
		}
	}

	if eff.DiagnosticCooldown > 0 {
		if lastPatrolled, ok := LastPatrolledAt(node); ok && now.Sub(lastPatrolled) < eff.DiagnosticCooldown {
			msg := fmt.Sprintf("Node %s is in patrol cooldown (%s remaining)", node.Name, eff.DiagnosticCooldown-now.Sub(lastPatrolled))
			return true, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
				reasonInCooldown, msg, now, false)
		}
		if lastCleared, ok := LastClearedAt(node); ok && now.Sub(lastCleared) < eff.DiagnosticCooldown {
			msg := fmt.Sprintf("Node %s is in diagnostic cooldown (%s remaining)", node.Name, eff.DiagnosticCooldown-now.Sub(lastCleared))
			return true, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
				reasonInCooldown, msg, now, false)
		}
	}

	if prof.Image == "" {
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = "Diagnostic image not configured; node patrol deferred"
		r.setReadyCondition(report, metav1.ConditionFalse, "DiagnosticImageNotConfigured", report.Status.Message)
		r.event(report, corev1.EventTypeWarning, "DiagnosticImageNotConfigured", report.Status.Message)
		return true, r.updateStatusIfChanged(ctx, beforeStatus, report)
	}

	if r.DryRun || eff.DryRun {
		msg := fmt.Sprintf("Dry-run: would patrol idle node %s (reason=%s)", node.Name, report.Spec.Reason)
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = msg
		r.setReadyCondition(report, metav1.ConditionFalse, "DryRun", msg)
		r.event(report, corev1.EventTypeNormal, "DryRunPatrol", msg)
		log.FromContext(ctx).Info("Dry-run skipping idle patrol on Node",
			"node", node.Name, "report", report.Name, "reason", report.Spec.Reason, "policy", eff.PolicyName)
		return true, r.updateStatusIfChanged(ctx, beforeStatus, report)
	}

	return false, nil
}

func (r *NodeReportReconciler) escalatePatrolFailure(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	profileName string,
	failReason, metricReason, msg string,
	metric *nhv1alpha1.DiagnosticMetric,
	allMetrics []nhv1alpha1.DiagnosticMetric,
	job *batchv1.Job,
	now time.Time,
) (ctrl.Result, error) {
	// If L1 or another path already quarantined the node permanently, do not
	// clobber existing Quarantine* annotations (which would change faultToken
	// and trigger duplicate standby failover).
	if HasTaint(node, r.unhealthyKey()) {
		orig := node.DeepCopy()
		if RemoveTaint(node, r.suspectedKey()) {
			if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
				return ctrl.Result{}, err
			}
		}
		dur, hasDur := jobDurationSeconds(job, now)
		metrics.RecordDiagnosticOutcome(eff.PolicyName, profileName, "confirmed_unhealthy", "already_unhealthy", dur, hasDur)
		alreadyMsg := fmt.Sprintf("Patrol diagnostic failed, and node %s already holds permanent taint %s", node.Name, r.unhealthyKey())
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "AlreadyUnhealthy", alreadyMsg, now, false)
	}

	ok, scope, budgetReason, err := eff.Budget.canQuarantineWithScope(node, QuarantineTierUnhealthy)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ok {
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

	if r.DryRun || eff.DryRun {
		eff.Budget.ReleaseReservation(node.Name)
		metrics.RecordQuarantineAction("L3", "escalate_unhealthy", report.Spec.Reason, true)
		dryMsg := fmt.Sprintf("Dry-run: would quarantine node %s after patrol failure (reason=%s)", node.Name, report.Spec.Reason)
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = dryMsg
		r.setReadyCondition(report, metav1.ConditionFalse, "DryRun", dryMsg)
		r.event(report, corev1.EventTypeNormal, "DryRunPatrolQuarantine", dryMsg)
		log.FromContext(ctx).Info("Dry-run skipping patrol quarantine escalation on Node",
			"node", node.Name, "report", report.Name, "reason", report.Spec.Reason, "policy", eff.PolicyName)
		return ctrl.Result{}, r.updateStatusIfChanged(ctx, beforeStatus, report)
	}

	if err := r.escalateNode(ctx, node, report.Spec.Reason, "L3/patrol/"+report.Name, now); err != nil {
		eff.Budget.ReleaseReservation(node.Name)
		return ctrl.Result{}, err
	}
	metrics.RecordQuarantineAction("L3", "escalate_unhealthy", report.Spec.Reason, false)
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
		Metric:    metric,
		Metrics:   allMetrics,
		Message:   msg,
	})
	return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, failReason, msg, now, false)
}
