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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
)

func (r *NodeReportReconciler) reconcileTerminal(ctx context.Context, report *nhv1alpha1.NodeReport) (ctrl.Result, error) {
	if controllerutil.ContainsFinalizer(report, ReportFinalizer) {
		// If a previous finishReport persisted terminal status but failed before
		// settling siblings/removing the finalizer, complete sibling settlement
		// before dropping the finalizer so sibling reports never hang or re-quarantine.
		if !isNonFaultAction(report.Spec.Action) {
			reason := string(report.Status.Phase)
			for i := range report.Status.Conditions {
				if report.Status.Conditions[i].Type == conditionTypeReady && report.Status.Conditions[i].Reason != "" {
					reason = report.Status.Conditions[i].Reason
					break
				}
			}
			if err := r.settleSiblingReports(ctx, report, reason, r.now()); err != nil {
				return ctrl.Result{}, err
			}
		}
		if err := r.removeFinalizer(ctx, report); err != nil {
			return ctrl.Result{}, err
		}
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
	rem := base.Add(r.ReportTTL).Sub(now)
	return ctrl.Result{RequeueAfter: rem + reportGCJitter(report.Name, r.ReportTTL)}, nil
}

// reportGCJitter adds deterministic 0-5% jitter (capped at 5m) based on the
// report name so large bursts of reports created during an incident storm do
// not expire and flood etcd in the same second.
func reportGCJitter(reportName string, ttl time.Duration) time.Duration {
	if ttl < time.Minute {
		return 0
	}
	maxJitter := min(ttl/20, 5*time.Minute)
	maxMS := uint64(maxJitter / time.Millisecond)
	if maxMS == 0 {
		return 0
	}
	return time.Duration(uint64(fnv32a(reportName))%maxMS) * time.Millisecond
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
		if err := r.cleanupAbortingActiveReport(ctx, report, node, false); err != nil {
			return ctrl.Result{}, err
		}
		msg := fmt.Sprintf("Node %s does not hold permanent taint %s; verification not needed", node.Name, r.unhealthyKey())
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
			"NotQuarantined", msg, now, false)
	}

	if len(eff.UnhealthyConditions) > 0 {
		if rule, ok := MatchesUnhealthyCondition(node, eff.UnhealthyConditions); ok {
			if err := r.cleanupAbortingActiveReport(ctx, report, node, false); err != nil {
				return ctrl.Result{}, err
			}
			msg := fmt.Sprintf("Node %s still matches unhealthy condition %s=%s; refusing verification uncordon",
				node.Name, rule.Type, rule.UnhealthyStatus)
			return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy,
				"UnhealthyConditionActive", msg, now, false)
		}
	}

	if deficitMsg, deficit := checkExpectedAllocatableDeficit(node, eff.ExpectedAllocatable); deficit {
		if err := r.cleanupAbortingActiveReport(ctx, report, node, false); err != nil {
			return ctrl.Result{}, err
		}
		msg := fmt.Sprintf("Node %s still has %s; refusing verification uncordon", node.Name, deficitMsg)
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy,
			"CapacityDeficitActive", msg, now, false)
	}

	if prof.Image == "" && report.Status.DiagnosticJob == "" {
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = "Diagnostic image not configured; node verification deferred"
		r.setReadyCondition(report, metav1.ConditionFalse, "DiagnosticImageNotConfigured", report.Status.Message)
		r.event(report, corev1.EventTypeWarning, "DiagnosticImageNotConfigured", report.Status.Message)
		return ctrl.Result{}, r.updateStatusIfChanged(ctx, beforeStatus, report)
	}

	if r.DryRun || eff.DryRun {
		msg := fmt.Sprintf("Dry-run: would verify quarantined node %s (reason=%s)", node.Name, report.Spec.Reason)
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = msg
		r.setReadyCondition(report, metav1.ConditionFalse, "DryRun", msg)
		r.event(report, corev1.EventTypeNormal, "DryRunVerify", msg)
		log.FromContext(ctx).Info("Dry-run skipping diagnostic verification on Node",
			"node", node.Name, "report", report.Name, "reason", report.Spec.Reason, "policy", eff.PolicyName)
		return ctrl.Result{}, r.updateStatusIfChanged(ctx, beforeStatus, report)
	}

	if !controllerutil.ContainsFinalizer(report, ReportFinalizer) {
		savedStatus := report.Status.DeepCopy()
		controllerutil.AddFinalizer(report, ReportFinalizer)
		if err := r.Update(ctx, report); err != nil {
			return ctrl.Result{}, err
		}
		report.Status = *savedStatus
	}

	return r.reconcileDiagnosticJob(ctx, report, beforeStatus, node, eff, prof, now)
}
