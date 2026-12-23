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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

func (r *NodeReportReconciler) reconcileSuspectedPreflight(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	now time.Time,
) (bool, ctrl.Result, error) {
	// Reports already in BlockedByBudget have passed multi-task aggregation and
	// are waiting for quarantine budget capacity; do not expire them as
	// AggregationExpired while waiting on budget retries.
	if report.Status.Phase != nhv1alpha1.ReportPhaseBlockedByBudget {
		done, res, err := r.reconcileAggregation(ctx, report, beforeStatus, eff, now)
		if done || err != nil {
			return true, res, err
		}
	}

	if eff.DiagnosticCooldown > 0 {
		if lastCleared, ok := LastClearedAt(node); ok && now.Sub(lastCleared) < eff.DiagnosticCooldown {
			msg := fmt.Sprintf("Node %s is in diagnostic cooldown (%s remaining)", node.Name, eff.DiagnosticCooldown-now.Sub(lastCleared))
			return true, ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
				reasonInCooldown, msg, now, false)
		}
	}

	if eff.MaxDiagnosticsPerWindow > 0 && eff.FlappingWindow > 0 {
		recent := RecentDiagnosticCount(node, now, eff.FlappingWindow)
		if recent >= eff.MaxDiagnosticsPerWindow {
			metrics.NodeFlappingTotal.Inc()
			msg := fmt.Sprintf("Node %s reached flapping threshold (%d diagnostics within %s); skipping automatic quarantine",
				node.Name, recent, eff.FlappingWindow)
			r.event(report, corev1.EventTypeWarning, "NodeFlappingDetected", msg)
			r.notify(notify.EventPayload{
				Event:     notify.EventNodeFlappingDetected,
				Timestamp: now.UTC(),
				Policy:    eff.PolicyName,
				Node:      node.Name,
				Layer:     "L2",
				Reason:    report.Spec.Reason,
				Report:    report.Name,
				Message:   msg,
			})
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
	tier QuarantineTier,
	now time.Time,
) (bool, ctrl.Result, error) {
	if eff.DomainCorrelation.Enabled() && r.DomainTracker != nil &&
		!eff.Budget.IsQuarantined(node) && tier == QuarantineTierSuspected {
		dec := r.DomainTracker.CheckAndRecord(
			eff.PolicyName,
			eff.DomainCorrelation,
			node,
			report.Spec.Reason,
			r.Policies.CountDomainPoolNodes,
			now,
		)
		if dec.Suppressed {
			metrics.RecordDomainCorrelationBlock(dec.DomainLabel, report.Spec.Reason)
			report.Status.Phase = nhv1alpha1.ReportPhaseBlockedByBudget
			report.Status.Message = dec.Message
			r.setReadyCondition(report, metav1.ConditionFalse, "DomainFaultCorrelated", dec.Message)
			r.event(report, corev1.EventTypeWarning, "DomainFaultCorrelated", dec.Message)
			if dec.NewlyTripped {
				r.notify(notify.EventPayload{
					Event:     notify.EventDomainFaultDetected,
					Timestamp: now.UTC(),
					Policy:    eff.PolicyName,
					Node:      node.Name,
					Layer:     "L2",
					Reason:    report.Spec.Reason,
					Report:    report.Name,
					Message:   dec.Message,
				})
			}
			if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
				return true, ctrl.Result{}, err
			}
			return true, ctrl.Result{RequeueAfter: min(dec.CooldownRemaining, budgetRetryRequeue)}, nil
		}
	}

	ok, scope, budgetReason, err := eff.Budget.canQuarantineWithScope(node, tier)
	if err != nil {
		return true, ctrl.Result{}, err
	}
	if !ok {
		metrics.RecordBudgetBlock("L2", scope)
		report.Status.Phase = nhv1alpha1.ReportPhaseBlockedByBudget
		report.Status.Message = budgetReason
		r.setReadyCondition(report, metav1.ConditionFalse, "BlockedByBudget", budgetReason)
		r.event(report, corev1.EventTypeWarning, "QuarantineBlockedByBudget", budgetReason)
		r.notify(notify.EventPayload{
			Event:     notify.EventQuarantineBlockedByBudget,
			Timestamp: now.UTC(),
			Policy:    eff.PolicyName,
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

	if r.DryRun || eff.DryRun {
		eff.Budget.ReleaseReservation(node.Name)
		metrics.RecordQuarantineAction("L2", "taint_suspected", report.Spec.Reason, true)
		msg := fmt.Sprintf("Dry-run: would quarantine node %s (reason=%s)", node.Name, report.Spec.Reason)
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = msg
		r.setReadyCondition(report, metav1.ConditionFalse, "DryRun", msg)
		r.event(report, corev1.EventTypeNormal, "DryRunNodeQuarantine", msg)
		log.FromContext(ctx).Info("Dry-run skipping quarantine mutation on Node",
			"node", node.Name, "report", report.Name, "reason", report.Spec.Reason, "policy", eff.PolicyName)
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
	victimID := r.resolveReportVictimID(report, node, now)
	if err := r.escalateNodeWithVictim(ctx, node, report.Spec.Reason, "L2/nodereport/"+report.Name, victimID, now); err != nil {
		eff.Budget.ReleaseReservation(node.Name)
		return ctrl.Result{}, err
	}
	metrics.RecordQuarantineAction("L2", "escalate_unhealthy", report.Spec.Reason, false)
	msg := fmt.Sprintf("Confirmed fault (%s); applied %s taint", report.Spec.Reason, r.unhealthyKey())
	r.notify(notify.EventPayload{
		Event:     notify.EventNodeQuarantined,
		Timestamp: now.UTC(),
		Policy:    eff.PolicyName,
		Node:      node.Name,
		Layer:     "L2",
		Reason:    report.Spec.Reason,
		Report:    report.Name,
		Message:   msg,
	})
	return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "ConfirmedUnhealthy", msg, now, true)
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

const (
	unspecifiedTaskBucket   = "_unspecified"
	evidenceSourceTenantPod = "tenant-pod"
)

func isNonFaultAction(action nhv1alpha1.NodeReportAction) bool {
	return action == nhv1alpha1.ActionVerify || action == nhv1alpha1.ActionPatrol
}

// siblingPendingReportRequests returns one reconcile.Request per distinct
// Pending sibling report name, excluding sourceName so the triggering report is
// not re-enqueued by its own watch event.
func siblingPendingReportRequests(items []nhv1alpha1.NodeReport, sourceName string) []reconcile.Request {
	seen := make(map[string]struct{}, len(items))
	var reqs []reconcile.Request
	for i := range items {
		item := &items[i]
		if item.Name == sourceName || isNonFaultAction(item.Spec.Action) ||
			item.Status.Phase != nhv1alpha1.ReportPhasePending || !item.DeletionTimestamp.IsZero() {
			continue
		}
		if _, dup := seen[item.Name]; dup {
			continue
		}
		seen[item.Name] = struct{}{}
		reqs = append(reqs, reconcile.Request{Name: item.Name})
	}
	return reqs
}

// mapNodeReportToPendingSiblings enqueues Pending sibling NodeReports on the
// same node whenever a new report arrives (or a report spec changes), so their
// status.distinctTasks refreshes promptly instead of waiting for RequeueAfter.
// It reuses the spec.nodeName field index via listReportsForNode.
func (r *NodeReportReconciler) mapNodeReportToPendingSiblings(
	ctx context.Context,
	obj client.Object,
) []reconcile.Request {
	rep, ok := obj.(*nhv1alpha1.NodeReport)
	if !ok || rep.Spec.NodeName == "" || isNonFaultAction(rep.Spec.Action) || !r.Shard.OwnsNode(rep.Spec.NodeName) {
		return nil
	}
	items, err := r.listReportsForNode(ctx, rep.Spec.NodeName)
	if err != nil {
		log.FromContext(ctx).Error(err, "Failed to list sibling NodeReports for aggregation refresh",
			"node", rep.Spec.NodeName, "report", rep.Name)
		return nil
	}
	return siblingPendingReportRequests(items, rep.Name)
}

// NodeReportSiblingRefreshPredicate admits only report creates and spec updates
// so pure status self-updates never trigger sibling re-enqueues (no requeue storms).
func NodeReportSiblingRefreshPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			rep, ok := e.Object.(*nhv1alpha1.NodeReport)
			return ok && rep.Spec.NodeName != "" && !rep.Status.Phase.IsTerminal()
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRep, ok1 := e.ObjectOld.(*nhv1alpha1.NodeReport)
			newRep, ok2 := e.ObjectNew.(*nhv1alpha1.NodeReport)
			if !ok1 || !ok2 || newRep.Spec.NodeName == "" {
				return false
			}
			return oldRep.Generation != newRep.Generation &&
				oldRep.Spec.NodeName == newRep.Spec.NodeName &&
				!newRep.Status.Phase.IsTerminal()
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func effectiveMinDistinctTasks(eff ResolvedPolicy) int {
	if eff.MinDistinctTasks > 0 {
		return eff.MinDistinctTasks
	}
	return defaultMinDistinctTasks
}

func effectiveAggregationWindow(eff ResolvedPolicy) time.Duration {
	if eff.AggregationWindow > 0 {
		return eff.AggregationWindow
	}
	return defaultAggregationWin
}

func isTrustedInfraReport(report *nhv1alpha1.NodeReport, eff ResolvedPolicy) bool {
	if report == nil || len(eff.TrustedSources) == 0 {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(report.Annotations[EvidenceSourceAnnotation]), evidenceSourceTenantPod) ||
		strings.TrimSpace(report.Annotations[SourceEventAnnotation]) != "" {
		return false
	}
	src := strings.TrimSpace(report.Spec.Source)
	return src != "" && slices.Contains(eff.TrustedSources, src)
}

func (r *NodeReportReconciler) reconcileAggregation(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	eff ResolvedPolicy,
	now time.Time,
) (bool, ctrl.Result, error) {
	if isTrustedInfraReport(report, eff) {
		report.Status.DistinctTasks = 1
		return false, ctrl.Result{}, nil
	}
	win := effectiveAggregationWindow(eff)
	if !report.CreationTimestamp.IsZero() && now.Sub(report.CreationTimestamp.Time) > win {
		err := r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "AggregationExpired",
			fmt.Sprintf("Aggregation window (%s) elapsed without reaching distinct task threshold", win), now, false)
		return true, ctrl.Result{}, err
	}
	distinct, err := r.countDistinctTasks(ctx, report.Spec.NodeName, win, now, eff.RequireDistinctNamespaces)
	if err != nil {
		return true, ctrl.Result{}, err
	}
	report.Status.DistinctTasks = int32(distinct)
	minTasks := effectiveMinDistinctTasks(eff)
	if distinct < minTasks {
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		if eff.RequireDistinctNamespaces {
			report.Status.Message = fmt.Sprintf("Waiting for %d distinct namespace task reports (%d/%d within %s)",
				minTasks, distinct, minTasks, win)
		} else {
			report.Status.Message = fmt.Sprintf("Waiting for %d distinct task reports (%d/%d within %s)",
				minTasks, distinct, minTasks, win)
		}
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

func (r *NodeReportReconciler) finishReport(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	phase nhv1alpha1.NodeReportPhase,
	reason, msg string,
	now time.Time,
	settleSiblings bool,
) error {
	r.cleanupGoldenPeerJob(ctx, report)
	report.Status.Phase = phase
	report.Status.Message = msg
	report.Status.CompletedAt = &metav1.Time{Time: now}
	condStatus := metav1.ConditionTrue
	eventType := corev1.EventTypeNormal
	eventReason := "NodeCleared"
	switch phase {
	case nhv1alpha1.ReportPhaseConfirmedUnhealthy:
		eventType = corev1.EventTypeWarning
		eventReason = "NodeConfirmedUnhealthy"
	case nhv1alpha1.ReportPhaseInconclusive:
		condStatus = metav1.ConditionFalse
		eventType = corev1.EventTypeWarning
		eventReason = "DiagnosticInconclusive"
	}
	r.setReadyCondition(report, condStatus, reason, msg)
	r.event(report, eventType, eventReason, msg)
	if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
		return err
	}
	if settleSiblings {
		if err := r.settleSiblingReports(ctx, report, reason, now); err != nil {
			return err
		}
	}
	return r.removeFinalizer(ctx, report)
}

func (r *NodeReportReconciler) applySettledStatus(sib, settled *nhv1alpha1.NodeReport, reason string, now time.Time) {
	sib.Status.Phase = settled.Status.Phase
	sib.Status.Message = fmt.Sprintf("Settled with report %s: %s", settled.Name, settled.Status.Message)
	sib.Status.DiagnosticJob = settled.Status.DiagnosticJob
	sib.Status.DiagnosticStartedAt = settled.Status.DiagnosticStartedAt.DeepCopy()
	sib.Status.Metric = settled.Status.Metric //nolint:staticcheck // Backward-compatible v1alpha1 mirror of Metrics[last].
	sib.Status.Metrics = settled.Status.Metrics
	sib.Status.CompletedAt = &metav1.Time{Time: now}
	condStatus := metav1.ConditionTrue
	if settled.Status.Phase == nhv1alpha1.ReportPhaseInconclusive {
		condStatus = metav1.ConditionFalse
	}
	r.setReadyCondition(sib, condStatus, reason, sib.Status.Message)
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
		if sib.Name == settled.Name || isNonFaultAction(sib.Spec.Action) ||
			sib.Status.Phase.IsTerminal() || !sib.DeletionTimestamp.IsZero() {
			continue
		}
		if settled.Status.Phase == nhv1alpha1.ReportPhaseInconclusive &&
			sib.Spec.Severity == nhv1alpha1.SeverityConfirmed && sib.Spec.SkipDiagnostic {
			continue
		}
		r.cleanupGoldenPeerJob(ctx, sib)
		r.applySettledStatus(sib, settled, reason, now)
		if err := r.Status().Update(ctx, sib); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			if apierrors.IsConflict(err) {
				var fresh nhv1alpha1.NodeReport
				if getErr := r.Get(ctx, types.NamespacedName{Name: sib.Name}, &fresh); getErr != nil {
					if apierrors.IsNotFound(getErr) {
						continue
					}
					return getErr
				}
				if fresh.Status.Phase.IsTerminal() || !fresh.DeletionTimestamp.IsZero() {
					_ = r.removeFinalizer(ctx, &fresh)
					continue
				}
				r.applySettledStatus(&fresh, settled, reason, now)
				if retryErr := r.Status().Update(ctx, &fresh); retryErr != nil {
					if apierrors.IsNotFound(retryErr) || apierrors.IsConflict(retryErr) {
						continue
					}
					return retryErr
				}
				_ = r.removeFinalizer(ctx, &fresh)
				continue
			}
			return err
		}
		_ = r.removeFinalizer(ctx, sib)
	}
	return nil
}

func (r *NodeReportReconciler) countDistinctTasks(
	ctx context.Context,
	nodeName string,
	win time.Duration,
	now time.Time,
	requireDistinctNamespaces bool,
) (int, error) {
	items, err := r.listReportsForNode(ctx, nodeName)
	if err != nil {
		return 0, err
	}
	cutoff := now.Add(-win)
	seen := map[string]struct{}{}
	for i := range items {
		item := &items[i]
		if isNonFaultAction(item.Spec.Action) ||
			item.Status.Phase.IsTerminal() ||
			!item.DeletionTimestamp.IsZero() {
			continue
		}
		if !item.CreationTimestamp.IsZero() && item.CreationTimestamp.Time.Before(cutoff) {
			continue
		}
		seen[taskAggregationKey(item, requireDistinctNamespaces)] = struct{}{}
	}
	return len(seen), nil
}

func taskAggregationKey(item *nhv1alpha1.NodeReport, requireDistinctNamespaces bool) string {
	if requireDistinctNamespaces {
		if srcEv := strings.TrimSpace(item.Annotations[SourceEventAnnotation]); srcEv != "" {
			if evNS, _, ok := strings.Cut(srcEv, "/"); ok {
				if evNS = strings.TrimSpace(evNS); evNS != "" {
					return evNS
				}
			}
			return unspecifiedTaskBucket
		}
	}
	key := strings.TrimSpace(item.Spec.TaskRef)
	if key == "" {
		// Collapse reports without a TaskRef into a single bucket so
		// empty-TaskRef reports cannot bypass MinDistinctTasks >= 2.
		return unspecifiedTaskBucket
	}
	if requireDistinctNamespaces &&
		strings.EqualFold(strings.TrimSpace(item.Annotations[EvidenceSourceAnnotation]), evidenceSourceTenantPod) {
		ns, _, ok := strings.Cut(key, "/")
		ns = strings.TrimSpace(ns)
		if !ok || ns == "" {
			return unspecifiedTaskBucket
		}
		return ns
	}
	return key
}
