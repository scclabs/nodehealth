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
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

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
	action := report.Spec.Action
	evalProf := eff.SelectDiagnosticProfileByName(job.Annotations[DiagnosticProfileAnnotation], report.Spec.Reason)
	if evalProf.Name == "" && prof.Name != "" {
		evalProf = prof
	}
	passed, logsUnavailable, metric, allMetrics, evalMsg, evalErr := r.evaluateDiagnosticOutput(ctx, job.Namespace, job.Name, evalProf, action)
	if evalErr != nil {
		return ctrl.Result{}, evalErr
	}
	if logsUnavailable != "" {
		return r.finishDiagnosticInconclusive(ctx, report, beforeStatus, node, eff, evalProf.Name, job, diagnosticNotExecutedResult{
			Matched:         true,
			ConditionReason: ReasonDiagnosticLogsUnavailable,
			MetricReason:    metricReasonLogsUnavailable,
			Detail:          logsUnavailable,
		}, false, now)
	}
	report.Status.Metric = metric //nolint:staticcheck // Backward-compatible v1alpha1 mirror of Metrics[last].
	report.Status.Metrics = allMetrics

	recordOutcome := func(verdict, reason string) {
		dur, hasDur := jobDurationSeconds(job, now)
		metrics.RecordDiagnosticOutcome(eff.PolicyName, evalProf.Name, verdict, reason, dur, hasDur)
	}
	failMetricReason := "threshold_failed"
	if len(evalProf.MetricRules) > 0 {
		failMetricReason = "metric_rule_failed"
	}

	// Re-check node in case Layer 1 applied a permanent unhealthy taint mid-diagnosis.
	var freshNode corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: node.Name}, &freshNode); err == nil {
		node = &freshNode
	} else if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	if action == nhv1alpha1.ActionPatrol {
		return r.applyPatrolDiagnosticVerdict(
			ctx, report, beforeStatus, node, job, eff, evalProf.Name, passed, failMetricReason, metric, allMetrics, evalMsg, recordOutcome, now)
	}

	if action == nhv1alpha1.ActionVerify {
		return r.applyVerifyDiagnosticVerdict(
			ctx, report, beforeStatus, node, eff, passed, failMetricReason, metric, allMetrics, evalMsg, recordOutcome, now)
	}

	if passed && !HasTaint(node, r.unhealthyKey()) {
		eff.Budget.ReleaseReservation(node.Name)
		orig := node.DeepCopy()
		removed := RemoveTaint(node, r.suspectedKey())
		clearedAnn := ClearQuarantineAnnotations(node)
		if removed || clearedAnn {
			RecordDiagnosticClear(node, now, eff.FlappingWindow, max(eff.MaxDiagnosticsPerWindow, 10))
			if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
				return ctrl.Result{}, err
			}
			metrics.RecordQuarantineAction("L3", "clear_taint", report.Spec.Reason, false)
		}
		if removed {
			log.FromContext(ctx).Info("Cleared suspected taint on Node after diagnostic passed",
				"node", node.Name,
				"report", report.Name,
				"policy", eff.PolicyName,
			)
			r.notify(notify.EventPayload{
				Event:     notify.EventNodeRecovered,
				Timestamp: now.UTC(),
				Policy:    eff.PolicyName,
				Node:      node.Name,
				Layer:     "L3",
				Reason:    report.Spec.Reason,
				Report:    report.Name,
				Metric:    metric,
				Metrics:   allMetrics,
				Message:   evalMsg,
			})
		}
		recordOutcome("cleared", "passed")
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "Cleared", evalMsg, now, true)
	}

	if passed && HasTaint(node, r.unhealthyKey()) {
		orig := node.DeepCopy()
		if RemoveTaint(node, r.suspectedKey()) {
			if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
				return ctrl.Result{}, err
			}
		}
		recordOutcome("confirmed_unhealthy", "already_unhealthy")
		msg := fmt.Sprintf("Diagnostic passed, but node %s holds permanent taint %s", node.Name, r.unhealthyKey())
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "AlreadyUnhealthy", msg, now, true)
	}

	if HasTaint(node, r.unhealthyKey()) {
		orig := node.DeepCopy()
		if RemoveTaint(node, r.suspectedKey()) {
			if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
				return ctrl.Result{}, err
			}
		}
		recordOutcome("confirmed_unhealthy", "already_unhealthy")
		msg := fmt.Sprintf("Diagnostic failed, and node %s already holds permanent taint %s", node.Name, r.unhealthyKey())
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "AlreadyUnhealthy", msg, now, true)
	}

	ok, scope, budgetReason, err := eff.Budget.canQuarantineWithScope(node, QuarantineTierUnhealthy)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ok {
		return r.blockL3EscalationByBudget(
			ctx, report, beforeStatus, node, eff, scope, budgetReason, metric, allMetrics, now)
	}
	victimID := r.resolveReportVictimID(report, node, now)
	if err := r.escalateNodeWithVictim(ctx, node, report.Spec.Reason, "L3/nodereport/"+report.Name, victimID, now); err != nil {
		eff.Budget.ReleaseReservation(node.Name)
		return ctrl.Result{}, err
	}
	metrics.RecordQuarantineAction("L3", "escalate_unhealthy", report.Spec.Reason, false)
	recordOutcome("confirmed_unhealthy", failMetricReason)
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
		Message:   evalMsg,
	})
	return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "ThresholdFailed", evalMsg, now, true)
}

func (r *NodeReportReconciler) applyVerifyDiagnosticVerdict(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	passed bool,
	failMetricReason string,
	metric *nhv1alpha1.DiagnosticMetric,
	allMetrics []nhv1alpha1.DiagnosticMetric,
	evalMsg string,
	recordOutcome func(verdict, reason string),
	now time.Time,
) (ctrl.Result, error) {
	if !passed {
		recordOutcome("confirmed_unhealthy", failMetricReason)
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
			Message:   evalMsg,
		})
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "ThresholdFailed", evalMsg, now, false)
	}
	if len(eff.UnhealthyConditions) > 0 {
		if rule, ok := MatchesUnhealthyCondition(node, eff.UnhealthyConditions); ok {
			msg := fmt.Sprintf("Node %s still matches unhealthy condition %s=%s; refusing verification uncordon",
				node.Name, rule.Type, rule.UnhealthyStatus)
			recordOutcome("confirmed_unhealthy", "unhealthy_condition_active")
			return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy,
				"UnhealthyConditionActive", msg, now, false)
		}
	}
	if deficitMsg, deficit := checkExpectedAllocatableDeficit(node, eff.ExpectedAllocatable); deficit {
		msg := fmt.Sprintf("Node %s still has %s; refusing verification uncordon", node.Name, deficitMsg)
		recordOutcome("confirmed_unhealthy", "capacity_deficit_active")
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy,
			"CapacityDeficitActive", msg, now, false)
	}
	refillStandby := false
	if r.StandbyRefill != nil && eff.StandbyTargetPerTopology > 0 {
		var refillErr error
		refillStandby, refillErr = r.StandbyRefill.ShouldRefillStandby(ctx, node, eff.StandbyTargetPerTopology)
		if refillErr != nil {
			return ctrl.Result{}, refillErr
		}
	}
	orig := node.DeepCopy()
	RemoveTaint(node, r.unhealthyKey())
	RemoveTaint(node, r.suspectedKey())
	ClearQuarantineAnnotations(node)
	RecordDiagnosticClear(node, now, eff.FlappingWindow, max(eff.MaxDiagnosticsPerWindow, 10))
	if refillStandby {
		EnsureTaint(node, r.standbyKey(), TaintValueTrue)
	}
	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		if refillStandby && r.StandbyRefill != nil {
			r.StandbyRefill.ReleaseStandbyRefill(node.Name)
		}
		return ctrl.Result{}, err
	}
	if refillStandby {
		log.FromContext(ctx).Info("Refilled verified Node into standby pool",
			"node", node.Name, "policy", eff.PolicyName, "standbyTarget", eff.StandbyTargetPerTopology)
		r.event(report, corev1.EventTypeNormal, "StandbyNodeRefilled",
			fmt.Sprintf("verified node %s returned to standby pool (%s=true)", node.Name, r.standbyKey()))
	}
	metrics.RecordQuarantineAction("L3", "clear_taint", report.Spec.Reason, false)
	recordOutcome("cleared", "passed")
	r.notify(notify.EventPayload{
		Event:     notify.EventNodeRecovered,
		Timestamp: now.UTC(),
		Policy:    eff.PolicyName,
		Node:      node.Name,
		Layer:     "L3",
		Reason:    report.Spec.Reason,
		Report:    report.Name,
		Metric:    metric,
		Metrics:   allMetrics,
		Message:   evalMsg,
	})
	return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "VerifiedCleared", evalMsg, now, false)
}

func (r *NodeReportReconciler) applyPatrolDiagnosticVerdict(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	job *batchv1.Job,
	eff ResolvedPolicy,
	profileName string,
	passed bool,
	failMetricReason string,
	metric *nhv1alpha1.DiagnosticMetric,
	allMetrics []nhv1alpha1.DiagnosticMetric,
	evalMsg string,
	recordOutcome func(verdict, reason string),
	now time.Time,
) (ctrl.Result, error) {
	if passed {
		if HasTaint(node, r.unhealthyKey()) {
			recordOutcome("confirmed_unhealthy", "already_unhealthy")
			msg := fmt.Sprintf("Patrol diagnostic passed, but node %s holds permanent taint %s", node.Name, r.unhealthyKey())
			return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "AlreadyUnhealthy", msg, now, false)
		}
		if HasTaint(node, r.suspectedKey()) {
			recordOutcome("patrol_passed", "already_quarantined")
			msg := fmt.Sprintf("Patrol diagnostic passed, but node %s holds suspected taint %s; leaving taints unchanged", node.Name, r.suspectedKey())
			return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "AlreadyQuarantined", msg, now, false)
		}
		orig := node.DeepCopy()
		RecordPatrolPass(node, now)
		if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
			return ctrl.Result{}, err
		}
		recordOutcome("patrol_passed", "passed")
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "PatrolPassed", evalMsg, now, false)
	}
	return r.escalatePatrolFailure(
		ctx, report, beforeStatus, node, eff, profileName, "ThresholdFailed", failMetricReason, evalMsg, metric, allMetrics, job, now)
}

// collectDiagnosticMetricsBestEffort reads diagnostic Pod logs on a best-effort
// basis to preserve partial benchmark metrics even when a Job fails or times out.
func (r *NodeReportReconciler) collectDiagnosticMetricsBestEffort(
	ctx context.Context,
	namespace, jobName string,
	pods []corev1.Pod,
) (*nhv1alpha1.DiagnosticMetric, []nhv1alpha1.DiagnosticMetric) {
	if r.LogReader == nil {
		return nil, nil
	}
	if len(pods) == 0 {
		var listErr error
		pods, listErr = r.listDiagnosticPodsForJob(ctx, namespace, jobName)
		if listErr != nil || len(pods) == 0 {
			return nil, nil
		}
	}
	podName := selectDiagnosticPod(pods)
	raw, logErr := r.LogReader(ctx, namespace, podName, diagnosticContainerName)
	if logErr != nil || raw == "" {
		return nil, nil
	}
	allMetrics := ParseAllDiagnosticMetrics(raw)
	if len(allMetrics) == 0 {
		return nil, nil
	}
	m := allMetrics[len(allMetrics)-1]
	return &m, allMetrics
}

func (r *NodeReportReconciler) evaluateDiagnosticOutput(
	ctx context.Context,
	namespace, jobName string,
	prof DiagnosticProfileConfig,
	action nhv1alpha1.NodeReportAction,
) (bool, string, *nhv1alpha1.DiagnosticMetric, []nhv1alpha1.DiagnosticMetric, string, error) {
	needMetrics := len(prof.MetricRules) > 0 || prof.MinMetricValue > 0
	var parsed *nhv1alpha1.DiagnosticMetric
	var allMetrics []nhv1alpha1.DiagnosticMetric
	if r.LogReader == nil {
		if needMetrics {
			return false, "diagnostic log reader is unavailable to verify required metrics", nil, nil, "", nil
		}
	} else {
		pods, listErr := r.listDiagnosticPodsForJob(ctx, namespace, jobName)
		if listErr != nil {
			if needMetrics {
				return false, "", nil, nil, "", listErr
			}
		} else if len(pods) == 0 {
			if needMetrics {
				return false, fmt.Sprintf("no diagnostic pod found for succeeded job %s/%s to verify required metrics", namespace, jobName), nil, nil, "", nil
			}
		} else {
			podName := selectDiagnosticPod(pods)
			raw, logErr := r.LogReader(ctx, namespace, podName, diagnosticContainerName)
			if logErr != nil {
				if needMetrics {
					if apierrors.IsNotFound(logErr) {
						return false, fmt.Sprintf("diagnostic pod %s/%s logs were already garbage-collected before metric verification", namespace, podName), nil, nil, "", nil
					}
					return false, "", nil, nil, "", logErr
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
	switch action {
	case nhv1alpha1.ActionVerify:
		clearDesc = "unhealthy taint cleared"
	case nhv1alpha1.ActionPatrol:
		clearDesc = "idle patrol passed"
	}
	if len(prof.MetricRules) > 0 {
		passed, msg := evaluateMetricRules(allMetrics, prof.MetricRules, clearDesc)
		return passed, "", parsed, allMetrics, msg, nil
	}
	if prof.MinMetricValue <= 0 {
		return true, "", parsed, allMetrics, fmt.Sprintf("Diagnostic job passed; %s", clearDesc), nil
	}
	opSymbol := MetricOperatorSymbol(prof.MetricOperator)
	if parsed == nil {
		return false, "", nil, allMetrics, fmt.Sprintf("Diagnostic job produced no parseable metric (required %s %.2f)", opSymbol, prof.MinMetricValue), nil
	}
	val, ok := ParseFloat(parsed.Value)
	if !ok || !CompareMetric(val, prof.MinMetricValue, prof.MetricOperator) {
		return false, "", parsed, allMetrics, fmt.Sprintf("Diagnostic metric %s=%s %s failed threshold (%s %.2f); node quarantined",
			parsed.Name, parsed.Value, parsed.Unit, opSymbol, prof.MinMetricValue), nil
	}
	return true, "", parsed, allMetrics, fmt.Sprintf("Diagnostic metric %s=%s %s met threshold (%s %.2f); %s",
		parsed.Name, parsed.Value, parsed.Unit, opSymbol, prof.MinMetricValue, clearDesc), nil
}

func evaluateMetricRules(allMetrics []nhv1alpha1.DiagnosticMetric, rules []CompiledMetricRule, clearDesc string) (bool, string) {
	observed := make(map[string]nhv1alpha1.DiagnosticMetric, len(allMetrics))
	for _, m := range allMetrics {
		observed[m.Name] = m
	}
	var failures []string
	for _, rule := range rules {
		sym := MetricOperatorSymbol(rule.Operator)
		m, found := observed[rule.Name]
		if !found {
			if rule.Required {
				failures = append(failures, fmt.Sprintf("%s missing (required %s %.2f)", rule.Name, sym, rule.Threshold))
			}
			continue
		}
		val, ok := ParseFloat(m.Value)
		if !ok || !CompareMetric(val, rule.Threshold, rule.Operator) {
			valDesc := strings.TrimSpace(fmt.Sprintf("%s=%s %s", m.Name, m.Value, m.Unit))
			failures = append(failures, fmt.Sprintf("%s failed (%s %.2f)", valDesc, sym, rule.Threshold))
		}
	}
	if len(failures) > 0 {
		return false, fmt.Sprintf("Diagnostic metric rules failed (%s); node quarantined", strings.Join(failures, "; "))
	}
	return true, fmt.Sprintf("Diagnostic met all %d metric rules; %s", len(rules), clearDesc)
}

func (r *NodeReportReconciler) listDiagnosticPodsForJob(
	ctx context.Context,
	namespace, jobName string,
) ([]corev1.Pod, error) {
	var pods corev1.PodList
	var listOpts []client.ListOption
	if r.UsePodIndex {
		listOpts = []client.ListOption{
			client.InNamespace(namespace),
			client.MatchingFields{PodJobNameIndexField: jobName},
		}
	} else {
		listOpts = []client.ListOption{
			client.InNamespace(namespace),
			client.MatchingLabels{
				ManagedByLabel: ManagedByValue,
				"job-name":     jobName,
			},
		}
	}
	if err := r.List(ctx, &pods, listOpts...); err != nil {
		return nil, err
	}
	if len(pods.Items) > 0 || r.APIReader == nil {
		return pods.Items, nil
	}
	// Pod informer cache lag fallback: query API server directly before
	// concluding the diagnostic Job has no pods and falsely quarantining a node.
	var direct corev1.PodList
	if err := r.APIReader.List(ctx, &direct,
		client.InNamespace(namespace),
		client.MatchingLabels{
			ManagedByLabel:  ManagedByValue,
			podJobNameLabel: jobName,
		},
	); err != nil {
		return nil, err
	}
	return direct.Items, nil
}

// listDiagnosticPodsForJobFresh fetches diagnostic Pods and falls back to the
// direct APIReader when a Job has already failed but cached Pods are empty or
// still report non-terminal phases due to informer propagation lag.
func (r *NodeReportReconciler) listDiagnosticPodsForJobFresh(
	ctx context.Context,
	namespace, jobName string,
) ([]corev1.Pod, error) {
	pods, err := r.listDiagnosticPodsForJob(ctx, namespace, jobName)
	if err != nil || r.APIReader == nil {
		return pods, err
	}
	needsDirect := len(pods) == 0
	if !needsDirect {
		allNonTerminal := true
		for i := range pods {
			if pods[i].Status.Phase == corev1.PodSucceeded || pods[i].Status.Phase == corev1.PodFailed {
				allNonTerminal = false
				break
			}
		}
		needsDirect = allNonTerminal
	}
	if !needsDirect {
		return pods, nil
	}
	var direct corev1.PodList
	if err := r.APIReader.List(ctx, &direct,
		client.InNamespace(namespace),
		client.MatchingLabels{
			ManagedByLabel:  ManagedByValue,
			podJobNameLabel: jobName,
		},
	); err != nil {
		return nil, err
	}
	return direct.Items, nil
}

func diagnosticPodPhaseRank(phase corev1.PodPhase) int {
	switch phase {
	case corev1.PodSucceeded:
		return 3
	case corev1.PodFailed:
		return 2
	case corev1.PodRunning:
		return 1
	default:
		return 0
	}
}

func selectDiagnosticPod(pods []corev1.Pod) string {
	best := &pods[0]
	bestRank := diagnosticPodPhaseRank(best.Status.Phase)
	for i := 1; i < len(pods); i++ {
		p := &pods[i]
		rank := diagnosticPodPhaseRank(p.Status.Phase)
		if rank > bestRank || (rank == bestRank && p.CreationTimestamp.After(best.CreationTimestamp.Time)) {
			best = p
			bestRank = rank
		}
	}
	return best.Name
}
