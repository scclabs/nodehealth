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
	"fmt"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	// ReasonDiagnosticImagePullFailed indicates the diagnostic image could not be pulled.
	ReasonDiagnosticImagePullFailed = "DiagnosticImagePullFailed"
	// ReasonDiagnosticContainerStartFailed indicates the diagnostic container failed to initialize or start.
	ReasonDiagnosticContainerStartFailed = "DiagnosticContainerStartFailed"
	// ReasonDiagnosticPendingTimeout indicates the diagnostic Job timed out waiting to start running.
	ReasonDiagnosticPendingTimeout = "DiagnosticPendingTimeout"
	// ReasonDiagnosticUnschedulable indicates the diagnostic Pod remained unschedulable past the start timeout.
	ReasonDiagnosticUnschedulable = "DiagnosticUnschedulable"
	// ReasonDiagnosticJobCreateRejected indicates the API server deterministically rejected diagnostic Job creation.
	ReasonDiagnosticJobCreateRejected = "DiagnosticJobCreateRejected"
	// ReasonDiagnosticNotExecuted is the fail-safe reason when a diagnostic Job failed with no execution evidence.
	ReasonDiagnosticNotExecuted = "DiagnosticNotExecuted"
	// ReasonManualInterventionRequired indicates the node already awaits manual intervention while suspected.
	ReasonManualInterventionRequired = "ManualInterventionRequired"
	// ReasonDiagnosticExecutionTimeout indicates the diagnostic container started running and exceeded its execution timeout.
	ReasonDiagnosticExecutionTimeout = "DiagnosticExecutionTimeout"
	// ReasonDiagnosticOOMKilled indicates the diagnostic container exceeded its cgroup memory limit.
	ReasonDiagnosticOOMKilled = "DiagnosticOOMKilled"
	// ReasonDiagnosticLogsUnavailable indicates a succeeded diagnostic Job's Pod logs could not be retrieved for metric verification.
	ReasonDiagnosticLogsUnavailable = "DiagnosticLogsUnavailable"

	metricReasonImagePullFailed      = "image_pull_failed"
	metricReasonContainerStartFailed = "container_start_failed"
	metricReasonPendingTimeout       = "pending_timeout"
	metricReasonUnschedulable        = "unschedulable"
	metricReasonJobCreateRejected    = "job_create_rejected"
	metricReasonNotExecuted          = "not_executed"
	metricReasonOOMKilled            = "oom_killed"
	metricReasonLogsUnavailable      = "logs_unavailable"

	jobReasonDeadlineExceeded     = "DeadlineExceeded"
	waitingReasonImagePullBackOff = "ImagePullBackOff"
	terminatedReasonError         = "Error"
	terminatedReasonOOMKilled     = "OOMKilled"
)

var (
	immediateImagePullReasons = []string{
		"InvalidImageName",
	}
	graceImagePullReasons = []string{
		"ErrImagePull",
		waitingReasonImagePullBackOff,
		"RegistryUnavailable",
	}
	containerStartWaitingReasons = []string{
		"CreateContainerConfigError",
		"CreateContainerError",
		"PreCreateHookError",
		"RunContainerError",
		"PostStartHookError",
	}
	containerStartTerminatedReasons = []string{
		"StartError",
		"ContainerCannotRun",
	}
	podNotExecutedReasons = []string{
		"Evicted",
		"Preempted",
		"NodeAffinity",
		"UnexpectedAdmissionError",
		"NodeShutdown",
		"OutOfpods",
		"OutOfcpu",
		"OutOfmemory",
	}
)

// diagnosticNotExecutedResult captures why a diagnostic Job could not run so the
// controller keeps suspected nodes quarantined for manual review instead of
// falsely escalating them to ConfirmedUnhealthy.
type diagnosticNotExecutedResult struct {
	Matched         bool
	ConditionReason string
	MetricReason    string
	Detail          string
}

func isDeterministicJobCreateRejection(err error) bool {
	if err == nil {
		return false
	}
	return apierrors.IsForbidden(err) ||
		apierrors.IsInvalid(err) ||
		apierrors.IsRequestEntityTooLargeError(err)
}

func jobFailureReason(job *batchv1.Job) string {
	if job == nil {
		return ""
	}
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
			return strings.TrimSpace(c.Reason)
		}
	}
	return ""
}

func podScheduledCondition(pod *corev1.Pod) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodScheduled {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}

func allPodContainerStatuses(pod *corev1.Pod) []corev1.ContainerStatus {
	if len(pod.Status.InitContainerStatuses) == 0 {
		return pod.Status.ContainerStatuses
	}
	if len(pod.Status.ContainerStatuses) == 0 {
		return pod.Status.InitContainerStatuses
	}
	combined := make([]corev1.ContainerStatus, 0, len(pod.Status.InitContainerStatuses)+len(pod.Status.ContainerStatuses))
	combined = append(combined, pod.Status.InitContainerStatuses...)
	combined = append(combined, pod.Status.ContainerStatuses...)
	return combined
}

func findDiagnosticContainerStatus(pod *corev1.Pod) *corev1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == diagnosticContainerName {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	if len(pod.Status.ContainerStatuses) == 1 {
		return &pod.Status.ContainerStatuses[0]
	}
	return nil
}

func podDisruptionTargetCondition(pod *corev1.Pod) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.DisruptionTarget &&
			pod.Status.Conditions[i].Status == corev1.ConditionTrue {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}

func isPodDisruptedOrNotExecuted(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Status.Phase == corev1.PodFailed && slices.Contains(podNotExecutedReasons, pod.Status.Reason) {
		return true
	}
	return podDisruptionTargetCondition(pod) != nil
}

func containerStatusRanDiagnostic(cs *corev1.ContainerStatus) (time.Time, bool) {
	if cs == nil {
		return time.Time{}, false
	}
	if cs.State.Running != nil {
		return cs.State.Running.StartedAt.Time, true
	}
	if cs.State.Terminated != nil {
		reason := strings.TrimSpace(cs.State.Terminated.Reason)
		if slices.Contains(containerStartTerminatedReasons, reason) || reason == terminatedReasonOOMKilled {
			return time.Time{}, false
		}
		if !cs.State.Terminated.StartedAt.IsZero() {
			return cs.State.Terminated.StartedAt.Time, true
		}
	}
	if cs.Started != nil && *cs.Started {
		return time.Time{}, true
	}
	return time.Time{}, false
}

// diagnosticExecutionObservedAt returns the earliest timestamp at which any
// diagnostic container in pods was observed actually running (or terminated
// after running without external eviction/preemption/OOMKilled disruption).
func diagnosticExecutionObservedAt(pods []corev1.Pod) (time.Time, bool) {
	var earliest time.Time
	found := false
	for i := range pods {
		if isPodDisruptedOrNotExecuted(&pods[i]) {
			continue
		}
		cs := findDiagnosticContainerStatus(&pods[i])
		startedAt, ran := containerStatusRanDiagnostic(cs)
		if !ran {
			continue
		}
		if !found {
			earliest = startedAt
			found = true
			continue
		}
		if earliest.IsZero() || (!startedAt.IsZero() && startedAt.Before(earliest)) {
			earliest = startedAt
		}
	}
	return earliest, found
}

// hasDiagnosticExecutionEvidence reports whether there is positive evidence
// that the diagnostic container actually started running and was not disrupted
// by infrastructure eviction, scheduler preemption, node shutdown, or cgroup OOM.
// Without positive evidence, a failed Job must be treated as Inconclusive rather
// than ConfirmedUnhealthy.
func hasDiagnosticExecutionEvidence(report *nhv1alpha1.NodeReport, pods []corev1.Pod) bool {
	if len(pods) > 0 {
		for i := range pods {
			if isPodDisruptedOrNotExecuted(&pods[i]) {
				return false
			}
			for _, cs := range allPodContainerStatuses(&pods[i]) {
				if cs.State.Terminated != nil && strings.TrimSpace(cs.State.Terminated.Reason) == terminatedReasonOOMKilled {
					return false
				}
			}
		}
	}
	if _, ran := diagnosticExecutionObservedAt(pods); ran {
		return true
	}
	if report == nil || report.Status.DiagnosticStartedAt == nil || report.Status.DiagnosticStartedAt.IsZero() {
		return false
	}
	return true
}

func formatFailureDetail(reason, message string) string {
	reason = strings.TrimSpace(reason)
	message = strings.TrimSpace(message)
	if message == "" {
		return reason
	}
	if reason == "" {
		return message
	}
	return fmt.Sprintf("%s: %s", reason, message)
}

func imagePullGraceStart(pod *corev1.Pod) time.Time {
	if cond := podScheduledCondition(pod); cond != nil &&
		cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
		return cond.LastTransitionTime.Time
	}
	return pod.CreationTimestamp.Time
}

// inspectPodNotExecuted checks one Pod for image pull, container startup, or
// admission/eviction failures. When enforceGrace is true, retryable image pull
// states wait until imagePullGrace elapses before returning a match.
func inspectPodNotExecuted(
	pod *corev1.Pod,
	imagePullGrace time.Duration,
	enforceGrace bool,
	now time.Time,
) (diagnosticNotExecutedResult, time.Duration) {
	var minRetry time.Duration
	for _, cs := range allPodContainerStatuses(pod) {
		if cs.State.Waiting != nil {
			reason := strings.TrimSpace(cs.State.Waiting.Reason)
			msg := strings.TrimSpace(cs.State.Waiting.Message)
			if slices.Contains(immediateImagePullReasons, reason) {
				return diagnosticNotExecutedResult{
					Matched:         true,
					ConditionReason: ReasonDiagnosticImagePullFailed,
					MetricReason:    metricReasonImagePullFailed,
					Detail:          formatFailureDetail(reason, msg),
				}, 0
			}
			if slices.Contains(containerStartWaitingReasons, reason) {
				return diagnosticNotExecutedResult{
					Matched:         true,
					ConditionReason: ReasonDiagnosticContainerStartFailed,
					MetricReason:    metricReasonContainerStartFailed,
					Detail:          formatFailureDetail(reason, msg),
				}, 0
			}
			if slices.Contains(graceImagePullReasons, reason) {
				if enforceGrace && imagePullGrace > 0 {
					start := imagePullGraceStart(pod)
					if !start.IsZero() {
						elapsed := now.Sub(start)
						if elapsed < imagePullGrace {
							rem := imagePullGrace - elapsed
							if minRetry == 0 || rem < minRetry {
								minRetry = rem
							}
							continue
						}
					}
				}
				return diagnosticNotExecutedResult{
					Matched:         true,
					ConditionReason: ReasonDiagnosticImagePullFailed,
					MetricReason:    metricReasonImagePullFailed,
					Detail:          formatFailureDetail(reason, msg),
				}, 0
			}
		}
		if cs.State.Terminated != nil {
			reason := strings.TrimSpace(cs.State.Terminated.Reason)
			msg := strings.TrimSpace(cs.State.Terminated.Message)
			if reason == terminatedReasonOOMKilled {
				detail := formatFailureDetail(reason, msg)
				if detail == terminatedReasonOOMKilled {
					detail = "diagnostic container OOMKilled (increase diagnostic profile memoryLimit)"
				}
				return diagnosticNotExecutedResult{
					Matched:         true,
					ConditionReason: ReasonDiagnosticOOMKilled,
					MetricReason:    metricReasonOOMKilled,
					Detail:          detail,
				}, 0
			}
			if slices.Contains(containerStartTerminatedReasons, reason) ||
				(cs.State.Terminated.StartedAt.IsZero() && cs.State.Terminated.ExitCode != 0) {
				return diagnosticNotExecutedResult{
					Matched:         true,
					ConditionReason: ReasonDiagnosticContainerStartFailed,
					MetricReason:    metricReasonContainerStartFailed,
					Detail:          formatFailureDetail(reason, msg),
				}, 0
			}
		}
	}

	if cond := podDisruptionTargetCondition(pod); cond != nil {
		detail := formatFailureDetail(cond.Reason, cond.Message)
		if detail == "" {
			detail = "diagnostic pod disrupted by scheduler preemption or eviction"
		}
		return diagnosticNotExecutedResult{
			Matched:         true,
			ConditionReason: ReasonDiagnosticNotExecuted,
			MetricReason:    metricReasonNotExecuted,
			Detail:          detail,
		}, 0
	}

	if pod.Status.Phase == corev1.PodFailed &&
		(slices.Contains(podNotExecutedReasons, pod.Status.Reason) || len(pod.Status.ContainerStatuses) == 0) {
		detail := formatFailureDetail(pod.Status.Reason, pod.Status.Message)
		if detail == "" {
			detail = "diagnostic pod failed before container execution"
		}
		return diagnosticNotExecutedResult{
			Matched:         true,
			ConditionReason: ReasonDiagnosticNotExecuted,
			MetricReason:    metricReasonNotExecuted,
			Detail:          detail,
		}, 0
	}

	return diagnosticNotExecutedResult{}, minRetry
}

// classifyActivePodNotExecuted inspects active diagnostic Pods for image pull,
// container startup, or pre-start Pod failures before Job completion.
func classifyActivePodNotExecuted(
	pods []corev1.Pod,
	imagePullGrace time.Duration,
	now time.Time,
) (diagnosticNotExecutedResult, time.Duration) {
	var minRetry time.Duration
	for i := range pods {
		res, rem := inspectPodNotExecuted(&pods[i], imagePullGrace, true, now)
		if res.Matched {
			return res, 0
		}
		if rem > 0 && (minRetry == 0 || rem < minRetry) {
			minRetry = rem
		}
	}
	return diagnosticNotExecutedResult{}, minRetry
}

// classifyPendingTimeout builds the Inconclusive classification when a
// diagnostic Job exceeded its start/queue deadline without starting execution.
func classifyPendingTimeout(pods []corev1.Pod, waited time.Duration) diagnosticNotExecutedResult {
	for i := range pods {
		if cond := podScheduledCondition(&pods[i]); cond != nil &&
			cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable {
			return diagnosticNotExecutedResult{
				Matched:         true,
				ConditionReason: ReasonDiagnosticUnschedulable,
				MetricReason:    metricReasonUnschedulable,
				Detail:          formatFailureDetail(cond.Reason, cond.Message),
			}
		}
	}
	detail := "diagnostic job remained pending before container start"
	if waited > 0 {
		detail = fmt.Sprintf("diagnostic job remained pending for %s before container start", waited.Round(time.Second))
	}
	return diagnosticNotExecutedResult{
		Matched:         true,
		ConditionReason: ReasonDiagnosticPendingTimeout,
		MetricReason:    metricReasonPendingTimeout,
		Detail:          detail,
	}
}

// classifyFailedDiagnosticJob performs fail-safe classification on a Job that
// already reached JobFailed. It returns (false, zero) only when positive
// evidence proves the diagnostic container actually started running.
func classifyFailedDiagnosticJob(
	report *nhv1alpha1.NodeReport,
	job *batchv1.Job,
	pods []corev1.Pod,
	now time.Time,
) (bool, diagnosticNotExecutedResult) {
	if hasDiagnosticExecutionEvidence(report, pods) {
		return false, diagnosticNotExecutedResult{}
	}

	for i := range pods {
		res, _ := inspectPodNotExecuted(&pods[i], 0, false, now)
		if res.Matched {
			return true, res
		}
	}

	if jobFailureReason(job) == jobReasonDeadlineExceeded {
		var waited time.Duration
		if job != nil && !job.CreationTimestamp.IsZero() {
			waited = now.Sub(job.CreationTimestamp.Time)
		}
		return true, classifyPendingTimeout(pods, waited)
	}

	for i := range pods {
		if cond := podScheduledCondition(&pods[i]); cond != nil &&
			cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable {
			return true, diagnosticNotExecutedResult{
				Matched:         true,
				ConditionReason: ReasonDiagnosticUnschedulable,
				MetricReason:    metricReasonUnschedulable,
				Detail:          formatFailureDetail(cond.Reason, cond.Message),
			}
		}
	}

	detail := "diagnostic job failed without evidence that the diagnostic container ran"
	if reason := jobFailureReason(job); reason != "" {
		detail = fmt.Sprintf("diagnostic job failed (%s) without evidence that the diagnostic container ran", reason)
	}
	return true, diagnosticNotExecutedResult{
		Matched:         true,
		ConditionReason: ReasonDiagnosticNotExecuted,
		MetricReason:    metricReasonNotExecuted,
		Detail:          detail,
	}
}

func podContainerSignalKey(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString(string(pod.Status.Phase))
	b.WriteByte('|')
	b.WriteString(pod.Status.Reason)
	if cond := podScheduledCondition(pod); cond != nil {
		b.WriteByte('|')
		b.WriteString(string(cond.Status))
		b.WriteByte(':')
		b.WriteString(cond.Reason)
	}
	for _, cs := range allPodContainerStatuses(pod) {
		b.WriteByte('|')
		b.WriteString(cs.Name)
		b.WriteByte(':')
		switch {
		case cs.State.Running != nil:
			b.WriteString("R")
		case cs.State.Waiting != nil:
			b.WriteString("W:")
			b.WriteString(cs.State.Waiting.Reason)
		case cs.State.Terminated != nil:
			b.WriteString("T:")
			b.WriteString(cs.State.Terminated.Reason)
		}
	}
	return b.String()
}
