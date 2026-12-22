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
	"sigs.k8s.io/controller-runtime/pkg/log"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	diagCacheSyncGrace   = 15 * time.Second
	diagCacheSyncRequeue = 2 * time.Second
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
	unlock := r.lockNodeDiag(node.Name)
	job, waitingCacheSync, err := r.findOrAttachDiagnosticJob(ctx, report, node.Name, diagNS)
	if err == nil && job == nil && !waitingCacheSync {
		job, err = r.createDiagnosticJob(ctx, report, diagNS, prof)
	}
	unlock()
	if err != nil {
		return ctrl.Result{}, err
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
		report.Status.Message = fmt.Sprintf("Diagnostic job %s/%s running on node %s", diagNS, jobName, node.Name)
		r.setReadyCondition(report, metav1.ConditionFalse, "Diagnosing", report.Status.Message)
		r.event(report, corev1.EventTypeNormal, "DiagnosticStarted", report.Status.Message)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return ctrl.Result{}, err
		}
		requeue := diagPollRequeue
		if report.Spec.Action == nhv1alpha1.ActionPatrol && prof.PendingTimeoutSeconds > 0 {
			requeue = min(requeue, time.Duration(prof.PendingTimeoutSeconds)*time.Second)
		}
		return ctrl.Result{RequeueAfter: requeue}, nil
	}

	jobRef := job.Namespace + "/" + job.Name
	report.Status.DiagnosticJob = jobRef
	succeeded, failed := jobOutcome(job)
	if !succeeded && !failed {
		requeue := diagPollRequeue
		if report.Spec.Action == nhv1alpha1.ActionPatrol && prof.PendingTimeoutSeconds > 0 {
			yielded, rem, yieldErr := r.reconcilePatrolPendingTimeout(ctx, report, beforeStatus, node, job, prof.PendingTimeoutSeconds, now)
			if yielded || yieldErr != nil {
				return ctrl.Result{}, yieldErr
			}
			if rem > 0 {
				requeue = min(requeue, rem)
			}
		}
		report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
		report.Status.Message = fmt.Sprintf("Waiting for diagnostic job %s/%s", job.Namespace, job.Name)
		r.setReadyCondition(report, metav1.ConditionFalse, "Diagnosing", report.Status.Message)
		if err := r.updateStatusIfChanged(ctx, beforeStatus, report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeue}, nil
	}

	r.clearActiveNodeJob(node.Name, jobRef)

	if failed {
		if report.Spec.Action == nhv1alpha1.ActionPatrol {
			msg := fmt.Sprintf("Patrol diagnostic job %s/%s failed; node permanently quarantined", job.Namespace, job.Name)
			return r.escalatePatrolFailure(ctx, report, beforeStatus, node, eff, "DiagnosticFailed", msg, nil, job, now)
		}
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
			Policy:    eff.PolicyName,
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

// reconcilePatrolPendingTimeout yields a Patrol diagnostic Job when it has
// remained Pending beyond pendingTimeoutSeconds so formal workloads are never
// obstructed. Returns yielded=true if the report was finished as Cleared(NodeBusy),
// otherwise returns the remaining time until the pending deadline.
func (r *NodeReportReconciler) reconcilePatrolPendingTimeout(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	job *batchv1.Job,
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
	pending, err := r.isDiagnosticJobPending(ctx, job)
	if err != nil {
		return false, 0, err
	}
	if !pending {
		return false, 0, nil
	}
	jobRef := job.Namespace + "/" + job.Name
	prop := metav1.DeletePropagationBackground
	if err := r.Delete(ctx, job, &client.DeleteOptions{PropagationPolicy: &prop}); err != nil && !apierrors.IsNotFound(err) {
		return false, 0, err
	}
	r.clearActiveNodeJob(node.Name, jobRef)
	metrics.DiagnosticsTotal.WithLabelValues("patrol_busy").Inc()
	log.FromContext(ctx).Info("Patrol diagnostic Job yielded because Node is busy",
		"node", node.Name, "report", report.Name, "job", jobRef, "pendingTimeoutSeconds", pendingTimeoutSeconds)
	msg := fmt.Sprintf("Patrol diagnostic job %s remained pending for %s; node is busy, yielding", jobRef, pendingTimeout)
	return true, 0, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "NodeBusy", msg, now, false)
}

func (r *NodeReportReconciler) isDiagnosticJobPending(ctx context.Context, job *batchv1.Job) (bool, error) {
	pods, err := r.listDiagnosticPodsForJob(ctx, job.Namespace, job.Name)
	if err != nil {
		return false, err
	}
	for i := range pods {
		switch pods[i].Status.Phase {
		case corev1.PodRunning, corev1.PodSucceeded, corev1.PodFailed:
			return false, nil
		}
	}
	return job.Status.Active == 0 || len(pods) > 0 || (job.Status.Succeeded == 0 && job.Status.Failed == 0), nil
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
	if jobTargetsNode(&existing, report.Spec.NodeName) && (!succeeded && !failed) && !uidMismatch {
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

func isActiveJobForNode(job *batchv1.Job, nodeName string) bool {
	if job == nil || !job.DeletionTimestamp.IsZero() || !jobTargetsNode(job, nodeName) {
		return false
	}
	succeeded, failed := jobOutcome(job)
	return !succeeded && !failed
}

func (r *NodeReportReconciler) findActiveNodeJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	nodeName string,
) (*batchv1.Job, bool, error) {
	v, ok := r.activeNodeJobs.Load(nodeName)
	if !ok {
		return nil, false, nil
	}
	entry, ok := v.(activeJobEntry)
	if !ok {
		return nil, false, nil
	}
	ns, name, cutOK := strings.Cut(entry.ref, "/")
	if !cutOK {
		return nil, false, nil
	}
	key := types.NamespacedName{Namespace: ns, Name: name}

	var cached batchv1.Job
	err := r.Get(ctx, key, &cached)
	if err == nil {
		if isActiveJobForNode(&cached, nodeName) {
			return &cached, false, nil
		}
		r.clearActiveNodeJob(nodeName, entry.ref)
		return nil, false, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, false, err
	}

	// Cache returned NotFound: verify against API server directly if available,
	// or honor the cache-sync grace window so we never create a duplicate Job.
	if r.APIReader != nil {
		var direct batchv1.Job
		directErr := r.APIReader.Get(ctx, key, &direct)
		if directErr == nil {
			if isActiveJobForNode(&direct, nodeName) {
				return &direct, false, nil
			}
			r.clearActiveNodeJob(nodeName, entry.ref)
			return nil, false, nil
		}
		if apierrors.IsNotFound(directErr) {
			r.clearActiveNodeJob(nodeName, entry.ref)
			return nil, false, nil
		}
		return nil, false, directErr
	}

	if r.now().Sub(entry.createdAt) < diagCacheSyncGrace {
		report.Status.DiagnosticJob = entry.ref
		return nil, true, nil
	}
	r.clearActiveNodeJob(nodeName, entry.ref)
	return nil, false, nil
}

// findOrAttachDiagnosticJob returns the report's bound Job, or reuses an already
// active diagnostic Job running on the same node to prevent duplicate GPU contention.
// When waitingCacheSync is true, an in-flight Job was recently created and has not yet
// appeared in the informer cache; the caller must requeue without creating a second Job.
func (r *NodeReportReconciler) findOrAttachDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	nodeName, diagNS string,
) (*batchv1.Job, bool, error) {
	if report.Status.DiagnosticJob != "" {
		if ns, name, ok := strings.Cut(report.Status.DiagnosticJob, "/"); ok {
			var bound batchv1.Job
			err := r.getJobDirectFallback(ctx, types.NamespacedName{Namespace: ns, Name: name}, &bound)
			if err == nil {
				if jobTargetsNode(&bound, nodeName) {
					return &bound, false, nil
				}
				// Mismatched node binding (e.g. tampering attempt): detach and re-evaluate.
				report.Status.DiagnosticJob = ""
			} else if !apierrors.IsNotFound(err) {
				return nil, false, err
			}
		}
	}

	if job, waiting, err := r.findActiveNodeJob(ctx, report, nodeName); job != nil || waiting || err != nil {
		return job, waiting, err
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
		return nil, false, err
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if isActiveJobForNode(j, nodeName) {
			r.recordActiveNodeJob(nodeName, j.Namespace+"/"+j.Name)
			return j, false, nil
		}
	}
	// If a sibling fault report already ran and finished a diagnostic Job for this node
	// on or after this report's creation time, attach to that Job so an unbound
	// Pending sibling racing with settlement never launches a duplicate Job.
	// Never attach a fault report to a finished Patrol or Verify Job (which may have
	// run a lighter profile or share the same 1s CreationTimestamp).
	if !isNonFaultAction(report.Spec.Action) && !report.CreationTimestamp.IsZero() {
		for i := range jobs.Items {
			j := &jobs.Items[i]
			if isNonFaultAction(nhv1alpha1.NodeReportAction(j.Annotations[ReportActionAnnotation])) {
				continue
			}
			if j.DeletionTimestamp.IsZero() && jobTargetsNode(j, nodeName) &&
				!j.CreationTimestamp.IsZero() && !j.CreationTimestamp.Time.Before(report.CreationTimestamp.Time) {
				return j, false, nil
			}
		}
	}
	return nil, false, nil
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
