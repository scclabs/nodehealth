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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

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
	if err := r.List(ctx, &jobs, client.InNamespace(diagNS), client.MatchingLabels{
		ManagedByLabel: ManagedByValue,
		NodeLabel:      SafeLabelValue(nodeName),
	}); err != nil {
		return nil, false, err
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if isActiveJobForNode(j, nodeName) {
			r.recordActiveNodeJob(nodeName, j.Namespace+"/"+j.Name)
			return j, false, nil
		}
	}
	// If a sibling report already ran and finished a diagnostic Job for this node
	// on or after this report's creation time, attach to that Job so an unbound
	// Pending sibling racing with settlement never launches a duplicate Job.
	if report.Spec.Action != nhv1alpha1.ActionVerify && !report.CreationTimestamp.IsZero() {
		for i := range jobs.Items {
			j := &jobs.Items[i]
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
	report.Status.Metric = metric //nolint:staticcheck // Backward-compatible v1alpha1 mirror of Metrics[last].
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
				if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
					return ctrl.Result{}, err
				}
			}
			metrics.RecordQuarantineAction("L3", "clear_taint", report.Spec.Reason, false)
			metrics.DiagnosticsTotal.WithLabelValues("cleared").Inc()
			observeDuration("cleared")
			r.notify(notify.EventPayload{
				Event:     notify.EventNodeRecovered,
				Timestamp: now.UTC(),
				Policy:    eff.PolicyName,
				Node:      node.Name,
				Layer:     "L3",
				Reason:    report.Spec.Reason,
				Report:    report.Name,
				Metric:    metric,
				Message:   evalMsg,
			})
			return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseCleared, "VerifiedCleared", evalMsg, now, false)
		}
		metrics.DiagnosticsTotal.WithLabelValues("confirmed_unhealthy").Inc()
		observeDuration("confirmed_unhealthy")
		r.notify(notify.EventPayload{
			Event:     notify.EventDiagnosticFailed,
			Timestamp: now.UTC(),
			Policy:    eff.PolicyName,
			Node:      node.Name,
			Layer:     "L3",
			Reason:    report.Spec.Reason,
			Report:    report.Name,
			Metric:    metric,
			Message:   evalMsg,
		})
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "ThresholdFailed", evalMsg, now, false)
	}

	if passed && !HasTaint(node, r.unhealthyKey()) {
		orig := node.DeepCopy()
		removed := RemoveTaint(node, r.suspectedKey())
		clearedAnn := ClearQuarantineAnnotations(node)
		RecordDiagnosticClear(node, now, eff.FlappingWindow, max(eff.MaxDiagnosticsPerWindow, 10))
		if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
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
			if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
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
		Policy:    eff.PolicyName,
		Node:      node.Name,
		Layer:     "L3",
		Reason:    report.Spec.Reason,
		Report:    report.Name,
		Metric:    metric,
		Message:   evalMsg,
	})
	return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy, "ThresholdFailed", evalMsg, now, true)
}

func ensureResourceMaps(resources *corev1.ResourceRequirements) {
	if resources.Requests == nil {
		resources.Requests = corev1.ResourceList{}
	}
	if resources.Limits == nil {
		resources.Limits = corev1.ResourceList{}
	}
}

func applyDiagnosticResourceLimits(resources *corev1.ResourceRequirements, prof DiagnosticProfileConfig) {
	if _, exists := prof.ExtraResources[corev1.ResourceCPU]; !exists && prof.CPULimit != "" && prof.CPULimit != "0" {
		if limitQty, err := resource.ParseQuantity(prof.CPULimit); err == nil && limitQty.Sign() > 0 {
			ensureResourceMaps(resources)
			resources.Limits[corev1.ResourceCPU] = limitQty
			reqMilli := min(max(limitQty.MilliValue()/4, minDiagCPUReqMilli), limitQty.MilliValue())
			resources.Requests[corev1.ResourceCPU] = *resource.NewMilliQuantity(reqMilli, resource.DecimalSI)
		}
	}
	if _, exists := prof.ExtraResources[corev1.ResourceMemory]; !exists && prof.MemoryLimit != "" && prof.MemoryLimit != "0" {
		if limitQty, err := resource.ParseQuantity(prof.MemoryLimit); err == nil && limitQty.Sign() > 0 {
			ensureResourceMaps(resources)
			resources.Limits[corev1.ResourceMemory] = limitQty
			reqBytes := min(max(limitQty.Value()/4, minDiagMemReqBytes), limitQty.Value())
			resources.Requests[corev1.ResourceMemory] = *resource.NewQuantity(reqBytes, resource.BinarySI)
		}
	}
}

// buildDiagnosticJob renders a Job pinned to the target Node via required
// NodeAffinity (rather than PodSpec.NodeName) so kube-scheduler queues the Pod
// cleanly until existing workloads finish releasing GPUs.
func (r *NodeReportReconciler) buildDiagnosticJob(report *nhv1alpha1.NodeReport, namespace, name string, prof DiagnosticProfileConfig) *batchv1.Job {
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
		ensureResourceMaps(&resources)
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
	applyDiagnosticResourceLimits(&resources, prof)

	var volumes []corev1.Volume
	var volumeMounts []corev1.VolumeMount
	tmpSize := strings.TrimSpace(prof.TmpSizeLimit)
	if tmpSize == "" {
		tmpSize = DefaultTmpSizeLimit
	}
	if tmpSize != "0" {
		if tmpQty, err := resource.ParseQuantity(tmpSize); err == nil && tmpQty.Sign() > 0 {
			volumes = append(volumes, corev1.Volume{
				Name: "tmp",
				EmptyDir: &corev1.EmptyDirVolumeSource{
					SizeLimit: &tmpQty,
				},
			})
			volumeMounts = append(volumeMounts, corev1.VolumeMount{
				Name:      "tmp",
				MountPath: "/tmp",
			})
		}
	}
	if prof.ShmSize != "" {
		if shmQty, err := resource.ParseQuantity(prof.ShmSize); err == nil && shmQty.Sign() > 0 {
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

	var envVars []corev1.EnvVar
	if len(prof.Env) > 0 {
		keys := make([]string, 0, len(prof.Env))
		for k := range prof.Env {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		envVars = make([]corev1.EnvVar, 0, len(keys))
		for _, k := range keys {
			envVars = append(envVars, corev1.EnvVar{Name: k, Value: prof.Env[k]})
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

	var runtimeClassName *string
	if rc := strings.TrimSpace(prof.RuntimeClassName); rc != "" {
		runtimeClassName = &rc
	}

	podSecurityContext := &corev1.PodSecurityContext{
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
	if prof.RunAsNonRoot {
		podSecurityContext.RunAsNonRoot = new(true)
		if prof.RunAsUser != nil && *prof.RunAsUser > 0 {
			uid := *prof.RunAsUser
			podSecurityContext.RunAsUser = &uid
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
					RuntimeClassName:             runtimeClassName,
					AutomountServiceAccountToken: new(false),
					EnableServiceLinks:           new(false),
					ShareProcessNamespace:        new(false),
					HostNetwork:                  prof.HostNetwork,
					ImagePullSecrets:             pullSecrets,
					SecurityContext:              podSecurityContext,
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
						Env:          envVars,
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
	needMetrics := len(prof.MetricRules) > 0 || prof.MinMetricValue > 0
	var parsed *nhv1alpha1.DiagnosticMetric
	var allMetrics []nhv1alpha1.DiagnosticMetric
	if r.LogReader != nil {
		var pods corev1.PodList
		if err := r.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{
			ManagedByLabel: ManagedByValue,
			"job-name":     jobName,
		}); err != nil {
			if needMetrics {
				return false, nil, nil, "", err
			}
		} else if len(pods.Items) > 0 {
			podName := selectDiagnosticPod(pods.Items)
			raw, logErr := r.LogReader(ctx, namespace, podName, diagnosticContainerName)
			if logErr != nil {
				if needMetrics && !apierrors.IsNotFound(logErr) {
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
	if len(prof.MetricRules) > 0 {
		passed, msg := evaluateMetricRules(allMetrics, prof.MetricRules, clearDesc)
		return passed, parsed, allMetrics, msg, nil
	}
	if prof.MinMetricValue <= 0 {
		return true, parsed, allMetrics, fmt.Sprintf("Diagnostic job passed; %s", clearDesc), nil
	}
	opSymbol := MetricOperatorSymbol(prof.MetricOperator)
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
