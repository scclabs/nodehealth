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
	"maps"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	// GoldenPeerNodeAnnotation records the borrowed standby peer Node name on a
	// peer responder Job or NodeReport.
	GoldenPeerNodeAnnotation = DefaultAnnotationPrefix + "golden-peer-node"

	// GoldenPeerTargetNodeAnnotation records the target Node being diagnosed by a
	// Golden Peer responder Job so watch events route back to the owning target NodeReport.
	GoldenPeerTargetNodeAnnotation = DefaultAnnotationPrefix + "golden-peer-target-node"

	// GoldenPeerRoleLabel marks Golden Peer responder Jobs so they are never
	// confused with primary target diagnostic Jobs on the same Node.
	GoldenPeerRoleLabel = DefaultAnnotationPrefix + "diagnostic-role"

	goldenPeerRoleResponder      = "golden-peer-responder"
	goldenPeerWaitRequeue        = 3 * time.Second
	ReasonNoGoldenPeerAvailable  = "NoGoldenPeerAvailable"
	metricReasonNoGoldenPeer     = "no_golden_peer"
	defaultGoldenPeerLeaseBuffer = 2 * time.Minute
)

// GoldenPeerLeaseManager borrows a healthy idle standby Node for a bounded
// duration to serve as a real cross-node RDMA/fabric Golden Peer responder.
type GoldenPeerLeaseManager interface {
	TryAcquireGoldenPeer(targetNode *corev1.Node, reportName string, ttl time.Duration, now time.Time) (string, bool)
	ReleaseGoldenPeer(peerNodeName, reportName string)
}

// GoldenPeerJobName returns a deterministic <=63 char DNS-1123 Job name for
// the Golden Peer responder associated with reportName.
func GoldenPeerJobName(reportName string) string {
	return truncateWithHash("diag-peer-"+reportName, "peer/"+reportName, "diag-peer", true)
}

func isGoldenPeerResponderJob(job *batchv1.Job) bool {
	return job != nil && job.Labels[GoldenPeerRoleLabel] == goldenPeerRoleResponder
}

func (r *NodeReportReconciler) buildGoldenPeerResponderJob(
	report *nhv1alpha1.NodeReport,
	namespace, jobName, peerNode string,
	prof DiagnosticProfileConfig,
) *batchv1.Job {
	peerProf := prof
	peerProf.Command = []string{"/opt/diag/bin/diag-runner.sh"}
	peerProf.Args = []string{"--suite", "rdma-responder"}
	peerProf.Env = maps.Clone(prof.Env)
	if peerProf.Env == nil {
		peerProf.Env = make(map[string]string, 2)
	}
	port := prof.PeerPort
	if port <= 0 {
		port = DefaultGoldenPeerPort
	}
	peerProf.Env["RDMA_PORT_BASE"] = strconv.Itoa(int(port))
	peerProf.Env["DIAG_GOLDEN_PEER_TARGET"] = report.Spec.NodeName

	job := r.buildDiagnosticJob(report, namespace, jobName, peerProf)
	job.Labels[GoldenPeerRoleLabel] = goldenPeerRoleResponder
	job.Labels[NodeLabel] = SafeLabelValue(peerNode)
	job.Annotations[NodeNameAnnotation] = peerNode
	job.Annotations[GoldenPeerNodeAnnotation] = peerNode
	job.Annotations[GoldenPeerTargetNodeAnnotation] = report.Spec.NodeName
	job.Spec.Template.Labels[GoldenPeerRoleLabel] = goldenPeerRoleResponder
	job.Spec.Template.Labels[NodeLabel] = SafeLabelValue(peerNode)
	job.Spec.Template.Annotations[NodeNameAnnotation] = peerNode
	job.Spec.Template.Annotations[GoldenPeerNodeAnnotation] = peerNode
	job.Spec.Template.Annotations[GoldenPeerTargetNodeAnnotation] = report.Spec.NodeName
	job.Spec.Template.Spec.Affinity = &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      HostnameLabel,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{peerNode},
					}},
				}},
			},
		},
	}
	return job
}

// prepareGoldenPeerProfile ensures a Golden Peer responder Job is running and
// has an assigned PodIP before launching the target node's diagnostic Job.
// Returns:
//   - effectiveProfile: profile with RDMA_TEST_MODE=responder & RDMA_RESPONDER_HOST injected (or fallback local profile)
//   - waiting: true when the peer responder is still starting and caller should requeue
//   - failInconclusive: non-nil when PeerFallbackMode==Inconclusive and no peer is available
func (r *NodeReportReconciler) prepareGoldenPeerProfile(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	targetNode *corev1.Node,
	diagNS string,
	prof DiagnosticProfileConfig,
	now time.Time,
) (DiagnosticProfileConfig, bool, *diagnosticNotExecutedResult, error) {
	if prof.PeerMode != DiagnosticPeerModeGoldenPeer {
		return prof, false, nil, nil
	}

	peerJobName := GoldenPeerJobName(report.Name)
	peerOwnerReport := report.Name
	fromActiveMap := false
	if v, ok := r.activePeerJobs.Load(targetNode.Name); ok {
		if entry, ok := v.(activePeerJobEntry); ok && entry.jobName != "" {
			peerJobName = entry.jobName
			peerOwnerReport = entry.reportName
			fromActiveMap = true
		}
	}

	var peerJob batchv1.Job
	err := r.getJobDirectFallback(ctx, types.NamespacedName{Namespace: diagNS, Name: peerJobName}, &peerJob)
	switch {
	case err == nil:
		peerNode := peerJob.Annotations[GoldenPeerNodeAnnotation]
		succeeded, failed := jobOutcome(&peerJob)
		if succeeded || failed {
			r.clearActivePeerJob(targetNode.Name, peerJobName)
			_ = r.deleteGoldenPeerJob(ctx, diagNS, peerJobName, peerNode, peerOwnerReport)
			return r.goldenPeerFallback(ctx, report, targetNode, prof,
				fmt.Sprintf("golden peer responder job %s/%s terminated prematurely on node %s", diagNS, peerJobName, peerNode))
		}
		if !fromActiveMap {
			r.activePeerJobs.Store(targetNode.Name, activePeerJobEntry{
				jobName:    peerJobName,
				peerNode:   peerNode,
				reportName: peerOwnerReport,
			})
		}
		pods, podErr := r.listDiagnosticPodsForJob(ctx, diagNS, peerJobName)
		if podErr != nil {
			return prof, false, nil, podErr
		}
		for i := range pods {
			p := &pods[i]
			if p.Status.Phase == corev1.PodRunning && strings.TrimSpace(p.Status.PodIP) != "" {
				return withGoldenPeerEnv(prof, peerNode, strings.TrimSpace(p.Status.PodIP)), false, nil, nil
			}
		}
		// Bound how long we wait for the peer responder Pod to start.
		startTimeout := prof.StartTimeoutSeconds
		if startTimeout <= 0 {
			startTimeout = 180
		}
		if !peerJob.CreationTimestamp.IsZero() && now.Sub(peerJob.CreationTimestamp.Time) >= time.Duration(startTimeout)*time.Second {
			r.clearActivePeerJob(targetNode.Name, peerJobName)
			_ = r.deleteGoldenPeerJob(ctx, diagNS, peerJobName, peerNode, peerOwnerReport)
			return r.goldenPeerFallback(ctx, report, targetNode, prof,
				fmt.Sprintf("golden peer responder job %s/%s did not become ready within %ds", diagNS, peerJobName, startTimeout))
		}
		return prof, true, nil, nil

	case apierrors.IsNotFound(err):
		if fromActiveMap {
			r.clearActivePeerJob(targetNode.Name, peerJobName)
			peerJobName = GoldenPeerJobName(report.Name)
		}

	default:
		return prof, false, nil, err
	}

	// No peer Job exists yet: acquire a healthy idle standby node.
	if r.GoldenPeerPool == nil {
		return r.goldenPeerFallback(ctx, report, targetNode, prof, "standby failover pool not enabled for GoldenPeer mode")
	}
	leaseTTL := time.Duration(resolveDiagnosticJobDeadline(report.Spec.Action, prof))*time.Second + defaultGoldenPeerLeaseBuffer
	peerNode, ok := r.GoldenPeerPool.TryAcquireGoldenPeer(targetNode, report.Name, leaseTTL, now)
	if !ok || peerNode == "" {
		return r.goldenPeerFallback(ctx, report, targetNode, prof, "no healthy idle standby node available as Golden Peer")
	}

	desired := r.buildGoldenPeerResponderJob(report, diagNS, peerJobName, peerNode, prof)
	if createErr := r.Create(ctx, desired); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
		r.GoldenPeerPool.ReleaseGoldenPeer(peerNode, report.Name)
		return prof, false, nil, createErr
	}
	r.activePeerJobs.Store(targetNode.Name, activePeerJobEntry{
		jobName:    peerJobName,
		peerNode:   peerNode,
		reportName: report.Name,
	})
	log.FromContext(ctx).Info("Launched Golden Peer responder Job on standby Node",
		"node", targetNode.Name, "peerNode", peerNode, "report", report.Name, "peerJob", diagNS+"/"+peerJobName)
	return prof, true, nil, nil
}

func (r *NodeReportReconciler) goldenPeerFallback(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	targetNode *corev1.Node,
	prof DiagnosticProfileConfig,
	detail string,
) (DiagnosticProfileConfig, bool, *diagnosticNotExecutedResult, error) {
	if prof.PeerFallbackMode == PeerFallbackModeInconclusive {
		return prof, false, &diagnosticNotExecutedResult{
			Matched:         true,
			ConditionReason: ReasonNoGoldenPeerAvailable,
			MetricReason:    metricReasonNoGoldenPeer,
			Detail:          detail,
		}, nil
	}
	log.FromContext(ctx).Info("Falling back to local single-node diagnostic because Golden Peer is unavailable",
		"node", targetNode.Name, "report", report.Name, "detail", detail)
	return prof, false, nil, nil
}

func withGoldenPeerEnv(prof DiagnosticProfileConfig, peerNode, peerPodIP string) DiagnosticProfileConfig {
	cloned := prof
	cloned.Env = maps.Clone(prof.Env)
	if cloned.Env == nil {
		cloned.Env = make(map[string]string, 4)
	}
	port := prof.PeerPort
	if port <= 0 {
		port = DefaultGoldenPeerPort
	}
	cloned.Env["RDMA_TEST_MODE"] = "responder"
	cloned.Env["RDMA_RESPONDER_HOST"] = peerPodIP
	cloned.Env["RDMA_PORT_BASE"] = strconv.Itoa(int(port))
	cloned.Env["DIAG_GOLDEN_PEER_NODE"] = peerNode
	return cloned
}

func (r *NodeReportReconciler) clearActivePeerJob(nodeName, jobName string) {
	if nodeName == "" {
		return
	}
	if v, ok := r.activePeerJobs.Load(nodeName); ok {
		if entry, ok := v.(activePeerJobEntry); ok && (jobName == "" || entry.jobName == jobName) {
			r.activePeerJobs.CompareAndDelete(nodeName, v)
		}
	}
}

func (r *NodeReportReconciler) cleanupGoldenPeerJob(ctx context.Context, report *nhv1alpha1.NodeReport) {
	if report == nil || report.Name == "" {
		return
	}
	diagNS := r.diagnosticNamespace()
	if v, ok := r.activePeerJobs.Load(report.Spec.NodeName); ok {
		if entry, ok := v.(activePeerJobEntry); ok && entry.jobName != "" {
			r.clearActivePeerJob(report.Spec.NodeName, entry.jobName)
			_ = r.deleteGoldenPeerJob(ctx, diagNS, entry.jobName, entry.peerNode, entry.reportName)
			return
		}
	}
	// Fast path: skip any API/cache lookup when GoldenPeer pooling is not enabled
	// or when this report never entered Diagnosing/bound a diagnostic Job.
	if r.GoldenPeerPool == nil ||
		(report.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing &&
			report.Status.Phase != nhv1alpha1.ReportPhaseBlockedByBudget &&
			report.Status.DiagnosticJob == "") {
		return
	}
	peerJobName := GoldenPeerJobName(report.Name)
	var peerJob batchv1.Job
	// Query informer cache only on cold fallback (never fire uncached APIReader
	// GETs on every terminal report when GoldenPeer was not used).
	if err := r.Get(ctx, types.NamespacedName{Namespace: diagNS, Name: peerJobName}, &peerJob); err != nil {
		return
	}
	if !isGoldenPeerResponderJob(&peerJob) {
		return
	}
	peerNode := peerJob.Annotations[GoldenPeerNodeAnnotation]
	_ = r.deleteGoldenPeerJob(ctx, diagNS, peerJobName, peerNode, report.Name)
}

func (r *NodeReportReconciler) deleteGoldenPeerJob(
	ctx context.Context,
	diagNS, peerJobName, peerNode, reportName string,
) error {
	if r.GoldenPeerPool != nil && peerNode != "" {
		r.GoldenPeerPool.ReleaseGoldenPeer(peerNode, reportName)
	}
	prop := metav1.DeletePropagationBackground
	job := &batchv1.Job{}
	job.Name = peerJobName
	job.Namespace = diagNS
	if err := r.Delete(ctx, job, &client.DeleteOptions{PropagationPolicy: &prop}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}
