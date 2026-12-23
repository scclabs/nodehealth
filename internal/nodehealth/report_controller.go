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
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	// NodeNameIndexField indexes NodeReport objects by spec.nodeName.
	NodeNameIndexField = "spec.nodeName"

	// JobNodeLabelIndexField indexes diagnostic batch/v1 Jobs by NodeLabel in O(1).
	JobNodeLabelIndexField = "metadata.labels." + NodeLabel

	// PodJobNameIndexField indexes diagnostic Pods by their job-name label in O(1).
	PodJobNameIndexField = "metadata.labels." + podJobNameLabel

	podJobNameLabel = "job-name"

	// HostnameLabel pins diagnostic Jobs to the target Node via NodeAffinity.
	HostnameLabel = "kubernetes.io/hostname"

	// NodeNameAnnotation records the untruncated target node name on diagnostic Jobs.
	NodeNameAnnotation = "nodehealth.scclabs.dev/node-name"

	// ReportUIDAnnotation records the owning NodeReport UID on diagnostic Jobs.
	ReportUIDAnnotation = "nodehealth.scclabs.dev/report-uid"

	// ReportActionAnnotation records the owning NodeReport action (Report/Verify/Patrol)
	// on diagnostic Jobs so fault reports never attach to completed Patrol/Verify Jobs.
	ReportActionAnnotation = "nodehealth.scclabs.dev/report-action"

	// DiagnosticProfileAnnotation records the diagnostic profile name that created a Job
	// so sibling reports with mismatched profiles never cross-attach or mis-evaluate metrics.
	DiagnosticProfileAnnotation = "nodehealth.scclabs.dev/diagnostic-profile"

	diagnosticContainerName = "diagnostic"
	defaultDiagNamespace    = "nodehealth-system"
	defaultDiagTimeoutSec   = int64(300)
	defaultAggregationWin   = 30 * time.Minute
	defaultMinDistinctTasks = 2
	budgetRetryRequeue      = time.Minute
	diagPollRequeue         = 30 * time.Second
	conditionTypeReady      = "Ready"
	reasonInCooldown        = "InCooldown"
)

// +kubebuilder:rbac:groups=nodehealth.scclabs.dev,resources=nodereports,verbs=get;list;watch;create;update;patch;delete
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

// ExtractJobNodeLabel extracts NodeLabel from a controller-managed diagnostic Job for O(1) indexing.
func ExtractJobNodeLabel(rawObj client.Object) []string {
	job, ok := rawObj.(*batchv1.Job)
	if !ok || job.Labels[ManagedByLabel] != ManagedByValue {
		return nil
	}
	if val := job.Labels[NodeLabel]; val != "" {
		return []string{val}
	}
	return nil
}

// ExtractPodJobName extracts the job-name label from a controller-managed diagnostic Pod for O(1) indexing.
func ExtractPodJobName(rawObj client.Object) []string {
	pod, ok := rawObj.(*corev1.Pod)
	if !ok || pod.Labels[ManagedByLabel] != ManagedByValue {
		return nil
	}
	if val := pod.Labels[podJobNameLabel]; val != "" {
		return []string{val}
	}
	return nil
}

// NodeReportReconciler (Layer 2 + Layer 3 / L2/L3) aggregates suspected node
// reports, enforces the blast-radius budget, runs a single NodeAffinity-pinned
// diagnostic Job per node, and either clears the node or escalates to
// permanent quarantine.
type NodeReportReconciler struct {
	client.Client
	// APIReader optionally reads directly from the API server (bypassing the
	// informer cache) to eliminate cache-lag races when checking in-flight Jobs.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Recorder  recorder.EventRecorder
	LogReader PodLogReader

	// Policies resolves per-pool NodeHealthPolicy overrides and CLI defaults.
	Policies *PolicyStore

	// Shard restricts reconciliation to reports targeting nodes owned by this shard.
	Shard ShardConfig

	// Global taint keys and cluster-level runtime settings.
	UnhealthyTaintKey    string
	SuspectedTaintKey    string
	StandbyTaintKey      string
	AllowControlPlane    bool
	DiagnosticNamespace  string
	ExtraTolerationKeys  []string
	StableOwnerLabelKeys []string

	// EnableFailover enables writing failover-victim annotations onto escalated
	// Nodes (also implicitly enabled when VictimTracker is non-nil).
	EnableFailover bool

	// VictimTracker optionally snapshots the affected primary workload failover ID
	// onto fault NodeReports and escalated Nodes.
	VictimTracker *NodeVictimTracker

	// StandbyRefill optionally checks whether a Verify-cleared Node should atomically
	// return to the standby pool when its topology bucket is below target.
	StandbyRefill StandbyRefillChecker

	// DomainTracker optionally suppresses correlated topology-domain L2 fault bursts.
	DomainTracker *DomainCorrelationTracker

	// GoldenPeerPool optionally leases a healthy idle standby Node as a temporary
	// peer responder when DiagnosticProfile.PeerMode == GoldenPeer.
	GoldenPeerPool GoldenPeerLeaseManager

	// ReportTTL controls garbage collection of terminal NodeReports (0 = disabled).
	ReportTTL time.Duration

	// DryRun globally enforces shadow mode without mutating Nodes or creating Jobs
	// (cannot be overridden to false by individual NodeHealthPolicies).
	DryRun bool

	// Notifier optionally dispatches asynchronous webhook notifications.
	Notifier notify.Notifier

	// MaxConcurrentReconciles controls worker concurrency (defaults to 4 when <= 0).
	MaxConcurrentReconciles int

	// UseNodeIndex enables O(1) indexed NodeReport lookups by spec.nodeName.
	// Enabled automatically by SetupWithManager.
	UseNodeIndex bool

	// UseJobIndex enables O(1) indexed diagnostic Job lookups by NodeLabel.
	// Enabled automatically by SetupWithManager.
	UseJobIndex bool

	// UsePodIndex enables O(1) indexed diagnostic Pod lookups by job-name.
	// Enabled automatically by SetupWithManager.
	UsePodIndex bool

	// Now is overridable for tests.
	Now func() time.Time

	// nodeDiagShards serializes per-node diagnostic Job lookup and creation
	// across concurrent workers with fixed O(1) memory (zero leak).
	nodeDiagShards [256]sync.Mutex

	// activeNodeJobs tracks the in-flight diagnostic Job (activeJobEntry) per
	// node so concurrent reconcilers immediately reuse it even before informer sync.
	activeNodeJobs sync.Map

	// activePeerJobs tracks the in-flight Golden Peer responder Job per target
	// node so concurrent sibling reports share a single standby peer lease.
	activePeerJobs sync.Map
}

type activePeerJobEntry struct {
	jobName    string
	peerNode   string
	reportName string
}

// Reconcile drives one NodeReport through aggregation, quarantine, diagnostic Job, and verdict.
func (r *NodeReportReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Policies == nil {
		return ctrl.Result{}, fmt.Errorf("NodeReportReconciler Policies store must not be nil")
	}
	var report nhv1alpha1.NodeReport
	if err := r.Get(ctx, req.NamespacedName, &report); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !r.Shard.OwnsNode(report.Spec.NodeName) {
		return ctrl.Result{}, nil
	}

	if !report.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.handleDeletion(ctx, &report)
	}

	if report.Status.Phase.IsTerminal() {
		return r.reconcileTerminal(ctx, &report)
	}

	beforeStatus := report.Status.DeepCopy()
	now := r.now()
	report.Status.ObservedGeneration = report.Generation

	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: report.Spec.NodeName}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			if cleanupErr := r.cleanupAbortingActiveReport(ctx, &report, nil, false); cleanupErr != nil {
				return ctrl.Result{}, cleanupErr
			}
			r.clearActiveNodeJob(report.Spec.NodeName, "")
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

	action := report.Spec.Action
	if action == "" {
		action = nhv1alpha1.ActionReport
	}

	if action != nhv1alpha1.ActionVerify && IsExemptNode(&node) {
		if err := r.cleanupAbortingActiveReport(ctx, &report, &node, !isNonFaultAction(action)); err != nil {
			return ctrl.Result{}, err
		}
		msg := fmt.Sprintf("Node %s is exempt from automatic quarantine (%s=true)", node.Name, ExemptAnnotation)
		r.event(&report, corev1.EventTypeNormal, "NodeExempted", msg)
		return ctrl.Result{}, r.finishReport(ctx, &report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
			"NodeExempted", msg, now, false)
	}

	eff, inPool := r.Policies.ResolveForNode(&node)
	if !inPool {
		if err := r.cleanupAbortingActiveReport(ctx, &report, &node, !isNonFaultAction(action)); err != nil {
			return ctrl.Result{}, err
		}
		msg := fmt.Sprintf("Node %s does not match configured pool selector; report ignored", node.Name)
		return ctrl.Result{}, r.finishReport(ctx, &report, beforeStatus, nhv1alpha1.ReportPhaseCleared,
			"OutOfPool", msg, now, false)
	}

	prof := eff.SelectDiagnosticProfile(report.Spec.Reason)

	if action == nhv1alpha1.ActionVerify {
		return r.reconcileVerify(ctx, &report, beforeStatus, &node, eff, prof, now)
	}
	if action == nhv1alpha1.ActionPatrol {
		return r.reconcilePatrol(ctx, &report, beforeStatus, &node, eff, prof, now)
	}

	if err := r.ensureReportVictimSnapshot(ctx, &report, &node, now); err != nil {
		return ctrl.Result{}, err
	}

	return r.reconcileFaultReport(ctx, &report, beforeStatus, &node, eff, prof, now)
}

func (r *NodeReportReconciler) reconcileFaultReport(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	beforeStatus *nhv1alpha1.NodeReportStatus,
	node *corev1.Node,
	eff ResolvedPolicy,
	prof DiagnosticProfileConfig,
	now time.Time,
) (ctrl.Result, error) {
	// If the node already holds a permanent unhealthy taint, settle immediately
	// rather than running a diagnostic Job and falsely reporting Cleared.
	if HasTaint(node, r.unhealthyKey()) {
		if err := r.cleanupAbortingActiveReport(ctx, report, node, true); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseConfirmedUnhealthy,
			"AlreadyUnhealthy", fmt.Sprintf("Node %s already holds permanent taint %s", node.Name, r.unhealthyKey()), now, true)
	}

	severity := report.Spec.Severity
	if severity == "" {
		severity = nhv1alpha1.SeveritySuspected
	}

	// If a previous diagnostic on this suspected node could not execute and
	// flagged manual intervention, keep the node suspected without launching
	// repeated failing Jobs unless an operator explicitly escalates with
	// Confirmed + SkipDiagnostic. If this report was already Diagnosing (e.g.
	// retrying after a status conflict right after writing the annotation),
	// preserve the recorded failure reason and settle sibling reports.
	if HasTaint(node, r.suspectedKey()) && NeedsManualIntervention(node) &&
		(severity != nhv1alpha1.SeverityConfirmed || !report.Spec.SkipDiagnostic) {
		reason := ManualInterventionReason(node)
		condReason := ReasonManualInterventionRequired
		settleSiblings := false
		msg := fmt.Sprintf(
			"Node %s remains suspected awaiting manual intervention (%s); clear %s or remove %s taint to resume diagnostics",
			node.Name, reason, ManualInterventionAnnotation, r.suspectedKey())
		if report.Status.Phase == nhv1alpha1.ReportPhaseDiagnosing {
			condReason = reason
			settleSiblings = true
			if delErr := r.deleteOwnedDiagnosticJob(ctx, report); delErr != nil {
				return ctrl.Result{}, delErr
			}
		}
		return ctrl.Result{}, r.finishReport(ctx, report, beforeStatus, nhv1alpha1.ReportPhaseInconclusive,
			condReason, msg, now, settleSiblings)
	}

	// Step 1: Multi-task aggregation, window expiry, cooldown, and flapping checks for Suspected reports.
	// Skip preflight once this report already entered Diagnosing or bound a diagnostic Job
	// (including L3 budget-blocked retries whose Job has already finished).
	if severity == nhv1alpha1.SeveritySuspected &&
		report.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing &&
		report.Status.DiagnosticJob == "" {
		done, res, err := r.reconcileSuspectedPreflight(ctx, report, beforeStatus, node, eff, now)
		if done || err != nil {
			return res, err
		}
	}

	// Step 2: Refuse to permanently quarantine a Suspected node when no
	// diagnostic image is configured (preserve in-flight diagnostic Jobs if a
	// policy edit cleared the image mid-diagnosis).
	if severity == nhv1alpha1.SeveritySuspected && prof.Image == "" && report.Status.DiagnosticJob == "" {
		report.Status.Phase = nhv1alpha1.ReportPhasePending
		report.Status.Message = "Diagnostic image not configured; suspected node not quarantined"
		r.setReadyCondition(report, metav1.ConditionFalse, "DiagnosticImageNotConfigured", report.Status.Message)
		r.event(report, corev1.EventTypeWarning, "DiagnosticImageNotConfigured", report.Status.Message)
		return ctrl.Result{}, r.updateStatusIfChanged(ctx, beforeStatus, report)
	}

	// Step 3: Enforce blast-radius circuit breaker (including optional suspected
	// sub-cap for Suspected reports) and dry-run before adding any new quarantine taint.
	// If this report is already bound to a finished diagnostic Job (e.g. retrying
	// after a budget block or status conflict), evaluate under the high-priority
	// unhealthy tier so L3 escalation is not starved by the suspected sub-cap.
	finishedBoundJob, err := r.hasBoundFinishedDiagnosticJob(ctx, report, node.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	tier := QuarantineTierSuspected
	if severity == nhv1alpha1.SeverityConfirmed || finishedBoundJob {
		tier = QuarantineTierUnhealthy
	}
	done, res, err := r.checkBudgetAndDryRun(ctx, report, beforeStatus, node, eff, tier, now)
	if done || err != nil {
		return res, err
	}

	// Step 4: Confirmed + (SkipDiagnostic or no DiagnosticImage) -> immediate permanent quarantine.
	if severity == nhv1alpha1.SeverityConfirmed && (report.Spec.SkipDiagnostic || prof.Image == "") {
		return r.reconcileConfirmedImmediate(ctx, report, beforeStatus, node, eff, now)
	}

	// Step 5: Attach finalizer before tainting so deleting the report mid-diagnosis
	// cleans up the temporary suspected taint. Skip re-applying the suspected taint
	// when this report is already bound to a finished diagnostic Job (e.g. sibling
	// concurrency or retry after the node was already cleared).
	if !finishedBoundJob {
		if err := r.prepareSuspectedQuarantine(ctx, report, node, eff, now); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Step 6: Deduplicated per-node diagnostic Job and verdict.
	return r.reconcileDiagnosticJob(ctx, report, beforeStatus, node, eff, prof, now)
}

func (r *NodeReportReconciler) hasBoundFinishedDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	nodeName string,
) (bool, error) {
	if (report.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing &&
		report.Status.Phase != nhv1alpha1.ReportPhaseBlockedByBudget) ||
		report.Status.DiagnosticJob == "" {
		return false, nil
	}
	ns, name, ok := strings.Cut(report.Status.DiagnosticJob, "/")
	if !ok || ns != r.diagnosticNamespace() || name == "" {
		return false, nil
	}
	var bound batchv1.Job
	if err := r.getJobDirectFallback(ctx, types.NamespacedName{Namespace: ns, Name: name}, &bound); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if bound.Labels[ManagedByLabel] != ManagedByValue || isGoldenPeerResponderJob(&bound) || !jobTargetsNode(&bound, nodeName) {
		return false, nil
	}
	succeeded, failed := jobOutcome(&bound)
	return succeeded || failed, nil
}

func (r *NodeReportReconciler) prepareSuspectedQuarantine(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	node *corev1.Node,
	eff ResolvedPolicy,
	now time.Time,
) error {
	if !controllerutil.ContainsFinalizer(report, ReportFinalizer) {
		// r.Update decodes the server response into report. With the status
		// subresource enabled that response carries the previously persisted
		// status, which would discard aggregation fields (e.g. distinctTasks)
		// computed earlier in this reconcile. Restore them so the subsequent
		// status update persists the fresh values.
		savedStatus := report.Status.DeepCopy()
		controllerutil.AddFinalizer(report, ReportFinalizer)
		if err := r.Update(ctx, report); err != nil {
			eff.Budget.ReleaseReservation(node.Name)
			return err
		}
		report.Status = *savedStatus
	}

	taintAdded, err := r.ensureSuspectedTaint(ctx, node, report, now)
	if err != nil {
		eff.Budget.ReleaseReservation(node.Name)
		return err
	}
	if taintAdded {
		metrics.RecordQuarantineAction("L2", "taint_suspected", report.Spec.Reason, false)
		r.notify(notify.EventPayload{
			Event:     notify.EventNodeSuspected,
			Timestamp: now.UTC(),
			Policy:    eff.PolicyName,
			Node:      node.Name,
			Layer:     "L2",
			Reason:    report.Spec.Reason,
			Report:    report.Name,
			Message:   fmt.Sprintf("Applied suspected taint %s for diagnostic verification", r.suspectedKey()),
		})
	}
	return nil
}

func (r *NodeReportReconciler) handleDeletion(ctx context.Context, report *nhv1alpha1.NodeReport) error {
	if !controllerutil.ContainsFinalizer(report, ReportFinalizer) {
		return nil
	}
	if !report.Status.Phase.IsTerminal() {
		if err := r.cleanupActiveReportOnDeletion(ctx, report); err != nil {
			return err
		}
	}
	return r.removeFinalizer(ctx, report)
}

func (r *NodeReportReconciler) cleanupAbortingActiveReport(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	node *corev1.Node,
	stripSuspected bool,
) error {
	unlock := r.lockNodeDiag(report.Spec.NodeName)
	defer unlock()

	if stripSuspected && node != nil && HasTaint(node, r.suspectedKey()) {
		orig := node.DeepCopy()
		if RemoveTaint(node, r.suspectedKey()) {
			if !HasTaint(node, r.unhealthyKey()) {
				ClearQuarantineAnnotations(node)
			}
			if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
				return err
			}
		}
	}
	if report.Status.DiagnosticJob == "" &&
		report.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing &&
		!controllerutil.ContainsFinalizer(report, ReportFinalizer) {
		return nil
	}
	// Every caller aborts due to a Node-level transition (NodeNotFound, NodeExempted,
	// OutOfPool, AlreadyUnhealthy, or Verify precondition failure) affecting all
	// sibling reports sharing this Job. Checking hasOtherActiveDiagnosingReport here
	// would cause concurrent sibling workers to see each other in the cache and leak
	// the diagnostic Job.
	return r.deleteOwnedDiagnosticJob(ctx, report)
}

func (r *NodeReportReconciler) cleanupActiveReportOnDeletion(ctx context.Context, report *nhv1alpha1.NodeReport) error {
	unlock := r.lockNodeDiag(report.Spec.NodeName)
	defer unlock()

	if !isNonFaultAction(report.Spec.Action) {
		otherFault, err := r.hasOtherActiveFaultDiagnosingReport(ctx, report.Spec.NodeName, report.Name)
		if err != nil {
			return err
		}
		if !otherFault {
			var node corev1.Node
			if err := r.Get(ctx, types.NamespacedName{Name: report.Spec.NodeName}, &node); err == nil {
				orig := node.DeepCopy()
				if RemoveTaint(&node, r.suspectedKey()) {
					if !HasTaint(&node, r.unhealthyKey()) {
						ClearQuarantineAnnotations(&node)
					}
					if patchErr := patchNodeOptimistic(ctx, r.Client, orig, &node); patchErr != nil {
						return patchErr
					}
				}
			} else if !apierrors.IsNotFound(err) {
				return err
			}
		}
	}

	otherActive, err := r.hasOtherActiveDiagnosingReport(ctx, report.Spec.NodeName, report.Name, report.Status.DiagnosticJob)
	if err != nil {
		return err
	}
	if otherActive {
		return nil
	}
	return r.deleteOwnedDiagnosticJob(ctx, report)
}

func (r *NodeReportReconciler) deleteOwnedDiagnosticJob(ctx context.Context, report *nhv1alpha1.NodeReport) error {
	r.cleanupGoldenPeerJob(ctx, report)
	diagNS := r.diagnosticNamespace()
	if report.Status.DiagnosticJob != "" {
		ns, name, ok := strings.Cut(report.Status.DiagnosticJob, "/")
		if !ok || ns != diagNS || name == "" {
			return nil
		}
		return r.deleteDiagnosticJobByName(ctx, report.Spec.NodeName, ns, name, "")
	}
	// Fallback when a diagnostic Job was created (and recorded in activeNodeJobs)
	// right before a Status().Update 409 Conflict or crash prevented persisting
	// report.Status.DiagnosticJob prior to abort or deletion.
	if report.Name == "" {
		return nil
	}
	candidates := make([]string, 0, 3)
	if v, ok := r.activeNodeJobs.Load(report.Spec.NodeName); ok {
		if entry, ok := v.(activeJobEntry); ok {
			if ns, name, cutOK := strings.Cut(entry.ref, "/"); cutOK && ns == diagNS && name != "" {
				candidates = append(candidates, name)
			}
		}
	}
	baseName := DiagnosticJobName(report.Name)
	if !slices.Contains(candidates, baseName) {
		candidates = append(candidates, baseName)
	}
	if report.UID != "" {
		uidName := DiagnosticJobNameWithUID(report.Name, string(report.UID))
		if uidName != baseName && !slices.Contains(candidates, uidName) {
			candidates = append(candidates, uidName)
		}
	}
	for _, name := range candidates {
		if err := r.deleteDiagnosticJobByName(ctx, report.Spec.NodeName, diagNS, name, string(report.UID)); err != nil {
			return err
		}
	}
	return nil
}

func (r *NodeReportReconciler) deleteDiagnosticJobByName(
	ctx context.Context,
	nodeName, ns, name, requireUID string,
) error {
	jobRef := ns + "/" + name
	var job batchv1.Job
	if err := r.getJobDirectFallback(ctx, types.NamespacedName{Namespace: ns, Name: name}, &job); err != nil {
		if apierrors.IsNotFound(err) {
			r.clearActiveNodeJob(nodeName, jobRef)
			return nil
		}
		return err
	}
	if job.Labels[ManagedByLabel] != ManagedByValue || !jobTargetsNode(&job, nodeName) {
		return nil
	}
	if requireUID != "" && job.Annotations[ReportUIDAnnotation] != "" &&
		job.Annotations[ReportUIDAnnotation] != requireUID {
		return nil
	}
	prop := metav1.DeletePropagationBackground
	if err := r.Delete(ctx, &job, &client.DeleteOptions{PropagationPolicy: &prop}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	r.clearActiveNodeJob(nodeName, jobRef)
	return nil
}

func (r *NodeReportReconciler) removeFinalizer(ctx context.Context, report *nhv1alpha1.NodeReport) error {
	if !controllerutil.ContainsFinalizer(report, ReportFinalizer) {
		return nil
	}
	controllerutil.RemoveFinalizer(report, ReportFinalizer)
	return r.Update(ctx, report)
}

func (r *NodeReportReconciler) hasOtherActiveFaultDiagnosingReport(ctx context.Context, nodeName, excludeName string) (bool, error) {
	items, err := r.listReportsForNode(ctx, nodeName)
	if err != nil {
		return false, err
	}
	for i := range items {
		item := &items[i]
		if item.Name == excludeName || !item.DeletionTimestamp.IsZero() ||
			item.Status.Phase.IsTerminal() || isNonFaultAction(item.Spec.Action) {
			continue
		}
		if item.Status.Phase == nhv1alpha1.ReportPhaseDiagnosing || item.Status.DiagnosticJob != "" {
			return true, nil
		}
	}
	return false, nil
}

func (r *NodeReportReconciler) hasOtherActiveDiagnosingReport(ctx context.Context, nodeName, excludeName, jobRef string) (bool, error) {
	items, err := r.listReportsForNode(ctx, nodeName)
	if err != nil {
		return false, err
	}
	for i := range items {
		item := &items[i]
		if item.Name == excludeName || !item.DeletionTimestamp.IsZero() || item.Status.Phase.IsTerminal() {
			continue
		}
		if jobRef != "" {
			if item.Status.DiagnosticJob == jobRef {
				return true, nil
			}
			continue
		}
		if item.Status.Phase == nhv1alpha1.ReportPhaseDiagnosing {
			return true, nil
		}
	}
	return false, nil
}

func (r *NodeReportReconciler) ensureSuspectedTaint(ctx context.Context, node *corev1.Node, report *nhv1alpha1.NodeReport, now time.Time) (bool, error) {
	if HasTaint(node, r.unhealthyKey()) || HasTaint(node, r.suspectedKey()) {
		return false, nil
	}
	orig := node.DeepCopy()
	taintAdded := EnsureTaint(node, r.suspectedKey(), TaintValueTrue)
	annChanged := SetQuarantineAnnotations(node, report.Spec.Reason, "L2/nodereport/"+report.Name, now)
	if !taintAdded && !annChanged {
		return false, nil
	}
	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		if apierrors.IsConflict(err) {
			var fresh corev1.Node
			if getErr := r.Get(ctx, types.NamespacedName{Name: node.Name}, &fresh); getErr == nil {
				if HasTaint(&fresh, r.suspectedKey()) && !HasTaint(&fresh, r.unhealthyKey()) {
					*node = fresh
					return false, nil
				}
			}
		}
		return false, err
	}
	log.FromContext(ctx).Info("Applied suspected taint on Node for diagnostic verification", "node", node.Name, "report", report.Name)
	return taintAdded, nil
}

func (r *NodeReportReconciler) escalateNode(ctx context.Context, node *corev1.Node, reason, source string, now time.Time) error {
	return r.escalateNodeWithVictim(ctx, node, reason, source, "", now)
}

func (r *NodeReportReconciler) failoverEnabled() bool {
	return r.EnableFailover || r.VictimTracker != nil
}

func (r *NodeReportReconciler) escalateNodeWithVictim(
	ctx context.Context,
	node *corev1.Node,
	reason, source, victimID string,
	now time.Time,
) error {
	orig := node.DeepCopy()
	removed := RemoveTaint(node, r.suspectedKey())
	added := EnsureTaint(node, r.unhealthyKey(), TaintValueTrue)
	annChanged := SetQuarantineAnnotations(node, reason, source, now)
	clearedManual := ClearManualInterventionAnnotation(node)
	if r.failoverEnabled() && victimID != "" && strings.TrimSpace(node.Annotations[FailoverVictimAnnotation]) == "" {
		if node.Annotations == nil {
			node.Annotations = make(map[string]string, 1)
		}
		node.Annotations[FailoverVictimAnnotation] = victimID
		annChanged = true
	}
	if !removed && !added && !annChanged && !clearedManual {
		return nil
	}
	return patchNodeOptimistic(ctx, r.Client, orig, node)
}

func (r *NodeReportReconciler) resolveReportVictimID(report *nhv1alpha1.NodeReport, node *corev1.Node, now time.Time) string {
	if !r.failoverEnabled() {
		return ""
	}
	if report != nil {
		if id := strings.TrimSpace(report.Annotations[FailoverVictimAnnotation]); id != "" {
			return id
		}
	}
	if node != nil {
		if id := strings.TrimSpace(node.Annotations[FailoverVictimAnnotation]); id != "" {
			return id
		}
		if r.VictimTracker != nil {
			if id, ok := r.VictimTracker.VictimForNode(node.Name, now); ok && id != "" {
				return id
			}
		}
	}
	if report != nil && report.Spec.TaskRef != "" {
		return DeriveFailoverIDFromTaskRef(report.Spec.TaskRef, r.StableOwnerLabelKeys)
	}
	return ""
}

func (r *NodeReportReconciler) ensureReportVictimSnapshot(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	node *corev1.Node,
	now time.Time,
) error {
	if r.VictimTracker == nil || report == nil || node == nil {
		return nil
	}
	if strings.TrimSpace(report.Annotations[FailoverVictimAnnotation]) != "" {
		return nil
	}
	victimID := r.resolveReportVictimID(report, node, now)
	if victimID == "" {
		return nil
	}
	orig := report.DeepCopy()
	if report.Annotations == nil {
		report.Annotations = make(map[string]string, 1)
	}
	report.Annotations[FailoverVictimAnnotation] = victimID
	return r.Patch(ctx, report, client.MergeFrom(orig))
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

func (r *NodeReportReconciler) standbyKey() string {
	return ResolveTaintKey(r.StandbyTaintKey, DefaultStandbyTaintKey)
}

func (r *NodeReportReconciler) diagnosticNamespace() string {
	if r.DiagnosticNamespace != "" {
		return r.DiagnosticNamespace
	}
	return defaultDiagNamespace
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
		Type:               conditionTypeReady,
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: report.Generation,
		LastTransitionTime: metav1.NewTime(r.now()),
	})
}

func (r *NodeReportReconciler) notify(payload notify.EventPayload) {
	if r.Notifier == nil {
		return
	}
	r.Notifier.Notify(payload)
}

func (r *NodeReportReconciler) event(report *nhv1alpha1.NodeReport, eventType, reason, msg string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(report, nil, eventType, reason, reason, "%s", msg)
}

// EventPredicate filters out pure status self-updates on NodeReports while
// allowing terminal-phase GC scheduling when ReportTTL is enabled.
func (r *NodeReportReconciler) EventPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			rep, ok := e.Object.(*nhv1alpha1.NodeReport)
			if !ok || !r.Shard.OwnsNode(rep.Spec.NodeName) {
				return false
			}
			if r.ReportTTL > 0 && rep.Status.Phase.IsTerminal() {
				return true
			}
			return !rep.Status.Phase.IsTerminal() || controllerutil.ContainsFinalizer(rep, ReportFinalizer)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRep, ok1 := e.ObjectOld.(*nhv1alpha1.NodeReport)
			newRep, ok2 := e.ObjectNew.(*nhv1alpha1.NodeReport)
			if !ok1 || !ok2 || !r.Shard.OwnsNode(newRep.Spec.NodeName) {
				return false
			}
			if oldRep.Generation != newRep.Generation || oldRep.DeletionTimestamp.IsZero() != newRep.DeletionTimestamp.IsZero() {
				return true
			}
			if r.ReportTTL > 0 && !oldRep.Status.Phase.IsTerminal() && newRep.Status.Phase.IsTerminal() {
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

// mapDiagnosticJobToReports maps a finished or deleted diagnostic Job back to
// the non-terminal NodeReport(s) actually bound to that Job. Unbound Pending
// sibling reports on the same node are intentionally excluded so they do not
// race the owning report's settleSiblingReports and launch a duplicate Job.
func (r *NodeReportReconciler) mapDiagnosticJobToReports(ctx context.Context, obj client.Object) []reconcile.Request {
	isPeerResponder := obj.GetLabels()[GoldenPeerRoleLabel] == goldenPeerRoleResponder
	nodeName := obj.GetAnnotations()[GoldenPeerTargetNodeAnnotation]
	if nodeName == "" {
		nodeName = obj.GetAnnotations()[NodeNameAnnotation]
	}
	if nodeName != "" && !r.Shard.OwnsNode(nodeName) {
		return nil
	}
	if nodeName == "" {
		nodeName = obj.GetLabels()[NodeLabel]
	}
	reportLabel := obj.GetLabels()[ReportLabel]
	if nodeName != "" && !r.Shard.OwnsNode(nodeName) {
		return nil
	}
	if nodeName == "" {
		if reportLabel != "" {
			return []reconcile.Request{{Name: reportLabel}}
		}
		return nil
	}
	jobRef := obj.GetNamespace() + "/" + obj.GetName()
	if job, ok := obj.(*batchv1.Job); ok {
		s, f := jobOutcome(job)
		if !job.DeletionTimestamp.IsZero() || s || f {
			if isPeerResponder {
				r.clearActivePeerJob(nodeName, job.Name)
			} else {
				r.clearActiveNodeJob(nodeName, jobRef)
			}
		}
	}
	items, err := r.listReportsForNode(ctx, nodeName)
	if err != nil {
		return nil
	}
	return matchDiagnosticOwnerReports(items, jobRef, obj.GetAnnotations()[ReportUIDAnnotation], reportLabel)
}

func matchDiagnosticOwnerReports(
	items []nhv1alpha1.NodeReport,
	jobRef, ownerUID, reportLabel string,
) []reconcile.Request {
	var reqs []reconcile.Request
	for i := range items {
		item := &items[i]
		if item.Status.Phase.IsTerminal() {
			continue
		}
		if item.Status.DiagnosticJob == jobRef || (ownerUID != "" && string(item.UID) == ownerUID) {
			reqs = append(reqs, reconcile.Request{Name: item.Name})
		}
	}
	if len(reqs) == 0 && reportLabel != "" {
		for i := range items {
			item := &items[i]
			if !item.Status.Phase.IsTerminal() && SafeLabelValue(item.Name) == reportLabel {
				reqs = append(reqs, reconcile.Request{Name: item.Name})
				break
			}
		}
	}
	return reqs
}

// DiagnosticPodPredicate triggers NodeReport reconciliation when a diagnostic
// Pod changes phase, scheduling state, or container waiting/running/terminated
// state so DiagnosticStartedAt and image/startup failures are observed promptly.
func DiagnosticPodPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pod, ok := e.Object.(*corev1.Pod)
			if !ok {
				return false
			}
			return podContainerSignalKey(pod) != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, ok1 := e.ObjectOld.(*corev1.Pod)
			newPod, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 {
				return false
			}
			return podContainerSignalKey(oldPod) != podContainerSignalKey(newPod)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// mapDiagnosticPodToReports maps a diagnostic Pod update back to the non-terminal
// NodeReport(s) bound to the owning diagnostic Job.
func (r *NodeReportReconciler) mapDiagnosticPodToReports(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod == nil {
		return nil
	}
	jobName := pod.Labels[podJobNameLabel]
	if jobName == "" {
		return nil
	}
	nodeName := pod.Annotations[GoldenPeerTargetNodeAnnotation]
	if nodeName == "" {
		nodeName = pod.Annotations[NodeNameAnnotation]
	}
	if nodeName == "" {
		nodeName = pod.Spec.NodeName
	}
	if nodeName == "" {
		nodeName = pod.Labels[NodeLabel]
	}
	if nodeName == "" || !r.Shard.OwnsNode(nodeName) {
		return nil
	}
	jobRef := pod.Namespace + "/" + jobName
	items, err := r.listReportsForNode(ctx, nodeName)
	if err != nil {
		return nil
	}
	return matchDiagnosticOwnerReports(items, jobRef, pod.Annotations[ReportUIDAnnotation], pod.Labels[ReportLabel])
}

// NodeAbortPredicate admits only Node transitions that require immediate abort or
// re-evaluation of active NodeReports (node deletion, exemption enabled, permanent
// unhealthy escalation, or policy-relevant label changes), ignoring all steady-state
// kubelet heartbeats and unrelated metadata updates.
func (r *NodeReportReconciler) NodeAbortPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 || !r.Shard.OwnsNode(newNode.Name) {
				return false
			}
			if !IsExemptNode(oldNode) && IsExemptNode(newNode) {
				return true
			}
			unhKey := r.unhealthyKey()
			if !HasTaint(oldNode, unhKey) && HasTaint(newNode, unhKey) {
				return true
			}
			return r.Policies != nil && !r.Policies.RelevantLabelsEqual(oldNode.Labels, newNode.Labels)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			node, ok := e.Object.(*corev1.Node)
			return ok && r.Shard.OwnsNode(node.Name)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// mapNodeAbortToReports enqueues all non-terminal NodeReports targeting a Node
// that was deleted, exempted, escalated to unhealthy, or changed pool labels.
func (r *NodeReportReconciler) mapNodeAbortToReports(ctx context.Context, obj client.Object) []reconcile.Request {
	node, ok := obj.(*corev1.Node)
	if !ok || node == nil || !r.Shard.OwnsNode(node.Name) {
		return nil
	}
	items, err := r.listReportsForNode(ctx, node.Name)
	if err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range items {
		item := &items[i]
		if item.Status.Phase.IsTerminal() {
			continue
		}
		reqs = append(reqs, reconcile.Request{Name: item.Name})
	}
	return reqs
}

// SetupWithManager registers the field index and NodeReportReconciler.
func (r *NodeReportReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Policies == nil {
		return fmt.Errorf("NodeReportReconciler Policies store must not be nil")
	}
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

	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&batchv1.Job{},
		JobNodeLabelIndexField,
		ExtractJobNodeLabel,
	); err != nil {
		return err
	}
	r.UseJobIndex = true

	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&corev1.Pod{},
		PodJobNameIndexField,
		ExtractPodJobName,
	); err != nil {
		return err
	}
	r.UsePodIndex = true

	maxConc := r.MaxConcurrentReconciles
	if maxConc <= 0 {
		maxConc = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&nhv1alpha1.NodeReport{}, builder.WithPredicates(r.EventPredicate())).
		Watches(&nhv1alpha1.NodeReport{},
			handler.EnqueueRequestsFromMapFunc(r.mapNodeReportToPendingSiblings),
			builder.WithPredicates(NodeReportSiblingRefreshPredicate())).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.mapNodeAbortToReports),
			builder.WithPredicates(r.NodeAbortPredicate())).
		Watches(&batchv1.Job{}, handler.EnqueueRequestsFromMapFunc(r.mapDiagnosticJobToReports),
			builder.WithPredicates(DiagnosticJobPredicate())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapDiagnosticPodToReports),
			builder.WithPredicates(DiagnosticPodPredicate())).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: maxConc,
			RateLimiter:             DefaultControllerRateLimiter(),
		}).
		Named("nodehealth-reports").
		Complete(r)
}
