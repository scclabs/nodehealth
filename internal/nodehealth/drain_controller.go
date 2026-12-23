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
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	// DrainStateAnnotation records the current drain lifecycle state on a Node.
	DrainStateAnnotation = DefaultAnnotationPrefix + "drain-state"

	// DrainStartedAtAnnotation records the RFC3339 timestamp when draining started.
	DrainStartedAtAnnotation = DefaultAnnotationPrefix + "drain-started-at"

	// DrainPendingAtAnnotation records the RFC3339 timestamp when PreDrainWait started.
	DrainPendingAtAnnotation = DefaultAnnotationPrefix + "drain-pending-at"

	// DrainEvictAfterAnnotation records the RFC3339 timestamp after which Pod eviction begins.
	DrainEvictAfterAnnotation = DefaultAnnotationPrefix + "drain-evict-after"

	// SkipPreDrainAnnotation bypasses PreDrainGracePeriod on a Node when set to "true".
	SkipPreDrainAnnotation = DefaultAnnotationPrefix + "skip-pre-drain"

	// NoDrainPodAnnotation skips evicting a Pod when set to "true".
	NoDrainPodAnnotation = DefaultAnnotationPrefix + "no-drain"

	// PodNodeNameIndexField is the field index key for listing Pods by spec.nodeName.
	PodNodeNameIndexField = "spec.nodeName"

	// DrainStatePreDrainWait indicates the Node is in the pre-drain emergency checkpoint grace window.
	DrainStatePreDrainWait = "PreDrainWait"

	// DrainStateDraining indicates the Node is actively being drained.
	DrainStateDraining = "Draining"

	// DrainStateDrained indicates all evictable Pods have been drained from the Node.
	DrainStateDrained = "Drained"

	// DrainStateTimeout indicates draining reached DrainTimeout without force-deleting Pods.
	DrainStateTimeout = "Timeout"

	mirrorPodAnnotation  = "kubernetes.io/config.mirror"
	annotationValueTrue  = "true"
	defaultMaxDrains     = 2
	defaultDrainTimeout  = 30 * time.Minute
	drainSlotRequeue     = 15 * time.Second
	drainSlotLease       = 2 * time.Minute
	drainPDBRequeue      = 15 * time.Second
	drainPollRequeue     = 10 * time.Second
	drainPodListPageSize = 500
	drainResultSucceeded = "succeeded"
	drainResultTimeout   = "timeout"
	drainResultBlocked   = "blocked_by_pdb"
	drainResultDryRun    = "dry_run"
	drainResultPreWait   = "pre_drain_wait"
)

var defaultSkipDrainNamespaces = []string{"kube-system", "nodehealth-system"}

// NodeDrainReconciler safely drains workload Pods from confirmed unhealthy
// Nodes using the Kubernetes policy/v1 Eviction API. It strictly operates only
// on Nodes carrying UnhealthyTaintKey and never drains suspected-only Nodes.
type NodeDrainReconciler struct {
	client.Client
	Recorder recorder.EventRecorder

	// PodReader reads Pods on a single unhealthy Node directly from the API
	// server (e.g. mgr.GetAPIReader()) without maintaining a cluster-wide Pod
	// informer cache. When nil, falls back to Client.
	PodReader client.Reader

	// Policies resolves per-node pool membership and drain settings from
	// NodeHealthPolicy CRs and CLI defaults.
	Policies *PolicyStore

	// Shard restricts draining to nodes hashing to this shard when Count > 1.
	Shard ShardConfig

	// UnhealthyTaintKey defaults to DefaultUnhealthyTaintKey.
	UnhealthyTaintKey string

	// AllowControlPlane allows draining control-plane/master Nodes when true.
	AllowControlPlane bool

	// MaxConcurrentDrains limits how many Nodes may drain simultaneously (default 2).
	MaxConcurrentDrains int

	// DrainTimeout caps how long a Node may remain in Draining state before
	// transitioning to Timeout without force-deleting Pods (default 30m).
	DrainTimeout time.Duration

	// PreDrainGracePeriod optionally delays Pod eviction after quarantine so
	// training workloads notified via NodeDrainPending can flush an emergency
	// checkpoint and exit gracefully before eviction begins (default 0s).
	PreDrainGracePeriod time.Duration

	// SkipNamespaces lists namespaces whose Pods are never evicted
	// (default: kube-system, nodehealth-system).
	SkipNamespaces []string

	// MaxConcurrentReconciles controls worker concurrency (default 2).
	MaxConcurrentReconciles int

	// DryRun globally enforces shadow mode without evicting Pods or mutating
	// Node drain annotations (cannot be overridden to false by policies).
	DryRun bool

	// Notifier optionally dispatches asynchronous webhook notifications for
	// NodeDrained and NodeDrainTimeout outcomes.
	Notifier notify.Notifier

	// Now returns the current time; defaults to time.Now when nil.
	Now func() time.Time

	mu           sync.Mutex
	activeDrains map[string]time.Time
	slotsSeeded  bool
}

var _ metrics.DrainStatsProvider = (*NodeDrainReconciler)(nil)

// ActiveDrainCount implements metrics.DrainStatsProvider in O(D), pruning expired leases.
func (r *NodeDrainReconciler) ActiveDrainCount() int {
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.activeDrains) == 0 {
		return 0
	}
	count := 0
	for n, lastSeen := range r.activeDrains {
		if now.Sub(lastSeen) > drainSlotLease {
			delete(r.activeDrains, n)
			continue
		}
		count++
	}
	return count
}

// Reconcile safely evicts eligible Pods from a confirmed unhealthy Node.
func (r *NodeDrainReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Policies == nil {
		return ctrl.Result{}, fmt.Errorf("NodeDrainReconciler Policies store must not be nil")
	}
	if !r.Shard.OwnsNode(req.Name) {
		return ctrl.Result{}, nil
	}
	logger := log.FromContext(ctx)

	var node corev1.Node
	if err := r.Get(ctx, req.NamespacedName, &node); err != nil {
		if apierrors.IsNotFound(err) {
			r.releaseSlot(req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	unhealthyKey := r.unhealthyKey()
	if !HasTaint(&node, unhealthyKey) {
		r.releaseSlot(node.Name)
		if err := r.clearDrainAnnotations(ctx, &node); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	eff, eligible := r.resolveDrainPolicy(&node)
	if !eligible {
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	}

	state := node.Annotations[DrainStateAnnotation]
	if state == DrainStateDrained || state == DrainStateTimeout {
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	}

	if r.DryRun || eff.DryRun {
		r.releaseSlot(node.Name)
		metrics.DrainsTotal.WithLabelValues(drainResultDryRun).Inc()
		msg := fmt.Sprintf("dry-run: would safely drain unhealthy node %s", node.Name)
		logger.Info("Dry-run: would drain confirmed unhealthy Node",
			"node", node.Name, "policy", eff.PolicyName)
		r.event(&node, corev1.EventTypeNormal, "DryRunNodeDrain", msg)
		return ctrl.Result{}, nil
	}

	r.seedSlotsOnce(ctx, r.now())
	if !r.acquireSlot(node.Name) {
		logger.Info("Deferring Node drain due to concurrency limit",
			"node", node.Name, "maxConcurrentDrains", r.maxConcurrentDrains())
		return ctrl.Result{RequeueAfter: drainSlotRequeue}, nil
	}

	now := r.now().UTC()
	skipNS := r.effectiveSkipNamespaces(eff)
	pods, podsListed, preRes, preDone, err := r.maybeWaitPreDrain(ctx, &node, eff, state, skipNS, now)
	if preDone || err != nil {
		return preRes, err
	}

	startedAt, err := r.ensureDrainingAnnotations(ctx, &node, now)
	if err != nil {
		if state != DrainStateDraining {
			r.releaseSlot(node.Name)
		}
		return ctrl.Result{}, err
	}

	if !podsListed {
		pods, err = r.listNodePods(ctx, node.Name)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	if !hasEvictablePods(pods, skipNS) {
		return r.handleDrained(ctx, &node, eff)
	}

	drainTimeout := r.effectiveDrainTimeout(eff)
	if now.Sub(startedAt) >= drainTimeout {
		return r.handleTimeout(ctx, &node, eff, drainTimeout)
	}

	evictedAny, deletingEvictable, pdbBlocked, evictionFailed := r.evictEligiblePods(ctx, &node, pods, skipNS)

	if !evictedAny && !deletingEvictable && !pdbBlocked && !evictionFailed {
		return r.handleDrained(ctx, &node, eff)
	}

	if pdbBlocked {
		metrics.DrainsTotal.WithLabelValues(drainResultBlocked).Inc()
		return ctrl.Result{RequeueAfter: drainPDBRequeue}, nil
	}

	return ctrl.Result{RequeueAfter: drainPollRequeue}, nil
}

func (r *NodeDrainReconciler) unhealthyKey() string {
	return ResolveTaintKey(r.UnhealthyTaintKey, DefaultUnhealthyTaintKey)
}

func (r *NodeDrainReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *NodeDrainReconciler) maxConcurrentDrains() int {
	if r.MaxConcurrentDrains <= 0 {
		return defaultMaxDrains
	}
	return r.MaxConcurrentDrains
}

func (r *NodeDrainReconciler) effectiveDrainTimeout(eff ResolvedPolicy) time.Duration {
	if eff.DrainTimeout > 0 {
		return eff.DrainTimeout
	}
	if r.DrainTimeout > 0 {
		return r.DrainTimeout
	}
	return defaultDrainTimeout
}

func (r *NodeDrainReconciler) effectivePreDrainGrace(eff ResolvedPolicy) time.Duration {
	if eff.DrainPreGraceSet {
		return eff.DrainPreGracePeriod
	}
	if eff.DrainPreGracePeriod > 0 {
		return eff.DrainPreGracePeriod
	}
	if r.PreDrainGracePeriod > 0 {
		return r.PreDrainGracePeriod
	}
	return 0
}

func hasEvictablePods(pods []corev1.Pod, skipNS []string) bool {
	for i := range pods {
		if !shouldSkipPodForDrain(&pods[i], skipNS) {
			return true
		}
	}
	return false
}

func (r *NodeDrainReconciler) maybeWaitPreDrain(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	state string,
	skipNS []string,
	now time.Time,
) ([]corev1.Pod, bool, ctrl.Result, bool, error) {
	grace := r.effectivePreDrainGrace(eff)
	if grace <= 0 || state == DrainStateDraining || node.Annotations[SkipPreDrainAnnotation] == annotationValueTrue {
		return nil, false, ctrl.Result{}, false, nil
	}
	pods, err := r.listNodePods(ctx, node.Name)
	if err != nil {
		if state != DrainStatePreDrainWait {
			r.releaseSlot(node.Name)
		}
		return nil, false, ctrl.Result{}, true, err
	}
	if !hasEvictablePods(pods, skipNS) {
		res, drainErr := r.handleDrained(ctx, node, eff)
		return pods, true, res, true, drainErr
	}
	waitRes, waiting, waitErr := r.reconcilePreDrainGrace(ctx, node, eff, grace, now)
	if waiting || waitErr != nil {
		return pods, true, waitRes, true, waitErr
	}
	return pods, true, ctrl.Result{}, false, nil
}

func (r *NodeDrainReconciler) reconcilePreDrainGrace(
	ctx context.Context,
	node *corev1.Node,
	eff ResolvedPolicy,
	grace time.Duration,
	now time.Time,
) (ctrl.Result, bool, error) {
	if node.Annotations[DrainStateAnnotation] == DrainStatePreDrainWait {
		if evictAfter, ok := parseNodeTimeAnnotation(node, DrainEvictAfterAnnotation); ok && now.Before(evictAfter) {
			rem := max(evictAfter.Sub(now), time.Second)
			return ctrl.Result{RequeueAfter: min(rem, drainPollRequeue)}, true, nil
		}
		return ctrl.Result{}, false, nil
	}

	evictAfter := now.Add(grace)
	orig := node.DeepCopy()
	if node.Annotations == nil {
		node.Annotations = make(map[string]string, 3)
	}
	node.Annotations[DrainStateAnnotation] = DrainStatePreDrainWait
	node.Annotations[DrainPendingAtAnnotation] = now.Format(time.RFC3339)
	node.Annotations[DrainEvictAfterAnnotation] = evictAfter.Format(time.RFC3339)
	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		r.releaseSlot(node.Name)
		return ctrl.Result{}, true, err
	}
	metrics.DrainsTotal.WithLabelValues(drainResultPreWait).Inc()
	msg := fmt.Sprintf("pre-drain emergency checkpoint grace window started on node %s; eviction begins after %s",
		node.Name, evictAfter.Format(time.RFC3339))
	log.FromContext(ctx).Info("Started pre-drain checkpoint grace period on unhealthy Node",
		"node", node.Name, "gracePeriod", grace.String(), "evictAfter", evictAfter.Format(time.RFC3339))
	r.event(node, corev1.EventTypeWarning, "NodeDrainPending", msg)
	r.notify(notify.EventPayload{
		Event:   notify.EventNodeDrainPending,
		Policy:  eff.PolicyName,
		Node:    node.Name,
		Layer:   "L3",
		Reason:  "NodeDrainPending",
		Message: msg,
	})
	return ctrl.Result{RequeueAfter: min(grace, drainPollRequeue)}, true, nil
}

func (r *NodeDrainReconciler) effectiveSkipNamespaces(eff ResolvedPolicy) []string {
	if len(eff.DrainSkipNamespaces) > 0 {
		return eff.DrainSkipNamespaces
	}
	if len(r.SkipNamespaces) > 0 {
		return r.SkipNamespaces
	}
	return defaultSkipDrainNamespaces
}

func (r *NodeDrainReconciler) podReader() client.Reader {
	if r.PodReader != nil {
		return r.PodReader
	}
	return r.Client
}

func (r *NodeDrainReconciler) resolveDrainPolicy(node *corev1.Node) (ResolvedPolicy, bool) {
	if node == nil || r.Policies == nil || !r.Shard.OwnsNode(node.Name) {
		return ResolvedPolicy{}, false
	}
	if !r.AllowControlPlane && IsControlPlaneNode(node) {
		return ResolvedPolicy{}, false
	}
	if node.Annotations[ExemptAnnotation] == annotationValueTrue {
		return ResolvedPolicy{}, false
	}
	eff, matched := r.Policies.ResolveForNode(node)
	if !matched || !eff.DrainEnabled {
		return ResolvedPolicy{}, false
	}
	return eff, true
}

func (r *NodeDrainReconciler) isEligibleNode(node *corev1.Node) bool {
	_, eligible := r.resolveDrainPolicy(node)
	return eligible
}

func (r *NodeDrainReconciler) seedSlotsOnce(ctx context.Context, now time.Time) {
	r.mu.Lock()
	already := r.slotsSeeded
	r.mu.Unlock()
	if already || r.Client == nil {
		return
	}
	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList); err != nil {
		return
	}
	unhKey := r.unhealthyKey()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.slotsSeeded {
		return
	}
	if r.activeDrains == nil {
		r.activeDrains = make(map[string]time.Time)
	}
	for i := range nodeList.Items {
		n := &nodeList.Items[i]
		if !r.Shard.OwnsNode(n.Name) || !HasTaint(n, unhKey) {
			continue
		}
		st := n.Annotations[DrainStateAnnotation]
		if st == DrainStateDraining || st == DrainStatePreDrainWait {
			if _, exists := r.activeDrains[n.Name]; !exists {
				r.activeDrains[n.Name] = now
			}
		}
	}
	r.slotsSeeded = true
}

func (r *NodeDrainReconciler) acquireSlot(nodeName string) bool {
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.activeDrains == nil {
		r.activeDrains = make(map[string]time.Time)
	}
	for n, lastSeen := range r.activeDrains {
		if now.Sub(lastSeen) > drainSlotLease {
			delete(r.activeDrains, n)
		}
	}
	if _, ok := r.activeDrains[nodeName]; ok {
		r.activeDrains[nodeName] = now
		return true
	}
	if len(r.activeDrains) >= r.maxConcurrentDrains() {
		return false
	}
	r.activeDrains[nodeName] = now
	return true
}

func (r *NodeDrainReconciler) releaseSlot(nodeName string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.activeDrains, nodeName)
}

func (r *NodeDrainReconciler) clearDrainAnnotations(ctx context.Context, node *corev1.Node) error {
	if node.Annotations[DrainStateAnnotation] == "" &&
		node.Annotations[DrainStartedAtAnnotation] == "" &&
		node.Annotations[DrainPendingAtAnnotation] == "" &&
		node.Annotations[DrainEvictAfterAnnotation] == "" {
		return nil
	}
	orig := node.DeepCopy()
	delete(node.Annotations, DrainStateAnnotation)
	delete(node.Annotations, DrainStartedAtAnnotation)
	delete(node.Annotations, DrainPendingAtAnnotation)
	delete(node.Annotations, DrainEvictAfterAnnotation)
	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		return err
	}
	log.FromContext(ctx).Info("Cleared drain annotations on Node after unhealthy taint removed", "node", node.Name)
	return nil
}

func (r *NodeDrainReconciler) ensureDrainingAnnotations(ctx context.Context, node *corev1.Node, now time.Time) (time.Time, error) {
	var startedAt time.Time
	needsPatch := false

	if node.Annotations[DrainStateAnnotation] == DrainStateDraining {
		if rawStarted := node.Annotations[DrainStartedAtAnnotation]; rawStarted != "" {
			if parsed, err := time.Parse(time.RFC3339, rawStarted); err == nil {
				startedAt = parsed
			}
		}
	} else {
		needsPatch = true
	}
	if startedAt.IsZero() {
		startedAt = now
		needsPatch = true
	}

	if !needsPatch {
		return startedAt, nil
	}

	orig := node.DeepCopy()
	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}
	node.Annotations[DrainStateAnnotation] = DrainStateDraining
	node.Annotations[DrainStartedAtAnnotation] = startedAt.Format(time.RFC3339)
	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		return time.Time{}, err
	}
	log.FromContext(ctx).Info("Started draining unhealthy Node",
		"node", node.Name, "startedAt", startedAt.Format(time.RFC3339))
	return startedAt, nil
}

func (r *NodeDrainReconciler) handleTimeout(ctx context.Context, node *corev1.Node, eff ResolvedPolicy, timeout time.Duration) (ctrl.Result, error) {
	orig := node.DeepCopy()
	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}
	node.Annotations[DrainStateAnnotation] = DrainStateTimeout
	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		return ctrl.Result{}, err
	}
	r.releaseSlot(node.Name)
	msg := fmt.Sprintf("node drain timed out after %s; remaining pods were not force-deleted", timeout)
	r.event(node, corev1.EventTypeWarning, "NodeDrainTimeout", msg)
	metrics.DrainsTotal.WithLabelValues(drainResultTimeout).Inc()
	log.FromContext(ctx).Info("Timed out draining Node without force-deleting Pods",
		"node", node.Name, "timeout", timeout.String())
	r.notify(notify.EventPayload{
		Event:   notify.EventNodeDrainTimeout,
		Policy:  eff.PolicyName,
		Node:    node.Name,
		Layer:   "L3",
		Reason:  "NodeDrainTimeout",
		Message: msg,
	})
	return ctrl.Result{}, nil
}

func (r *NodeDrainReconciler) handleDrained(ctx context.Context, node *corev1.Node, eff ResolvedPolicy) (ctrl.Result, error) {
	orig := node.DeepCopy()
	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}
	node.Annotations[DrainStateAnnotation] = DrainStateDrained
	if err := patchNodeOptimistic(ctx, r.Client, orig, node); err != nil {
		return ctrl.Result{}, err
	}
	r.releaseSlot(node.Name)
	msg := fmt.Sprintf("successfully drained unhealthy node %s", node.Name)
	r.event(node, corev1.EventTypeNormal, "NodeDrained", msg)
	metrics.DrainsTotal.WithLabelValues(drainResultSucceeded).Inc()
	log.FromContext(ctx).Info("Completed draining unhealthy Node", "node", node.Name)
	r.notify(notify.EventPayload{
		Event:   notify.EventNodeDrained,
		Policy:  eff.PolicyName,
		Node:    node.Name,
		Layer:   "L3",
		Reason:  "NodeDrained",
		Message: msg,
	})
	return ctrl.Result{}, nil
}

func (r *NodeDrainReconciler) listNodePods(ctx context.Context, nodeName string) ([]corev1.Pod, error) {
	reader := r.podReader()
	var (
		pods          []corev1.Pod
		continueToken string
	)
	for {
		var podList corev1.PodList
		opts := []client.ListOption{
			client.MatchingFields{PodNodeNameIndexField: nodeName},
			client.Limit(drainPodListPageSize),
		}
		if continueToken != "" {
			opts = append(opts, client.Continue(continueToken))
		}
		if err := reader.List(ctx, &podList, opts...); err != nil {
			return nil, err
		}
		pods = append(pods, podList.Items...)
		if podList.Continue == "" {
			break
		}
		continueToken = podList.Continue
	}
	return pods, nil
}

func (r *NodeDrainReconciler) evictEligiblePods(ctx context.Context, node *corev1.Node, pods []corev1.Pod, skipNS []string) (evictedAny, deletingEvictable, pdbBlocked, evictionFailed bool) {
	logger := log.FromContext(ctx)

	for i := range pods {
		pod := &pods[i]
		if shouldSkipPodForDrain(pod, skipNS) {
			metrics.DrainEvictionsTotal.WithLabelValues("skipped").Inc()
			continue
		}
		if !pod.DeletionTimestamp.IsZero() {
			deletingEvictable = true
			continue
		}

		eviction := &policyv1.Eviction{
			Name:      pod.Name,
			Namespace: pod.Namespace,
		}
		if err := r.SubResource("eviction").Create(ctx, pod, eviction); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			if apierrors.IsTooManyRequests(err) {
				pdbBlocked = true
				metrics.DrainEvictionsTotal.WithLabelValues("blocked").Inc()
				logger.Info("Deferred Pod eviction due to PodDisruptionBudget",
					"node", node.Name, "namespace", pod.Namespace, "pod", pod.Name)
				continue
			}
			evictionFailed = true
			metrics.DrainEvictionsTotal.WithLabelValues("failed").Inc()
			logger.Error(err, "Failed to evict Pod from Node",
				"node", node.Name, "namespace", pod.Namespace, "pod", pod.Name)
			continue
		}

		evictedAny = true
		metrics.DrainEvictionsTotal.WithLabelValues("evicted").Inc()
		logger.Info("Evicted Pod from unhealthy Node",
			"node", node.Name, "namespace", pod.Namespace, "pod", pod.Name)
	}

	return evictedAny, deletingEvictable, pdbBlocked, evictionFailed
}

func shouldSkipPodForDrain(pod *corev1.Pod, skipNamespaces []string) bool {
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return true
	}
	if pod.Labels[ManagedByLabel] == ManagedByValue {
		return true
	}
	if HasDaemonSetOwner(pod) || isMirrorPod(pod) {
		return true
	}
	if slices.Contains(skipNamespaces, pod.Namespace) {
		return true
	}
	return pod.Annotations[NoDrainPodAnnotation] == annotationValueTrue
}

func isMirrorPod(pod *corev1.Pod) bool {
	_, ok := pod.Annotations[mirrorPodAnnotation]
	return ok
}

func (r *NodeDrainReconciler) event(node *corev1.Node, eventType, reason, msg string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(node, nil, eventType, reason, reason, "%s", msg)
}

func (r *NodeDrainReconciler) notify(payload notify.EventPayload) {
	if r.Notifier == nil {
		return
	}
	if payload.Timestamp.IsZero() {
		payload.Timestamp = r.now().UTC()
	}
	r.Notifier.Notify(payload)
}

// EventPredicate filters Node events so only Nodes entering/leaving the
// unhealthy taint state, changing drain eligibility, or needing cleanup are queued.
func (r *NodeDrainReconciler) EventPredicate() predicate.Funcs {
	unhealthyKey := r.unhealthyKey()
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			node, ok := e.Object.(*corev1.Node)
			if !ok || !r.Shard.OwnsNode(node.Name) {
				return false
			}
			if HasTaint(node, unhealthyKey) {
				if !r.isEligibleNode(node) {
					return false
				}
				state := node.Annotations[DrainStateAnnotation]
				return state != DrainStateDrained && state != DrainStateTimeout
			}
			return node.Annotations[DrainStateAnnotation] != "" || node.Annotations[DrainStartedAtAnnotation] != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 || !r.Shard.OwnsNode(newNode.Name) {
				return false
			}
			oldHas := HasTaint(oldNode, unhealthyKey)
			newHas := HasTaint(newNode, unhealthyKey)
			if !oldHas && !newHas {
				return newNode.Annotations[DrainStateAnnotation] != "" || newNode.Annotations[DrainStartedAtAnnotation] != ""
			}
			if oldHas != newHas {
				return true
			}
			newState := newNode.Annotations[DrainStateAnnotation]
			if newState == DrainStateDrained || newState == DrainStateTimeout {
				return false
			}
			if oldNode.Annotations[ExemptAnnotation] != newNode.Annotations[ExemptAnnotation] {
				return true
			}
			if oldNode.Annotations[SkipPreDrainAnnotation] != newNode.Annotations[SkipPreDrainAnnotation] {
				return true
			}
			if oldNode.Annotations[DrainStateAnnotation] != newState {
				return true
			}
			if r.Policies != nil && r.Policies.RelevantLabelsEqual(oldNode.Labels, newNode.Labels) {
				return false
			}
			return !r.isEligibleNode(oldNode) && r.isEligibleNode(newNode)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			node, ok := e.Object.(*corev1.Node)
			if !ok || !r.Shard.OwnsNode(node.Name) {
				return false
			}
			r.releaseSlot(node.Name)
			return HasTaint(node, unhealthyKey) || node.Annotations[DrainStateAnnotation] == DrainStateDraining
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// SetupWithManager registers the NodeDrainReconciler watching only Nodes.
func (r *NodeDrainReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Policies == nil {
		return fmt.Errorf("NodeDrainReconciler Policies store must not be nil")
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("nodehealth-drain")
	}
	maxConc := r.MaxConcurrentReconciles
	if maxConc <= 0 {
		maxConc = 2
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}).
		WithEventFilter(r.EventPredicate()).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: maxConc,
			RateLimiter:             DefaultControllerRateLimiter(),
		}).
		Named("nodehealth-drain").
		Complete(r)
}
