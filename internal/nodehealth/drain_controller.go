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
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	"github.com/scclabs/nodehealth/internal/metrics"
)

const (
	// DrainStateAnnotation records the current drain lifecycle state on a Node.
	DrainStateAnnotation = "nodehealth.scclabs.dev/drain-state"

	// DrainStartedAtAnnotation records the RFC3339 timestamp when draining started.
	DrainStartedAtAnnotation = "nodehealth.scclabs.dev/drain-started-at"

	// NoDrainPodAnnotation skips evicting a Pod when set to "true".
	NoDrainPodAnnotation = "nodehealth.scclabs.dev/no-drain"

	// DrainExemptNodeAnnotation skips draining a Node when set to "true".
	DrainExemptNodeAnnotation = "nodehealth.scclabs.dev/exempt"

	// PodNodeNameIndexField is the field index key for listing Pods by spec.nodeName.
	PodNodeNameIndexField = "spec.nodeName"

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
	drainPDBRequeue      = 15 * time.Second
	drainPollRequeue     = 10 * time.Second
	drainResultSucceeded = "succeeded"
	drainResultTimeout   = "timeout"
	drainResultBlocked   = "blocked_by_pdb"
)

var defaultSkipDrainNamespaces = []string{"kube-system", "nodehealth-system"}

// TransformPodForDrainCache strips heavy Pod fields while keeping ObjectMeta
// (Name, Namespace, Annotations, OwnerReferences, DeletionTimestamp),
// Spec.NodeName, and Status.Phase so 10k-scale clusters stay memory-safe
// when optional safe drain is enabled.
func TransformPodForDrainCache(obj any) (any, error) {
	if _, err := TransformStripHeavyMetadata(obj); err != nil {
		return obj, err
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	if pod.Labels[ManagedByLabel] == ManagedByValue {
		kept := map[string]string{ManagedByLabel: ManagedByValue}
		if jobName := pod.Labels["job-name"]; jobName != "" {
			kept["job-name"] = jobName
		}
		pod.Labels = kept
	} else {
		pod.Labels = nil
	}
	pod.Finalizers = nil
	nodeName := pod.Spec.NodeName
	pod.Spec = corev1.PodSpec{NodeName: nodeName}
	phase := pod.Status.Phase
	pod.Status = corev1.PodStatus{Phase: phase}
	return pod, nil
}

// NodeDrainReconciler safely drains workload Pods from confirmed unhealthy
// Nodes using the Kubernetes policy/v1 Eviction API. It strictly operates only
// on Nodes carrying UnhealthyTaintKey and never drains suspected-only Nodes.
type NodeDrainReconciler struct {
	client.Client
	Recorder recorder.EventRecorder

	// UnhealthyTaintKey defaults to DefaultUnhealthyTaintKey.
	UnhealthyTaintKey string

	// PoolSelector optionally restricts draining to matching Nodes.
	PoolSelector labels.Selector

	// AllowControlPlane allows draining control-plane/master Nodes when true.
	AllowControlPlane bool

	// MaxConcurrentDrains limits how many Nodes may drain simultaneously (default 2).
	MaxConcurrentDrains int

	// DrainTimeout caps how long a Node may remain in Draining state before
	// transitioning to Timeout without force-deleting Pods (default 30m).
	DrainTimeout time.Duration

	// SkipNamespaces lists namespaces whose Pods are never evicted
	// (default: kube-system, nodehealth-system).
	SkipNamespaces []string

	// MaxConcurrentReconciles controls worker concurrency (default 2).
	MaxConcurrentReconciles int

	// UsePodNodeIndex uses the spec.nodeName field index when listing Pods.
	// Enabled automatically by SetupWithManager.
	UsePodNodeIndex bool

	// OnDrained is an optional callback invoked when a Node reaches Drained or Timeout.
	OnDrained func(node, result, msg string)

	// Now returns the current time; defaults to time.Now when nil.
	Now func() time.Time

	mu           sync.Mutex
	activeDrains map[string]struct{}
}

// Reconcile safely evicts eligible Pods from a confirmed unhealthy Node.
func (r *NodeDrainReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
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

	if !r.isEligibleNode(&node) {
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	}

	state := node.Annotations[DrainStateAnnotation]
	if state == DrainStateDrained || state == DrainStateTimeout {
		r.releaseSlot(node.Name)
		return ctrl.Result{}, nil
	}

	if !r.acquireSlot(node.Name) {
		logger.Info("Deferring Node drain due to concurrency limit",
			"node", node.Name, "maxConcurrentDrains", r.maxConcurrentDrains())
		return ctrl.Result{RequeueAfter: drainSlotRequeue}, nil
	}

	now := r.now().UTC()
	startedAt, err := r.ensureDrainingAnnotations(ctx, &node, now)
	if err != nil {
		return ctrl.Result{}, err
	}

	if now.Sub(startedAt) >= r.drainTimeout() {
		return r.handleTimeout(ctx, &node)
	}

	pods, err := r.listNodePods(ctx, node.Name)
	if err != nil {
		return ctrl.Result{}, err
	}

	evictedAny, deletingEvictable, pdbBlocked, evictionFailed := r.evictEligiblePods(ctx, &node, pods)

	if !evictedAny && !deletingEvictable && !pdbBlocked && !evictionFailed {
		return r.handleDrained(ctx, &node)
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

func (r *NodeDrainReconciler) drainTimeout() time.Duration {
	if r.DrainTimeout <= 0 {
		return defaultDrainTimeout
	}
	return r.DrainTimeout
}

func (r *NodeDrainReconciler) skipNamespaces() []string {
	if len(r.SkipNamespaces) == 0 {
		return defaultSkipDrainNamespaces
	}
	return r.SkipNamespaces
}

func (r *NodeDrainReconciler) isEligibleNode(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	if !r.AllowControlPlane && IsControlPlaneNode(node) {
		return false
	}
	if r.PoolSelector != nil && !r.PoolSelector.Matches(labels.Set(node.Labels)) {
		return false
	}
	if node.Annotations[DrainExemptNodeAnnotation] == annotationValueTrue {
		return false
	}
	return true
}

func (r *NodeDrainReconciler) acquireSlot(nodeName string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.activeDrains == nil {
		r.activeDrains = make(map[string]struct{})
	}
	if _, ok := r.activeDrains[nodeName]; ok {
		return true
	}
	if len(r.activeDrains) >= r.maxConcurrentDrains() {
		return false
	}
	r.activeDrains[nodeName] = struct{}{}
	return true
}

func (r *NodeDrainReconciler) releaseSlot(nodeName string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.activeDrains, nodeName)
}

func (r *NodeDrainReconciler) clearDrainAnnotations(ctx context.Context, node *corev1.Node) error {
	if node.Annotations[DrainStateAnnotation] == "" && node.Annotations[DrainStartedAtAnnotation] == "" {
		return nil
	}
	orig := node.DeepCopy()
	delete(node.Annotations, DrainStateAnnotation)
	delete(node.Annotations, DrainStartedAtAnnotation)
	if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
		return err
	}
	log.FromContext(ctx).Info("Cleared drain annotations on Node after unhealthy taint removed", "node", node.Name)
	return nil
}

func (r *NodeDrainReconciler) ensureDrainingAnnotations(ctx context.Context, node *corev1.Node, now time.Time) (time.Time, error) {
	var startedAt time.Time
	needsPatch := false

	rawStarted := node.Annotations[DrainStartedAtAnnotation]
	if rawStarted != "" {
		parsed, err := time.Parse(time.RFC3339, rawStarted)
		if err == nil {
			startedAt = parsed
		}
	}
	if startedAt.IsZero() {
		startedAt = now
		needsPatch = true
	}
	if node.Annotations[DrainStateAnnotation] != DrainStateDraining {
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
	if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
		return time.Time{}, err
	}
	log.FromContext(ctx).Info("Started draining unhealthy Node",
		"node", node.Name, "startedAt", startedAt.Format(time.RFC3339))
	return startedAt, nil
}

func (r *NodeDrainReconciler) handleTimeout(ctx context.Context, node *corev1.Node) (ctrl.Result, error) {
	orig := node.DeepCopy()
	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}
	node.Annotations[DrainStateAnnotation] = DrainStateTimeout
	if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
		return ctrl.Result{}, err
	}
	r.releaseSlot(node.Name)
	msg := fmt.Sprintf("node drain timed out after %s; remaining pods were not force-deleted", r.drainTimeout())
	r.event(node, corev1.EventTypeWarning, "NodeDrainTimeout", msg)
	metrics.DrainsTotal.WithLabelValues(drainResultTimeout).Inc()
	log.FromContext(ctx).Info("Timed out draining Node without force-deleting Pods",
		"node", node.Name, "timeout", r.drainTimeout().String())
	r.notifyDrained(node.Name, drainResultTimeout, msg)
	return ctrl.Result{}, nil
}

func (r *NodeDrainReconciler) handleDrained(ctx context.Context, node *corev1.Node) (ctrl.Result, error) {
	orig := node.DeepCopy()
	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}
	node.Annotations[DrainStateAnnotation] = DrainStateDrained
	if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
		return ctrl.Result{}, err
	}
	r.releaseSlot(node.Name)
	msg := fmt.Sprintf("successfully drained unhealthy node %s", node.Name)
	r.event(node, corev1.EventTypeNormal, "NodeDrained", msg)
	metrics.DrainsTotal.WithLabelValues(drainResultSucceeded).Inc()
	log.FromContext(ctx).Info("Completed draining unhealthy Node", "node", node.Name)
	r.notifyDrained(node.Name, drainResultSucceeded, msg)
	return ctrl.Result{}, nil
}

func (r *NodeDrainReconciler) listNodePods(ctx context.Context, nodeName string) ([]corev1.Pod, error) {
	var podList corev1.PodList
	if r.UsePodNodeIndex {
		if err := r.List(ctx, &podList, client.MatchingFields{PodNodeNameIndexField: nodeName}); err != nil {
			return nil, err
		}
		return podList.Items, nil
	}
	if err := r.List(ctx, &podList); err != nil {
		return nil, err
	}
	matched := make([]corev1.Pod, 0, len(podList.Items))
	for i := range podList.Items {
		if podList.Items[i].Spec.NodeName == nodeName {
			matched = append(matched, podList.Items[i])
		}
	}
	return matched, nil
}

func (r *NodeDrainReconciler) evictEligiblePods(ctx context.Context, node *corev1.Node, pods []corev1.Pod) (evictedAny, deletingEvictable, pdbBlocked, evictionFailed bool) {
	logger := log.FromContext(ctx)
	skipNS := r.skipNamespaces()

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
	if isDaemonSetPod(pod) || isMirrorPod(pod) {
		return true
	}
	if slices.Contains(skipNamespaces, pod.Namespace) {
		return true
	}
	return pod.Annotations[NoDrainPodAnnotation] == annotationValueTrue
}

func isDaemonSetPod(pod *corev1.Pod) bool {
	for _, ref := range pod.OwnerReferences {
		if ref.Kind == "DaemonSet" {
			return true
		}
	}
	return false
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

func (r *NodeDrainReconciler) notifyDrained(node, result, msg string) {
	if r.OnDrained != nil {
		r.OnDrained(node, result, msg)
	}
}

// EventPredicate filters Node events so only Nodes entering/leaving the
// unhealthy taint state, changing drain eligibility, or needing cleanup are queued.
func (r *NodeDrainReconciler) EventPredicate() predicate.Funcs {
	unhealthyKey := r.unhealthyKey()
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			node, ok := e.Object.(*corev1.Node)
			if !ok {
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
			if !ok1 || !ok2 {
				return false
			}
			if HasTaint(oldNode, unhealthyKey) != HasTaint(newNode, unhealthyKey) {
				return true
			}
			if !HasTaint(newNode, unhealthyKey) {
				return false
			}
			if oldNode.Annotations[DrainExemptNodeAnnotation] != newNode.Annotations[DrainExemptNodeAnnotation] {
				return true
			}
			if oldNode.Annotations[DrainStateAnnotation] != newNode.Annotations[DrainStateAnnotation] {
				state := newNode.Annotations[DrainStateAnnotation]
				return state != DrainStateDrained && state != DrainStateTimeout
			}
			return !r.isEligibleNode(oldNode) && r.isEligibleNode(newNode)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			node, ok := e.Object.(*corev1.Node)
			if !ok {
				return false
			}
			return HasTaint(node, unhealthyKey) || node.Annotations[DrainStateAnnotation] == DrainStateDraining
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// SetupWithManager registers the Pod spec.nodeName field index and the NodeDrainReconciler.
func (r *NodeDrainReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.UsePodNodeIndex = true
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &corev1.Pod{}, PodNodeNameIndexField, func(obj client.Object) []string {
		pod, ok := obj.(*corev1.Pod)
		if !ok || pod.Spec.NodeName == "" {
			return nil
		}
		return []string{pod.Spec.NodeName}
	}); err != nil {
		return err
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
		WithOptions(controller.Options{MaxConcurrentReconciles: maxConc}).
		Named("nodehealth-drain").
		Complete(r)
}
