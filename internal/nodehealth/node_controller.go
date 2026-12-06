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

	corev1 "k8s.io/api/core/v1"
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

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// NodeConditionReconciler (Layer 1 / P1) watches deterministic NodeConditions
// populated by NPD/DCGM and applies the unhealthy quarantine taint within the
// configured blast-radius budget.
type NodeConditionReconciler struct {
	client.Client
	Recorder recorder.EventRecorder

	// UnhealthyConditions are deterministic hardware fault conditions (e.g. GPUXidError, GPUHealthy=False).
	UnhealthyConditions []ConditionRule

	// UnhealthyTaintKey defaults to DefaultUnhealthyTaintKey.
	UnhealthyTaintKey string

	// PoolSelector optionally limits reconciliation to matching nodes.
	PoolSelector labels.Selector

	// Budget enforces the maxUnhealthyPercent circuit breaker.
	Budget QuarantineBudget

	// AutoClearHealthy removes UnhealthyTaintKey automatically when all configured
	// unhealthy conditions clear. Defaults to false (require manual or diagnostic clearance).
	AutoClearHealthy bool

	// AllowControlPlane allows tainting control-plane/master nodes when true.
	// Defaults to false to protect cluster control-plane availability.
	AllowControlPlane bool

	// MaxConcurrentReconciles controls worker concurrency (defaults to 4 when <= 0).
	MaxConcurrentReconciles int
}

// Reconcile inspects one Node's deterministic hardware conditions.
func (r *NodeConditionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if len(r.UnhealthyConditions) == 0 {
		return ctrl.Result{}, nil
	}
	logger := log.FromContext(ctx)

	var node corev1.Node
	if err := r.Get(ctx, req.NamespacedName, &node); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if r.PoolSelector != nil && !r.PoolSelector.Matches(labels.Set(node.Labels)) {
		return ctrl.Result{}, nil
	}
	if !r.AllowControlPlane && IsControlPlaneNode(&node) {
		return ctrl.Result{}, nil
	}

	taintKey := r.unhealthyKey()
	rule, unhealthy := MatchesUnhealthyCondition(&node, r.UnhealthyConditions)
	if unhealthy {
		if HasTaint(&node, taintKey) {
			return ctrl.Result{}, nil
		}
		ok, reason, err := r.Budget.CanQuarantine(ctx, r.Client, &node)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !ok {
			metrics.BudgetBlocksTotal.Inc()
			logger.Info("Skipping Node quarantine due to budget", "node", node.Name, "reason", reason)
			r.event(&node, corev1.EventTypeWarning, "QuarantineBlockedByBudget", reason)
			return ctrl.Result{RequeueAfter: budgetRetryRequeue}, nil
		}
		orig := node.DeepCopy()
		if EnsureTaint(&node, taintKey, TaintValueTrue) {
			if err := r.Patch(ctx, &node, client.MergeFrom(orig)); err != nil {
				r.Budget.ReleaseReservation(node.Name)
				return ctrl.Result{}, err
			}
			logger.Info("Quarantined Node on unhealthy condition", "node", node.Name, "condition", rule.Type, "status", rule.UnhealthyStatus)
			r.event(&node, corev1.EventTypeWarning, "NodeQuarantined",
				fmt.Sprintf("applied taint %s because condition %s=%s", taintKey, rule.Type, rule.UnhealthyStatus))
		} else {
			r.Budget.ReleaseReservation(node.Name)
		}
		return ctrl.Result{}, nil
	}

	if r.AutoClearHealthy && HasTaint(&node, taintKey) {
		orig := node.DeepCopy()
		if RemoveTaint(&node, taintKey) {
			if err := r.Patch(ctx, &node, client.MergeFrom(orig)); err != nil {
				return ctrl.Result{}, err
			}
			logger.Info("Cleared unhealthy taint on Node after conditions recovered", "node", node.Name)
			r.event(&node, corev1.EventTypeNormal, "NodeRecovered",
				fmt.Sprintf("removed taint %s after unhealthy conditions cleared", taintKey))
		}
	}
	return ctrl.Result{}, nil
}

func (r *NodeConditionReconciler) unhealthyKey() string {
	return ResolveTaintKey(r.UnhealthyTaintKey, DefaultUnhealthyTaintKey)
}

func (r *NodeConditionReconciler) event(node *corev1.Node, eventType, reason, msg string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(node, nil, eventType, reason, reason, "%s", msg)
}

func (r *NodeConditionReconciler) matchesPoolAndScope(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	if !r.AllowControlPlane && IsControlPlaneNode(node) {
		return false
	}
	return r.PoolSelector == nil || r.PoolSelector.Matches(labels.Set(node.Labels))
}

func conditionStatusForType(node *corev1.Node, condType corev1.NodeConditionType) (corev1.ConditionStatus, bool) {
	for _, c := range node.Status.Conditions {
		if c.Type == condType {
			return c.Status, true
		}
	}
	return "", false
}

func (r *NodeConditionReconciler) relevantConditionChanged(oldNode, newNode *corev1.Node) bool {
	for _, rule := range r.UnhealthyConditions {
		oldSt, oldOK := conditionStatusForType(oldNode, rule.Type)
		newSt, newOK := conditionStatusForType(newNode, rule.Type)
		if oldOK != newOK || oldSt != newSt {
			return true
		}
	}
	return false
}

// EventPredicate filters out steady-state Node heartbeats, irrelevant condition
// updates, deletions, and out-of-pool nodes to avoid reconcile storms at 10k scale.
func (r *NodeConditionReconciler) EventPredicate() predicate.Funcs {
	taintKey := r.unhealthyKey()
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			node, ok := e.Object.(*corev1.Node)
			if !ok || !r.matchesPoolAndScope(node) {
				return false
			}
			_, unhealthy := MatchesUnhealthyCondition(node, r.UnhealthyConditions)
			return unhealthy || (r.AutoClearHealthy && HasTaint(node, taintKey))
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 || !r.matchesPoolAndScope(newNode) {
				return false
			}
			if !r.matchesPoolAndScope(oldNode) {
				return true
			}
			if r.relevantConditionChanged(oldNode, newNode) {
				return true
			}
			return HasTaint(oldNode, taintKey) != HasTaint(newNode, taintKey)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// SetupWithManager registers the NodeConditionReconciler.
func (r *NodeConditionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("nodehealth-conditions")
	}
	maxConc := r.MaxConcurrentReconciles
	if maxConc <= 0 {
		maxConc = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}).
		WithEventFilter(r.EventPredicate()).
		WithOptions(controller.Options{MaxConcurrentReconciles: maxConc}).
		Named("nodehealth-conditions").
		Complete(r)
}
