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
	"sync"
	"time"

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
	"github.com/scclabs/nodehealth/internal/notify"
)

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// NodeConditionReconciler (Layer 1 / L1) watches deterministic NodeConditions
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

	// ConditionHoldDuration requires an unhealthy NodeCondition to persist for at
	// least this duration before L1 quarantine is applied.
	ConditionHoldDuration time.Duration

	// DryRun evaluates quarantine and recovery decisions without patching Nodes.
	DryRun bool

	// Policies optionally resolves per-pool NodeHealthPolicy overrides.
	Policies *PolicyStore

	// Notifier optionally dispatches asynchronous webhook notifications.
	Notifier notify.Notifier

	// Now returns the current time; defaults to time.Now when nil.
	Now func() time.Time

	// exemptNotified deduplicates NodeQuarantineExempted events per node while
	// the node remains both unhealthy and exempt.
	exemptNotified sync.Map
}

// Reconcile inspects one Node's deterministic hardware conditions.
func (r *NodeConditionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Policies == nil && len(r.UnhealthyConditions) == 0 {
		return ctrl.Result{}, nil
	}
	logger := log.FromContext(ctx)

	var node corev1.Node
	if err := r.Get(ctx, req.NamespacedName, &node); err != nil {
		if client.IgnoreNotFound(err) == nil {
			r.exemptNotified.Delete(req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	eff, matched := r.resolvePolicy(&node)
	if !matched || len(eff.UnhealthyConditions) == 0 {
		return ctrl.Result{}, nil
	}
	if !r.AllowControlPlane && IsControlPlaneNode(&node) {
		return ctrl.Result{}, nil
	}

	taintKey := r.unhealthyKey()
	rule, cond, unhealthy := MatchesUnhealthyConditionWithDetail(&node, eff.UnhealthyConditions)
	if unhealthy {
		if IsExemptNode(&node) {
			if _, already := r.exemptNotified.LoadOrStore(node.Name, struct{}{}); !already {
				logger.Info("Skipping Node quarantine due to exemption annotation",
					"node", node.Name, "condition", rule.Type, "status", rule.UnhealthyStatus)
				r.event(&node, corev1.EventTypeNormal, "NodeQuarantineExempted",
					fmt.Sprintf("skipped quarantine on condition %s=%s because annotation %s=true is set",
						rule.Type, rule.UnhealthyStatus, ExemptAnnotation))
			}
			return ctrl.Result{}, nil
		}
		r.exemptNotified.Delete(node.Name)
		if HasTaint(&node, taintKey) {
			return ctrl.Result{}, nil
		}

		now := r.now()
		if eff.ConditionHoldDuration > 0 && !cond.LastTransitionTime.IsZero() {
			elapsed := now.Sub(cond.LastTransitionTime.Time)
			if elapsed < eff.ConditionHoldDuration {
				remaining := eff.ConditionHoldDuration - elapsed
				logger.Info("Delaying Node quarantine until condition hold duration elapses",
					"node", node.Name, "condition", rule.Type, "remaining", remaining)
				return ctrl.Result{RequeueAfter: remaining}, nil
			}
		}

		ok, reason, err := eff.Budget.CanQuarantine(ctx, r.Client, &node)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !ok {
			metrics.BudgetBlocksTotal.Inc()
			logger.Info("Skipping Node quarantine due to budget", "node", node.Name, "reason", reason)
			r.event(&node, corev1.EventTypeWarning, "QuarantineBlockedByBudget", reason)
			r.notify(notify.EventPayload{
				Event:   notify.EventQuarantineBlockedByBudget,
				Node:    node.Name,
				Layer:   "L1",
				Reason:  string(rule.Type),
				Message: reason,
			})
			return ctrl.Result{RequeueAfter: budgetRetryRequeue}, nil
		}

		if r.DryRun {
			eff.Budget.ReleaseReservation(node.Name)
			metrics.RecordQuarantineAction("L1", "taint_unhealthy", string(rule.Type), true)
			logger.Info("Dry-run: would quarantine Node on unhealthy condition",
				"node", node.Name, "condition", rule.Type, "status", rule.UnhealthyStatus)
			r.event(&node, corev1.EventTypeWarning, "DryRunNodeQuarantine",
				fmt.Sprintf("dry-run: would apply taint %s because condition %s=%s", taintKey, rule.Type, rule.UnhealthyStatus))
			return ctrl.Result{}, nil
		}

		orig := node.DeepCopy()
		taintChanged := EnsureTaint(&node, taintKey, TaintValueTrue)
		annChanged := SetQuarantineAnnotations(&node, fmt.Sprintf("%s=%s", rule.Type, rule.UnhealthyStatus), "L1/condition", now)
		if taintChanged || annChanged {
			if err := r.Patch(ctx, &node, client.MergeFrom(orig)); err != nil {
				eff.Budget.ReleaseReservation(node.Name)
				return ctrl.Result{}, err
			}
			metrics.RecordQuarantineAction("L1", "taint_unhealthy", string(rule.Type), false)
			msg := fmt.Sprintf("applied taint %s because condition %s=%s", taintKey, rule.Type, rule.UnhealthyStatus)
			logger.Info("Quarantined Node on unhealthy condition",
				"node", node.Name, "condition", rule.Type, "status", rule.UnhealthyStatus)
			r.event(&node, corev1.EventTypeWarning, "NodeQuarantined", msg)
			r.notify(notify.EventPayload{
				Event:   notify.EventNodeQuarantined,
				Node:    node.Name,
				Layer:   "L1",
				Reason:  string(rule.Type),
				Message: msg,
			})
		} else {
			eff.Budget.ReleaseReservation(node.Name)
		}
		return ctrl.Result{}, nil
	}

	r.exemptNotified.Delete(node.Name)

	if eff.AutoClearHealthy && HasTaint(&node, taintKey) {
		if r.DryRun {
			metrics.RecordQuarantineAction("L1", "clear_taint", "recovered", true)
			logger.Info("Dry-run: would clear unhealthy taint on Node after conditions recovered", "node", node.Name)
			r.event(&node, corev1.EventTypeNormal, "DryRunNodeRecovered",
				fmt.Sprintf("dry-run: would remove taint %s after unhealthy conditions cleared", taintKey))
			return ctrl.Result{}, nil
		}
		orig := node.DeepCopy()
		taintChanged := RemoveTaint(&node, taintKey)
		annChanged := ClearQuarantineAnnotations(&node)
		if taintChanged || annChanged {
			if err := r.Patch(ctx, &node, client.MergeFrom(orig)); err != nil {
				return ctrl.Result{}, err
			}
			metrics.RecordQuarantineAction("L1", "clear_taint", "recovered", false)
			logger.Info("Cleared unhealthy taint on Node after conditions recovered", "node", node.Name)
			r.event(&node, corev1.EventTypeNormal, "NodeRecovered",
				fmt.Sprintf("removed taint %s after unhealthy conditions cleared", taintKey))
		}
	}
	return ctrl.Result{}, nil
}

func (r *NodeConditionReconciler) resolvePolicy(node *corev1.Node) (ResolvedPolicy, bool) {
	if r.Policies != nil {
		return r.Policies.ResolveForNode(node)
	}
	if r.PoolSelector != nil && !r.PoolSelector.Matches(labels.Set(node.Labels)) {
		return ResolvedPolicy{}, false
	}
	return ResolvedPolicy{
		UnhealthyConditions:   r.UnhealthyConditions,
		ConditionHoldDuration: r.ConditionHoldDuration,
		AutoClearHealthy:      r.AutoClearHealthy,
		Budget:                r.Budget,
	}, true
}

func (r *NodeConditionReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *NodeConditionReconciler) notify(payload notify.EventPayload) {
	if r.Notifier == nil {
		return
	}
	if payload.Timestamp.IsZero() {
		payload.Timestamp = r.now().UTC()
	}
	r.Notifier.Notify(payload)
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
	if r.Policies != nil {
		_, matched := r.Policies.ResolveForNode(node)
		return matched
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

func conditionsStatusEqual(oldConds, newConds []corev1.NodeCondition) bool {
	if len(oldConds) != len(newConds) {
		return false
	}
	for i := range newConds {
		if oldConds[i].Type == newConds[i].Type {
			if oldConds[i].Status != newConds[i].Status {
				return false
			}
			continue
		}
		matched := false
		for j := range oldConds {
			if oldConds[j].Type == newConds[i].Type {
				if oldConds[j].Status != newConds[i].Status {
					return false
				}
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func anyConditionStatusChanged(oldNode, newNode *corev1.Node) bool {
	return !conditionsStatusEqual(oldNode.Status.Conditions, newNode.Status.Conditions)
}

func (r *NodeConditionReconciler) relevantConditionChanged(oldNode, newNode *corev1.Node) bool {
	if r.Policies != nil {
		return anyConditionStatusChanged(oldNode, newNode)
	}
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
			eff, matched := r.resolvePolicy(node)
			if !matched {
				return false
			}
			_, unhealthy := MatchesUnhealthyCondition(node, eff.UnhealthyConditions)
			return unhealthy || (eff.AutoClearHealthy && HasTaint(node, taintKey))
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return false
			}
			if conditionsStatusEqual(oldNode.Status.Conditions, newNode.Status.Conditions) &&
				HasTaint(oldNode, taintKey) == HasTaint(newNode, taintKey) &&
				IsExemptNode(oldNode) == IsExemptNode(newNode) &&
				maps.Equal(oldNode.Labels, newNode.Labels) {
				return false
			}
			if !r.matchesPoolAndScope(newNode) {
				return false
			}
			if !r.matchesPoolAndScope(oldNode) {
				return true
			}
			if r.relevantConditionChanged(oldNode, newNode) {
				return true
			}
			if IsExemptNode(oldNode) != IsExemptNode(newNode) {
				return true
			}
			return HasTaint(oldNode, taintKey) != HasTaint(newNode, taintKey)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if node, ok := e.Object.(*corev1.Node); ok {
				r.exemptNotified.Delete(node.Name)
			}
			return false
		},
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
