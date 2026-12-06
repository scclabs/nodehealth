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
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	"github.com/scclabs/nodehealth/internal/metrics"
)

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;patch;update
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
				return ctrl.Result{}, err
			}
			logger.Info("Quarantined Node on unhealthy condition", "node", node.Name, "condition", rule.Type, "status", rule.UnhealthyStatus)
			r.event(&node, corev1.EventTypeWarning, "NodeQuarantined",
				fmt.Sprintf("applied taint %s because condition %s=%s", taintKey, rule.Type, rule.UnhealthyStatus))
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
	if r.UnhealthyTaintKey != "" {
		return r.UnhealthyTaintKey
	}
	return DefaultUnhealthyTaintKey
}

func (r *NodeConditionReconciler) event(node *corev1.Node, eventType, reason, msg string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(node, nil, eventType, reason, reason, "%s", msg)
}

// SetupWithManager registers the NodeConditionReconciler.
func (r *NodeConditionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("nodehealth-conditions")
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}).
		Named("nodehealth-conditions").
		Complete(r)
}
