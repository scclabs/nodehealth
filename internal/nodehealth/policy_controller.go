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
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const defaultPolicyStatusRefresh = 30 * time.Second

// +kubebuilder:rbac:groups=nodehealth.scclabs.dev,resources=nodehealthpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=nodehealth.scclabs.dev,resources=nodehealthpolicies/status,verbs=get;update;patch

// NodeHealthPolicyReconciler compiles NodeHealthPolicy CRs into PolicyStore
// and keeps each policy's live pool and budget status counters up to date.
type NodeHealthPolicyReconciler struct {
	client.Client

	// Policies stores compiled NodeHealthPolicies and per-policy PoolTrackers.
	Policies *PolicyStore

	// Shard restricts status writes in active-active multi-shard deployments to
	// Shard.ID == 0 while still compiling and reindexing policies on every shard.
	Shard ShardConfig

	// StatusRefreshInterval controls periodic status requeuing (defaults to 30s).
	StatusRefreshInterval time.Duration

	// Now returns the current time; defaults to time.Now when nil.
	Now func() time.Time

	lastVersion sync.Map // policyName (string) -> uint64 statsVersion
}

func (r *NodeHealthPolicyReconciler) shouldWriteStatus() bool {
	return !r.Shard.Enabled() || r.Shard.ID == 0
}

func (r *NodeHealthPolicyReconciler) reindexPolicies(ctx context.Context) error {
	if r.Policies.ReindexFromStore() {
		return nil
	}
	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList); err != nil {
		return err
	}
	r.Policies.ReindexNodes(nodeList.Items)
	return nil
}

// Reconcile compiles a NodeHealthPolicy into PolicyStore and updates its status.
func (r *NodeHealthPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var policy nhv1alpha1.NodeHealthPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		if apierrors.IsNotFound(err) {
			r.lastVersion.Delete(req.Name)
			if r.Policies != nil {
				r.Policies.DeletePolicy(req.Name)
				if r.Policies.NeedsReindex() {
					if listErr := r.reindexPolicies(ctx); listErr != nil {
						logger.Error(listErr, "Failed to reindex Nodes after NodeHealthPolicy deletion", "policy", req.Name)
						return ctrl.Result{}, listErr
					}
				}
			}
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if r.Policies == nil {
		return ctrl.Result{}, nil
	}

	needsReindex, err := r.Policies.UpsertPolicyChanged(&policy)
	if err != nil {
		r.lastVersion.Delete(policy.Name)
		logger.Error(err, "Failed to compile NodeHealthPolicy", "policy", policy.Name)
		if !r.shouldWriteStatus() {
			return ctrl.Result{}, nil
		}
		origStatus := policy.Status.DeepCopy()
		reason := "InvalidSpec"
		if _, ok := errors.AsType[*SecurityPolicyError](err); ok {
			reason = "SecurityPolicyViolation"
		}
		policy.Status.ObservedGeneration = policy.Generation
		meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
			Type:               conditionTypeReady,
			Status:             metav1.ConditionFalse,
			Reason:             reason,
			Message:            err.Error(),
			ObservedGeneration: policy.Generation,
			LastTransitionTime: metav1.NewTime(r.now()),
		})
		if !equality.Semantic.DeepEqual(origStatus, &policy.Status) {
			if updateErr := r.Status().Update(ctx, &policy); updateErr != nil {
				return ctrl.Result{}, updateErr
			}
		}
		return ctrl.Result{}, nil
	}

	needsReindex = needsReindex || r.Policies.NeedsReindex()

	if !needsReindex {
		if !r.shouldWriteStatus() {
			return ctrl.Result{}, nil
		}
		curVer := r.Policies.StatsVersion()
		if prev, ok := r.lastVersion.Load(policy.Name); ok && prev.(uint64) == curVer && policy.Status.ObservedGeneration == policy.Generation {
			return ctrl.Result{RequeueAfter: r.statusRefreshInterval()}, nil
		}
	}

	if needsReindex {
		if listErr := r.reindexPolicies(ctx); listErr != nil {
			return ctrl.Result{}, listErr
		}
	}

	if !r.shouldWriteStatus() {
		return ctrl.Result{}, nil
	}

	curVer := r.Policies.StatsVersion()
	origStatus := policy.Status.DeepCopy()
	stats := r.Policies.PolicyPoolDetailedStats(policy.Name)
	policy.Status.PoolNodes = int32(stats.PoolNodes)
	policy.Status.QuarantinedNodes = int32(stats.Quarantined)
	policy.Status.UnhealthyNodes = int32(stats.Unhealthy)
	policy.Status.SuspectedNodes = int32(stats.Suspected)
	policy.Status.BudgetLimit = int32(stats.BudgetLimit)
	policy.Status.SuspectedBudgetLimit = int32(stats.SuspectedBudgetLimit)
	policy.Status.ObservedGeneration = policy.Generation
	var msg string
	if stats.SuspectedCapped {
		msg = fmt.Sprintf(
			"policy active for %d pool nodes (%d quarantined: %d unhealthy, %d suspected; budget limit %d, suspected limit %d)",
			stats.PoolNodes, stats.Quarantined, stats.Unhealthy, stats.Suspected, stats.BudgetLimit, stats.SuspectedBudgetLimit)
	} else {
		msg = fmt.Sprintf("policy active for %d pool nodes (%d quarantined, budget limit %d)",
			stats.PoolNodes, stats.Quarantined, stats.BudgetLimit)
	}
	if r.Shard.Enabled() {
		msg = fmt.Sprintf("shard 0/%d: %s", r.Shard.Count, msg)
	}
	meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
		Type:               conditionTypeReady,
		Status:             metav1.ConditionTrue,
		Reason:             "Reconciled",
		Message:            msg,
		ObservedGeneration: policy.Generation,
		LastTransitionTime: metav1.NewTime(r.now()),
	})

	if !equality.Semantic.DeepEqual(origStatus, &policy.Status) {
		if err := r.Status().Update(ctx, &policy); err != nil {
			return ctrl.Result{}, err
		}
		logger.Info("Updated NodeHealthPolicy status",
			"policy", policy.Name,
			"poolNodes", stats.PoolNodes,
			"quarantinedNodes", stats.Quarantined,
			"unhealthyNodes", stats.Unhealthy,
			"suspectedNodes", stats.Suspected,
			"budgetLimit", stats.BudgetLimit,
			"suspectedBudgetLimit", stats.SuspectedBudgetLimit)
	}
	r.lastVersion.Store(policy.Name, curVer)

	return ctrl.Result{RequeueAfter: r.statusRefreshInterval()}, nil
}

func (r *NodeHealthPolicyReconciler) statusRefreshInterval() time.Duration {
	if r.StatusRefreshInterval > 0 {
		return r.StatusRefreshInterval
	}
	return defaultPolicyStatusRefresh
}

func (r *NodeHealthPolicyReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// SetupWithManager registers the NodeHealthPolicyReconciler.
func (r *NodeHealthPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&nhv1alpha1.NodeHealthPolicy{}).
		WithOptions(controller.Options{
			RateLimiter: DefaultControllerRateLimiter(),
		}).
		Named("nodehealth-policies").
		Complete(r)
}
