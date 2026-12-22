//go:build contract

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

package contract

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
)

func TestContractFaultHandlingEnhancementsPolicyAndControllers(t *testing.T) {
	ctx := context.Background()
	if k8sClient == nil {
		t.Fatal("k8sClient not initialized")
	}
	cli := k8sClient

	// 1. Validate that the real API server accepts all new P0/P1 CRD fields on NodeHealthPolicy.
	minAffected := int32(3)
	maxDomPct := int32(30)
	minPrio := int32(500)
	maxConc := int32(1)
	maxAtt := int32(2)
	remEnabled := true
	reqDrained := false
	trigVerify := true

	pol := &nhv1alpha1.NodeHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "contract-p0p1-enhancements"},
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority: 200,
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"contract-suite": "p0p1"},
			},
			ConditionRules: []nhv1alpha1.ConditionPolicyRule{
				{
					Type:            "RDMALinkDown",
					UnhealthyStatus: "True",
					Action:          nhv1alpha1.ConditionActionUnhealthy,
					HoldDuration:    &metav1.Duration{Duration: 0},
				},
			},
			ExpectedAllocatable: &nhv1alpha1.ExpectedAllocatableSpec{
				Resources:    map[string]string{"nvidia.com/gpu": "8"},
				Action:       nhv1alpha1.ConditionActionUnhealthy,
				HoldDuration: &metav1.Duration{Duration: 0},
			},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(50)),
				MinAllowed:          new(int32(1)),
				DomainCorrelation: &nhv1alpha1.DomainCorrelationSpec{
					TopologyLabels:   []string{"network.scclabs.dev/tor"},
					Window:           &metav1.Duration{Duration: 2 * time.Minute},
					MinAffectedNodes: &minAffected,
					MaxDomainPercent: &maxDomPct,
					Cooldown:         &metav1.Duration{Duration: 5 * time.Minute},
				},
			},
			Drain: &nhv1alpha1.DrainSpec{
				Enabled:             new(true),
				PreDrainGracePeriod: &metav1.Duration{Duration: 30 * time.Second},
			},
			Failover: &nhv1alpha1.FailoverSpec{
				MinWorkloadPriority: &minPrio,
			},
			Remediation: &nhv1alpha1.RemediationSpec{
				Enabled:                       &remEnabled,
				RequireDrained:                &reqDrained,
				MaxConcurrent:                 &maxConc,
				MaxAttemptsPerWindow:          &maxAtt,
				Window:                        &metav1.Duration{Duration: 24 * time.Hour},
				TriggerVerifyAfterRemediation: &trigVerify,
				Steps: []nhv1alpha1.RemediationStep{
					{Action: nhv1alpha1.RemediationActionGPUReset, Timeout: &metav1.Duration{Duration: 5 * time.Minute}},
					{Action: nhv1alpha1.RemediationActionNodeReboot, Timeout: &metav1.Duration{Duration: 10 * time.Minute}},
				},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "gp-rdma",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:             "gp-rdma",
					Image:            "ghcr.io/scclabs/nodehealth-diag:v1",
					PeerMode:         "GoldenPeer",
					PeerFallbackMode: "FallbackLocal",
					PeerPort:         18515,
				}},
			},
		},
	}
	if err := cli.Create(ctx, pol); err != nil {
		t.Fatalf("create enhanced NodeHealthPolicy: %v", err)
	}
	t.Cleanup(func() { _ = cli.Delete(ctx, pol) })

	// 2. Compile policy in PolicyStore with security ceilings enabled and verify capacity-drift + remediation end-to-end.
	store := nodehealth.NewStaticPolicyStore(nodehealth.ResolvedPolicy{
		Budget: nodehealth.QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	})
	store.SetSecurityConfig(nodehealth.PolicySecurityConfig{
		EnableDrain:       true,
		EnableRemediation: true,
	})
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatalf("UpsertPolicy: %v", err)
	}

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "contract-p0p1-gpu-1",
			Labels: map[string]string{"contract-suite": "p0p1", "network.scclabs.dev/tor": "tor-contract-1"},
		},
	}
	if err := cli.Create(ctx, node); err != nil {
		t.Fatalf("create node: %v", err)
	}
	t.Cleanup(func() { _ = cli.Delete(ctx, node) })

	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	node.Status.Allocatable = corev1.ResourceList{
		corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("7"),
	}
	if err := cli.Status().Update(ctx, node); err != nil {
		t.Fatalf("update node status: %v", err)
	}
	store.UpdateNode(node)

	condRec := &nodehealth.NodeConditionReconciler{
		Client:        cli,
		Policies:      store,
		DomainTracker: nodehealth.NewDomainCorrelationTracker(),
	}
	if _, err := condRec.Reconcile(ctx, ctrl.Request{Name: node.Name}); err != nil {
		t.Fatalf("NodeConditionReconciler capacity drift: %v", err)
	}
	var got corev1.Node
	if err := cli.Get(ctx, types.NamespacedName{Name: node.Name}, &got); err != nil {
		t.Fatal(err)
	}
	if !nodehealth.HasTaint(&got, nodehealth.DefaultUnhealthyTaintKey) {
		t.Fatal("expected unhealthy taint from ExpectedAllocatable guard against real API server")
	}

	// 3. Run NodeRemediationReconciler against real API server -> requests GPUReset!
	remRec := &nodehealth.NodeRemediationReconciler{
		Client:   cli,
		Policies: store,
	}
	if _, err := remRec.Reconcile(ctx, ctrl.Request{Name: node.Name}); err != nil {
		t.Fatalf("NodeRemediationReconciler: %v", err)
	}
	if err := cli.Get(ctx, types.NamespacedName{Name: node.Name}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[nodehealth.RemediationActionAnnotation] != string(nhv1alpha1.RemediationActionGPUReset) ||
		got.Annotations[nodehealth.RemediationStateAnnotation] != nodehealth.RemediationStateRequested {
		t.Fatalf("expected remediation GPUReset/Requested, got action=%q state=%q",
			got.Annotations[nodehealth.RemediationActionAnnotation], got.Annotations[nodehealth.RemediationStateAnnotation])
	}
}
