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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
)

const (
	testNodeGPU01  = "gpu-01"
	testNodeGPU02  = "gpu-02"
	flagReason     = "--reason"
	cmdStatus      = "status"
	cmdExempt      = "exempt"
	cmdVerify      = "verify"
	cmdPatrol      = "patrol"
	cmdRetry       = "retry"
	cmdReport      = "report"
	flagWatch      = "--watch"
	flagTimeout    = "--timeout"
	watchTimeout10 = "10s"
	testNodeGPU03  = "gpu-03"
	testPolicyH100 = "h100-pool"
	outputJSON     = "json"
)

func TestKubectlPluginStatusVerifyExemptReportAndVersion(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	pol := &nhv1alpha1.NodeHealthPolicy{
		Name: testPolicyH100,
		Spec: nhv1alpha1.NodeHealthPolicySpec{Priority: 100},
		Status: nhv1alpha1.NodeHealthPolicyStatus{
			PoolNodes:            16,
			QuarantinedNodes:     1,
			UnhealthyNodes:       1,
			SuspectedNodes:       0,
			BudgetLimit:          2,
			SuspectedBudgetLimit: 1,
			Conditions: []metav1.Condition{{
				Type:   "Ready",
				Status: metav1.ConditionTrue,
			}},
		},
	}
	node1 := &corev1.Node{
		Name: testNodeGPU01,
		Annotations: map[string]string{
			nodehealth.QuarantineReasonAnnotation: "GPUXidError=True",
			nodehealth.QuarantineSourceAnnotation: "L1/condition",
			nodehealth.DrainStateAnnotation:       nodehealth.DrainStateDrained,
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    nodehealth.DefaultUnhealthyTaintKey,
				Value:  nodehealth.TaintValueTrue,
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
	}
	node2 := &corev1.Node{Name: testNodeGPU02}

	cl := fake.NewClientBuilder().
		WithScheme(buildScheme()).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}, &nhv1alpha1.NodeHealthPolicy{}).
		WithObjects(pol, node1, node2).
		Build()
	factory := func(kc, _ string) (client.Client, error) {
		if kc == "fail" {
			return nil, errors.New("boom")
		}
		return cl, nil
	}

	t.Run("version", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"version"}, factory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("version failed: %v", err)
		}
		if !strings.Contains(out.String(), "commit=") {
			t.Fatalf("unexpected version output: %q", out.String())
		}
	})

	t.Run("factory error propagates", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"--kubeconfig", "fail", cmdStatus},
			factory, &out, &errBuf, nowFn); err == nil {
			t.Fatal("expected factory error")
		}
	})

	t.Run("status", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{cmdStatus}, factory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("status failed: %v", err)
		}
		got := out.String()
		wantTokens := []string{
			testPolicyH100, "SUSPECTED_LIMIT", testNodeGPU01, "unhealthy", "GPUXidError=True", "Drained",
		}
		for _, want := range wantTokens {
			if !strings.Contains(got, want) {
				t.Fatalf("status output missing %q:\n%s", want, got)
			}
		}
		if strings.Contains(got, testNodeGPU02) {
			t.Fatalf("healthy non-exempt node %s should not appear in quarantined table:\n%s", testNodeGPU02, got)
		}
	})

	t.Run("exempt add and remove", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{cmdExempt, testNodeGPU02}, factory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("exempt add failed: %v", err)
		}
		var n corev1.Node
		if err := cl.Get(context.Background(), types.NamespacedName{Name: testNodeGPU02}, &n); err != nil {
			t.Fatal(err)
		}
		if !nodehealth.IsExemptNode(&n) {
			t.Fatalf("expected %s exempt after add", testNodeGPU02)
		}

		out.Reset()
		args := []string{cmdExempt, "--remove", testNodeGPU02}
		if err := run(context.Background(), args, factory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("exempt remove failed: %v", err)
		}
		if err := cl.Get(context.Background(), types.NamespacedName{Name: testNodeGPU02}, &n); err != nil {
			t.Fatal(err)
		}
		if nodehealth.IsExemptNode(&n) {
			t.Fatalf("expected %s exemption removed", testNodeGPU02)
		}
	})

	t.Run("verify creates action=Verify NodeReport", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		args := []string{cmdVerify, flagReason, "HardwareSwapped", testNodeGPU01}
		if err := run(context.Background(), args, factory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("verify failed: %v", err)
		}
		var reps nhv1alpha1.NodeReportList
		if err := cl.List(context.Background(), &reps); err != nil {
			t.Fatal(err)
		}
		if len(reps.Items) != 1 || reps.Items[0].Spec.Action != nhv1alpha1.ActionVerify ||
			reps.Items[0].Spec.Reason != "HardwareSwapped" {
			t.Fatalf("unexpected Verify NodeReports: %+v", reps.Items)
		}
	})

	t.Run("report creates Suspected NodeReport and rejects bad severity", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		args := []string{cmdReport, flagReason, "NCCLTimeout", "--task-ref", "ml/job-1", testNodeGPU02}
		if err := run(context.Background(), args, factory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("report failed: %v", err)
		}
		badArgs := []string{cmdReport, flagReason, "X", "--severity", "Bogus", testNodeGPU02}
		if err := run(context.Background(), badArgs, factory, &out, &errBuf, nowFn); err == nil {
			t.Fatal("expected invalid severity error")
		}
		badSkip := []string{cmdReport, testNodeGPU02, flagReason, "X", "--severity", "Suspected", "--skip-diagnostic"}
		if err := run(context.Background(), badSkip, factory, &out, &errBuf, nowFn); err == nil {
			t.Fatal("expected error for Suspected with --skip-diagnostic")
		}
	})
}

func TestKubectlPluginInterspersedJSONLongNameAndWatchRetry(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	pol := &nhv1alpha1.NodeHealthPolicy{
		Name: testPolicyH100,
		Spec: nhv1alpha1.NodeHealthPolicySpec{Priority: 100},
		Status: nhv1alpha1.NodeHealthPolicyStatus{
			PoolNodes:            16,
			QuarantinedNodes:     1,
			UnhealthyNodes:       1,
			SuspectedNodes:       0,
			BudgetLimit:          2,
			SuspectedBudgetLimit: 1,
			Conditions: []metav1.Condition{{
				Type:   "Ready",
				Status: metav1.ConditionTrue,
			}},
		},
	}
	node1 := &corev1.Node{
		Name: testNodeGPU01,
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    nodehealth.DefaultUnhealthyTaintKey,
				Value:  nodehealth.TaintValueTrue,
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
	}
	node2 := &corev1.Node{Name: testNodeGPU02}

	cl := fake.NewClientBuilder().
		WithScheme(buildScheme()).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}, &nhv1alpha1.NodeHealthPolicy{}).
		WithObjects(pol, node1, node2).
		Build()
	factory := func(_, _ string) (client.Client, error) { return cl, nil }

	t.Run("interspersed flags after positional node name work as documented", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		// Matches docs/configuration.md exact syntax: `kubectl nodehealth report <node> --reason ...`
		if err := run(context.Background(), []string{
			cmdReport, testNodeGPU02, flagReason, "SlowNode", "--task-ref", "ml/job-interspersed",
		}, factory, &out, &errBuf, func() time.Time { return now.Add(time.Minute) }); err != nil {
			t.Fatalf("interspersed report failed: %v", err)
		}
		if err := run(context.Background(), []string{cmdExempt, testNodeGPU02, "--remove"},
			factory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("interspersed exempt failed: %v", err)
		}
	})

	t.Run("status supports -o json and -l label selector", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		statusJSONArgs := []string{cmdStatus, "-o", outputJSON}
		if err := run(context.Background(), statusJSONArgs, factory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("status -o json failed: %v", err)
		}
		var decoded statusOutput
		if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
			t.Fatalf("unmarshal status json: %v\n%s", err, out.String())
		}
		if len(decoded.Policies) != 1 || decoded.Policies[0].SuspectedBudgetLimit != 1 ||
			len(decoded.Nodes) != 1 || decoded.Nodes[0].Node != testNodeGPU01 {
			t.Fatalf("unexpected status json output: %+v", decoded)
		}
	})

	t.Run("long node name preserves timestamp and avoids collisions", func(t *testing.T) {
		longNode := "ip-10-243-145-103.us-west-2.compute.internal.gpu-pool-alpha"
		var out1, out2, errBuf bytes.Buffer
		if err := run(context.Background(), []string{cmdVerify, longNode, flagReason, "PostRepair"},
			factory, &out1, &errBuf, func() time.Time { return now }); err != nil {
			t.Fatalf("first verify on long node failed: %v", err)
		}
		if err := run(context.Background(), []string{cmdVerify, longNode, flagReason, "PostRepair"},
			factory, &out2, &errBuf, func() time.Time { return now.Add(5 * time.Second) }); err != nil {
			t.Fatalf("second verify on long node failed (timestamp collision): %v", err)
		}
		if out1.String() == out2.String() {
			t.Fatalf("expected distinct report names for distinct timestamps, got identical output %q", out1.String())
		}
	})

	t.Run("verify --watch retries transient Get error until Cleared", func(t *testing.T) {
		var getCalls atomic.Int32
		flakyClient := fake.NewClientBuilder().
			WithScheme(buildScheme()).
			WithStatusSubresource(&nhv1alpha1.NodeReport{}).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(
					ctx context.Context,
					c client.WithWatch,
					key client.ObjectKey,
					obj client.Object,
					opts ...client.GetOption,
				) error {
					call := getCalls.Add(1)
					if call == 1 {
						return errors.New("transient network timeout")
					}
					if err := c.Get(ctx, key, obj, opts...); err != nil {
						return err
					}
					if rep, ok := obj.(*nhv1alpha1.NodeReport); ok {
						rep.Status.Phase = nhv1alpha1.ReportPhaseCleared
						rep.Status.Message = "verified healthy"
					}
					return nil
				},
			}).
			Build()
		flakyFactory := func(_, _ string) (client.Client, error) { return flakyClient, nil }

		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{cmdVerify, testNodeGPU01, flagWatch, flagTimeout, watchTimeout10},
			flakyFactory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("verify --watch failed after transient error: %v", err)
		}
		if !strings.Contains(errBuf.String(), "transient") || !strings.Contains(out.String(), "Phase=Cleared") {
			t.Fatalf("expected transient warning and Cleared output, stdout=%q stderr=%q", out.String(), errBuf.String())
		}
	})

	t.Run("patrol creates action=Patrol NodeReport with default and custom reasons", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{cmdPatrol, testNodeGPU02},
			factory, &out, &errBuf, func() time.Time { return now.Add(2 * time.Minute) }); err != nil {
			t.Fatalf("default patrol failed: %v", err)
		}
		if !strings.Contains(out.String(), "Created Patrol NodeReport") {
			t.Fatalf("unexpected patrol output: %q", out.String())
		}

		out.Reset()
		if err := run(context.Background(), []string{cmdPatrol, testNodeGPU02, flagReason, "CustomPatrol"},
			factory, &out, &errBuf, func() time.Time { return now.Add(3 * time.Minute) }); err != nil {
			t.Fatalf("custom patrol failed: %v", err)
		}

		var reps nhv1alpha1.NodeReportList
		if err := cl.List(context.Background(), &reps); err != nil {
			t.Fatal(err)
		}
		patrolReasons := map[string]bool{}
		for _, rep := range reps.Items {
			if rep.Spec.Action == nhv1alpha1.ActionPatrol {
				patrolReasons[rep.Spec.Reason] = true
			}
		}
		if !patrolReasons["IdlePatrol"] || !patrolReasons["CustomPatrol"] {
			t.Fatalf("expected IdlePatrol and CustomPatrol reports, got %+v", patrolReasons)
		}
	})

	t.Run("patrol --watch returns error when phase is ConfirmedUnhealthy", func(t *testing.T) {
		failFactory := watchPhaseFactory(nhv1alpha1.ReportPhaseConfirmedUnhealthy, "patrol failed")
		var out, errBuf bytes.Buffer
		err := run(context.Background(), []string{cmdPatrol, testNodeGPU02, flagWatch, flagTimeout, watchTimeout10},
			failFactory, &out, &errBuf, nowFn)
		if err == nil || !strings.Contains(err.Error(), "patrol ended in phase ConfirmedUnhealthy") {
			t.Fatalf("expected ConfirmedUnhealthy patrol error, got: %v", err)
		}
	})
}

func watchPhaseFactory(phase nhv1alpha1.NodeReportPhase, message string) clientFactory {
	cl := fake.NewClientBuilder().
		WithScheme(buildScheme()).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(
				ctx context.Context,
				c client.WithWatch,
				key client.ObjectKey,
				obj client.Object,
				opts ...client.GetOption,
			) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if rep, ok := obj.(*nhv1alpha1.NodeReport); ok {
					rep.Status.Phase = phase
					rep.Status.Message = message
				}
				return nil
			},
		}).
		Build()
	return func(_, _ string) (client.Client, error) { return cl, nil }
}

func TestKubectlPluginRetryAndInconclusiveWatch(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	node1 := &corev1.Node{
		Name: testNodeGPU01,
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    nodehealth.DefaultUnhealthyTaintKey,
				Value:  nodehealth.TaintValueTrue,
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
	}

	t.Run("status surfaces manualIntervention and retry clears hold and creates report", func(t *testing.T) {
		suspectedNode := &corev1.Node{
			Name: testNodeGPU03,
			Annotations: map[string]string{
				nodehealth.QuarantineReasonAnnotation:   "NCCLTimeout",
				nodehealth.ManualInterventionAnnotation: nodehealth.ReasonDiagnosticImagePullFailed,
			},
			Spec: corev1.NodeSpec{
				Taints: []corev1.Taint{{
					Key:    nodehealth.DefaultSuspectedTaintKey,
					Value:  nodehealth.TaintValueTrue,
					Effect: corev1.TaintEffectNoSchedule,
				}},
			},
		}
		retryClient := fake.NewClientBuilder().
			WithScheme(buildScheme()).
			WithStatusSubresource(&nhv1alpha1.NodeReport{}).
			WithObjects(node1, suspectedNode).
			Build()
		retryFactory := func(_, _ string) (client.Client, error) { return retryClient, nil }

		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{cmdStatus, "-o", outputJSON},
			retryFactory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("status json failed: %v", err)
		}
		var decoded statusOutput
		if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
			t.Fatalf("unmarshal status json: %v", err)
		}
		found := false
		for _, n := range decoded.Nodes {
			if n.Node == testNodeGPU03 && n.ManualIntervention == nodehealth.ReasonDiagnosticImagePullFailed {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected %s manualIntervention in status output, got %+v", testNodeGPU03, decoded.Nodes)
		}

		// Retry on unhealthy node should direct operator to verify.
		out.Reset()
		if err := run(context.Background(), []string{cmdRetry, testNodeGPU01},
			retryFactory, &out, &errBuf, nowFn); err == nil || !strings.Contains(err.Error(), "verify") {
			t.Fatalf("expected error directing to verify for unhealthy node, got: %v", err)
		}

		// Retry on suspected node clears annotation and submits diagnostic NodeReport.
		out.Reset()
		if err := run(context.Background(), []string{cmdRetry, testNodeGPU03, flagReason, "ImageFixed"},
			retryFactory, &out, &errBuf, nowFn); err != nil {
			t.Fatalf("retry failed: %v", err)
		}
		var updatedNode corev1.Node
		if err := retryClient.Get(context.Background(), types.NamespacedName{Name: testNodeGPU03}, &updatedNode); err != nil {
			t.Fatal(err)
		}
		if nodehealth.NeedsManualIntervention(&updatedNode) {
			t.Fatalf("expected manual intervention annotation cleared, got %v", updatedNode.Annotations)
		}
		var reps nhv1alpha1.NodeReportList
		if err := retryClient.List(context.Background(), &reps); err != nil {
			t.Fatal(err)
		}
		if len(reps.Items) != 1 || reps.Items[0].Spec.Severity != nhv1alpha1.SeverityConfirmed ||
			reps.Items[0].Spec.SkipDiagnostic || reps.Items[0].Spec.Reason != "ImageFixed" {
			t.Fatalf("unexpected retry NodeReports: %+v", reps.Items)
		}
	})

	t.Run("verify --watch exits immediately on Inconclusive phase", func(t *testing.T) {
		incFactory := watchPhaseFactory(nhv1alpha1.ReportPhaseInconclusive, "image pull failed")
		var out, errBuf bytes.Buffer
		err := run(context.Background(), []string{cmdVerify, testNodeGPU01, flagWatch, flagTimeout, watchTimeout10},
			incFactory, &out, &errBuf, nowFn)
		if err == nil || !strings.Contains(err.Error(), "verification ended in phase Inconclusive") {
			t.Fatalf("expected Inconclusive error, got: %v", err)
		}
	})
}

func TestKubectlPluginStandbyRetryGuardAndExemptValidation(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	standbyNode := &corev1.Node{
		Name: "gpu-standby-01",
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    nodehealth.DefaultStandbyTaintKey,
				Value:  nodehealth.TaintValueTrue,
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
	}
	reservedNode := &corev1.Node{
		Name: "gpu-reserved-01",
		Annotations: map[string]string{
			nodehealth.ReservedUntilAnnotation: "2026-12-22T12:10:00Z",
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    nodehealth.DefaultReservedTaintKey,
				Value:  "deadbeef01234567",
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
	}
	healthyNode := &corev1.Node{Name: testNodeGPU02}

	cl := fake.NewClientBuilder().
		WithScheme(buildScheme()).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(standbyNode, reservedNode, healthyNode).
		Build()
	f := func(_, _ string) (client.Client, error) { return cl, nil }

	var out, errBuf bytes.Buffer
	if err := run(context.Background(), []string{cmdStatus, "-o", outputJSON}, f, &out, &errBuf, nowFn); err != nil {
		t.Fatalf("status json failed: %v", err)
	}
	var decoded statusOutput
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("unmarshal status json: %v", err)
	}
	var sawStandby, sawReserved bool
	for _, n := range decoded.Nodes {
		if n.Node == "gpu-standby-01" && n.State == "standby" {
			sawStandby = true
		}
		if n.Node == "gpu-reserved-01" && n.State == "reserved" &&
			n.ReservedFor == "deadbeef01234567" && n.ReservedUntil == "2026-12-22T12:10:00Z" {
			sawReserved = true
		}
	}
	if !sawStandby || !sawReserved {
		t.Fatalf("expected standby and reserved nodes in status output, got %+v", decoded.Nodes)
	}

	// Retry on healthy node fails without --force, succeeds with --force.
	out.Reset()
	if err := run(context.Background(), []string{cmdRetry, testNodeGPU02}, f, &out, &errBuf, nowFn); err == nil {
		t.Fatal("expected retry to reject healthy node without --force")
	}
	retryForceArgs := []string{cmdRetry, "--force", testNodeGPU02}
	if err := run(context.Background(), retryForceArgs, f, &out, &errBuf, nowFn); err != nil {
		t.Fatalf("expected retry --force to succeed, got: %v", err)
	}

	// Exempt rejects invalid DNS-1123 node name.
	if err := run(context.Background(), []string{cmdExempt, "INVALID_NODE!"}, f, &out, &errBuf, nowFn); err == nil {
		t.Fatal("expected exempt to reject invalid node name")
	}

	// H17/L4: --help exits cleanly (nil error), status rejects unexpected positional args,
	// and retry inherits QuarantineReasonAnnotation while rejecting empty explicit --reason before mutating Node.
	out.Reset()
	errBuf.Reset()
	if err := run(context.Background(), []string{"--help"}, f, &out, &errBuf, nowFn); err != nil {
		t.Fatalf("expected --help to return nil error, got: %v", err)
	}
	if err := run(context.Background(), []string{cmdStatus, "unexpected-node"}, f, &out, &errBuf, nowFn); err == nil {
		t.Fatal("expected status to reject unexpected positional arguments")
	}
	const retryInheritNode = "gpu-retry-inherit"
	susNode := &corev1.Node{
		Name: retryInheritNode,
		Annotations: map[string]string{
			nodehealth.ManualInterventionAnnotation: "DiagnosticImagePullFailed",
			nodehealth.QuarantineReasonAnnotation:   "RDMADegraded",
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    nodehealth.DefaultSuspectedTaintKey,
				Value:  "true",
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
	}
	retryInheritClient := fake.NewClientBuilder().WithScheme(buildScheme()).WithObjects(susNode).Build()
	retryInheritFactory := func(_, _ string) (client.Client, error) { return retryInheritClient, nil }
	if err := run(context.Background(), []string{cmdRetry, retryInheritNode, "--reason", "  "},
		retryInheritFactory, &out, &errBuf, nowFn); err == nil {
		t.Fatal("expected retry to reject empty explicit --reason")
	}
	var unchanged corev1.Node
	if err := retryInheritClient.Get(
		context.Background(), types.NamespacedName{Name: retryInheritNode}, &unchanged,
	); err != nil {
		t.Fatal(err)
	}
	if !nodehealth.NeedsManualIntervention(&unchanged) {
		t.Fatal("empty --reason must fail BEFORE clearing ManualInterventionAnnotation")
	}
	if err := run(context.Background(), []string{cmdRetry, retryInheritNode},
		retryInheritFactory, &out, &errBuf, nowFn); err != nil {
		t.Fatalf("expected retry with inherited reason to succeed, got: %v", err)
	}
	var inheritReps nhv1alpha1.NodeReportList
	if err := retryInheritClient.List(context.Background(), &inheritReps); err != nil {
		t.Fatal(err)
	}
	if len(inheritReps.Items) != 1 || inheritReps.Items[0].Spec.Reason != "RDMADegraded" {
		t.Fatalf("expected retry to inherit QuarantineReasonAnnotation=RDMADegraded, got %+v", inheritReps.Items)
	}
}
