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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

var k8sClient client.Client

func TestMain(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) int {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		fmt.Fprintln(os.Stderr, "KUBEBUILDER_ASSETS is not set; run through `make test-contract`")
		return 1
	}
	ctrl.SetLogger(logr.Discard())
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to start envtest:", err)
		return 1
	}
	envCfg = cfg
	defer func() { _ = env.Stop() }()

	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(nhv1alpha1.AddToScheme(s))
	k8sClient, err = client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to build client:", err)
		return 1
	}
	return m.Run()
}

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return c
}

const (
	kindNodeReport         = "NodeReport"
	kindNodeHealthPolicy   = "NodeHealthPolicy"
	fieldAPIVersion        = "apiVersion"
	fieldKind              = "kind"
	fieldMetadata          = "metadata"
	fieldName              = "name"
	fieldSpec              = "spec"
	fieldBudget            = "budget"
	fieldNodeName          = "nodeName"
	fieldReason            = "reason"
	fieldAction            = "action"
	fieldMaxUnhealthyPct   = "maxUnhealthyPercent"
	defaultedReportName    = "defaulted-report"
	gpuPoolPolicyName      = "gpu-pool-policy"
	nodeGN1                = "gn-1"
	nodeGN10               = "gn-10"
	reasonNCCLTimeout      = "NCCLTimeout"
	reasonPostRepairVerify = "PostRepairVerify"
)

func makeUnstructured(kind, name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		fieldAPIVersion: nhv1alpha1.GroupVersion.String(),
		fieldKind:       kind,
		fieldMetadata:   map[string]any{fieldName: name},
		fieldSpec:       spec,
	}}
}

func TestNodeReportDefaultsAndValidation(t *testing.T) {
	u := makeUnstructured(kindNodeReport, defaultedReportName, map[string]any{
		fieldNodeName: nodeGN1,
		fieldReason:   reasonNCCLTimeout,
	})
	if err := k8sClient.Create(ctx(t), u); err != nil {
		t.Fatalf("create minimal NodeReport: %v", err)
	}
	var got nhv1alpha1.NodeReport
	if err := k8sClient.Get(ctx(t), client.ObjectKey{Name: defaultedReportName}, &got); err != nil {
		t.Fatalf("get NodeReport: %v", err)
	}
	if got.Spec.Severity != nhv1alpha1.SeveritySuspected {
		t.Fatalf("spec.severity defaulted to %q, want Suspected", got.Spec.Severity)
	}

	rejects := []struct {
		name string
		spec map[string]any
	}{
		{"empty nodeName", map[string]any{fieldNodeName: "", fieldReason: reasonNCCLTimeout}},
		{"invalid nodeName uppercase", map[string]any{fieldNodeName: "GN-1", fieldReason: reasonNCCLTimeout}},
		{"invalid nodeName slash", map[string]any{fieldNodeName: "ns/gn-1", fieldReason: reasonNCCLTimeout}},
		{"empty reason", map[string]any{fieldNodeName: nodeGN1, fieldReason: ""}},
		{"invalid severity", map[string]any{fieldNodeName: nodeGN1, fieldReason: "Xid", "severity": "Critical"}},
		{
			"evidence too long",
			map[string]any{fieldNodeName: nodeGN1, fieldReason: "Xid", "evidence": strings.Repeat("x", 2049)},
		},
	}
	for i, tc := range rejects {
		t.Run(tc.name, func(t *testing.T) {
			bad := makeUnstructured(kindNodeReport, fmt.Sprintf("bad-%d", i), tc.spec)
			err := k8sClient.Create(ctx(t), bad)
			if err == nil || !apierrors.IsInvalid(err) {
				t.Fatalf("got err = %v, want Invalid", err)
			}
		})
	}

	// Verify spec immutability prevents cross-node tampering or severity escalation after creation.
	got.Spec.NodeName = "gn-2"
	if err := k8sClient.Update(ctx(t), &got); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("expected Invalid error when mutating spec.nodeName, got %v", err)
	}
	// Re-fetch and verify status updates still succeed.
	if err := k8sClient.Get(ctx(t), client.ObjectKey{Name: defaultedReportName}, &got); err != nil {
		t.Fatalf("re-get NodeReport: %v", err)
	}
	got.Status.Phase = nhv1alpha1.ReportPhasePending
	if err := k8sClient.Status().Update(ctx(t), &got); err != nil {
		t.Fatalf("status update failed on immutable-spec NodeReport: %v", err)
	}
}

func TestNodeReportActionValidationAndImmutability(t *testing.T) {
	// Default action is Report when omitted.
	uDefault := makeUnstructured(kindNodeReport, "action-default-report", map[string]any{
		fieldNodeName: nodeGN10,
		fieldReason:   reasonNCCLTimeout,
	})
	if err := k8sClient.Create(ctx(t), uDefault); err != nil {
		t.Fatalf("create default-action NodeReport: %v", err)
	}
	var gotDefault nhv1alpha1.NodeReport
	if err := k8sClient.Get(ctx(t), client.ObjectKey{Name: "action-default-report"}, &gotDefault); err != nil {
		t.Fatalf("get default-action NodeReport: %v", err)
	}
	if gotDefault.Spec.Action != nhv1alpha1.ActionReport {
		t.Fatalf("spec.action defaulted to %q, want Report", gotDefault.Spec.Action)
	}

	// Explicit action: Report, action: Verify, and action: Patrol are accepted.
	for _, tc := range []struct {
		name   string
		action string
		reason string
	}{
		{"action-explicit-report", string(nhv1alpha1.ActionReport), reasonPostRepairVerify},
		{"action-explicit-verify", string(nhv1alpha1.ActionVerify), reasonPostRepairVerify},
		{"action-explicit-patrol", string(nhv1alpha1.ActionPatrol), "IdlePatrol"},
	} {
		u := makeUnstructured(kindNodeReport, tc.name, map[string]any{
			fieldNodeName: nodeGN10,
			fieldReason:   tc.reason,
			fieldAction:   tc.action,
		})
		if err := k8sClient.Create(ctx(t), u); err != nil {
			t.Fatalf("create NodeReport with action=%s: %v", tc.action, err)
		}
	}

	// action: Patrol with skipDiagnostic, taskRef, or severity=Confirmed is rejected by CEL.
	for _, tc := range []struct {
		name string
		spec map[string]any
	}{
		{
			name: "action-patrol-skip",
			spec: map[string]any{
				fieldNodeName:    nodeGN10,
				fieldReason:      "IdlePatrol",
				fieldAction:      string(nhv1alpha1.ActionPatrol),
				"skipDiagnostic": true,
			},
		},
		{
			name: "action-patrol-taskref",
			spec: map[string]any{
				fieldNodeName: nodeGN10,
				fieldReason:   "IdlePatrol",
				fieldAction:   string(nhv1alpha1.ActionPatrol),
				"taskRef":     "ml/job-1",
			},
		},
		{
			name: "action-patrol-confirmed",
			spec: map[string]any{
				fieldNodeName: nodeGN10,
				fieldReason:   "IdlePatrol",
				fieldAction:   string(nhv1alpha1.ActionPatrol),
				"severity":    string(nhv1alpha1.SeverityConfirmed),
			},
		},
	} {
		u := makeUnstructured(kindNodeReport, tc.name, tc.spec)
		if err := k8sClient.Create(ctx(t), u); err == nil || !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for %s, got %v", tc.name, err)
		}
	}

	// action: Verify with skipDiagnostic: true is rejected by CEL validation.
	badVerifySkip := makeUnstructured(kindNodeReport, "action-verify-skip", map[string]any{
		fieldNodeName:    nodeGN10,
		fieldReason:      reasonPostRepairVerify,
		fieldAction:      string(nhv1alpha1.ActionVerify),
		"skipDiagnostic": true,
	})
	if err := k8sClient.Create(ctx(t), badVerifySkip); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("expected Invalid error for action=Verify with skipDiagnostic=true, got %v", err)
	}

	// action: Verify with taskRef or severity=Confirmed is rejected by CEL validation.
	badVerifyTaskRef := makeUnstructured(kindNodeReport, "action-verify-taskref", map[string]any{
		fieldNodeName: nodeGN10,
		fieldReason:   reasonPostRepairVerify,
		fieldAction:   string(nhv1alpha1.ActionVerify),
		"taskRef":     "ml/job-1",
	})
	if err := k8sClient.Create(ctx(t), badVerifyTaskRef); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("expected Invalid error for action=Verify with taskRef, got %v", err)
	}
	badVerifySeverity := makeUnstructured(kindNodeReport, "action-verify-confirmed", map[string]any{
		fieldNodeName: nodeGN10,
		fieldReason:   reasonPostRepairVerify,
		fieldAction:   string(nhv1alpha1.ActionVerify),
		"severity":    string(nhv1alpha1.SeverityConfirmed),
	})
	if err := k8sClient.Create(ctx(t), badVerifySeverity); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("expected Invalid error for action=Verify with severity=Confirmed, got %v", err)
	}

	// severity: Suspected with skipDiagnostic: true is rejected by CEL validation.
	badSuspectedSkip := makeUnstructured(kindNodeReport, "suspected-skip-diag", map[string]any{
		fieldNodeName:    nodeGN10,
		fieldReason:      reasonNCCLTimeout,
		"severity":       string(nhv1alpha1.SeveritySuspected),
		"skipDiagnostic": true,
	})
	if err := k8sClient.Create(ctx(t), badSuspectedSkip); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("expected Invalid error for severity=Suspected with skipDiagnostic=true, got %v", err)
	}

	// Invalid action enum value is rejected.
	badAction := makeUnstructured(kindNodeReport, "action-invalid", map[string]any{
		fieldNodeName: nodeGN10,
		fieldReason:   reasonNCCLTimeout,
		fieldAction:   "Drain",
	})
	if err := k8sClient.Create(ctx(t), badAction); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("expected Invalid error for invalid spec.action, got %v", err)
	}

	// Mutating spec.action after creation is rejected by CEL immutability.
	gotDefault.Spec.Action = nhv1alpha1.ActionVerify
	if err := k8sClient.Update(ctx(t), &gotDefault); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("expected Invalid error when mutating spec.action, got %v", err)
	}
}

func TestNodeHealthPolicyCRDValidationAndStatus(t *testing.T) {
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name: gpuPoolPolicyName,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority: 100,
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"node-pool": "h100"},
			},
			UnhealthyConditions: []string{"GPUXidError=True"},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(10)),
				MinAllowed:          new(int32(1)),
				MaxSuspectedPercent: new(int32(5)),
				MaxSuspectedMin:     new(int32(0)),
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "nccl",
				Profiles: []nhv1alpha1.DiagnosticProfile{
					{
						Name:           "nccl",
						Image:          "nccl-bench:v1",
						MinMetricValue: "150",
						MetricOperator: "gte",
					},
					{
						Name:           "rdma-latency",
						MatchReasons:   []string{"RDMADown"},
						Image:          "rdma-bench:v1",
						MinMetricValue: "5.0",
						MetricOperator: "lte",
					},
				},
			},
		},
	}
	if err := k8sClient.Create(ctx(t), pol); err != nil {
		t.Fatalf("create valid NodeHealthPolicy: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), pol) })

	// Verify status subresource update works.
	var got nhv1alpha1.NodeHealthPolicy
	if err := k8sClient.Get(ctx(t), client.ObjectKey{Name: gpuPoolPolicyName}, &got); err != nil {
		t.Fatalf("get NodeHealthPolicy: %v", err)
	}
	got.Status.PoolNodes = 20
	got.Status.QuarantinedNodes = 1
	got.Status.UnhealthyNodes = 1
	got.Status.SuspectedNodes = 0
	got.Status.BudgetLimit = 2
	got.Status.SuspectedBudgetLimit = 1
	got.Status.ObservedGeneration = got.Generation
	meta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		Reason:             "Reconciled",
		Message:            "policy active",
		ObservedGeneration: got.Generation,
	})
	if err := k8sClient.Status().Update(ctx(t), &got); err != nil {
		t.Fatalf("status update failed on NodeHealthPolicy: %v", err)
	}

	var refreshed nhv1alpha1.NodeHealthPolicy
	if err := k8sClient.Get(ctx(t), client.ObjectKey{Name: gpuPoolPolicyName}, &refreshed); err != nil {
		t.Fatalf("re-get NodeHealthPolicy: %v", err)
	}
	if refreshed.Status.PoolNodes != 20 || refreshed.Status.QuarantinedNodes != 1 ||
		refreshed.Status.UnhealthyNodes != 1 || refreshed.Status.SuspectedNodes != 0 ||
		refreshed.Status.BudgetLimit != 2 || refreshed.Status.SuspectedBudgetLimit != 1 {
		t.Fatalf("unexpected persisted NodeHealthPolicy status: %+v", refreshed.Status)
	}

	// Boundary values for maxUnhealthyPercent and maxSuspectedPercent (including
	// fixed suspected cap 0%+min, explicit 100% opt-out, and fixed total + pct suspected).
	for _, tc := range []struct {
		name   string
		budget map[string]any
	}{
		{"policy-budget-0", map[string]any{fieldMaxUnhealthyPct: int64(0)}},
		{"policy-budget-100", map[string]any{fieldMaxUnhealthyPct: int64(100)}},
		{"policy-budget-suspected-fixed", map[string]any{
			fieldMaxUnhealthyPct: int64(10), "minAllowed": int64(1),
			"maxSuspectedPercent": int64(0), "maxSuspectedMin": int64(2),
		}},
		{"policy-budget-suspected-share-100", map[string]any{
			fieldMaxUnhealthyPct: int64(10), "maxSuspectedPercent": int64(100),
		}},
		{"policy-budget-fixed-total-pct-suspected", map[string]any{
			fieldMaxUnhealthyPct: int64(0), "minAllowed": int64(4),
			"maxSuspectedPercent": int64(5),
		}},
	} {
		u := makeUnstructured(kindNodeHealthPolicy, tc.name, map[string]any{
			fieldBudget: tc.budget,
		})
		if err := k8sClient.Create(ctx(t), u); err != nil {
			t.Fatalf("expected %s to succeed, got %v", tc.name, err)
		}
		delObj := u.DeepCopy()
		t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), delObj) })
	}

	// Diagnostic profile with shell-free args, env, metricRules, per-pool dryRun/drain is accepted.
	argsPol := &nhv1alpha1.NodeHealthPolicy{
		Name: "policy-with-args",
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			DryRun: new(true),
			Drain: &nhv1alpha1.DrainSpec{
				Enabled:        new(false),
				Timeout:        &metav1.Duration{Duration: 15 * time.Minute},
				SkipNamespaces: []string{"kube-system"},
			},
			Aggregation: &nhv1alpha1.AggregationSpec{
				MinDistinctTasks:          new(int32(2)),
				RequireDistinctNamespaces: new(true),
				TrustedSources:            []string{"nodehealth-l1-condition", "nodehealth-straggler"},
			},
			ConditionRules: []nhv1alpha1.ConditionPolicyRule{
				{
					Type:            "GPUXidError",
					UnhealthyStatus: "True",
					Action:          nhv1alpha1.ConditionActionUnhealthy,
					HoldDuration:    &metav1.Duration{Duration: 15 * time.Second},
				},
				{
					Type:            "GPUThrottled",
					UnhealthyStatus: "True",
					Action:          nhv1alpha1.ConditionActionSuspected,
					HoldDuration:    &metav1.Duration{Duration: 3 * time.Minute},
					ReportReason:    "GPUThrottled",
				},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "nccl-args",
				Profiles: []nhv1alpha1.DiagnosticProfile{
					{
						Name:                  "nccl-args",
						Image:                 "nccl-bench:v1",
						Command:               []string{"/usr/local/bin/all_reduce_perf"},
						Args:                  []string{"-b", "8M"},
						AcceleratorResource:   "amd.com/gpu",
						RuntimeClassName:      "nvidia",
						PriorityClassName:     "nodehealth-patrol-low",
						PendingTimeoutSeconds: 90,
						CPULimit:              "4",
						MemoryLimit:           "8Gi",
						TmpSizeLimit:          "256Mi",
						Env:                   map[string]string{"NCCL_DEBUG": "INFO"},
						MetricRules: []nhv1alpha1.MetricRule{
							{Name: "avg-bus-bandwidth", Operator: "gte", Threshold: "300"},
							{Name: "ecc-uncorrected", Operator: "eq", Threshold: "0"},
						},
					},
				},
			},
		},
	}
	if err := k8sClient.Create(ctx(t), argsPol); err != nil {
		t.Fatalf("expected NodeHealthPolicy with v3 fields to be accepted, got %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), argsPol) })

	// Invalid budget percentages, out-of-range priority, and invalid metricOperator enum values are rejected.
	rejects := []struct {
		name string
		spec map[string]any
	}{
		{
			name: "budget percent negative",
			spec: map[string]any{fieldBudget: map[string]any{fieldMaxUnhealthyPct: int64(-1)}},
		},
		{
			name: "budget percent over 100",
			spec: map[string]any{fieldBudget: map[string]any{fieldMaxUnhealthyPct: int64(101)}},
		},
		{
			name: "suspected budget percent negative",
			spec: map[string]any{fieldBudget: map[string]any{"maxSuspectedPercent": int64(-1)}},
		},
		{
			name: "suspected budget percent over 100",
			spec: map[string]any{fieldBudget: map[string]any{"maxSuspectedPercent": int64(101)}},
		},
		{
			name: "suspected budget min negative",
			spec: map[string]any{fieldBudget: map[string]any{"maxSuspectedPercent": int64(5), "maxSuspectedMin": int64(-1)}},
		},
		{
			name: "suspected budget percent exceeds total percent",
			spec: map[string]any{fieldBudget: map[string]any{fieldMaxUnhealthyPct: int64(10), "maxSuspectedPercent": int64(20)}},
		},
		{
			name: "priority out of range",
			spec: map[string]any{"priority": int64(20000)},
		},
		{
			name: "invalid metricOperator",
			spec: map[string]any{
				"diagnostics": map[string]any{
					"profiles": []any{
						map[string]any{
							fieldName:        "bad-op",
							"image":          "bench:v1",
							"metricOperator": "eq",
						},
					},
				},
			},
		},
		{
			name: "diagnostic timeoutSeconds over 86400",
			spec: map[string]any{
				"diagnostics": map[string]any{
					"profiles": []any{
						map[string]any{
							fieldName:        "bad-timeout",
							"image":          "bench:v1",
							"timeoutSeconds": int64(100000),
						},
					},
				},
			},
		},
		{
			name: "diagnostic pendingTimeoutSeconds over 3600",
			spec: map[string]any{
				"diagnostics": map[string]any{
					"profiles": []any{
						map[string]any{
							fieldName:               "bad-pending-timeout",
							"image":                 "bench:v1",
							"pendingTimeoutSeconds": int64(3601),
						},
					},
				},
			},
		},
		{
			name: "diagnostic pendingTimeoutSeconds negative",
			spec: map[string]any{
				"diagnostics": map[string]any{
					"profiles": []any{
						map[string]any{
							fieldName:               "neg-pending-timeout",
							"image":                 "bench:v1",
							"pendingTimeoutSeconds": int64(-1),
						},
					},
				},
			},
		},
		{
			name: "duplicate diagnostic profile names",
			spec: map[string]any{
				"diagnostics": map[string]any{
					"profiles": []any{
						map[string]any{fieldName: "dup", "image": "bench:v1"},
						map[string]any{fieldName: "dup", "image": "bench:v2"},
					},
				},
			},
		},
		{
			name: "invalid metricRule operator",
			spec: map[string]any{
				"diagnostics": map[string]any{
					"profiles": []any{
						map[string]any{
							fieldName: "bad-rule",
							"image":   "bench:v1",
							"metricRules": []any{
								map[string]any{"name": "bw", "operator": "gt", "threshold": "100"},
							},
						},
					},
				},
			},
		},
		{
			name: "dangling diagnostics defaultProfile",
			spec: map[string]any{
				"diagnostics": map[string]any{
					"defaultProfile": "nonexistent-profile",
					"profiles": []any{
						map[string]any{fieldName: "real-prof", "image": "bench:v1"},
					},
				},
			},
		},
		{
			name: "invalid conditionRule action",
			spec: map[string]any{
				"conditionRules": []any{
					map[string]any{
						"type":            "GPUThrottled",
						"unhealthyStatus": "True",
						"action":          "EvictImmediately",
					},
				},
			},
		},
		{
			name: "duplicate conditionRule types",
			spec: map[string]any{
				"conditionRules": []any{
					map[string]any{"type": "GPUThrottled", "action": "QuarantineSuspected"},
					map[string]any{"type": "GPUThrottled", "action": "QuarantineUnhealthy"},
				},
			},
		},
	}
	for i, tc := range rejects {
		t.Run(tc.name, func(t *testing.T) {
			bad := makeUnstructured(kindNodeHealthPolicy, fmt.Sprintf("bad-policy-%d", i), tc.spec)
			if err := k8sClient.Create(ctx(t), bad); err == nil || !apierrors.IsInvalid(err) {
				t.Fatalf("got err = %v, want Invalid", err)
			}
		})
	}
}
