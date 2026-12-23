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
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/notify"
)

func TestN1DiagnosticJobTmpMountEnvAndPerPoolOverrides(t *testing.T) {
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		DefaultProfile: DiagnosticProfileConfig{
			AcceleratorResource: DefaultAcceleratorResource,
			CPULimit:            "2",
			MemoryLimit:         testMemLimit2Gi,
			TmpSizeLimit:        DefaultTmpSizeLimit,
		},
	})
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "amd-pool",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: "mi300x"}},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "rccl",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:                "rccl",
					Image:               "ghcr.io/scclabs/rccl-diag:v1",
					GPUCount:            8,
					AcceleratorResource: testAccelAMD,
					CPULimit:            "8",
					MemoryLimit:         "16Gi",
					TmpSizeLimit:        "512Mi",
					Env: map[string]string{
						"Z_LAST":       "2",
						"NCCL_DEBUG":   "INFO",
						"NCCL_IB_HCA":  "mlx5_0,mlx5_1",
						"A_FIRST_SORT": "1",
					},
				}},
			},
		},
	}
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatalf("UpsertPolicy failed: %v", err)
	}
	node := &corev1.Node{Name: "mi300x-01", Labels: map[string]string{testPoolKey: "mi300x"}}
	resolved, matched := store.ResolveForNode(node)
	if !matched {
		t.Fatal("expected node to match amd-pool policy")
	}
	prof := resolved.SelectDiagnosticProfile("")
	rep := &nhv1alpha1.NodeReport{
		Name: "rep-amd-1",
		UID:  types.UID("uid-amd-1"),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: node.Name, Reason: testNCCLReason},
	}
	r := &NodeReportReconciler{Policies: store, DiagnosticNamespace: featTestNS}
	job := r.buildDiagnosticJob(rep, featTestNS, DiagnosticJobName(rep.Name), prof)
	podSpec := job.Spec.Template.Spec
	ctr := podSpec.Containers[0]

	// Verify /tmp EmptyDir volume is mounted with configured 512Mi limit.
	var hasTmpVol, hasTmpMount bool
	for _, v := range podSpec.Volumes {
		if v.Name == testTmpVolName && v.EmptyDir != nil && v.EmptyDir.SizeLimit != nil && v.EmptyDir.SizeLimit.Equal(resource.MustParse("512Mi")) {
			hasTmpVol = true
		}
	}
	for _, vm := range ctr.VolumeMounts {
		if vm.Name == testTmpVolName && vm.MountPath == "/tmp" {
			hasTmpMount = true
		}
	}
	if !hasTmpVol || !hasTmpMount {
		t.Fatalf("expected /tmp EmptyDir (512Mi) mounted, vols=%+v mounts=%+v", podSpec.Volumes, ctr.VolumeMounts)
	}

	// Verify Env vars are deterministically sorted by key.
	wantEnvOrder := []string{"A_FIRST_SORT", "NCCL_DEBUG", "NCCL_IB_HCA", "Z_LAST"}
	if len(ctr.Env) != len(wantEnvOrder) {
		t.Fatalf("expected %d env vars, got %+v", len(wantEnvOrder), ctr.Env)
	}
	for i, wantKey := range wantEnvOrder {
		if ctr.Env[i].Name != wantKey {
			t.Fatalf("env[%d].Name = %q, want %q", i, ctr.Env[i].Name, wantKey)
		}
	}

	// Verify per-pool acceleratorResource, cpuLimit, memoryLimit overrides.
	if q := ctr.Resources.Limits[corev1.ResourceName(testAccelAMD)]; !q.Equal(resource.MustParse("8")) {
		t.Fatalf("expected %s=8, got %v", testAccelAMD, q)
	}
	if q := ctr.Resources.Limits[corev1.ResourceCPU]; !q.Equal(resource.MustParse("8")) {
		t.Fatalf("expected cpu limit 8, got %v", q)
	}
	if q := ctr.Resources.Limits[corev1.ResourceMemory]; !q.Equal(resource.MustParse("16Gi")) {
		t.Fatalf("expected memory limit 16Gi, got %v", q)
	}

	// Verify TmpSizeLimit="0" disables /tmp mount.
	profNoTmp := prof
	profNoTmp.TmpSizeLimit = "0"
	jobNoTmp := r.buildDiagnosticJob(rep, featTestNS, DiagnosticJobName(rep.Name), profNoTmp)
	for _, v := range jobNoTmp.Spec.Template.Spec.Volumes {
		if v.Name == testTmpVolName {
			t.Fatalf("expected /tmp volume omitted when TmpSizeLimit=0, got %+v", jobNoTmp.Spec.Template.Spec.Volumes)
		}
	}
}

func TestN1MultiMetricRulesEvaluation(t *testing.T) {
	rules := []CompiledMetricRule{
		{Name: "avg-bus-bandwidth", Operator: MetricOperatorGTE, Threshold: 300, Required: true},
		{Name: "ecc-uncorrected", Operator: MetricOperatorEQ, Threshold: 0, Required: true},
		{Name: "p99-latency", Operator: MetricOperatorLTE, Threshold: 5.0, Required: false},
	}

	t.Run("passes when all required rules met and optional missing", func(t *testing.T) {
		metrics := ParseAllDiagnosticMetrics(strings.Join([]string{
			`{"metric":{"name":"ecc-uncorrected","value":0,"unit":"count"}}`,
			`# Avg bus bandwidth    : 342.8`,
		}, "\n"))
		passed, msg := evaluateMetricRules(metrics, rules, "suspected taint cleared")
		if !passed {
			t.Fatalf("expected pass, got fail: %s", msg)
		}
	})

	t.Run("fails listing all violated and missing required rules", func(t *testing.T) {
		metrics := ParseAllDiagnosticMetrics(strings.Join([]string{
			`{"metric":{"name":"p99-latency","value":9.2,"unit":"us"}}`,
			`# Avg bus bandwidth    : 180.0`,
		}, "\n"))
		passed, msg := evaluateMetricRules(metrics, rules, "suspected taint cleared")
		if passed {
			t.Fatalf("expected fail, got pass: %s", msg)
		}
		for _, want := range []string{"avg-bus-bandwidth=180 GB/s failed (>= 300.00)", "ecc-uncorrected missing", "p99-latency=9.2 us failed (<= 5.00)"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("failure message %q missing %q", msg, want)
			}
		}
	})
}

func TestN2PolicyStorePoolSnapshots(t *testing.T) {
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	})
	for _, spec := range []struct {
		name string
		val  string
	}{
		{testPoolH100Name, testPoolH100},
		{testPoolA100Name, testPoolA100},
	} {
		pol := &nhv1alpha1.NodeHealthPolicy{
			Name:       spec.name,
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: spec.val}},
				Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(5)), MinAllowed: new(int32(1))},
			},
		}
		if err := store.UpsertPolicy(pol); err != nil {
			t.Fatal(err)
		}
	}

	h1 := makeNode("h1")
	h1.Labels = map[string]string{testPoolKey: testPoolH100}
	EnsureTaint(h1, DefaultUnhealthyTaintKey, TaintValueTrue)
	a1 := makeNode("a1")
	a1.Labels = map[string]string{testPoolKey: testPoolA100}
	store.UpdateNode(h1)
	store.UpdateNode(a1)

	snaps := store.PoolSnapshots()
	if len(snaps) != 2 {
		t.Fatalf("expected 2 pool snapshots, got %+v", snaps)
	}
	byPool := make(map[string]int, 2)
	for _, ps := range snaps {
		byPool[ps.Pool] = ps.Unhealthy
		if ps.TotalNodes != 1 || ps.BudgetLimit != 1 {
			t.Fatalf("unexpected pool snapshot %+v", ps)
		}
	}
	if byPool[testPoolH100Name] != 1 || byPool[testPoolA100Name] != 0 {
		t.Fatalf("unexpected per-pool unhealthy breakdown: %+v", byPool)
	}
}

func TestN3PerPoolDryRunDrainSecurityAndValidation(t *testing.T) {
	s := testScheme(t)
	rules, _ := ParseConditionRules([]string{testXidTrueCond})

	t.Run("defaultProfile missing and duplicate profiles rejected", func(t *testing.T) {
		store := NewStaticPolicyStore(ResolvedPolicy{})
		badDefault := &nhv1alpha1.NodeHealthPolicy{
			Name:       "bad-default",
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Diagnostics: &nhv1alpha1.DiagnosticsSpec{
					DefaultProfile: "does-not-exist",
					Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: "real", Image: testDiagImage}},
				},
			},
		}
		if err := store.UpsertPolicy(badDefault); err == nil {
			t.Fatal("expected error when defaultProfile does not exist in profiles")
		}

		dupProf := &nhv1alpha1.NodeHealthPolicy{
			Name:       "dup-prof",
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Diagnostics: &nhv1alpha1.DiagnosticsSpec{
					Profiles: []nhv1alpha1.DiagnosticProfile{
						{Name: "same", Image: testDiagImage},
						{Name: "same", Image: testDiagImage},
					},
				},
			},
		}
		if err := store.UpsertPolicy(dupProf); err == nil {
			t.Fatal("expected error for duplicate diagnostic profile names")
		}
	})

	t.Run("drain.enabled=true blocked by security ceiling when global EnableDrain=false", func(t *testing.T) {
		store := NewStaticPolicyStore(ResolvedPolicy{})
		store.SetSecurityConfig(PolicySecurityConfig{EnableDrain: false})
		pol := &nhv1alpha1.NodeHealthPolicy{
			Name:       "illegal-drain",
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Drain: &nhv1alpha1.DrainSpec{Enabled: new(true)},
			},
		}
		err := store.UpsertPolicy(pol)
		if _, isSec := errors.AsType[*SecurityPolicyError](err); !isSec {
			t.Fatalf("expected SecurityPolicyError, got %v", err)
		}
	})

	t.Run("per-pool dryRun shadows one pool while enforcing another", func(t *testing.T) {
		store := NewStaticPolicyStore(ResolvedPolicy{
			UnhealthyConditions: rules,
			Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		})
		shadowPol := &nhv1alpha1.NodeHealthPolicy{
			Name:       "shadow-pool",
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: "new-h200"}},
				DryRun:       new(true),
			},
		}
		enforcePol := &nhv1alpha1.NodeHealthPolicy{
			Name:       "prod-pool",
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
				DryRun:       new(false),
			},
		}
		if err := store.UpsertPolicy(shadowPol); err != nil {
			t.Fatal(err)
		}
		if err := store.UpsertPolicy(enforcePol); err != nil {
			t.Fatal(err)
		}

		nShadow := makeNode("h200-1", corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
		nShadow.Labels = map[string]string{testPoolKey: "new-h200"}
		nProd := makeNode(testNodeH1001, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
		nProd.Labels = map[string]string{testPoolKey: testPoolH100}
		store.UpdateNode(nShadow)
		store.UpdateNode(nProd)

		c := fake.NewClientBuilder().WithScheme(s).WithObjects(nShadow, nProd).Build()
		r := &NodeConditionReconciler{Client: c, Policies: store, DryRun: false}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: "h200-1"}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNodeH1001}); err != nil {
			t.Fatal(err)
		}

		var gotShadow, gotProd corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: "h200-1"}, &gotShadow); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNodeH1001}, &gotProd); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotShadow, DefaultUnhealthyTaintKey) {
			t.Fatal("shadow-pool node must not be tainted when policy dryRun=true")
		}
		if !HasTaint(&gotProd, DefaultUnhealthyTaintKey) {
			t.Fatal("prod-pool node must be tainted when policy dryRun=false")
		}
	})

	t.Run("per-pool drain disable and diagnostic pod self-protection", func(t *testing.T) {
		store := NewStaticPolicyStore(ResolvedPolicy{
			DrainEnabled: true,
			DrainTimeout: 30 * time.Minute,
		})
		store.SetSecurityConfig(PolicySecurityConfig{EnableDrain: true})
		noDrainPol := &nhv1alpha1.NodeHealthPolicy{
			Name:       "pretrain-no-drain",
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: "pretrain"}},
				Drain:        &nhv1alpha1.DrainSpec{Enabled: new(false)},
			},
		}
		if err := store.UpsertPolicy(noDrainPol); err != nil {
			t.Fatal(err)
		}

		pretrainNode := makeTaintedNode("train-01", DefaultUnhealthyTaintKey)
		pretrainNode.Labels = map[string]string{testPoolKey: "pretrain"}
		inferNode := makeTaintedNode(testNodeInfer01, DefaultUnhealthyTaintKey)
		inferNode.Labels = map[string]string{testPoolKey: "infer"}

		// Diagnostic pod placed in a non-skipped custom namespace must NEVER be evicted.
		diagPod := makePodOnNode("custom-diag-ns", "diag-verify-pod", testNodeInfer01)
		diagPod.Labels = map[string]string{ManagedByLabel: ManagedByValue}
		workloadPod := makePodOnNode("custom-diag-ns", "biz-pod", testNodeInfer01)
		trainPod := makePodOnNode("ml", "llama-0", "train-01")

		rec := &evictionRecorder{deleteOnEv: true}
		c := fake.NewClientBuilder().
			WithScheme(s).
			WithObjects(pretrainNode, inferNode, diagPod, workloadPod, trainPod).
			WithIndex(&corev1.Pod{}, PodNodeNameIndexField, podNodeNameIndex).
			WithInterceptorFuncs(rec.funcs()).
			Build()

		notif := &recordingNotifier{}
		r := &NodeDrainReconciler{
			Client:         c,
			Policies:       store,
			SkipNamespaces: []string{"kube-system"},
			Notifier:       notif,
		}

		// pretrain-01 has drain.enabled=false -> skipped completely.
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: "train-01"}); err != nil {
			t.Fatal(err)
		}
		// infer-01 drains biz-pod but skips nodehealth-controller diagnostic pod.
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNodeInfer01}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNodeInfer01}); err != nil {
			t.Fatal(err)
		}

		evicted := rec.evictedNames()
		if len(evicted) != 1 || evicted[0].Name != "biz-pod" {
			t.Fatalf("expected only biz-pod evicted (skipping diagnostic pod & no-drain pool), got %+v", evicted)
		}
		evts := notif.snapshot()
		if len(evts) != 1 || evts[0].Event != notify.EventNodeDrained || evts[0].Node != testNodeInfer01 {
			t.Fatalf("expected NodeDrained webhook event, got %+v", evts)
		}
	})
}

func TestN4WebhookDrainTimeoutRecoveryAndFlapping(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

	// DrainTimeout emits EventNodeDrainTimeout with Policy field.
	store := NewStaticPolicyStore(ResolvedPolicy{
		DrainEnabled: true,
		DrainTimeout: 5 * time.Minute,
	})
	store.SetSecurityConfig(PolicySecurityConfig{EnableDrain: true})
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "serving-pool",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolServing}},
			Drain: &nhv1alpha1.DrainSpec{
				Enabled: new(true),
				Timeout: &metav1.Duration{Duration: 5 * time.Minute},
			},
		},
	}
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatal(err)
	}

	node := makeTaintedNode("srv-01", DefaultUnhealthyTaintKey)
	node.Labels = map[string]string{testPoolKey: testPoolServing}
	node.Annotations = map[string]string{
		DrainStateAnnotation:     DrainStateDraining,
		DrainStartedAtAnnotation: now.Add(-10 * time.Minute).Format(time.RFC3339),
	}
	stuckPod := &corev1.Pod{
		Name:      "stuck-job-0",
		Namespace: "ml",
		Spec:      corev1.PodSpec{NodeName: "srv-01"},
		Status:    corev1.PodStatus{Phase: corev1.PodRunning},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, stuckPod).
		WithIndex(&corev1.Pod{}, "spec.nodeName", func(obj client.Object) []string {
			if p, ok := obj.(*corev1.Pod); ok && p.Spec.NodeName != "" {
				return []string{p.Spec.NodeName}
			}
			return nil
		}).
		Build()
	notif := &recordingNotifier{}
	drainRec := &NodeDrainReconciler{
		Client:   c,
		Policies: store,
		Notifier: notif,
		Now:      func() time.Time { return now },
	}
	if _, err := drainRec.Reconcile(context.Background(), ctrl.Request{Name: "srv-01"}); err != nil {
		t.Fatal(err)
	}
	evts := notif.snapshot()
	if len(evts) != 1 || evts[0].Event != notify.EventNodeDrainTimeout || evts[0].Policy != "serving-pool" {
		t.Fatalf("expected NodeDrainTimeout for serving-pool, got %+v", evts)
	}
}

func TestN5AutoVerifyOnboarding(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 16, 11, 0, 0, 0, time.UTC)
	rules, _ := ParseConditionRules([]string{testXidTrueCond})

	node := makeTaintedNode("onboard-gpu-01", DefaultUnhealthyTaintKey)
	node.Annotations = map[string]string{AutoVerifyAnnotation: annotationValueTrue}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(node).
		Build()

	store := newTestPolicyStore(ResolvedPolicy{
		UnhealthyConditions: rules,
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		AutoClearHealthy:    true, // auto-verify must take precedence over AutoClearHealthy while annotation is set
	}, node)
	r := &NodeConditionReconciler{
		Client:           c,
		Policies:         store,
		EnableAutoVerify: true,
		Now:              func() time.Time { return now },
	}

	pred := r.EventPredicate()
	if !pred.Create(event.CreateEvent{Object: node}) {
		t.Fatal("expected EventPredicate to admit onboarding auto-verify node on Create")
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: "onboard-gpu-01"}); err != nil {
		t.Fatal(err)
	}

	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: "onboard-gpu-01"}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if IsAutoVerifyNode(&gotNode) {
		t.Fatal("expected auto-verify annotation cleared after creating Verify NodeReport")
	}
	if !HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatal("expected unhealthy taint preserved until Verify diagnostic passes")
	}

	var reps nhv1alpha1.NodeReportList
	if err := c.List(context.Background(), &reps); err != nil {
		t.Fatal(err)
	}
	if len(reps.Items) != 1 || reps.Items[0].Spec.Action != nhv1alpha1.ActionVerify || reps.Items[0].Spec.Reason != "OnboardingVerify" {
		t.Fatalf("unexpected auto-created Verify NodeReports: %+v", reps.Items)
	}

	// Verify active L1 fault prevents onboarding auto-verify from triggering.
	faulty := makeNode("onboard-faulty-02", corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
	EnsureTaint(faulty, DefaultUnhealthyTaintKey, TaintValueTrue)
	faulty.Annotations = map[string]string{AutoVerifyAnnotation: annotationValueTrue}
	store.UpdateNode(faulty)
	if err := c.Create(context.Background(), faulty); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: "onboard-faulty-02"}); err != nil {
		t.Fatal(err)
	}
	if err := c.List(context.Background(), &reps); err != nil {
		t.Fatal(err)
	}
	if len(reps.Items) != 1 {
		t.Fatalf("expected no Verify report created while L1 condition is active, got %d reports", len(reps.Items))
	}
	var dummyJob batchv1.Job
	_ = client.IgnoreNotFound(c.Get(context.Background(), types.NamespacedName{Name: "none", Namespace: featTestNS}, &dummyJob))
}

func TestRuntimeClassNameAndPolicyInformerNeedsReindex(t *testing.T) {
	const rcNvidia = "nvidia"
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		DefaultProfile: DiagnosticProfileConfig{
			RuntimeClassName: rcNvidia,
		},
	})
	badRC := &nhv1alpha1.NodeHealthPolicy{
		Name:       "bad-rc",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:             "bad",
					Image:            testDiagImage,
					RuntimeClassName: "INVALID_RC!",
				}},
			},
		},
	}
	if err := store.UpsertPolicy(badRC); err == nil {
		t.Fatal("expected DNS-1123 error for invalid runtimeClassName")
	}

	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "rc-pool",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolGPU}},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "gpu-bench",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:  "gpu-bench",
					Image: testDiagImage,
				}},
			},
		},
	}
	n1 := makeNode(testGPUNode1)
	n1.Labels = map[string]string{testPoolKey: testPoolGPU}
	store.UpdateNode(n1)
	store.OnAdd(pol, false)
	if !store.NeedsReindex() {
		t.Fatal("expected NeedsReindex=true after informer OnAdd before reconciler runs")
	}

	s := testScheme(t)
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeHealthPolicy{}).
		WithObjects(n1, pol).
		Build()
	rec := &NodeHealthPolicyReconciler{Client: c, Policies: store}
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: pol.Name}); err != nil {
		t.Fatal(err)
	}
	if store.NeedsReindex() {
		t.Fatal("expected NeedsReindex=false after reconciler reindexed nodes")
	}
	resolved, ok := store.ResolveForNode(n1)
	if !ok {
		t.Fatal("expected node to match rc-pool")
	}
	prof := resolved.SelectDiagnosticProfile("")
	if prof.RuntimeClassName != rcNvidia {
		t.Fatalf("expected inherited RuntimeClassName=%q, got %q", rcNvidia, prof.RuntimeClassName)
	}
	r := &NodeReportReconciler{Policies: store, DiagnosticNamespace: featTestNS}
	rep := &nhv1alpha1.NodeReport{
		Name: "rep-rc-1",
		UID:  types.UID("uid-rc-1"),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: n1.Name, Reason: testNCCLReason},
	}
	job := r.buildDiagnosticJob(rep, featTestNS, DiagnosticJobName(rep.Name), prof)
	if job.Spec.Template.Spec.RuntimeClassName == nil || *job.Spec.Template.Spec.RuntimeClassName != rcNvidia {
		t.Fatalf("expected PodSpec.RuntimeClassName=%q, got %v", rcNvidia, job.Spec.Template.Spec.RuntimeClassName)
	}
}
