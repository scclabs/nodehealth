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
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
)

const (
	testDiagHostPathRoot = "/mnt/diag"
	testSharedDiagDir    = "/mnt/shared/diag"
	testBenchMetricDCGM  = "dcgm_diag_pass"
	testBenchMetricGEMM  = "gemm_min_tflops"
	testBenchDiagImage   = "registry.example.com/nodehealth-diag:v1"
)

func TestValidateAndMatchDiagnosticHostPath(t *testing.T) {
	invalidPaths := []string{
		"",
		"/",
		"mnt/diag",
		"/mnt/diag/",
		"/mnt//diag",
		"/mnt/../etc",
		"/mnt/diag/..",
		"/mnt/diag ",
		"/mnt/diag\n",
		"/mnt/diag\x00",
	}
	for _, p := range invalidPaths {
		if err := ValidateDiagnosticHostPath(p); err == nil {
			t.Errorf("ValidateDiagnosticHostPath(%q) expected error, got nil", p)
		}
	}

	validPaths := []string{
		testDiagHostPathRoot,
		"/mnt/diag/fio",
		"/var/lib/nodehealth-bench",
	}
	for _, p := range validPaths {
		if err := ValidateDiagnosticHostPath(p); err != nil {
			t.Errorf("ValidateDiagnosticHostPath(%q) unexpected error: %v", p, err)
		}
	}

	if err := ValidateAllowedHostPathPrefix("/mnt/diag/"); err != nil {
		t.Errorf("ValidateAllowedHostPathPrefix trailing slash expected nil, got %v", err)
	}
	if err := ValidateAllowedHostPathPrefix("/"); err == nil {
		t.Errorf("ValidateAllowedHostPathPrefix(\"/\") expected error, got nil")
	}

	prefixes := []string{testDiagHostPathRoot, "/var/lib/bench/"}
	matchCases := []struct {
		target string
		want   bool
	}{
		{testDiagHostPathRoot, true},
		{"/mnt/diag/fio", true},
		{"/var/lib/bench/nvme0", true},
		{"/mnt/diag-secret", false},
		{"/mnt/diag-secret/sub", false},
		{"/etc/kubernetes", false},
		{"/mnt/diag/../etc", false},
	}
	for _, tc := range matchCases {
		if got := MatchesAllowedHostPathPrefix(tc.target, prefixes); got != tc.want {
			t.Errorf("MatchesAllowedHostPathPrefix(%q) = %v, want %v", tc.target, got, tc.want)
		}
	}
	if MatchesAllowedHostPathPrefix(testDiagHostPathRoot, nil) {
		t.Errorf("MatchesAllowedHostPathPrefix with empty allowlist must return false")
	}
}

func TestDiagnosticProfileStorageTestPathSecurityAndMount(t *testing.T) {
	baseDefaults := ResolvedPolicy{
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 5,
			MinAllowed:          1,
			UnhealthyTaintKey:   DefaultUnhealthyTaintKey,
			SuspectedTaintKey:   DefaultSuspectedTaintKey,
		},
		DefaultProfile: DiagnosticProfileConfig{
			Image:          testBenchDiagImage,
			TimeoutSeconds: 300,
			CPULimit:       "4",
			MemoryLimit:    "4Gi",
			TmpSizeLimit:   DefaultTmpSizeLimit,
		},
	}

	pol := &nhv1alpha1.NodeHealthPolicy{
		Name: "storage-policy",
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"gpu": annotationValueTrue}},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "fio-bench",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:            "fio-bench",
					Image:           testBenchDiagImage,
					Command:         []string{"/opt/diag/bin/diag-runner.sh"},
					Args:            []string{"--suite", "onboarding-full-verify"},
					StorageTestPath: testSharedDiagDir,
				}},
			},
		},
	}

	// 1. Default empty hostPath allowlist must reject storageTestPath with SecurityPolicyError.
	storeDenied := NewPolicyStore(baseDefaults, NewPoolTracker(labels.Everything(), DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey))
	err := storeDenied.UpsertPolicy(pol)
	var secErr *SecurityPolicyError
	if !errors.As(err, &secErr) {
		t.Fatalf("expected SecurityPolicyError when allowlist is empty, got: %v", err)
	}

	// 2. Non-matching prefix (including prefix-confusion "/mnt/shared-other") must reject.
	storeWrongPrefix := NewPolicyStore(baseDefaults, NewPoolTracker(labels.Everything(), DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey))
	storeWrongPrefix.SetSecurityConfig(PolicySecurityConfig{
		AllowedHostPathPrefixes: []string{"/mnt/shared-other"},
	})
	if err := storeWrongPrefix.UpsertPolicy(pol); !errors.As(err, &secErr) {
		t.Fatalf("expected SecurityPolicyError for mismatched prefix, got: %v", err)
	}

	// 3. Matching prefix succeeds and renders HostPathDirectory mount + DIAG_STORAGE_PATH env.
	storeAllowed := NewPolicyStore(baseDefaults, NewPoolTracker(labels.Everything(), DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey))
	storeAllowed.SetSecurityConfig(PolicySecurityConfig{
		AllowedHostPathPrefixes: []string{"/mnt/shared"},
	})
	if err := storeAllowed.UpsertPolicy(pol); err != nil {
		t.Fatalf("expected allowed storageTestPath to compile, got: %v", err)
	}

	resolved, _ := storeAllowed.ResolveForNode(&corev1.Node{
		Name:   testNode1,
		Labels: map[string]string{"gpu": annotationValueTrue},
	})
	prof := resolved.SelectDiagnosticProfile("OnboardingVerify")
	if prof.StorageTestPath != testSharedDiagDir {
		t.Fatalf("expected StorageTestPath=%s, got %q", testSharedDiagDir, prof.StorageTestPath)
	}

	reconciler := &NodeReportReconciler{}
	report := &nhv1alpha1.NodeReport{
		Name: "verify-gpu-01",
		UID:  "uid-123456",
		Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Action: nhv1alpha1.ActionVerify, Reason: "OnboardingVerify"},
	}
	job := reconciler.buildDiagnosticJob(report, defaultDiagNamespace, "diag-verify-gpu-01", prof)

	var foundVol bool
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Name == "storage-test" && v.HostPath != nil {
			foundVol = true
			if v.HostPath.Path != testSharedDiagDir {
				t.Errorf("unexpected hostPath %q", v.HostPath.Path)
			}
			if v.HostPath.Type == nil || *v.HostPath.Type != corev1.HostPathDirectory {
				t.Errorf("expected HostPathDirectory type, got %v", v.HostPath.Type)
			}
		}
	}
	if !foundVol {
		t.Fatal("expected storage-test HostPath volume in diagnostic Job")
	}

	c := job.Spec.Template.Spec.Containers[0]
	var foundMount bool
	for _, vm := range c.VolumeMounts {
		if vm.Name == "storage-test" && vm.MountPath == testSharedDiagDir {
			foundMount = true
		}
	}
	if !foundMount {
		t.Fatal("expected storage-test volumeMount at /mnt/shared/diag")
	}

	var diagEnvCount int
	for _, e := range c.Env {
		if e.Name == diagStoragePathEnvVar {
			diagEnvCount++
			if e.Value != testSharedDiagDir {
				t.Errorf("expected %s=%s, got %q", diagStoragePathEnvVar, testSharedDiagDir, e.Value)
			}
		}
	}
	if diagEnvCount != 1 {
		t.Fatalf("expected exactly one %s env var, got %d", diagStoragePathEnvVar, diagEnvCount)
	}

	// Explicit DIAG_STORAGE_PATH in prof.Env must not be duplicated.
	profOverride := prof
	profOverride.Env = map[string]string{diagStoragePathEnvVar: "/mnt/shared/diag/custom"}
	jobOverride := reconciler.buildDiagnosticJob(report, defaultDiagNamespace, "diag-verify-gpu-01-ov", profOverride)
	diagEnvCount = 0
	for _, e := range jobOverride.Spec.Template.Spec.Containers[0].Env {
		if e.Name == diagStoragePathEnvVar {
			diagEnvCount++
			if e.Value != "/mnt/shared/diag/custom" {
				t.Errorf("expected explicit %s override to win, got %q", diagStoragePathEnvVar, e.Value)
			}
		}
	}
	if diagEnvCount != 1 {
		t.Fatalf("expected explicit %s not duplicated, got %d", diagStoragePathEnvVar, diagEnvCount)
	}
}

func TestFailedDiagnosticJobCollectsPartialMetricsBestEffort(t *testing.T) {
	scheme := testScheme(t)
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name           string
		action         nhv1alpha1.NodeReportAction
		logOutput      string
		logErr         error
		wantMetricsLen int
		wantLastName   string
		wantNotifyMet  bool
	}{
		{
			name:   "fault report preserves partial metrics on job failure",
			action: nhv1alpha1.ActionReport,
			logOutput: `{"metric":{"name":"dcgm_diag_pass","value":1,"unit":"bool"}}
{"metric":{"name":"gemm_min_tflops","value":412.5,"unit":"TFLOPS"}}
fatal: nccl timeout`,
			wantMetricsLen: 2,
			wantLastName:   testBenchMetricGEMM,
			wantNotifyMet:  true,
		},
		{
			name:   "patrol report preserves partial metrics on job failure",
			action: nhv1alpha1.ActionPatrol,
			logOutput: `{"metric":{"name":"dcgm_diag_pass","value":0,"unit":"bool"}}
`,
			wantMetricsLen: 1,
			wantLastName:   testBenchMetricDCGM,
			wantNotifyMet:  true,
		},
		{
			name:           "log reader error degrades gracefully without blocking quarantine",
			action:         nhv1alpha1.ActionReport,
			logErr:         errors.New("pod logs unavailable"),
			wantMetricsLen: 0,
			wantNotifyMet:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			node := &corev1.Node{
				Name:   "gpu-node-fail",
				Labels: map[string]string{testPoolGPU: annotationValueTrue},
			}
			if tc.action == nhv1alpha1.ActionReport {
				node.Spec.Taints = []corev1.Taint{{
					Key:    DefaultSuspectedTaintKey,
					Value:  annotationValueTrue,
					Effect: corev1.TaintEffectNoSchedule,
				}}
			}
			report := &nhv1alpha1.NodeReport{
				Name:              "rep-fail-metrics",
				CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Minute)),
				Spec: nhv1alpha1.NodeReportSpec{
					NodeName: node.Name,
					Action:   tc.action,
					Severity: nhv1alpha1.SeverityConfirmed,
					Reason:   "SlowNode",
				},
				Status: nhv1alpha1.NodeReportStatus{
					Phase:         nhv1alpha1.ReportPhaseDiagnosing,
					DiagnosticJob: defaultDiagNamespace + "/diag-rep-fail-metrics",
				},
			}
			if tc.action == nhv1alpha1.ActionPatrol {
				report.Spec.Severity = ""
				report.Spec.Reason = testPatrolReason
			}
			job := &batchv1.Job{
				Name:              "diag-rep-fail-metrics",
				Namespace:         defaultDiagNamespace,
				CreationTimestamp: metav1.NewTime(now.Add(-90 * time.Second)),
				Labels: map[string]string{
					ManagedByLabel: ManagedByValue,
					NodeLabel:      SafeLabelValue(node.Name),
				},
				Annotations: map[string]string{
					NodeNameAnnotation:     node.Name,
					ReportActionAnnotation: string(tc.action),
				},
				Status: batchv1.JobStatus{
					Failed: 1,
					Conditions: []batchv1.JobCondition{{
						Type:   batchv1.JobFailed,
						Status: corev1.ConditionTrue,
						Reason: "DeadlineExceeded",
					}},
				},
			}
			pod := &corev1.Pod{
				Name:      "diag-rep-fail-metrics-abcde",
				Namespace: defaultDiagNamespace,
				Labels: map[string]string{
					ManagedByLabel:  ManagedByValue,
					podJobNameLabel: job.Name,
				},
				Status: corev1.PodStatus{
					Phase: corev1.PodFailed,
					ContainerStatuses: []corev1.ContainerStatus{{
						Name: diagnosticContainerName,
						State: corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{
								ExitCode:   1,
								Reason:     "Error",
								StartedAt:  metav1.NewTime(now.Add(-80 * time.Second)),
								FinishedAt: metav1.NewTime(now.Add(-10 * time.Second)),
							},
						},
					}},
				},
			}

			cl := fake.NewClientBuilder().
				WithScheme(scheme).
				WithStatusSubresource(&nhv1alpha1.NodeReport{}).
				WithObjects(node, report, job, pod).
				Build()

			defaults := ResolvedPolicy{
				Budget: QuarantineBudget{
					MaxUnhealthyPercent: 100,
					MinAllowed:          1,
					UnhealthyTaintKey:   DefaultUnhealthyTaintKey,
					SuspectedTaintKey:   DefaultSuspectedTaintKey,
				},
				DefaultProfile: DiagnosticProfileConfig{
					Image:          "registry.example.com/diag:v1",
					TimeoutSeconds: 300,
				},
			}
			store := NewPolicyStore(defaults, NewPoolTracker(labels.Everything(), DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey))
			store.ReindexNodes([]corev1.Node{*node})

			recNotifier := &recordingNotifier{}
			rec := &NodeReportReconciler{
				Client:              cl,
				Scheme:              scheme,
				Policies:            store,
				DiagnosticNamespace: defaultDiagNamespace,
				LogReader: func(_ context.Context, _, _, _ string) (string, error) {
					if tc.logErr != nil {
						return "", tc.logErr
					}
					return tc.logOutput, nil
				},
				Notifier: recNotifier,
				Now:      func() time.Time { return now },
			}

			if _, err := rec.Reconcile(context.Background(), ctrl.Request{
				Name: report.Name,
			}); err != nil {
				t.Fatalf("Reconcile failed: %v", err)
			}

			var updatedReport nhv1alpha1.NodeReport
			if err := cl.Get(context.Background(), types.NamespacedName{Name: report.Name}, &updatedReport); err != nil {
				t.Fatalf("get updated report: %v", err)
			}
			if updatedReport.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy {
				t.Fatalf("expected phase ConfirmedUnhealthy, got %q", updatedReport.Status.Phase)
			}
			if len(updatedReport.Status.Metrics) != tc.wantMetricsLen {
				t.Fatalf("expected %d partial metrics, got %d (%+v)",
					tc.wantMetricsLen, len(updatedReport.Status.Metrics), updatedReport.Status.Metrics)
			}
			if tc.wantMetricsLen > 0 {
				last := updatedReport.Status.Metrics[len(updatedReport.Status.Metrics)-1]
				if last.Name != tc.wantLastName {
					t.Fatalf("expected last metric %q, got %+v", tc.wantLastName, last)
				}
				//nolint:staticcheck // Verify backward-compatible mirror of Metrics[last].
				if updatedReport.Status.Metric == nil || updatedReport.Status.Metric.Name != tc.wantLastName {
					//nolint:staticcheck // Verify backward-compatible mirror of Metrics[last].
					t.Fatalf("expected primary metric %q, got %+v", tc.wantLastName, updatedReport.Status.Metric)
				}
			}

			var updatedNode corev1.Node
			if err := cl.Get(context.Background(), types.NamespacedName{Name: node.Name}, &updatedNode); err != nil {
				t.Fatalf("get updated node: %v", err)
			}
			if !HasTaint(&updatedNode, DefaultUnhealthyTaintKey) {
				t.Fatalf("expected node %s to be quarantined with %s", node.Name, DefaultUnhealthyTaintKey)
			}

			events := recNotifier.snapshot()
			if len(events) == 0 {
				t.Fatal("expected webhook notification on diagnostic job failure")
			}
			lastNotify := events[len(events)-1]
			if tc.wantNotifyMet && (lastNotify.Metric == nil || lastNotify.Metric.Name != tc.wantLastName) {
				t.Fatalf("expected webhook payload to carry partial metric %q, got %+v", tc.wantLastName, lastNotify.Metric)
			}
			if len(lastNotify.Metrics) != tc.wantMetricsLen {
				t.Fatalf("expected webhook payload to carry %d partial metrics, got %d (%+v)",
					tc.wantMetricsLen, len(lastNotify.Metrics), lastNotify.Metrics)
			}
			if !tc.wantNotifyMet && lastNotify.Metric != nil {
				t.Fatalf("expected nil metric in webhook payload, got %+v", lastNotify.Metric)
			}
		})
	}
}

func TestParseAllDiagnosticMetricsSTREAMShortcut(t *testing.T) {
	raw := `Function    Best Rate MB/s  Avg time     Min time     Max time
Copy:           195200.0     0.0082       0.0081       0.0083
Triad:          215400.0     0.0110       0.0109       0.0112
{"metric":{"name":"gemm_min_tflops","value":680.5,"unit":"TFLOPS"}}`

	got := ParseAllDiagnosticMetrics(raw)
	if len(got) != 2 {
		t.Fatalf("expected 2 metrics, got %d (%+v)", len(got), got)
	}
	if got[0].Name != "host_mem_bw_gbps" || got[0].Value != "215.4" || got[0].Unit != defaultNCCLUnit {
		t.Errorf("unexpected STREAM Triad metric: %+v", got[0])
	}
	if got[1].Name != testBenchMetricGEMM || got[1].Value != "680.5" {
		t.Errorf("unexpected JSON marker metric: %+v", got[1])
	}
}

func TestDiagnosticProfileMetricsRecordedPerPoolAndProfile(t *testing.T) {
	scheme := testScheme(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	node := &corev1.Node{
		Name:   "gpu-node-prof-metrics",
		Labels: map[string]string{testPoolKey: testPoolH100},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    DefaultSuspectedTaintKey,
				Value:  annotationValueTrue,
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
	}
	report := &nhv1alpha1.NodeReport{
		Name:              "rep-prof-metrics",
		CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Minute)),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: node.Name,
			Action:   nhv1alpha1.ActionReport,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   "PreflightHardwareFault",
		},
		Status: nhv1alpha1.NodeReportStatus{
			Phase:         nhv1alpha1.ReportPhaseDiagnosing,
			DiagnosticJob: defaultDiagNamespace + "/diag-rep-prof-metrics",
		},
	}
	job := &batchv1.Job{
		Name:              "diag-rep-prof-metrics",
		Namespace:         defaultDiagNamespace,
		CreationTimestamp: metav1.NewTime(now.Add(-75 * time.Second)),
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			NodeLabel:      SafeLabelValue(node.Name),
		},
		Annotations: map[string]string{
			NodeNameAnnotation:     node.Name,
			ReportActionAnnotation: string(nhv1alpha1.ActionReport),
		},
		Status: batchv1.JobStatus{
			Succeeded: 1,
			Conditions: []batchv1.JobCondition{{
				Type:   batchv1.JobComplete,
				Status: corev1.ConditionTrue,
			}},
		},
	}
	pod := &corev1.Pod{
		Name:      "diag-rep-prof-metrics-pod",
		Namespace: defaultDiagNamespace,
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			"job-name":     job.Name,
		},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(node, report, job, pod).
		Build()

	store := NewPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 100,
			MinAllowed:          1,
			UnhealthyTaintKey:   DefaultUnhealthyTaintKey,
			SuspectedTaintKey:   DefaultSuspectedTaintKey,
		},
	}, NewPoolTracker(labels.Everything(), DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey))
	if err := store.UpsertPolicy(&nhv1alpha1.NodeHealthPolicy{
		Name:       "h100-bench-pool",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "gpu-deep-verify",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:         "gpu-deep-verify",
					MatchReasons: []string{"PreflightHardwareFault"},
					Image:        testBenchDiagImage,
					MetricRules: []nhv1alpha1.MetricRule{
						{Name: testBenchMetricGEMM, Operator: MetricOperatorGTE, Threshold: "650"},
						{Name: "host_mem_bw_gbps", Operator: MetricOperatorGTE, Threshold: "100"},
					},
				}},
			},
		},
	}); err != nil {
		t.Fatalf("UpsertPolicy: %v", err)
	}
	store.ReindexNodes([]corev1.Node{*node})

	beforeFail := readPromCounter(t, metrics.DiagnosticProfileResultsTotal.WithLabelValues(
		"h100-bench-pool", "gpu-deep-verify", "confirmed_unhealthy", "metric_rule_failed"))

	recNotifier := &recordingNotifier{}
	rec := &NodeReportReconciler{
		Client:              cl,
		Scheme:              scheme,
		Policies:            store,
		DiagnosticNamespace: defaultDiagNamespace,
		LogReader: func(_ context.Context, _, _, _ string) (string, error) {
			return `{"metric":{"name":"gemm_min_tflops","value":420.0,"unit":"TFLOPS"}}
{"metric":{"name":"host_mem_bw_gbps","value":210.0,"unit":"GB/s"}}`, nil
		},
		Notifier: recNotifier,
		Now:      func() time.Time { return now },
	}

	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: report.Name}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	if gotDelta := readPromCounter(t, metrics.DiagnosticProfileResultsTotal.WithLabelValues(
		"h100-bench-pool", "gpu-deep-verify", "confirmed_unhealthy", "metric_rule_failed")) - beforeFail; gotDelta != 1 {
		t.Fatalf("expected DiagnosticProfileResultsTotal delta 1, got %v", gotDelta)
	}
	events := recNotifier.snapshot()
	if len(events) != 1 || len(events[0].Metrics) != 2 || events[0].Metrics[0].Name != testBenchMetricGEMM {
		t.Fatalf("expected webhook payload to include all 2 metrics, got %+v", events)
	}
}
