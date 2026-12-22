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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	featTestNS       = "nodehealth-system"
	featReadyCond    = "Ready"
	featRDMAReason   = "RDMADown"
	featRDMAImage    = "rdma-bench:v1"
	featNCCLImage    = "nccl-bench:v1"
	featRDMAResource = "rdma/rdma_shared_device_a"
	featShmMountPath = "/dev/shm"
	featDshmVol      = "dshm"
	featShm4Gi       = "4Gi"
	featQtyOne       = "1"
	featIPCLockCap   = "IPC_LOCK"
	featPoolLabelKey = "node-pool"
	featPoolGPU      = "gpu-h100"
	featTaskA        = "ml/train-a"
	featTaskB        = "ml/train-b"
	featVerifyRep    = "verify-rep-1"
	featVerifyReason = "PostRepairVerify"
	featNode3        = "gn-3"
	featL1Source     = "L1/condition"
	featH100Policy   = "h100-policy"
	featBadPolicy    = "bad-policy"
)

type recordingNotifier struct {
	mu     sync.Mutex
	events []notify.EventPayload
}

func (n *recordingNotifier) Notify(payload notify.EventPayload) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.events = append(n.events, payload)
}

func (n *recordingNotifier) snapshot() []notify.EventPayload {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]notify.EventPayload, len(n.events))
	copy(out, n.events)
	return out
}

func featCompletedJob(jobName, nodeName string, succeeded bool) *batchv1.Job {
	condType := batchv1.JobComplete
	var succCount, failCount int32 = 1, 0
	if !succeeded {
		condType = batchv1.JobFailed
		succCount, failCount = 0, 1
	}
	return &batchv1.Job{
		Name:      jobName,
		Namespace: featTestNS,
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			NodeLabel:      SafeLabelValue(nodeName),
		},
		Annotations: map[string]string{
			NodeNameAnnotation: nodeName,
		},
		Status: batchv1.JobStatus{
			Succeeded: succCount,
			Failed:    failCount,
			Conditions: []batchv1.JobCondition{{
				Type:   condType,
				Status: corev1.ConditionTrue,
			}},
		},
	}
}

func featSucceededDiagPod(namespace, jobName string) *corev1.Pod {
	return &corev1.Pod{
		Name:      jobName + "-pod",
		Namespace: namespace,
		Labels: map[string]string{
			ManagedByLabel:   ManagedByValue,
			testJobNameLabel: jobName,
		},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
}

func TestFeatureF1ReportTTLGC(t *testing.T) {
	baseTime := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	ttl := 2 * time.Hour

	t.Run("requeues before TTL expires", func(t *testing.T) {
		s := testScheme(t)
		completedAt := metav1.NewTime(baseTime.Add(-30 * time.Minute))
		rep := &nhv1alpha1.NodeReport{
			Name: testRep1,
			Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:       nhv1alpha1.ReportPhaseCleared,
				CompletedAt: &completedAt,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(rep).WithStatusSubresource(rep).Build()
		r := &NodeReportReconciler{
			Client:    c,
			Scheme:    s,
			Policies:  NewStaticPolicyStore(ResolvedPolicy{}),
			ReportTTL: ttl,
			Now:       func() time.Time { return baseTime },
		}

		res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		wantMinRequeue := 90 * time.Minute
		wantMaxRequeue := wantMinRequeue + min(ttl/20, 5*time.Minute)
		if res.RequeueAfter < wantMinRequeue || res.RequeueAfter > wantMaxRequeue {
			t.Fatalf("RequeueAfter = %v, want in [%v, %v]", res.RequeueAfter, wantMinRequeue, wantMaxRequeue)
		}
		var still nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &still); err != nil {
			t.Fatalf("expected report to remain before TTL, got err: %v", err)
		}
	})

	t.Run("deletes terminal report after TTL expires", func(t *testing.T) {
		s := testScheme(t)
		completedAt := metav1.NewTime(baseTime.Add(-3 * time.Hour))
		rep := &nhv1alpha1.NodeReport{
			Name: testRep2,
			Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:       nhv1alpha1.ReportPhaseConfirmedUnhealthy,
				CompletedAt: &completedAt,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(rep).WithStatusSubresource(rep).Build()
		r := &NodeReportReconciler{
			Client:    c,
			Scheme:    s,
			Policies:  NewStaticPolicyStore(ResolvedPolicy{}),
			ReportTTL: ttl,
			Now:       func() time.Time { return baseTime },
		}

		res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.RequeueAfter != 0 {
			t.Fatalf("expected zero RequeueAfter after GC deletion, got %v", res.RequeueAfter)
		}
		var gone nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: testRep2}, &gone); !apierrors.IsNotFound(err) {
			t.Fatalf("expected report to be deleted after TTL, got err=%v", err)
		}
	})

	t.Run("ReportTTL zero never deletes", func(t *testing.T) {
		s := testScheme(t)
		completedAt := metav1.NewTime(baseTime.Add(-72 * time.Hour))
		rep := &nhv1alpha1.NodeReport{
			Name: testRep3,
			Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:       nhv1alpha1.ReportPhaseCleared,
				CompletedAt: &completedAt,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(rep).WithStatusSubresource(rep).Build()
		r := &NodeReportReconciler{
			Client:    c,
			Scheme:    s,
			Policies:  NewStaticPolicyStore(ResolvedPolicy{}),
			ReportTTL: 0,
			Now:       func() time.Time { return baseTime },
		}

		res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep3})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.RequeueAfter != 0 {
			t.Fatalf("expected zero RequeueAfter when ReportTTL=0, got %v", res.RequeueAfter)
		}
		var still nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: testRep3}, &still); err != nil {
			t.Fatalf("expected report to be retained when ReportTTL=0, got err=%v", err)
		}
	})
}

func TestFeatureF2DryRun(t *testing.T) {
	t.Run("L1 DryRun does not taint and releases budget reservation", func(t *testing.T) {
		s := testScheme(t)
		n1 := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
		n2 := makeNode(testNode2)
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(n1, n2).Build()

		tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
		tracker.UpdateNode(n1)
		tracker.UpdateNode(n2)

		rules, err := ParseConditionRules([]string{testXidCond + "=True"})
		if err != nil {
			t.Fatal(err)
		}
		budget := QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1, Tracker: tracker}
		store := NewPolicyStore(ResolvedPolicy{
			UnhealthyConditions: rules,
			Budget:              budget,
		}, tracker)
		r := &NodeConditionReconciler{
			Client:   c,
			Policies: store,
			DryRun:   true,
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		var got corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&got, DefaultUnhealthyTaintKey) {
			t.Fatal("expected no unhealthy taint under DryRun=true")
		}
		if got.Annotations[QuarantineReasonAnnotation] != "" {
			t.Fatalf("expected no quarantine annotations under DryRun=true, got %+v", got.Annotations)
		}

		// Budget reservation must have been released so another node can reserve the single slot.
		ok, reason := tracker.Reserve(n2, 5, 1)
		if !ok {
			t.Fatalf("expected budget reservation to be released after DryRun, blocked: %s", reason)
		}
	})

	t.Run("L2/L3 DryRun does not taint or create diagnostic Job and releases budget reservation", func(t *testing.T) {
		s := testScheme(t)
		n1 := makeNode(testNode1)
		n2 := makeNode(testNode2)
		rep := &nhv1alpha1.NodeReport{
			Name: testRep1,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeverityConfirmed,
				Reason:   testNCCLReason,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(n1, n2, rep).WithStatusSubresource(rep).Build()

		tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
		tracker.UpdateNode(n1)
		tracker.UpdateNode(n2)

		store := NewPolicyStore(ResolvedPolicy{
			Budget:         QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1, Tracker: tracker},
			DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
		}, tracker)
		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies:            store,
			DryRun:              true,
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		var gotNode corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotNode, DefaultSuspectedTaintKey) || HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
			t.Fatalf("expected no quarantine taint under DryRun=true, got %+v", gotNode.Spec.Taints)
		}

		var jobs batchv1.JobList
		if err := c.List(context.Background(), &jobs, client.InNamespace(featTestNS)); err != nil {
			t.Fatal(err)
		}
		if len(jobs.Items) != 0 {
			t.Fatalf("expected 0 diagnostic jobs under DryRun=true, got %d", len(jobs.Items))
		}

		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhasePending {
			t.Fatalf("expected Pending phase under DryRun=true, got %s", gotRep.Status.Phase)
		}
		cond := meta.FindStatusCondition(gotRep.Status.Conditions, featReadyCond)
		if cond == nil || cond.Reason != "DryRun" {
			t.Fatalf("expected Ready condition with reason DryRun, got %+v", cond)
		}

		ok, reason := tracker.Reserve(n2, 5, 1)
		if !ok {
			t.Fatalf("expected budget reservation to be released after DryRun, blocked: %s", reason)
		}
	})
}

func TestFeatureF3EnhancedDiagnosticJobAndMetrics(t *testing.T) {
	t.Run("buildDiagnosticJob renders shm, RDMA resources, IPC_LOCK, hostNetwork, imagePullSecrets", func(t *testing.T) {
		r := &NodeReportReconciler{
			DiagnosticNamespace: featTestNS,
		}
		rep := &nhv1alpha1.NodeReport{
			Name: testRep1,
			UID:  types.UID("uid-f3-1"),
			Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: featRDMAReason},
		}
		prof := DiagnosticProfileConfig{
			Image:            featRDMAImage,
			Command:          []string{"ib_write_bw --report_gbits"},
			GPUCount:         2,
			ShmSize:          featShm4Gi,
			ExtraResources:   corev1.ResourceList{corev1.ResourceName(featRDMAResource): resource.MustParse(featQtyOne)},
			AllowIPCLock:     true,
			HostNetwork:      true,
			ImagePullSecrets: []string{"regcred", "harbor-pull"},
			TimeoutSeconds:   180,
		}

		job := r.buildDiagnosticJob(rep, featTestNS, DiagnosticJobName(rep.Name), prof)
		podSpec := job.Spec.Template.Spec

		if !podSpec.HostNetwork {
			t.Fatal("expected HostNetwork=true")
		}
		if len(podSpec.ImagePullSecrets) != 2 || podSpec.ImagePullSecrets[0].Name != "regcred" || podSpec.ImagePullSecrets[1].Name != "harbor-pull" {
			t.Fatalf("unexpected ImagePullSecrets: %+v", podSpec.ImagePullSecrets)
		}

		// Verify /dev/shm memory EmptyDir volume.
		var foundShmVol bool
		for _, v := range podSpec.Volumes {
			if v.Name == featDshmVol && v.EmptyDir != nil && v.EmptyDir.Medium == corev1.StorageMediumMemory &&
				v.EmptyDir.SizeLimit != nil && v.EmptyDir.SizeLimit.Equal(resource.MustParse(featShm4Gi)) {
				foundShmVol = true
			}
		}
		if !foundShmVol {
			t.Fatalf("expected 4Gi memory EmptyDir dshm volume, got %+v", podSpec.Volumes)
		}

		if len(podSpec.Containers) != 1 {
			t.Fatalf("expected 1 container, got %d", len(podSpec.Containers))
		}
		ctr := podSpec.Containers[0]

		var foundShmMount bool
		for _, vm := range ctr.VolumeMounts {
			if vm.Name == featDshmVol && vm.MountPath == featShmMountPath {
				foundShmMount = true
			}
		}
		if !foundShmMount {
			t.Fatalf("expected /dev/shm volumeMount, got %+v", ctr.VolumeMounts)
		}

		// Verify GPU + extra RDMA resources in Requests and Limits.
		rdmaKey := corev1.ResourceName(featRDMAResource)
		if req := ctr.Resources.Requests[rdmaKey]; !req.Equal(resource.MustParse(featQtyOne)) {
			t.Fatalf("expected RDMA request 1, got %v", req)
		}
		if lim := ctr.Resources.Limits[rdmaKey]; !lim.Equal(resource.MustParse(featQtyOne)) {
			t.Fatalf("expected RDMA limit 1, got %v", lim)
		}
		if gpuReq := ctr.Resources.Requests["nvidia.com/gpu"]; !gpuReq.Equal(resource.MustParse("2")) {
			t.Fatalf("expected GPU request 2, got %v", gpuReq)
		}

		// Verify IPC_LOCK capability added while ALL dropped.
		if ctr.SecurityContext == nil || ctr.SecurityContext.Capabilities == nil {
			t.Fatal("expected SecurityContext.Capabilities to be populated")
		}
		if !slices.Contains(ctr.SecurityContext.Capabilities.Add, corev1.Capability(featIPCLockCap)) {
			t.Fatalf("expected IPC_LOCK in Capabilities.Add, got %+v", ctr.SecurityContext.Capabilities.Add)
		}
		if !slices.Contains(ctr.SecurityContext.Capabilities.Drop, corev1.Capability("ALL")) {
			t.Fatalf("expected ALL in Capabilities.Drop, got %+v", ctr.SecurityContext.Capabilities.Drop)
		}
	})
}

func TestFeatureF3MultiMetricAndLTE(t *testing.T) {
	t.Run("evaluateDiagnosticOutput populates Status.Metrics and evaluates lte operator", func(t *testing.T) {
		multiLogPass := strings.Join([]string{
			`{"metric":{"name":"packet-loss","value":0.0,"unit":"%"}}`,
			`{"metric":{"name":"p99-latency","value":4.5,"unit":"us"}}`,
		}, "\n")
		multiLogFail := strings.Join([]string{
			`{"metric":{"name":"packet-loss","value":0.1,"unit":"%"}}`,
			`{"metric":{"name":"p99-latency","value":7.2,"unit":"us"}}`,
		}, "\n")

		for _, tc := range []struct {
			name       string
			logOutput  string
			wantPhase  nhv1alpha1.NodeReportPhase
			wantPassed bool
			wantLast   string
		}{
			{
				name:       "lte passes when metric <= threshold",
				logOutput:  multiLogPass,
				wantPhase:  nhv1alpha1.ReportPhaseCleared,
				wantPassed: true,
				wantLast:   "4.5",
			},
			{
				name:       "lte fails when metric > threshold",
				logOutput:  multiLogFail,
				wantPhase:  nhv1alpha1.ReportPhaseConfirmedUnhealthy,
				wantPassed: false,
				wantLast:   "7.2",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := testScheme(t)
				node := makeNode(testNode1)
				EnsureTaint(node, DefaultSuspectedTaintKey, TaintValueTrue)
				jobName := DiagnosticJobName(testRep1)
				job := featCompletedJob(jobName, testNode1, true)
				pod := featSucceededDiagPod(featTestNS, jobName)
				rep := &nhv1alpha1.NodeReport{
					Name: testRep1,
					Spec: nhv1alpha1.NodeReportSpec{
						NodeName: testNode1,
						Severity: nhv1alpha1.SeverityConfirmed,
						Reason:   featRDMAReason,
					},
					Status: nhv1alpha1.NodeReportStatus{
						Phase:         nhv1alpha1.ReportPhaseDiagnosing,
						DiagnosticJob: featTestNS + "/" + jobName,
					},
				}
				c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, job, pod, rep).WithStatusSubresource(rep).Build()
				r := &NodeReportReconciler{
					Client:              c,
					Scheme:              s,
					DiagnosticNamespace: featTestNS,
					Policies: newTestPolicyStore(ResolvedPolicy{
						Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
						DefaultProfile: DiagnosticProfileConfig{
							Image:          featRDMAImage,
							MinMetricValue: 5.0,
							MetricOperator: MetricOperatorLTE,
						},
					}, node),
					LogReader: func(context.Context, string, string, string) (string, error) {
						return tc.logOutput, nil
					},
				}

				if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
					t.Fatalf("unexpected error: %v", err)
				}

				var gotRep nhv1alpha1.NodeReport
				if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &gotRep); err != nil {
					t.Fatal(err)
				}
				if gotRep.Status.Phase != tc.wantPhase {
					t.Fatalf("phase = %s, want %s (msg=%s)", gotRep.Status.Phase, tc.wantPhase, gotRep.Status.Message)
				}
				if len(gotRep.Status.Metrics) != 2 {
					t.Fatalf("expected 2 metrics in Status.Metrics, got %+v", gotRep.Status.Metrics)
				}
				//nolint:staticcheck // Verifies backward-compatible v1alpha1 Status.Metric mirror.
				if gotRep.Status.Metric == nil || gotRep.Status.Metric.Name != "p99-latency" || gotRep.Status.Metric.Value != tc.wantLast {
					t.Fatalf("unexpected primary Status.Metric: %+v", gotRep.Status.Metric) //nolint:staticcheck // v1alpha1 compat assertion.
				}
				var gotNode corev1.Node
				if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
					t.Fatal(err)
				}
				if tc.wantPassed && HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
					t.Fatal("expected node not to be escalated when lte threshold passes")
				}
				if !tc.wantPassed && !HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
					t.Fatal("expected node to be escalated to unhealthy when lte threshold fails")
				}
			})
		}
	})
}

func TestFeatureF4ExemptionProvenanceAndVerify(t *testing.T) {
	fixedNow := time.Date(2026, 4, 2, 10, 0, 0, 0, time.UTC)

	t.Run("exempt node is skipped by L1 and L2/L3", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
		node.Annotations = map[string]string{ExemptAnnotation: TaintValueTrue}
		rep := &nhv1alpha1.NodeReport{
			Name: testRep1,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName:       testNode1,
				Severity:       nhv1alpha1.SeverityConfirmed,
				Reason:         testNCCLReason,
				SkipDiagnostic: true,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, rep).WithStatusSubresource(rep).Build()

		rules, err := ParseConditionRules([]string{testXidCond + "=True"})
		if err != nil {
			t.Fatal(err)
		}
		store := newTestPolicyStore(ResolvedPolicy{
			UnhealthyConditions: rules,
			Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		}, node)
		l1 := &NodeConditionReconciler{
			Client:   c,
			Policies: store,
		}
		if _, err := l1.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
			t.Fatal(err)
		}
		var gotNode corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
			t.Fatal("L1 must skip exempt node")
		}

		l23 := &NodeReportReconciler{
			Client:   c,
			Scheme:   s,
			Policies: store,
			Now:      func() time.Time { return fixedNow },
		}
		if _, err := l23.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
			t.Fatalf("expected Cleared phase for exempt node report, got %s", gotRep.Status.Phase)
		}
		cond := meta.FindStatusCondition(gotRep.Status.Conditions, featReadyCond)
		if cond == nil || cond.Reason != "NodeExempted" {
			t.Fatalf("expected Ready condition reason NodeExempted, got %+v", cond)
		}
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotNode, DefaultUnhealthyTaintKey) || HasTaint(&gotNode, DefaultSuspectedTaintKey) {
			t.Fatal("L2/L3 must not taint exempt node")
		}
	})

	t.Run("L1 writes provenance annotations and clears them on recovery", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node).Build()
		rules, err := ParseConditionRules([]string{testXidCond + "=True"})
		if err != nil {
			t.Fatal(err)
		}
		r := &NodeConditionReconciler{
			Client: c,
			Policies: newTestPolicyStore(ResolvedPolicy{
				UnhealthyConditions: rules,
				Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
				AutoClearHealthy:    true,
			}, node),
			Now: func() time.Time { return fixedNow },
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
			t.Fatal(err)
		}
		var got corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Annotations[QuarantineReasonAnnotation] != testXidCond+"=True" {
			t.Fatalf("unexpected quarantine-reason: %q", got.Annotations[QuarantineReasonAnnotation])
		}
		if got.Annotations[QuarantineSourceAnnotation] != featL1Source {
			t.Fatalf("unexpected quarantine-source: %q", got.Annotations[QuarantineSourceAnnotation])
		}
		if got.Annotations[QuarantinedAtAnnotation] != fixedNow.Format(time.RFC3339) {
			t.Fatalf("unexpected quarantined-at: %q", got.Annotations[QuarantinedAtAnnotation])
		}

		// Recover condition and reconcile again.
		for i := range got.Status.Conditions {
			if got.Status.Conditions[i].Type == testXidCond {
				got.Status.Conditions[i].Status = corev1.ConditionFalse
			}
		}
		if err := c.Status().Update(context.Background(), &got); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&got, DefaultUnhealthyTaintKey) {
			t.Fatal("expected unhealthy taint to be cleared on recovery")
		}
		for _, ann := range []string{QuarantineReasonAnnotation, QuarantineSourceAnnotation, QuarantinedAtAnnotation} {
			if _, exists := got.Annotations[ann]; exists {
				t.Fatalf("expected annotation %s to be cleared on recovery", ann)
			}
		}
	})
}

func TestFeatureF4L3Provenance(t *testing.T) {
	fixedNow := time.Date(2026, 4, 2, 10, 0, 0, 0, time.UTC)

	t.Run("L3 writes provenance annotations and clears them on diagnostic pass", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1)
		rep := &nhv1alpha1.NodeReport{
			Name: testRep1,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeverityConfirmed,
				Reason:   testNCCLReason,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, rep).WithStatusSubresource(rep).Build()
		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				Budget:         QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
				DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
			}, node),
			Now: func() time.Time { return fixedNow },
		}

		// First reconcile: applies suspected taint + provenance annotations and creates Job.
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		var gotNode corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if gotNode.Annotations[QuarantineReasonAnnotation] != testNCCLReason {
			t.Fatalf("unexpected quarantine-reason: %q", gotNode.Annotations[QuarantineReasonAnnotation])
		}
		if gotNode.Annotations[QuarantineSourceAnnotation] != "L2/nodereport/"+testRep1 {
			t.Fatalf("unexpected quarantine-source: %q", gotNode.Annotations[QuarantineSourceAnnotation])
		}
		if gotNode.Annotations[QuarantinedAtAnnotation] != fixedNow.Format(time.RFC3339) {
			t.Fatalf("unexpected quarantined-at: %q", gotNode.Annotations[QuarantinedAtAnnotation])
		}

		// Mark diagnostic Job succeeded and reconcile: clears taint and provenance annotations.
		var job batchv1.Job
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: featTestNS, Name: DiagnosticJobName(testRep1)}, &job); err != nil {
			t.Fatal(err)
		}
		job.Status.Succeeded = 1
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
		if err := c.Status().Update(context.Background(), &job); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotNode, DefaultSuspectedTaintKey) {
			t.Fatal("expected suspected taint to be cleared after diagnostic pass")
		}
		for _, ann := range []string{QuarantineReasonAnnotation, QuarantineSourceAnnotation, QuarantinedAtAnnotation} {
			if _, exists := gotNode.Annotations[ann]; exists {
				t.Fatalf("expected annotation %s to be cleared after diagnostic pass", ann)
			}
		}
	})
}

func TestFeatureF4ActionVerify(t *testing.T) {
	fixedNow := time.Date(2026, 4, 2, 10, 0, 0, 0, time.UTC)

	t.Run("ActionVerify refuses uncordon when L1 unhealthy condition is active", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
		EnsureTaint(node, DefaultUnhealthyTaintKey, TaintValueTrue)
		rep := &nhv1alpha1.NodeReport{
			Name: featVerifyRep,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Action:   nhv1alpha1.ActionVerify,
				Reason:   featVerifyReason,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, rep).WithStatusSubresource(rep).Build()
		rules, err := ParseConditionRules([]string{testXidCond + "=True"})
		if err != nil {
			t.Fatal(err)
		}
		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				UnhealthyConditions: rules,
				DefaultProfile:      DiagnosticProfileConfig{Image: testDiagImage},
			}, node),
			Now: func() time.Time { return fixedNow },
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: featVerifyRep}); err != nil {
			t.Fatal(err)
		}
		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: featVerifyRep}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy {
			t.Fatalf("expected ConfirmedUnhealthy when L1 condition active, got %s", gotRep.Status.Phase)
		}
		cond := meta.FindStatusCondition(gotRep.Status.Conditions, featReadyCond)
		if cond == nil || cond.Reason != "UnhealthyConditionActive" {
			t.Fatalf("expected Ready condition reason UnhealthyConditionActive, got %+v", cond)
		}
		var gotNode corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
			t.Fatal("expected unhealthy taint to remain when L1 condition is still active")
		}
	})

	t.Run("ActionVerify removes unhealthy taint and clears provenance on diagnostic pass", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionFalse})
		EnsureTaint(node, DefaultUnhealthyTaintKey, TaintValueTrue)
		SetQuarantineAnnotations(node, testXidCond+"=True", featL1Source, fixedNow.Add(-time.Hour))
		jobName := DiagnosticJobName(featVerifyRep)
		job := featCompletedJob(jobName, testNode1, true)
		rep := &nhv1alpha1.NodeReport{
			Name: featVerifyRep,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Action:   nhv1alpha1.ActionVerify,
				Reason:   featVerifyReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/" + jobName,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, job, rep).WithStatusSubresource(rep).Build()
		rules, err := ParseConditionRules([]string{testXidCond + "=True"})
		if err != nil {
			t.Fatal(err)
		}
		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				UnhealthyConditions: rules,
				DefaultProfile:      DiagnosticProfileConfig{Image: testDiagImage},
			}, node),
			Now: func() time.Time { return fixedNow },
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: featVerifyRep}); err != nil {
			t.Fatal(err)
		}
		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: featVerifyRep}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
			t.Fatalf("expected Cleared after ActionVerify pass, got %s", gotRep.Status.Phase)
		}
		var gotNode corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
			t.Fatal("expected unhealthy taint to be removed after ActionVerify pass")
		}
		for _, ann := range []string{QuarantineReasonAnnotation, QuarantineSourceAnnotation, QuarantinedAtAnnotation} {
			if _, exists := gotNode.Annotations[ann]; exists {
				t.Fatalf("expected provenance annotation %s to be cleared after ActionVerify pass", ann)
			}
		}
	})

	t.Run("ActionVerify preserves unhealthy taint on diagnostic failure", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionFalse})
		EnsureTaint(node, DefaultUnhealthyTaintKey, TaintValueTrue)
		jobName := DiagnosticJobName(featVerifyRep)
		job := featCompletedJob(jobName, testNode1, false)
		failedPod := &corev1.Pod{
			Name:      jobName + "-pod",
			Namespace: featTestNS,
			Labels: map[string]string{
				ManagedByLabel:   ManagedByValue,
				testJobNameLabel: jobName,
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodFailed,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: diagnosticContainerName,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode:  1,
							Reason:    terminatedReasonError,
							StartedAt: metav1.NewTime(fixedNow.Add(-time.Minute)),
						},
					},
				}},
			},
		}
		rep := &nhv1alpha1.NodeReport{
			Name: featVerifyRep,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Action:   nhv1alpha1.ActionVerify,
				Reason:   featVerifyReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/" + jobName,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, job, failedPod, rep).WithStatusSubresource(rep).Build()
		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
			}, node),
			Now: func() time.Time { return fixedNow },
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: featVerifyRep}); err != nil {
			t.Fatal(err)
		}
		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: featVerifyRep}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy {
			t.Fatalf("expected ConfirmedUnhealthy after ActionVerify failure, got %s", gotRep.Status.Phase)
		}
		var gotNode corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
			t.Fatal("expected unhealthy taint to be preserved after ActionVerify failure")
		}
	})
}

func TestVerifyPassRecordsLastClearedAtAndArmsCooldown(t *testing.T) {
	fixedNow := time.Date(2026, 4, 2, 10, 0, 0, 0, time.UTC)
	s := testScheme(t)
	node := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionFalse})
	EnsureTaint(node, DefaultUnhealthyTaintKey, TaintValueTrue)
	SetQuarantineAnnotations(node, testXidCond+"=True", featL1Source, fixedNow.Add(-time.Hour))
	jobName := DiagnosticJobName(featVerifyRep)
	job := featCompletedJob(jobName, testNode1, true)
	rep := &nhv1alpha1.NodeReport{
		Name: featVerifyRep,
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Action:   nhv1alpha1.ActionVerify,
			Reason:   featVerifyReason,
		},
		Status: nhv1alpha1.NodeReportStatus{
			Phase:         nhv1alpha1.ReportPhaseDiagnosing,
			DiagnosticJob: featTestNS + "/" + jobName,
		},
	}
	const susRep = "verify-cooldown-sus-1"
	suspected := &nhv1alpha1.NodeReport{
		Name:              susRep,
		CreationTimestamp: metav1.NewTime(fixedNow),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  featTaskA,
			Reason:   testNCCLReason,
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, job, rep, suspected).
		WithStatusSubresource(rep, suspected).Build()
	rules, err := ParseConditionRules([]string{testXidCond + "=True"})
	if err != nil {
		t.Fatal(err)
	}
	curTime := fixedNow
	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		DiagnosticNamespace: featTestNS,
		Policies: newTestPolicyStore(ResolvedPolicy{
			UnhealthyConditions: rules,
			MinDistinctTasks:    1,
			DiagnosticCooldown:  30 * time.Minute,
			AggregationWindow:   time.Hour,
			DefaultProfile:      DiagnosticProfileConfig{Image: testDiagImage},
		}, node),
		Now: func() time.Time { return curTime },
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: featVerifyRep}); err != nil {
		t.Fatal(err)
	}
	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: featVerifyRep}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
		t.Fatalf("expected Cleared after ActionVerify pass, got %s", gotRep.Status.Phase)
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	wantCleared := fixedNow.Format(time.RFC3339)
	if got := gotNode.Annotations[LastClearedAtAnnotation]; got != wantCleared {
		t.Fatalf("expected %s=%q after ActionVerify pass, got %q", LastClearedAtAnnotation, wantCleared, got)
	}
	if !strings.Contains(gotNode.Annotations[DiagHistoryAnnotation], wantCleared) {
		t.Fatalf("expected %s to contain %q after ActionVerify pass, got %q",
			DiagHistoryAnnotation, wantCleared, gotNode.Annotations[DiagHistoryAnnotation])
	}

	// A Suspected report arriving inside the cooldown window must be skipped.
	curTime = fixedNow.Add(5 * time.Minute)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: susRep}); err != nil {
		t.Fatal(err)
	}
	var gotSus nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: susRep}, &gotSus); err != nil {
		t.Fatal(err)
	}
	if gotSus.Status.Phase != nhv1alpha1.ReportPhaseCleared {
		t.Fatalf("expected Suspected report in cooldown to settle Cleared, got %s", gotSus.Status.Phase)
	}
	cond := meta.FindStatusCondition(gotSus.Status.Conditions, featReadyCond)
	if cond == nil || cond.Reason != reasonInCooldown {
		t.Fatalf("expected Ready condition reason InCooldown, got %+v", cond)
	}
}

func TestFeatureF5HoldDurationCooldownAndFlapping(t *testing.T) {
	baseNow := time.Date(2026, 4, 3, 10, 0, 0, 0, time.UTC)

	t.Run("L1 ConditionHoldDuration requeues before hold and taints after hold", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1, corev1.NodeCondition{
			Type:               testXidCond,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(baseNow.Add(-30 * time.Second)),
		})
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node).Build()
		rules, err := ParseConditionRules([]string{testXidCond + "=True"})
		if err != nil {
			t.Fatal(err)
		}

		curTime := baseNow
		r := &NodeConditionReconciler{
			Client: c,
			Policies: newTestPolicyStore(ResolvedPolicy{
				UnhealthyConditions:   rules,
				ConditionHoldDuration: 2 * time.Minute,
				Budget:                QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			}, node),
			Now: func() time.Time { return curTime },
		}

		res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
		if err != nil {
			t.Fatal(err)
		}
		if res.RequeueAfter != 90*time.Second {
			t.Fatalf("RequeueAfter = %v, want 1m30s", res.RequeueAfter)
		}
		var got corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&got, DefaultUnhealthyTaintKey) {
			t.Fatal("expected no taint before ConditionHoldDuration elapses")
		}

		// Advance clock past hold duration.
		curTime = baseNow.Add(90 * time.Second)
		res, err = r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
		if err != nil {
			t.Fatal(err)
		}
		if res.RequeueAfter != 0 {
			t.Fatalf("expected zero RequeueAfter once hold duration elapsed, got %v", res.RequeueAfter)
		}
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&got, DefaultUnhealthyTaintKey) {
			t.Fatal("expected unhealthy taint once ConditionHoldDuration elapsed")
		}
	})

	t.Run("L2/L3 DiagnosticCooldown skips Suspected but allows Confirmed", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1)
		node.Annotations = map[string]string{
			LastClearedAtAnnotation: baseNow.Add(-5 * time.Minute).Format(time.RFC3339),
		}
		suspected1 := &nhv1alpha1.NodeReport{
			Name:              testRep1,
			CreationTimestamp: metav1.NewTime(baseNow),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  featTaskA,
				Reason:   testNCCLReason,
			},
		}
		suspected2 := &nhv1alpha1.NodeReport{
			Name:              testRep2,
			CreationTimestamp: metav1.NewTime(baseNow),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  featTaskB,
				Reason:   testNCCLReason,
			},
		}
		confirmed := &nhv1alpha1.NodeReport{
			Name:              testRep3,
			CreationTimestamp: metav1.NewTime(baseNow),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeverityConfirmed,
				Reason:   testNCCLReason,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).
			WithObjects(node, suspected1, suspected2, confirmed).
			WithStatusSubresource(suspected1, suspected2, confirmed).Build()

		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				MinDistinctTasks:   2,
				DiagnosticCooldown: 30 * time.Minute,
				Budget:             QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
				DefaultProfile:     DiagnosticProfileConfig{Image: testDiagImage},
			}, node),
			Now: func() time.Time { return baseNow },
		}

		// Suspected report is skipped with InCooldown.
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		var gotSus nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &gotSus); err != nil {
			t.Fatal(err)
		}
		if gotSus.Status.Phase != nhv1alpha1.ReportPhaseCleared {
			t.Fatalf("expected Suspected report in cooldown to settle Cleared, got %s", gotSus.Status.Phase)
		}
		cond := meta.FindStatusCondition(gotSus.Status.Conditions, featReadyCond)
		if cond == nil || cond.Reason != reasonInCooldown {
			t.Fatalf("expected Ready condition reason InCooldown, got %+v", cond)
		}

		// Confirmed report bypasses cooldown and proceeds to Diagnosing.
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep3}); err != nil {
			t.Fatal(err)
		}
		var gotConf nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: testRep3}, &gotConf); err != nil {
			t.Fatal(err)
		}
		if gotConf.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
			t.Fatalf("expected Confirmed report to bypass cooldown and enter Diagnosing, got %s", gotConf.Status.Phase)
		}
	})

	t.Run("L2/L3 MaxDiagnosticsPerWindow triggers FlappingDetected without quarantining", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1)
		history := strings.Join([]string{
			baseNow.Add(-50 * time.Minute).Format(time.RFC3339),
			baseNow.Add(-35 * time.Minute).Format(time.RFC3339),
			baseNow.Add(-20 * time.Minute).Format(time.RFC3339),
		}, ",")
		node.Annotations = map[string]string{
			DiagHistoryAnnotation: history,
		}
		rep1 := &nhv1alpha1.NodeReport{
			Name:              testRep1,
			CreationTimestamp: metav1.NewTime(baseNow),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  featTaskA,
				Reason:   testSlowReason,
			},
		}
		rep2 := &nhv1alpha1.NodeReport{
			Name:              testRep2,
			CreationTimestamp: metav1.NewTime(baseNow),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  featTaskB,
				Reason:   testSlowReason,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).
			WithObjects(node, rep1, rep2).
			WithStatusSubresource(rep1, rep2).Build()

		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				MinDistinctTasks:        2,
				FlappingWindow:          time.Hour,
				MaxDiagnosticsPerWindow: 3,
				Budget:                  QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
				DefaultProfile:          DiagnosticProfileConfig{Image: testDiagImage},
			}, node),
			Now: func() time.Time { return baseNow },
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
			t.Fatalf("expected Cleared phase on flapping detection, got %s", gotRep.Status.Phase)
		}
		cond := meta.FindStatusCondition(gotRep.Status.Conditions, featReadyCond)
		if cond == nil || cond.Reason != "FlappingDetected" {
			t.Fatalf("expected Ready condition reason FlappingDetected, got %+v", cond)
		}
		var gotNode corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotNode, DefaultSuspectedTaintKey) || HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
			t.Fatal("expected flapping node not to be quarantined")
		}
	})
}

func TestFeatureF6PolicyReconcilerAndMultiPool(t *testing.T) {
	fixedNow := time.Date(2026, 4, 4, 10, 0, 0, 0, time.UTC)

	t.Run("NodeHealthPolicyReconciler compiles valid policy and marks Ready=False on invalid spec", func(t *testing.T) {
		s := testScheme(t)
		defaults := ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		}
		store := NewPolicyStore(defaults, nil)

		// Pre-populate 4 pool nodes, 1 already quarantined.
		poolNodes := make([]client.Object, 0, 4)
		for i, name := range []string{testNodeH1001, "h100-2", "h100-3", "h100-4"} {
			n := makeNode(name)
			n.Labels = map[string]string{featPoolLabelKey: featPoolGPU}
			if i == 0 {
				EnsureTaint(n, DefaultUnhealthyTaintKey, TaintValueTrue)
			}
			store.UpdateNode(n)
			poolNodes = append(poolNodes, n)
		}

		validPol := &nhv1alpha1.NodeHealthPolicy{
			Name:       featH100Policy,
			Generation: 2,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Priority: 50,
				NodeSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{featPoolLabelKey: featPoolGPU},
				},
				UnhealthyConditions: []string{testXidCond + "=True"},
				Budget: &nhv1alpha1.BudgetSpec{
					MaxUnhealthyPercent: new(int32(25)),
					MinAllowed:          new(int32(1)),
				},
			},
		}
		invalidPol := &nhv1alpha1.NodeHealthPolicy{
			Name:       featBadPolicy,
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				UnhealthyConditions: []string{testXidCond + "=InvalidStatus"},
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).
			WithObjects(append(poolNodes, validPol, invalidPol)...).
			WithStatusSubresource(validPol, invalidPol).Build()

		r := &NodeHealthPolicyReconciler{
			Client:                c,
			Policies:              store,
			StatusRefreshInterval: 15 * time.Second,
			Now:                   func() time.Time { return fixedNow },
		}

		res, err := r.Reconcile(context.Background(), ctrl.Request{Name: featH100Policy})
		if err != nil {
			t.Fatalf("unexpected error reconciling valid policy: %v", err)
		}
		if res.RequeueAfter != 15*time.Second {
			t.Fatalf("RequeueAfter = %v, want 15s", res.RequeueAfter)
		}
		var gotValid nhv1alpha1.NodeHealthPolicy
		if err := c.Get(context.Background(), types.NamespacedName{Name: featH100Policy}, &gotValid); err != nil {
			t.Fatal(err)
		}
		if gotValid.Status.PoolNodes != 4 || gotValid.Status.QuarantinedNodes != 1 || gotValid.Status.BudgetLimit != 1 {
			t.Fatalf("unexpected policy status counts: %+v", gotValid.Status)
		}
		cond := meta.FindStatusCondition(gotValid.Status.Conditions, featReadyCond)
		if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "Reconciled" {
			t.Fatalf("expected Ready=True (Reconciled), got %+v", cond)
		}

		// Invalid policy sets Ready=False (InvalidSpec) without returning an error.
		res, err = r.Reconcile(context.Background(), ctrl.Request{Name: featBadPolicy})
		if err != nil {
			t.Fatalf("expected nil error for invalid policy spec, got %v", err)
		}
		if res.RequeueAfter != 0 {
			t.Fatalf("expected zero RequeueAfter for invalid policy, got %v", res.RequeueAfter)
		}
		var gotInvalid nhv1alpha1.NodeHealthPolicy
		if err := c.Get(context.Background(), types.NamespacedName{Name: featBadPolicy}, &gotInvalid); err != nil {
			t.Fatal(err)
		}
		badCond := meta.FindStatusCondition(gotInvalid.Status.Conditions, featReadyCond)
		if badCond == nil || badCond.Status != metav1.ConditionFalse || badCond.Reason != "InvalidSpec" {
			t.Fatalf("expected Ready=False (InvalidSpec), got %+v", badCond)
		}
	})

	t.Run("NodeReportReconciler selects reason-specific diagnostic profile from PolicyStore", func(t *testing.T) {
		s := testScheme(t)
		n1 := makeNode(testNode1)
		n1.Labels = map[string]string{featPoolLabelKey: featPoolGPU}
		n2 := makeNode(testNode2)
		n2.Labels = map[string]string{featPoolLabelKey: featPoolGPU}

		defaults := ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		}
		store := NewPolicyStore(defaults, nil)
		store.SetSecurityConfig(PolicySecurityConfig{
			AllowHostNetwork: true,
			AllowIPCLock:     true,
		})
		pol := &nhv1alpha1.NodeHealthPolicy{
			Name: "pool-diag-policy",
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Priority: 10,
				NodeSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{featPoolLabelKey: featPoolGPU},
				},
				Budget: &nhv1alpha1.BudgetSpec{
					MaxUnhealthyPercent: new(int32(100)),
					MinAllowed:          new(int32(2)),
				},
				Diagnostics: &nhv1alpha1.DiagnosticsSpec{
					DefaultProfile: "nccl-default",
					Profiles: []nhv1alpha1.DiagnosticProfile{
						{
							Name:         "rdma-profile",
							MatchReasons: []string{featRDMAReason},
							Image:        featRDMAImage,
							AllowIPCLock: true,
							HostNetwork:  true,
						},
						{
							Name:  "nccl-default",
							Image: featNCCLImage,
						},
					},
				},
			},
		}
		if err := store.UpsertPolicy(pol); err != nil {
			t.Fatal(err)
		}
		store.UpdateNode(n1)
		store.UpdateNode(n2)

		rdmaRep := &nhv1alpha1.NodeReport{
			Name: testRep1,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeverityConfirmed,
				Reason:   featRDMAReason,
			},
		}
		slowRep := &nhv1alpha1.NodeReport{
			Name: testRep2,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode2,
				Severity: nhv1alpha1.SeverityConfirmed,
				Reason:   testSlowReason,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).
			WithObjects(n1, n2, rdmaRep, slowRep).
			WithStatusSubresource(rdmaRep, slowRep).Build()

		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies:            store,
			Now:                 func() time.Time { return fixedNow },
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		var rdmaJob batchv1.Job
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: featTestNS, Name: DiagnosticJobName(testRep1)}, &rdmaJob); err != nil {
			t.Fatalf("expected RDMA diagnostic job: %v", err)
		}
		if rdmaJob.Spec.Template.Spec.Containers[0].Image != featRDMAImage {
			t.Fatalf("RDMA job image = %q, want %q", rdmaJob.Spec.Template.Spec.Containers[0].Image, featRDMAImage)
		}
		if !rdmaJob.Spec.Template.Spec.HostNetwork {
			t.Fatal("expected RDMA profile HostNetwork=true")
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2}); err != nil {
			t.Fatal(err)
		}
		var ncclJob batchv1.Job
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: featTestNS, Name: DiagnosticJobName(testRep2)}, &ncclJob); err != nil {
			t.Fatalf("expected default NCCL diagnostic job: %v", err)
		}
		if ncclJob.Spec.Template.Spec.Containers[0].Image != featNCCLImage {
			t.Fatalf("fallback job image = %q, want %q", ncclJob.Spec.Template.Spec.Containers[0].Image, featNCCLImage)
		}
		if ncclJob.Spec.Template.Spec.HostNetwork {
			t.Fatal("expected default profile HostNetwork=false")
		}
	})
}

func TestFeatureF8WebhookNotifierIntegration(t *testing.T) {
	fixedNow := time.Date(2026, 4, 5, 10, 0, 0, 0, time.UTC)

	t.Run("L1 emits NodeQuarantined and QuarantineBlockedByBudget", func(t *testing.T) {
		s := testScheme(t)
		n1 := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
		n2 := makeNode(testNode2, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
		n3 := makeNode(featNode3)
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(n1, n2, n3).Build()

		rules, err := ParseConditionRules([]string{testXidCond + "=True"})
		if err != nil {
			t.Fatal(err)
		}
		rec := &recordingNotifier{}
		r := &NodeConditionReconciler{
			Client: c,
			Policies: newTestPolicyStore(ResolvedPolicy{
				UnhealthyConditions: rules,
				Budget:              QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
			}, n1, n2, n3),
			Notifier: rec,
			Now:      func() time.Time { return fixedNow },
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode2}); err != nil {
			t.Fatal(err)
		}

		evts := rec.snapshot()
		if len(evts) != 2 {
			t.Fatalf("expected 2 L1 webhook events, got %d: %+v", len(evts), evts)
		}
		if evts[0].Event != notify.EventNodeQuarantined || evts[0].Node != testNode1 || evts[0].Layer != "L1" {
			t.Fatalf("unexpected first event: %+v", evts[0])
		}
		if evts[1].Event != notify.EventQuarantineBlockedByBudget || evts[1].Node != testNode2 || evts[1].Layer != "L1" {
			t.Fatalf("unexpected second event: %+v", evts[1])
		}
	})

	t.Run("L2/L3 emits NodeQuarantined, QuarantineBlockedByBudget, and DiagnosticFailed", func(t *testing.T) {
		s := testScheme(t)
		n1 := makeNode(testNode1)
		n2 := makeNode(testNode2)
		n3 := makeNode(featNode3)
		EnsureTaint(n3, DefaultSuspectedTaintKey, TaintValueTrue)

		// rep1: Confirmed + SkipDiagnostic on gn-1 -> NodeQuarantined.
		rep1 := &nhv1alpha1.NodeReport{
			Name: testRep1,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName:       testNode1,
				Severity:       nhv1alpha1.SeverityConfirmed,
				Reason:         testNCCLReason,
				SkipDiagnostic: true,
			},
		}
		// rep2: Confirmed on gn-2 -> blocked by budget -> QuarantineBlockedByBudget.
		rep2 := &nhv1alpha1.NodeReport{
			Name: testRep2,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode2,
				Severity: nhv1alpha1.SeverityConfirmed,
				Reason:   testNCCLReason,
			},
		}
		// rep3: Diagnosing on gn-3 with failed Job -> DiagnosticFailed.
		jobName := DiagnosticJobName(testRep3)
		failedJob := featCompletedJob(jobName, featNode3, false)
		failedPod := &corev1.Pod{
			Name:      jobName + "-pod",
			Namespace: featTestNS,
			Labels: map[string]string{
				ManagedByLabel:   ManagedByValue,
				testJobNameLabel: jobName,
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodFailed,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: diagnosticContainerName,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode:  1,
							Reason:    terminatedReasonError,
							StartedAt: metav1.NewTime(fixedNow.Add(-time.Minute)),
						},
					},
				}},
			},
		}
		rep3 := &nhv1alpha1.NodeReport{
			Name: testRep3,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: featNode3,
				Severity: nhv1alpha1.SeverityConfirmed,
				Reason:   testSlowReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/" + jobName,
			},
		}

		c := fake.NewClientBuilder().WithScheme(s).
			WithObjects(n1, n2, n3, failedJob, failedPod, rep1, rep2, rep3).
			WithStatusSubresource(rep1, rep2, rep3).Build()

		rec := &recordingNotifier{}
		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				Budget:         QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 2},
				DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
			}, n1, n2, n3),
			Notifier: rec,
			Now:      func() time.Time { return fixedNow },
		}

		// Reconcile rep1 (quarantines gn-1 -> total quarantined = 2: gn-1 + gn-3).
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		// Reconcile rep2 (budget limit 2 already reached -> QuarantineBlockedByBudget).
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2}); err != nil {
			t.Fatal(err)
		}
		// Reconcile rep3 (gn-3 already holds suspected taint so budget passes; failed Job -> DiagnosticFailed).
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep3}); err != nil {
			t.Fatal(err)
		}

		evts := rec.snapshot()
		if len(evts) != 3 {
			t.Fatalf("expected 3 L2/L3 webhook events, got %d: %+v", len(evts), evts)
		}
		if evts[0].Event != notify.EventNodeQuarantined || evts[0].Node != testNode1 || evts[0].Report != testRep1 {
			t.Fatalf("unexpected event[0]: %+v", evts[0])
		}
		if evts[1].Event != notify.EventQuarantineBlockedByBudget || evts[1].Node != testNode2 || evts[1].Report != testRep2 {
			t.Fatalf("unexpected event[1]: %+v", evts[1])
		}
		if evts[2].Event != notify.EventDiagnosticFailed || evts[2].Node != featNode3 || evts[2].Report != testRep3 {
			t.Fatalf("unexpected event[2]: %+v", evts[2])
		}
	})
}

func TestFeatureB1ConcurrentSingleDiagnosticJob(t *testing.T) {
	fixedNow := time.Date(2026, 4, 6, 10, 0, 0, 0, time.UTC)
	s := testScheme(t)
	node := makeNode(testNode1)
	rep1 := &nhv1alpha1.NodeReport{
		Name:              testRep1,
		UID:               types.UID("uid-b1-1"),
		CreationTimestamp: metav1.NewTime(fixedNow),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  featTaskA,
			Reason:   testNCCLReason,
		},
	}
	rep2 := &nhv1alpha1.NodeReport{
		Name:              testRep2,
		UID:               types.UID("uid-b1-2"),
		CreationTimestamp: metav1.NewTime(fixedNow),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  featTaskB,
			Reason:   testNCCLReason,
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).
		WithObjects(node, rep1, rep2).
		WithStatusSubresource(rep1, rep2).Build()

	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		DiagnosticNamespace: featTestNS,
		Policies: newTestPolicyStore(ResolvedPolicy{
			MinDistinctTasks: 2,
			Budget:           QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile:   DiagnosticProfileConfig{Image: testDiagImage},
		}, node),
		Now: func() time.Time { return fixedNow },
	}

	start := make(chan struct{})
	names := []string{testRep1, testRep2}
	errs := make([]error, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func(idx int, repName string) {
			defer wg.Done()
			<-start
			_, errs[idx] = r.Reconcile(context.Background(), ctrl.Request{Name: repName})
		}(i, name)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent reconcile %s failed: %v", names[i], err)
		}
	}

	var jobs batchv1.JobList
	if err := c.List(context.Background(), &jobs, client.InNamespace(featTestNS)); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 1 {
		t.Fatalf("expected exactly 1 diagnostic Job for concurrent Suspected reports, got %d", len(jobs.Items))
	}

	var got1, got2 nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &got1); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: testRep2}, &got2); err != nil {
		t.Fatal(err)
	}
	wantJobRef := featTestNS + "/" + jobs.Items[0].Name
	if got1.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing || got1.Status.DiagnosticJob != wantJobRef {
		t.Fatalf("rep1 status = (%s, %q), want (Diagnosing, %q)", got1.Status.Phase, got1.Status.DiagnosticJob, wantJobRef)
	}
	if got2.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing || got2.Status.DiagnosticJob != wantJobRef {
		t.Fatalf("rep2 status = (%s, %q), want (Diagnosing, %q)", got2.Status.Phase, got2.Status.DiagnosticJob, wantJobRef)
	}
}

func TestFeatureB6ActionVerifyMessage(t *testing.T) {
	const (
		wantClearedMsg      = "unhealthy taint cleared"
		forbiddenClearedMsg = "suspected taint cleared"
	)
	fixedNow := time.Date(2026, 4, 6, 11, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name           string
		minMetricValue float64
		logOutput      string
	}{
		{
			name: "without metric threshold",
		},
		{
			name:           "with metric threshold",
			minMetricValue: 150,
			logOutput:      `{"metric":{"name":"busbw","value":185.5,"unit":"GB/s"}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testScheme(t)
			node := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionFalse})
			EnsureTaint(node, DefaultUnhealthyTaintKey, TaintValueTrue)
			jobName := DiagnosticJobName(featVerifyRep)
			job := featCompletedJob(jobName, testNode1, true)
			objs := []client.Object{node, job}
			if tc.logOutput != "" {
				objs = append(objs, featSucceededDiagPod(featTestNS, jobName))
			}
			rep := &nhv1alpha1.NodeReport{
				Name: featVerifyRep,
				Spec: nhv1alpha1.NodeReportSpec{
					NodeName: testNode1,
					Action:   nhv1alpha1.ActionVerify,
					Reason:   featVerifyReason,
				},
				Status: nhv1alpha1.NodeReportStatus{
					Phase:         nhv1alpha1.ReportPhaseDiagnosing,
					DiagnosticJob: featTestNS + "/" + jobName,
				},
			}
			objs = append(objs, rep)
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).WithStatusSubresource(rep).Build()
			r := &NodeReportReconciler{
				Client:              c,
				Scheme:              s,
				DiagnosticNamespace: featTestNS,
				Policies: newTestPolicyStore(ResolvedPolicy{
					DefaultProfile: DiagnosticProfileConfig{
						Image:          testDiagImage,
						MinMetricValue: tc.minMetricValue,
					},
				}, node),
				Now: func() time.Time { return fixedNow },
			}
			if tc.logOutput != "" {
				out := tc.logOutput
				r.LogReader = func(context.Context, string, string, string) (string, error) {
					return out, nil
				}
			}

			if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: featVerifyRep}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			var gotRep nhv1alpha1.NodeReport
			if err := c.Get(context.Background(), types.NamespacedName{Name: featVerifyRep}, &gotRep); err != nil {
				t.Fatal(err)
			}
			if gotRep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
				t.Fatalf("phase = %s, want Cleared (msg=%q)", gotRep.Status.Phase, gotRep.Status.Message)
			}
			if !strings.Contains(gotRep.Status.Message, wantClearedMsg) {
				t.Fatalf("expected ActionVerify pass message to mention %q, got %q", wantClearedMsg, gotRep.Status.Message)
			}
			if strings.Contains(gotRep.Status.Message, forbiddenClearedMsg) {
				t.Fatalf("expected ActionVerify pass message not to mention %q, got %q", forbiddenClearedMsg, gotRep.Status.Message)
			}
		})
	}
}

func TestFeatureB7ExemptEventDeduplication(t *testing.T) {
	const exemptEventReason = "NodeQuarantineExempted"
	drainExemptEvents := func(rec *events.FakeRecorder) int {
		count := 0
		for {
			select {
			case ev := <-rec.Events:
				if strings.Contains(ev, exemptEventReason) {
					count++
				}
			default:
				return count
			}
		}
	}

	s := testScheme(t)
	node := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
	node.Annotations = map[string]string{ExemptAnnotation: TaintValueTrue}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(node).Build()

	rules, err := ParseConditionRules([]string{testXidCond + "=True"})
	if err != nil {
		t.Fatal(err)
	}
	rec := events.NewFakeRecorder(10)
	r := &NodeConditionReconciler{
		Client:   c,
		Recorder: rec,
		Policies: newTestPolicyStore(ResolvedPolicy{
			UnhealthyConditions: rules,
			Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		}, node),
	}

	// First reconcile emits NodeQuarantineExempted once.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	if got := drainExemptEvents(rec); got != 1 {
		t.Fatalf("first reconcile exempt event count = %d, want 1", got)
	}

	// Second reconcile while still unhealthy must not re-emit NodeQuarantineExempted.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	if got := drainExemptEvents(rec); got != 0 {
		t.Fatalf("second reconcile exempt event count = %d, want 0 (deduplicated)", got)
	}

	setXidStatus := func(status corev1.ConditionStatus) {
		t.Helper()
		var cur corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &cur); err != nil {
			t.Fatal(err)
		}
		for i := range cur.Status.Conditions {
			if cur.Status.Conditions[i].Type == testXidCond {
				cur.Status.Conditions[i].Status = status
			}
		}
		if err := c.Status().Update(context.Background(), &cur); err != nil {
			t.Fatal(err)
		}
	}

	// Node recovers -> clears deduplication state without emitting exempt event.
	setXidStatus(corev1.ConditionFalse)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	if got := drainExemptEvents(rec); got != 0 {
		t.Fatalf("recovery reconcile exempt event count = %d, want 0", got)
	}

	// Node becomes unhealthy again -> re-emits NodeQuarantineExempted once.
	setXidStatus(corev1.ConditionTrue)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	if got := drainExemptEvents(rec); got != 1 {
		t.Fatalf("re-unhealthy reconcile exempt event count = %d, want 1", got)
	}
}

func TestFeatureShellFreeExecAndAcceleratorResource(t *testing.T) {
	const amdGPUResource = corev1.ResourceName("amd.com/gpu")
	r := &NodeReportReconciler{
		DiagnosticNamespace: featTestNS,
	}
	rep := &nhv1alpha1.NodeReport{
		Name: testRep1,
		UID:  types.UID("uid-shell-free-1"),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
	}
	wantCmd := []string{"/usr/local/bin/rccl-tests"}
	wantArgs := []string{"-b", "8M", "-e", "256M"}
	prof := DiagnosticProfileConfig{
		Image:               featNCCLImage,
		Command:             wantCmd,
		Args:                wantArgs,
		GPUCount:            4,
		AcceleratorResource: string(amdGPUResource),
		TimeoutSeconds:      120,
	}

	job := r.buildDiagnosticJob(rep, featTestNS, DiagnosticJobName(rep.Name), prof)
	if len(job.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("expected 1 container, got %d", len(job.Spec.Template.Spec.Containers))
	}
	ctr := job.Spec.Template.Spec.Containers[0]

	if !slices.Equal(ctr.Command, wantCmd) {
		t.Fatalf("container Command = %v, want direct exec %v (without /bin/sh -c)", ctr.Command, wantCmd)
	}
	if !slices.Equal(ctr.Args, wantArgs) {
		t.Fatalf("container Args = %v, want %v", ctr.Args, wantArgs)
	}
	wantQty := resource.MustParse("4")
	if req := ctr.Resources.Requests[amdGPUResource]; !req.Equal(wantQty) {
		t.Fatalf("expected %s request 4, got %v", amdGPUResource, req)
	}
	if lim := ctr.Resources.Limits[amdGPUResource]; !lim.Equal(wantQty) {
		t.Fatalf("expected %s limit 4, got %v", amdGPUResource, lim)
	}
	if _, hasNvidia := ctr.Resources.Requests[corev1.ResourceName(DefaultAcceleratorResource)]; hasNvidia {
		t.Fatalf("expected no %s request when AcceleratorResource=%s", DefaultAcceleratorResource, amdGPUResource)
	}
	if ctr.SecurityContext == nil || ctr.SecurityContext.ReadOnlyRootFilesystem == nil || !*ctr.SecurityContext.ReadOnlyRootFilesystem {
		t.Fatalf("expected ReadOnlyRootFilesystem=true, got %+v", ctr.SecurityContext)
	}
}

func TestFeatureSanitizeMetricField(t *testing.T) {
	t.Run("strips control chars and ANSI escape from name and unit", func(t *testing.T) {
		raw := `{"metric":{"name":"gpu\r\n\u001b[31mbw\u0007\u007f","value":250.5,"unit":"GB/s\r\n\u001b[0m\u0000"}}`
		ms := ParseAllDiagnosticMetrics(raw)
		if len(ms) != 1 {
			t.Fatalf("expected 1 metric, got %d", len(ms))
		}
		m := &ms[0]
		if strings.ContainsAny(m.Name, "\r\n\x1b\x00\x07\x7f") {
			t.Fatalf("expected control characters stripped from name, got %q", m.Name)
		}
		if strings.ContainsAny(m.Unit, "\r\n\x1b\x00\x07\x7f") {
			t.Fatalf("expected control characters stripped from unit, got %q", m.Unit)
		}
		if m.Name != "gpu[31mbw" {
			t.Fatalf("name = %q, want %q", m.Name, "gpu[31mbw")
		}
		if m.Unit != "GB/s[0m" {
			t.Fatalf("unit = %q, want %q", m.Unit, "GB/s[0m")
		}
	})

	t.Run("truncates overly long name and unit", func(t *testing.T) {
		longName := strings.Repeat("a", maxMetricNameLen+20)
		longUnit := strings.Repeat("u", maxMetricUnitLen+20)
		raw := `{"metric":{"name":"` + longName + `","value":100,"unit":"` + longUnit + `"}}`
		ms := ParseAllDiagnosticMetrics(raw)
		if len(ms) != 1 {
			t.Fatalf("expected 1 metric for long name/unit, got %d", len(ms))
		}
		m := &ms[0]
		if len(m.Name) != maxMetricNameLen {
			t.Fatalf("len(name) = %d, want %d", len(m.Name), maxMetricNameLen)
		}
		if len(m.Unit) != maxMetricUnitLen {
			t.Fatalf("len(unit) = %d, want %d", len(m.Unit), maxMetricUnitLen)
		}
	})

	t.Run("rejects name that sanitizes to empty", func(t *testing.T) {
		raw := `{"metric":{"name":"\r\n\t\u001b\u0000\u007f   ","value":42,"unit":"GB/s"}}`
		if ms := ParseAllDiagnosticMetrics(raw); len(ms) != 0 {
			t.Fatalf("expected metric with empty sanitized name to be rejected, got %+v", ms)
		}
	})
}

func TestFeatureExemptDeleteCleanup(t *testing.T) {
	drainExemptEvents := func(rec *events.FakeRecorder) int {
		count := 0
		for {
			select {
			case ev := <-rec.Events:
				if strings.Contains(ev, "NodeQuarantineExempted") {
					count++
				}
			default:
				return count
			}
		}
	}

	s := testScheme(t)
	node := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
	node.Annotations = map[string]string{ExemptAnnotation: TaintValueTrue}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(node).Build()

	rules, err := ParseConditionRules([]string{testXidCond + "=True"})
	if err != nil {
		t.Fatal(err)
	}
	rec := events.NewFakeRecorder(10)
	r := &NodeConditionReconciler{
		Client:   c,
		Recorder: rec,
		Policies: newTestPolicyStore(ResolvedPolicy{
			UnhealthyConditions: rules,
			Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		}, node),
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	if got := drainExemptEvents(rec); got != 1 {
		t.Fatalf("initial reconcile exempt event count = %d, want 1", got)
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	if got := drainExemptEvents(rec); got != 0 {
		t.Fatalf("second reconcile exempt event count = %d, want 0", got)
	}

	pred := r.EventPredicate()
	if pred.DeleteFunc(event.DeleteEvent{Object: node}) {
		t.Fatal("expected DeleteFunc to return false")
	}

	// Re-created node with same name must emit NodeQuarantineExempted again.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	if got := drainExemptEvents(rec); got != 1 {
		t.Fatalf("post-delete reconcile exempt event count = %d, want 1", got)
	}
}

func TestFeatureDiagnosticCPUMemoryLimits(t *testing.T) {
	r := &NodeReportReconciler{DiagnosticNamespace: featTestNS}
	rep := &nhv1alpha1.NodeReport{
		Name: testRep1,
		UID:  types.UID("uid-cpu-mem-1"),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
	}

	t.Run("applies CPULimit and MemoryLimit to Limits and Requests", func(t *testing.T) {
		const cpuLimit = "2"
		prof := DiagnosticProfileConfig{
			Image:       featNCCLImage,
			CPULimit:    cpuLimit,
			MemoryLimit: testMemLimit2Gi,
		}
		job := r.buildDiagnosticJob(rep, featTestNS, DiagnosticJobName(rep.Name), prof)
		ctr := job.Spec.Template.Spec.Containers[0]

		wantCPULim := resource.MustParse(cpuLimit)
		wantCPUReq := resource.MustParse("500m")
		wantMemLim := resource.MustParse(testMemLimit2Gi)
		wantMemReq := resource.MustParse("512Mi")

		if got := ctr.Resources.Limits[corev1.ResourceCPU]; !got.Equal(wantCPULim) {
			t.Fatalf("cpu limit = %v, want %v", got, wantCPULim)
		}
		if got := ctr.Resources.Requests[corev1.ResourceCPU]; !got.Equal(wantCPUReq) {
			t.Fatalf("cpu request = %v, want %v", got, wantCPUReq)
		}
		if got := ctr.Resources.Limits[corev1.ResourceMemory]; !got.Equal(wantMemLim) {
			t.Fatalf("memory limit = %v, want %v", got, wantMemLim)
		}
		if got := ctr.Resources.Requests[corev1.ResourceMemory]; !got.Equal(wantMemReq) {
			t.Fatalf("memory request = %v, want %v", got, wantMemReq)
		}
	})

	for _, tc := range []struct {
		name   string
		cpuLim string
		memLim string
	}{
		{name: "skips when zero", cpuLim: "0", memLim: "0"},
		{name: "skips when empty", cpuLim: "", memLim: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prof := DiagnosticProfileConfig{
				Image:       featNCCLImage,
				CPULimit:    tc.cpuLim,
				MemoryLimit: tc.memLim,
			}
			job := r.buildDiagnosticJob(rep, featTestNS, DiagnosticJobName(rep.Name), prof)
			ctr := job.Spec.Template.Spec.Containers[0]
			if _, ok := ctr.Resources.Limits[corev1.ResourceCPU]; ok {
				t.Fatalf("expected no cpu limit when CPULimit=%q", tc.cpuLim)
			}
			if _, ok := ctr.Resources.Requests[corev1.ResourceCPU]; ok {
				t.Fatalf("expected no cpu request when CPULimit=%q", tc.cpuLim)
			}
			if _, ok := ctr.Resources.Limits[corev1.ResourceMemory]; ok {
				t.Fatalf("expected no memory limit when MemoryLimit=%q", tc.memLim)
			}
			if _, ok := ctr.Resources.Requests[corev1.ResourceMemory]; ok {
				t.Fatalf("expected no memory request when MemoryLimit=%q", tc.memLim)
			}
		})
	}
}

func TestFeatureB8CacheLagSingleDiagnosticJob(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	existingJobName := DiagnosticJobName(testRep1)
	existingJobRef := featTestNS + "/" + existingJobName

	newBaseObjects := func() (*corev1.Node, *nhv1alpha1.NodeReport, *batchv1.Job) {
		node := makeNode(testNode1)
		EnsureTaint(node, DefaultSuspectedTaintKey, TaintValueTrue)
		rep2 := &nhv1alpha1.NodeReport{
			Name:       testRep2,
			UID:        types.UID("uid-b8-rep2"),
			Finalizers: []string{ReportFinalizer},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				Reason:   testNCCLReason,
			},
		}
		activeJob := &batchv1.Job{
			Name:      existingJobName,
			Namespace: featTestNS,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				NodeLabel:      SafeLabelValue(testNode1),
			},
			Annotations: map[string]string{
				NodeNameAnnotation: testNode1,
			},
		}
		return node, rep2, activeJob
	}

	t.Run("reuses active job via APIReader when cache lags", func(t *testing.T) {
		s := testScheme(t)
		node, rep2, activeJob := newBaseObjects()
		cacheClient := fake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&nhv1alpha1.NodeReport{}).
			WithObjects(node, rep2).
			Build()
		apiReader := fake.NewClientBuilder().
			WithScheme(s).
			WithObjects(activeJob).
			Build()

		r := &NodeReportReconciler{
			Client:              cacheClient,
			APIReader:           apiReader,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				MinDistinctTasks: 1,
				Budget:           QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
				DefaultProfile:   DiagnosticProfileConfig{Image: featNCCLImage},
			}, node),
			Now: func() time.Time { return now },
		}
		r.recordActiveNodeJob(testNode1, existingJobRef)

		res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2})
		if err != nil {
			t.Fatal(err)
		}
		if res.RequeueAfter <= 0 {
			t.Fatalf("expected positive RequeueAfter while active job runs, got %v", res.RequeueAfter)
		}

		var jobs batchv1.JobList
		if err := cacheClient.List(context.Background(), &jobs, client.InNamespace(featTestNS)); err != nil {
			t.Fatal(err)
		}
		if len(jobs.Items) != 0 {
			t.Fatalf("expected no duplicate diagnostic Job created, got %d", len(jobs.Items))
		}

		var gotRep nhv1alpha1.NodeReport
		if err := cacheClient.Get(context.Background(), types.NamespacedName{Name: testRep2}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
			t.Fatalf("phase = %q, want %q", gotRep.Status.Phase, nhv1alpha1.ReportPhaseDiagnosing)
		}
		if gotRep.Status.DiagnosticJob != existingJobRef {
			t.Fatalf("diagnosticJob = %q, want %q", gotRep.Status.DiagnosticJob, existingJobRef)
		}
	})

	t.Run("waits for cache sync without APIReader inside grace window", func(t *testing.T) {
		s := testScheme(t)
		node, rep2, _ := newBaseObjects()
		cacheClient := fake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&nhv1alpha1.NodeReport{}).
			WithObjects(node, rep2).
			Build()

		current := now
		r := &NodeReportReconciler{
			Client:              cacheClient,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				MinDistinctTasks: 1,
				Budget:           QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
				DefaultProfile:   DiagnosticProfileConfig{Image: featNCCLImage},
			}, node),
			Now: func() time.Time { return current },
		}
		r.recordActiveNodeJob(testNode1, existingJobRef)
		current = now.Add(time.Second)

		res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2})
		if err != nil {
			t.Fatal(err)
		}
		if res.RequeueAfter != diagCacheSyncRequeue {
			t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, diagCacheSyncRequeue)
		}

		var jobs batchv1.JobList
		if err := cacheClient.List(context.Background(), &jobs, client.InNamespace(featTestNS)); err != nil {
			t.Fatal(err)
		}
		if len(jobs.Items) != 0 {
			t.Fatalf("expected no duplicate diagnostic Job created during cache sync grace, got %d", len(jobs.Items))
		}

		var gotRep nhv1alpha1.NodeReport
		if err := cacheClient.Get(context.Background(), types.NamespacedName{Name: testRep2}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
			t.Fatalf("phase = %q, want %q", gotRep.Status.Phase, nhv1alpha1.ReportPhaseDiagnosing)
		}
		if gotRep.Status.DiagnosticJob != existingJobRef {
			t.Fatalf("diagnosticJob = %q, want %q", gotRep.Status.DiagnosticJob, existingJobRef)
		}
	})
}

func TestFeatureDiagnosticTmpVolumeAndRuntimeClass(t *testing.T) {
	const testRuntimeClass = "nvidia"
	r := &NodeReportReconciler{
		DiagnosticNamespace: featTestNS,
	}
	rep := &nhv1alpha1.NodeReport{
		Name: testRep1,
		UID:  types.UID("uid-tmp-rc-1"),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
	}

	prof := DiagnosticProfileConfig{
		Image:            featNCCLImage,
		RuntimeClassName: testRuntimeClass,
	}
	job := r.buildDiagnosticJob(rep, featTestNS, DiagnosticJobName(rep.Name), prof)
	podSpec := job.Spec.Template.Spec

	if podSpec.RuntimeClassName == nil || *podSpec.RuntimeClassName != testRuntimeClass {
		t.Fatalf("expected RuntimeClassName=%q, got %v", testRuntimeClass, podSpec.RuntimeClassName)
	}

	var foundTmpVol bool
	wantTmpSize := resource.MustParse(DefaultTmpSizeLimit)
	for _, v := range podSpec.Volumes {
		if v.Name == testTmpVolName && v.EmptyDir != nil && v.EmptyDir.SizeLimit != nil && v.EmptyDir.SizeLimit.Equal(wantTmpSize) {
			foundTmpVol = true
		}
	}
	if !foundTmpVol {
		t.Fatalf("expected bounded %s tmp EmptyDir volume, got %+v", DefaultTmpSizeLimit, podSpec.Volumes)
	}

	ctr := podSpec.Containers[0]
	var foundTmpMount bool
	for _, vm := range ctr.VolumeMounts {
		if vm.Name == testTmpVolName && vm.MountPath == "/tmp" {
			foundTmpMount = true
		}
	}
	if !foundTmpMount {
		t.Fatalf("expected /tmp volumeMount, got %+v", ctr.VolumeMounts)
	}
	if ctr.SecurityContext == nil || ctr.SecurityContext.ReadOnlyRootFilesystem == nil || !*ctr.SecurityContext.ReadOnlyRootFilesystem {
		t.Fatalf("expected ReadOnlyRootFilesystem=true, got %+v", ctr.SecurityContext)
	}

	// Unset RuntimeClassName leaves PodSpec.RuntimeClassName nil.
	jobNoRC := r.buildDiagnosticJob(rep, featTestNS, DiagnosticJobName(rep.Name), DiagnosticProfileConfig{Image: featNCCLImage})
	if jobNoRC.Spec.Template.Spec.RuntimeClassName != nil {
		t.Fatalf("expected nil RuntimeClassName when unset, got %q", *jobNoRC.Spec.Template.Spec.RuntimeClassName)
	}
}

func TestMapDiagnosticJobSkipsUnboundPendingSiblings(t *testing.T) {
	s := testScheme(t)
	jobName := DiagnosticJobName(testRep2)
	jobRef := featTestNS + "/" + jobName

	pendingSibling := &nhv1alpha1.NodeReport{
		Name:   testRep1,
		UID:    types.UID("uid-pending-1"),
		Spec:   nhv1alpha1.NodeReportSpec{NodeName: testNode1, Severity: nhv1alpha1.SeveritySuspected, Reason: testNCCLReason, TaskRef: "ns/a"},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhasePending},
	}
	owningReport := &nhv1alpha1.NodeReport{
		Name:   testRep2,
		UID:    types.UID("uid-owner-2"),
		Spec:   nhv1alpha1.NodeReportSpec{NodeName: testNode1, Severity: nhv1alpha1.SeveritySuspected, Reason: testNCCLReason, TaskRef: "ns/b"},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing, DiagnosticJob: jobRef},
	}
	job := &batchv1.Job{
		Name:      jobName,
		Namespace: featTestNS,
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			NodeLabel:      SafeLabelValue(testNode1),
			ReportLabel:    SafeLabelValue(testRep2),
		},
		Annotations: map[string]string{
			NodeNameAnnotation:  testNode1,
			ReportUIDAnnotation: string(owningReport.UID),
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
		WithObjects(pendingSibling, owningReport).
		Build()

	r := &NodeReportReconciler{
		Client:       c,
		UseNodeIndex: true,
	}

	reqs := r.mapDiagnosticJobToReports(context.Background(), job)
	if len(reqs) != 1 || reqs[0].Name != testRep2 {
		t.Fatalf("expected only bound report %q to be enqueued, got %+v", testRep2, reqs)
	}
}

func TestSuspectedDiagnosticPassEmitsNodeRecoveredWebhook(t *testing.T) {
	fixedNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	t.Run("emits NodeSuspected then NodeRecovered on suspected diagnostic pass", func(t *testing.T) {
		s := testScheme(t)
		n1 := makeNode(testNode1)
		n1.Labels = map[string]string{testPoolKey: testPoolH100}
		n2 := makeNode(testNode2)
		n2.Labels = map[string]string{testPoolKey: testPoolH100}
		rep1 := &nhv1alpha1.NodeReport{
			Name:              testRep1,
			UID:               types.UID("uid-o2-rep-1"),
			CreationTimestamp: metav1.NewTime(fixedNow),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  featTaskA,
				Reason:   testNCCLReason,
			},
		}
		rep2 := &nhv1alpha1.NodeReport{
			Name:              testRep2,
			UID:               types.UID("uid-o2-rep-2"),
			CreationTimestamp: metav1.NewTime(fixedNow),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  featTaskB,
				Reason:   testNCCLReason,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).
			WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
			WithObjects(n1, n2, rep1, rep2).
			WithStatusSubresource(rep1, rep2).Build()

		store := NewStaticPolicyStore(ResolvedPolicy{
			MinDistinctTasks:  2,
			AggregationWindow: 30 * time.Minute,
			Budget:            QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Image:          testDiagImage,
				MinMetricValue: 150,
			},
		})
		if err := store.UpsertPolicy(&nhv1alpha1.NodeHealthPolicy{
			Name:       testPoolH100Name,
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
			},
		}); err != nil {
			t.Fatal(err)
		}
		store.UpdateNode(n1)
		store.UpdateNode(n2)

		rec := &recordingNotifier{}
		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			UseNodeIndex:        true,
			DiagnosticNamespace: featTestNS,
			Policies:            store,
			LogReader: func(_ context.Context, _, _, _ string) (string, error) {
				return "# Avg bus bandwidth    : 185.50", nil
			},
			Notifier: rec,
			Now:      func() time.Time { return fixedNow },
		}

		// Reconcile rep1 -> applies suspected taint, emits NodeSuspected, creates Job.
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		// Reconcile rep2 -> attaches to same Job without duplicating NodeSuspected.
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2}); err != nil {
			t.Fatal(err)
		}

		var jobs batchv1.JobList
		if err := c.List(context.Background(), &jobs, client.InNamespace(featTestNS)); err != nil {
			t.Fatal(err)
		}
		if len(jobs.Items) != 1 {
			t.Fatalf("expected 1 diagnostic Job, got %d", len(jobs.Items))
		}
		diagPod := &corev1.Pod{
			Name:      "diag-o2-pod-1",
			Namespace: featTestNS,
			Labels:    map[string]string{ManagedByLabel: ManagedByValue, testJobNameLabel: jobs.Items[0].Name},
			Status:    corev1.PodStatus{Phase: corev1.PodSucceeded},
		}
		if err := c.Create(context.Background(), diagPod); err != nil {
			t.Fatal(err)
		}
		jobs.Items[0].Status.Succeeded = 1
		if err := c.Status().Update(context.Background(), &jobs.Items[0]); err != nil {
			t.Fatal(err)
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2}); err != nil {
			t.Fatal(err)
		}

		evts := rec.snapshot()
		if len(evts) != 2 {
			t.Fatalf("expected 2 webhook events (NodeSuspected + NodeRecovered), got %d: %+v", len(evts), evts)
		}
		if evts[0].Event != notify.EventNodeSuspected || evts[0].Layer != "L2" || evts[0].Node != testNode1 {
			t.Fatalf("unexpected first event: %+v", evts[0])
		}
		got := evts[1]
		if got.Event != notify.EventNodeRecovered ||
			got.Layer != "L3" ||
			got.Policy != testPoolH100Name ||
			got.Node != testNode1 ||
			got.Reason != testNCCLReason ||
			got.Report != testRep2 ||
			!got.Timestamp.Equal(fixedNow.UTC()) {
			t.Fatalf("unexpected NodeRecovered payload: %+v", got)
		}
		if got.Metric == nil || got.Metric.Name != testAvgBusBandwidth || got.Metric.Value != "185.5" {
			t.Fatalf("expected metric avg-bus-bandwidth=185.5, got %+v", got.Metric)
		}
		if !strings.Contains(got.Message, "suspected taint cleared") {
			t.Fatalf("expected message to mention suspected taint cleared, got %q", got.Message)
		}
	})

	t.Run("confirmed report passing diagnostic emits NodeRecovered", func(t *testing.T) {
		s := testScheme(t)
		n1 := makeNode(testNode1)
		EnsureTaint(n1, DefaultSuspectedTaintKey, TaintValueTrue)
		jobName := DiagnosticJobName(testRep1)
		passedJob := featCompletedJob(jobName, testNode1, true)
		rep := &nhv1alpha1.NodeReport{
			Name: testRep1,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeverityConfirmed,
				Reason:   testSlowReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/" + jobName,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).
			WithObjects(n1, passedJob, rep).
			WithStatusSubresource(rep).Build()

		rec := &recordingNotifier{}
		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				PolicyName:     testPoolH100Name,
				Budget:         QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
				DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
			}, n1),
			Notifier: rec,
			Now:      func() time.Time { return fixedNow },
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		evts := rec.snapshot()
		if len(evts) != 1 || evts[0].Event != notify.EventNodeRecovered || evts[0].Layer != "L3" {
			t.Fatalf("expected 1 L3 NodeRecovered event, got %+v", evts)
		}
	})
}

func TestSuspectedDiagnosticPassWebhookDedupeAndNegatives(t *testing.T) {
	fixedNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	t.Run("sibling reconcile and retry without suspected taint do not duplicate NodeRecovered", func(t *testing.T) {
		s := testScheme(t)
		n1 := makeNode(testNode1)
		EnsureTaint(n1, DefaultSuspectedTaintKey, TaintValueTrue)
		jobName := DiagnosticJobName(testRep1)
		passedJob := featCompletedJob(jobName, testNode1, true)
		rep1 := &nhv1alpha1.NodeReport{
			Name: testRep1,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  featTaskA,
				Reason:   testNCCLReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/" + jobName,
			},
		}
		rep2 := &nhv1alpha1.NodeReport{
			Name: testRep2,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  featTaskB,
				Reason:   testNCCLReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/" + jobName,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).
			WithObjects(n1, passedJob, rep1, rep2).
			WithStatusSubresource(rep1, rep2).Build()

		rec := &recordingNotifier{}
		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				PolicyName:     testPoolH100Name,
				Budget:         QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
				DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
			}, n1),
			Notifier: rec,
			Now:      func() time.Time { return fixedNow },
		}

		// Simulate sibling/retry verdict when rep1 clears the taint first, then another
		// diagnosing report executes applyDiagnosticVerdict after taint is already gone.
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		// Force rep3 directly into Diagnosing referencing the same passed Job on the
		// already-cleared node (mirrors concurrent sibling worker or post-patch retry).
		rep3 := &nhv1alpha1.NodeReport{
			Name: testRep3,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  "ns/task-c",
				Reason:   testNCCLReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/" + jobName,
			},
		}
		if err := c.Create(context.Background(), rep3); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep3}); err != nil {
			t.Fatal(err)
		}

		evts := rec.snapshot()
		if len(evts) != 1 || evts[0].Event != notify.EventNodeRecovered || evts[0].Report != testRep1 {
			t.Fatalf("expected strictly 1 NodeRecovered event from %s, got %+v", testRep1, evts)
		}
	})

	t.Run("does not emit NodeRecovered when node holds permanent unhealthy taint or on patrol pass", func(t *testing.T) {
		s := testScheme(t)
		unhealthyNode := makeNode(testNode1)
		EnsureTaint(unhealthyNode, DefaultUnhealthyTaintKey, TaintValueTrue)
		EnsureTaint(unhealthyNode, DefaultSuspectedTaintKey, TaintValueTrue)
		job1Name := DiagnosticJobName(testRep1)
		passedJob1 := featCompletedJob(job1Name, testNode1, true)
		repUnhealthy := &nhv1alpha1.NodeReport{
			Name: testRep1,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				Reason:   testNCCLReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/" + job1Name,
			},
		}

		patrolNode := makeNode(testNode2)
		job2Name := DiagnosticJobName(testRep2)
		passedJob2 := featCompletedJob(job2Name, testNode2, true)
		repPatrol := &nhv1alpha1.NodeReport{
			Name: testRep2,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode2,
				Action:   nhv1alpha1.ActionPatrol,
				Reason:   "IdlePatrol",
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/" + job2Name,
			},
		}

		c := fake.NewClientBuilder().WithScheme(s).
			WithObjects(unhealthyNode, patrolNode, passedJob1, passedJob2, repUnhealthy, repPatrol).
			WithStatusSubresource(repUnhealthy, repPatrol).Build()

		rec := &recordingNotifier{}
		r := &NodeReportReconciler{
			Client:              c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies: newTestPolicyStore(ResolvedPolicy{
				Budget:         QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
				DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
			}, unhealthyNode, patrolNode),
			Notifier: rec,
			Now:      func() time.Time { return fixedNow },
		}

		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2}); err != nil {
			t.Fatal(err)
		}

		if evts := rec.snapshot(); len(evts) != 0 {
			t.Fatalf("expected no webhook events for AlreadyUnhealthy or Patrol pass, got %+v", evts)
		}
	})
}
