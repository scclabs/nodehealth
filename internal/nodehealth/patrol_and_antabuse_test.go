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
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	testPatrolReason        = "IdlePatrol"
	testPatrolProfile       = "idle-patrol"
	testPatrolPriorityClass = "nodehealth-patrol-low"
	testPreflightHWReason   = "PreflightHardwareFault"
)

func readDiagCounter(t *testing.T, verdict string) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.DiagnosticsTotal.WithLabelValues(verdict).Write(&m); err != nil {
		t.Fatalf("read DiagnosticsTotal(%s): %v", verdict, err)
	}
	return m.GetCounter().GetValue()
}

func readBudgetBlocksCounter(t *testing.T) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.BudgetBlocksTotal.Write(&m); err != nil {
		t.Fatalf("read BudgetBlocksTotal: %v", err)
	}
	return m.GetCounter().GetValue()
}

func TestPatrolPassWritesLastPatrolledAtWithoutTaintsOrDiagHistory(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	node := makeNode(testNode1)
	rep := &nhv1alpha1.NodeReport{
		Name: "patrol-pass-1",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Action:   nhv1alpha1.ActionPatrol,
			Reason:   testPatrolReason,
			Source:   "idle-patrol-cronjob",
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, rep).
		WithStatusSubresource(rep).
		Build()

	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		DefaultProfile: DiagnosticProfileConfig{
			Name:                  testPatrolProfile,
			Image:                 testDiagImage,
			PriorityClassName:     testPatrolPriorityClass,
			PendingTimeoutSeconds: 90,
			MetricRules: []CompiledMetricRule{
				{Name: "dcgm_diag_pass", Operator: MetricOperatorEQ, Threshold: 1, Required: true},
			},
		},
	}
	r := &NodeReportReconciler{
		Client:   c,
		Scheme:   s,
		Policies: newTestPolicyStore(defaults, node),
		LogReader: func(context.Context, string, string, string) (string, error) {
			return `{"metric":{"name":"dcgm_diag_pass","value":1,"unit":"bool"}}`, nil
		},
		Now: func() time.Time { return now },
	}

	ctx := context.Background()
	res, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name})
	if err != nil {
		t.Fatalf("initial patrol reconcile: %v", err)
	}
	if res.RequeueAfter != diagPollRequeue {
		t.Fatalf("RequeueAfter = %s, want %s", res.RequeueAfter, diagPollRequeue)
	}

	// Node must NOT receive suspected or unhealthy taint when Patrol launches its Job.
	var gotNode corev1.Node
	if err := c.Get(ctx, types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultSuspectedTaintKey) || HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected zero quarantine taints during Patrol, got %+v", gotNode.Spec.Taints)
	}

	// Report must have finalizer attached and reference the created diagnostic Job.
	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if !controllerutil.ContainsFinalizer(&gotRep, ReportFinalizer) {
		t.Fatal("expected ReportFinalizer attached to active Patrol report")
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing || gotRep.Status.DiagnosticJob == "" {
		t.Fatalf("unexpected Diagnosing state: %+v", gotRep.Status)
	}

	// Verify diagnostic Job renders PriorityClassName.
	ns, jobName, _ := strings.Cut(gotRep.Status.DiagnosticJob, "/")
	var job batchv1.Job
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job); err != nil {
		t.Fatal(err)
	}
	if job.Spec.Template.Spec.PriorityClassName != testPatrolPriorityClass {
		t.Fatalf("Job PriorityClassName = %q, want %q", job.Spec.Template.Spec.PriorityClassName, testPatrolPriorityClass)
	}

	// Mark Job + Pod succeeded and reconcile verdict.
	pod := &corev1.Pod{
		Name:      jobName + "-pod",
		Namespace: ns,
		Labels: map[string]string{
			ManagedByLabel:   ManagedByValue,
			testJobNameLabel: jobName,
		},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	job.CreationTimestamp = metav1.NewTime(now)
	if err := c.Update(ctx, &job); err != nil {
		t.Fatal(err)
	}
	job.Status.Succeeded = 1
	if err := c.Status().Update(ctx, &job); err != nil {
		t.Fatal(err)
	}

	beforePassed := readDiagCounter(t, "patrol_passed")
	finishTime := now.Add(45 * time.Second)
	r.Now = func() time.Time { return finishTime }

	if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
		t.Fatalf("verdict reconcile: %v", err)
	}
	if got := readDiagCounter(t, "patrol_passed") - beforePassed; got != 1 {
		t.Fatalf("patrol_passed counter delta = %v, want 1", got)
	}

	if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
		t.Fatalf("report phase = %s, want Cleared", gotRep.Status.Phase)
	}
	cond := meta.FindStatusCondition(gotRep.Status.Conditions, conditionTypeReady)
	if cond == nil || cond.Reason != "PatrolPassed" {
		t.Fatalf("expected Ready condition reason PatrolPassed, got %+v", cond)
	}
	if controllerutil.ContainsFinalizer(&gotRep, ReportFinalizer) {
		t.Fatal("expected ReportFinalizer removed after terminal Patrol verdict")
	}

	if err := c.Get(ctx, types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultSuspectedTaintKey) || HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected no taints after Patrol pass, got %+v", gotNode.Spec.Taints)
	}
	patrolledAt, ok := LastPatrolledAt(&gotNode)
	if !ok || !patrolledAt.Equal(finishTime) {
		t.Fatalf("LastPatrolledAt = (%v, %v), want (%v, true)", patrolledAt, ok, finishTime)
	}
	if gotNode.Annotations[DiagHistoryAnnotation] != "" {
		t.Fatalf("Patrol pass must NOT touch %s, got %q", DiagHistoryAnnotation, gotNode.Annotations[DiagHistoryAnnotation])
	}
	if gotNode.Annotations[LastClearedAtAnnotation] != "" {
		t.Fatalf("Patrol pass must NOT overwrite %s, got %q", LastClearedAtAnnotation, gotNode.Annotations[LastClearedAtAnnotation])
	}
}

func TestPatrolFailWithinBudgetAppliesUnhealthyTaint(t *testing.T) {
	cases := []struct {
		name           string
		jobFailed      bool
		logOutput      string
		wantCondReason string
	}{
		{
			name:           "job failed escalates to unhealthy",
			jobFailed:      true,
			wantCondReason: "DiagnosticFailed",
		},
		{
			name:           "metric rule failed escalates to unhealthy",
			jobFailed:      false,
			logOutput:      `{"metric":{"name":"dcgm_diag_pass","value":0,"unit":"bool"}}`,
			wantCondReason: "ThresholdFailed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := testScheme(t)
			now := time.Date(2026, 12, 22, 11, 0, 0, 0, time.UTC)
			node := makeNode(testNode1)
			rep := &nhv1alpha1.NodeReport{
				Name: "patrol-fail-1",
				Spec: nhv1alpha1.NodeReportSpec{
					NodeName: testNode1,
					Action:   nhv1alpha1.ActionPatrol,
					Reason:   testPatrolReason,
				},
			}
			c := fake.NewClientBuilder().
				WithScheme(s).
				WithObjects(node, rep).
				WithStatusSubresource(rep).
				Build()
			notif := &recordingNotifier{}
			defaults := ResolvedPolicy{
				Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
				DefaultProfile: DiagnosticProfileConfig{
					Image: testDiagImage,
					MetricRules: []CompiledMetricRule{
						{Name: "dcgm_diag_pass", Operator: MetricOperatorEQ, Threshold: 1, Required: true},
					},
				},
			}
			r := &NodeReportReconciler{
				Client:   c,
				Scheme:   s,
				Policies: newTestPolicyStore(defaults, node),
				Notifier: notif,
				LogReader: func(context.Context, string, string, string) (string, error) {
					return tc.logOutput, nil
				},
				Now: func() time.Time { return now },
			}

			ctx := context.Background()
			if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
				t.Fatal(err)
			}
			var gotRep nhv1alpha1.NodeReport
			if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
				t.Fatal(err)
			}
			ns, jobName, _ := strings.Cut(gotRep.Status.DiagnosticJob, "/")
			var job batchv1.Job
			if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job); err != nil {
				t.Fatal(err)
			}
			job.CreationTimestamp = metav1.NewTime(now)
			if err := c.Update(ctx, &job); err != nil {
				t.Fatal(err)
			}
			if tc.jobFailed {
				job.Status.Failed = 1
				pod := &corev1.Pod{
					Name:      jobName + "-pod",
					Namespace: ns,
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
									StartedAt: metav1.NewTime(now),
								},
							},
						}},
					},
				}
				if err := c.Create(ctx, pod); err != nil {
					t.Fatal(err)
				}
			} else {
				job.Status.Succeeded = 1
				pod := &corev1.Pod{
					Name:      jobName + "-pod",
					Namespace: ns,
					Labels: map[string]string{
						ManagedByLabel:   ManagedByValue,
						testJobNameLabel: jobName,
					},
					Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
				}
				if err := c.Create(ctx, pod); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Status().Update(ctx, &job); err != nil {
				t.Fatal(err)
			}

			beforeConfirmed := readDiagCounter(t, "confirmed_unhealthy")
			if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
				t.Fatal(err)
			}
			if got := readDiagCounter(t, "confirmed_unhealthy") - beforeConfirmed; got != 1 {
				t.Fatalf("confirmed_unhealthy counter delta = %v, want 1", got)
			}

			if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
				t.Fatal(err)
			}
			if gotRep.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy {
				t.Fatalf("report phase = %s, want ConfirmedUnhealthy", gotRep.Status.Phase)
			}
			cond := meta.FindStatusCondition(gotRep.Status.Conditions, conditionTypeReady)
			if cond == nil || cond.Reason != tc.wantCondReason {
				t.Fatalf("expected Ready reason %s, got %+v", tc.wantCondReason, cond)
			}

			var gotNode corev1.Node
			if err := c.Get(ctx, types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
				t.Fatal(err)
			}
			if !HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
				t.Fatal("expected permanent unhealthy taint applied after Patrol failure")
			}
			if gotNode.Annotations[QuarantineSourceAnnotation] != "L3/patrol/"+rep.Name {
				t.Fatalf("quarantine source = %q, want %q", gotNode.Annotations[QuarantineSourceAnnotation], "L3/patrol/"+rep.Name)
			}
			evts := notif.snapshot()
			if len(evts) != 1 || evts[0].Event != notify.EventDiagnosticFailed || evts[0].Layer != "L3" {
				t.Fatalf("unexpected notifications: %+v", evts)
			}
		})
	}
}

func TestPatrolFailBlockedByBudgetRetriesWithoutDuplicateJob(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	// 10-node pool with 5% budget (limit = 1). Node 0 is already unhealthy, so budget is full.
	nodes := make([]*corev1.Node, 10)
	objs := make([]client.Object, 0, 11)
	for i := range 10 {
		n := makeNode("pool-node-" + string(rune('a'+i)))
		if i == 0 {
			EnsureTaint(n, DefaultUnhealthyTaintKey, TaintValueTrue)
		}
		nodes[i] = n
		objs = append(objs, n)
	}
	target := nodes[1]
	rep := &nhv1alpha1.NodeReport{
		Name: "patrol-budget-1",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: target.Name,
			Action:   nhv1alpha1.ActionPatrol,
			Reason:   testPatrolReason,
		},
	}
	objs = append(objs, rep)

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(objs...).
		WithStatusSubresource(rep).
		Build()

	notif := &recordingNotifier{}
	defaults := ResolvedPolicy{
		Budget:         QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
	}
	store := newTestPolicyStore(defaults, nodes...)
	r := &NodeReportReconciler{
		Client:   c,
		Scheme:   s,
		Policies: store,
		Notifier: notif,
		Now:      func() time.Time { return now },
	}

	ctx := context.Background()
	// Step 1: Launch patrol diagnostic Job.
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
		t.Fatal(err)
	}

	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
		t.Fatal(err)
	}
	ns, jobName, _ := strings.Cut(gotRep.Status.DiagnosticJob, "/")
	var job batchv1.Job
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job); err != nil {
		t.Fatal(err)
	}
	job.Status.Failed = 1
	if err := c.Status().Update(ctx, &job); err != nil {
		t.Fatal(err)
	}
	failedPod := &corev1.Pod{
		Name:      jobName + "-pod",
		Namespace: ns,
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
						StartedAt: metav1.NewTime(now),
					},
				},
			}},
		},
	}
	if err := c.Create(ctx, failedPod); err != nil {
		t.Fatal(err)
	}

	// Step 2: Job fails -> budget is full -> transitions to BlockedByBudget without tainting node.
	beforeBlocks := readBudgetBlocksCounter(t)
	res, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name})
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != budgetRetryRequeue {
		t.Fatalf("RequeueAfter = %s, want %s", res.RequeueAfter, budgetRetryRequeue)
	}
	if got := readBudgetBlocksCounter(t) - beforeBlocks; got != 1 {
		t.Fatalf("BudgetBlocksTotal delta = %v, want 1", got)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseBlockedByBudget {
		t.Fatalf("report phase = %s, want BlockedByBudget", gotRep.Status.Phase)
	}
	var gotTarget corev1.Node
	if err := c.Get(ctx, types.NamespacedName{Name: target.Name}, &gotTarget); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotTarget, DefaultUnhealthyTaintKey) {
		t.Fatal("Patrol MUST NOT bypass QuarantineBudget")
	}

	// Step 3: Retry while budget is still full (even after Job GC'd) must NOT create a second Job!
	if err := c.Delete(ctx, &job); err != nil {
		t.Fatal(err)
	}
	res, err = r.Reconcile(ctx, ctrl.Request{Name: rep.Name})
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != budgetRetryRequeue {
		t.Fatalf("retry RequeueAfter = %s, want %s", res.RequeueAfter, budgetRetryRequeue)
	}
	var jobs batchv1.JobList
	if err := c.List(ctx, &jobs, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 0 {
		t.Fatalf("expected 0 duplicate Jobs created during BlockedByBudget retry, got %d", len(jobs.Items))
	}

	// Step 4: Free up budget slot (node 0 recovered) -> retry now escalates without creating a new Job.
	RemoveTaint(nodes[0], DefaultUnhealthyTaintKey)
	store.UpdateNode(nodes[0])
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy {
		t.Fatalf("report phase after budget recovery = %s, want ConfirmedUnhealthy", gotRep.Status.Phase)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: target.Name}, &gotTarget); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&gotTarget, DefaultUnhealthyTaintKey) {
		t.Fatal("expected unhealthy taint after budget capacity became available")
	}
	if err := c.List(ctx, &jobs, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 0 {
		t.Fatalf("expected no second diagnostic Job on budget recovery, got %d", len(jobs.Items))
	}
}

func TestPatrolPendingTimeoutYieldsAndDeletesJob(t *testing.T) {
	t.Run("yields when pod remains Pending even with Job.Status.Active=1", func(t *testing.T) {
		s := testScheme(t)
		t0 := time.Date(2026, 12, 22, 13, 0, 0, 0, time.UTC)
		node := makeNode(testNode1)
		rep := &nhv1alpha1.NodeReport{
			Name: "patrol-busy-1",
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Action:   nhv1alpha1.ActionPatrol,
				Reason:   testPatrolReason,
			},
		}
		c := fake.NewClientBuilder().
			WithScheme(s).
			WithObjects(node, rep).
			WithStatusSubresource(rep).
			Build()

		defaults := ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Image:                 testDiagImage,
				PendingTimeoutSeconds: 15,
			},
		}
		now := t0
		r := &NodeReportReconciler{
			Client:   c,
			Scheme:   s,
			Policies: newTestPolicyStore(defaults, node),
			Now:      func() time.Time { return now },
		}

		ctx := context.Background()
		res, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name})
		if err != nil {
			t.Fatal(err)
		}
		if res.RequeueAfter != 15*time.Second {
			t.Fatalf("initial RequeueAfter = %s, want 15s (bounded by PendingTimeoutSeconds)", res.RequeueAfter)
		}

		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		ns, jobName, _ := strings.Cut(gotRep.Status.DiagnosticJob, "/")
		var job batchv1.Job
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job); err != nil {
			t.Fatal(err)
		}
		job.CreationTimestamp = metav1.NewTime(t0)
		if err := c.Update(ctx, &job); err != nil {
			t.Fatal(err)
		}
		job.Status.Active = 1 // Kubernetes counts Pending pods as Active!
		if err := c.Status().Update(ctx, &job); err != nil {
			t.Fatal(err)
		}
		pendingPod := &corev1.Pod{
			Name:      jobName + "-pod",
			Namespace: ns,
			Labels: map[string]string{
				ManagedByLabel:   ManagedByValue,
				testJobNameLabel: jobName,
			},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
		if err := c.Create(ctx, pendingPod); err != nil {
			t.Fatal(err)
		}

		// At +10s: still within pending timeout -> RequeueAfter bounded to 5s.
		now = t0.Add(10 * time.Second)
		res, err = r.Reconcile(ctx, ctrl.Request{Name: rep.Name})
		if err != nil {
			t.Fatal(err)
		}
		if res.RequeueAfter != 5*time.Second {
			t.Fatalf("mid-wait RequeueAfter = %s, want 5s", res.RequeueAfter)
		}

		// At +16s: past PendingTimeoutSeconds -> delete Job, Cleared(NodeBusy), increment patrol_busy.
		beforeBusy := readDiagCounter(t, "patrol_busy")
		now = t0.Add(16 * time.Second)
		if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatal(err)
		}
		if got := readDiagCounter(t, "patrol_busy") - beforeBusy; got != 1 {
			t.Fatalf("patrol_busy counter delta = %v, want 1", got)
		}
		if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
			t.Fatalf("report phase = %s, want Cleared", gotRep.Status.Phase)
		}
		cond := meta.FindStatusCondition(gotRep.Status.Conditions, conditionTypeReady)
		if cond == nil || cond.Reason != "NodeBusy" {
			t.Fatalf("expected Ready condition reason NodeBusy, got %+v", cond)
		}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job); !apierrors.IsNotFound(err) {
			t.Fatalf("expected yielded Patrol Job to be deleted, got err=%v", err)
		}
	})

	t.Run("does NOT yield once Pod is Running", func(t *testing.T) {
		s := testScheme(t)
		t0 := time.Date(2026, 12, 22, 13, 0, 0, 0, time.UTC)
		node := makeNode(testNode1)
		rep := &nhv1alpha1.NodeReport{
			Name: "patrol-running-1",
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Action:   nhv1alpha1.ActionPatrol,
				Reason:   testPatrolReason,
			},
		}
		c := fake.NewClientBuilder().
			WithScheme(s).
			WithObjects(node, rep).
			WithStatusSubresource(rep).
			Build()

		defaults := ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Image:                 testDiagImage,
				PendingTimeoutSeconds: 15,
			},
		}
		now := t0
		r := &NodeReportReconciler{
			Client:   c,
			Scheme:   s,
			Policies: newTestPolicyStore(defaults, node),
			Now:      func() time.Time { return now },
		}

		ctx := context.Background()
		if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatal(err)
		}
		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		ns, jobName, _ := strings.Cut(gotRep.Status.DiagnosticJob, "/")
		var job batchv1.Job
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job); err != nil {
			t.Fatal(err)
		}
		job.CreationTimestamp = metav1.NewTime(t0)
		if err := c.Update(ctx, &job); err != nil {
			t.Fatal(err)
		}
		job.Status.Active = 1
		if err := c.Status().Update(ctx, &job); err != nil {
			t.Fatal(err)
		}
		runningPod := &corev1.Pod{
			Name:      jobName + "-pod",
			Namespace: ns,
			Labels: map[string]string{
				ManagedByLabel:   ManagedByValue,
				testJobNameLabel: jobName,
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if err := c.Create(ctx, runningPod); err != nil {
			t.Fatal(err)
		}

		now = t0.Add(60 * time.Second)
		res, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name})
		if err != nil {
			t.Fatal(err)
		}
		if res.RequeueAfter != diagPollRequeue {
			t.Fatalf("running patrol RequeueAfter = %s, want %s", res.RequeueAfter, diagPollRequeue)
		}
		if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
			t.Fatalf("expected patrol to remain Diagnosing while Pod is Running, got %s", gotRep.Status.Phase)
		}
	})
}

func TestPatrolPrecheckSkipsAndDeletionPreservesSuspectedTaint(t *testing.T) {
	now := time.Date(2026, 12, 22, 14, 0, 0, 0, time.UTC)
	condRules, err := ParseConditionRules([]string{testXidTrueCond})
	if err != nil {
		t.Fatal(err)
	}
	poolSel := labels.SelectorFromSet(labels.Set{testPoolGPU: annotationValueTrue})

	cases := []struct {
		name           string
		setupNode      func() *corev1.Node
		wantCondReason string
	}{
		{
			name: "skips node with unhealthy taint",
			setupNode: func() *corev1.Node {
				n := makeNode(testNode1)
				n.Labels = map[string]string{testPoolGPU: annotationValueTrue}
				EnsureTaint(n, DefaultUnhealthyTaintKey, TaintValueTrue)
				return n
			},
			wantCondReason: "AlreadyQuarantined",
		},
		{
			name: "skips node with suspected taint",
			setupNode: func() *corev1.Node {
				n := makeNode(testNode1)
				n.Labels = map[string]string{testPoolGPU: annotationValueTrue}
				EnsureTaint(n, DefaultSuspectedTaintKey, TaintValueTrue)
				return n
			},
			wantCondReason: "AlreadyQuarantined",
		},
		{
			name: "skips node with active L1 unhealthy condition",
			setupNode: func() *corev1.Node {
				n := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
				n.Labels = map[string]string{testPoolGPU: annotationValueTrue}
				return n
			},
			wantCondReason: "UnhealthyConditionActive",
		},
		{
			name: "skips exempt node",
			setupNode: func() *corev1.Node {
				n := makeNode(testNode1)
				n.Labels = map[string]string{testPoolGPU: annotationValueTrue}
				n.Annotations = map[string]string{ExemptAnnotation: annotationValueTrue}
				return n
			},
			wantCondReason: "NodeExempted",
		},
		{
			name: "skips out-of-pool node",
			setupNode: func() *corev1.Node {
				return makeNode(testNode1)
			},
			wantCondReason: "OutOfPool",
		},
		{
			name: "skips node within cooldown of LastPatrolledAt",
			setupNode: func() *corev1.Node {
				n := makeNode(testNode1)
				n.Labels = map[string]string{testPoolGPU: annotationValueTrue}
				RecordPatrolPass(n, now.Add(-10*time.Minute))
				return n
			},
			wantCondReason: reasonInCooldown,
		},
		{
			name: "skips node within cooldown of LastClearedAt",
			setupNode: func() *corev1.Node {
				n := makeNode(testNode1)
				n.Labels = map[string]string{testPoolGPU: annotationValueTrue}
				RecordDiagnosticClear(n, now.Add(-5*time.Minute), 24*time.Hour, 5)
				return n
			},
			wantCondReason: reasonInCooldown,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := testScheme(t)
			node := tc.setupNode()
			rep := &nhv1alpha1.NodeReport{
				Name: "patrol-skip",
				Spec: nhv1alpha1.NodeReportSpec{
					NodeName: node.Name,
					Action:   nhv1alpha1.ActionPatrol,
					Reason:   testPatrolReason,
				},
			}
			c := fake.NewClientBuilder().
				WithScheme(s).
				WithObjects(node, rep).
				WithStatusSubresource(rep).
				Build()
			defaults := ResolvedPolicy{
				UnhealthyConditions: condRules,
				DiagnosticCooldown:  30 * time.Minute,
				Budget: QuarantineBudget{
					MaxUnhealthyPercent: 5,
					MinAllowed:          1,
					PoolSelector:        poolSel,
				},
				DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
			}
			r := &NodeReportReconciler{
				Client:   c,
				Scheme:   s,
				Policies: newTestPolicyStore(defaults, node),
				Now:      func() time.Time { return now },
			}
			if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
				t.Fatal(err)
			}
			var gotRep nhv1alpha1.NodeReport
			if err := c.Get(context.Background(), types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
				t.Fatal(err)
			}
			if gotRep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
				t.Fatalf("phase = %s, want Cleared", gotRep.Status.Phase)
			}
			cond := meta.FindStatusCondition(gotRep.Status.Conditions, conditionTypeReady)
			if cond == nil || cond.Reason != tc.wantCondReason {
				t.Fatalf("Ready condition reason = %+v, want %s", cond, tc.wantCondReason)
			}
			var jobs batchv1.JobList
			if err := c.List(context.Background(), &jobs); err != nil {
				t.Fatal(err)
			}
			if len(jobs.Items) != 0 {
				t.Fatalf("expected 0 diagnostic Jobs for skipped patrol, got %d", len(jobs.Items))
			}
		})
	}

	t.Run("deleting active Patrol report deletes Job without stripping suspected taint", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1)
		EnsureTaint(node, DefaultSuspectedTaintKey, TaintValueTrue)
		job := &batchv1.Job{
			Name:      "nh-diag-patrol-del",
			Namespace: defaultDiagNamespace,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				NodeLabel:      testNode1,
			},
			Annotations: map[string]string{
				NodeNameAnnotation: testNode1,
			},
		}
		delAt := metav1.NewTime(now)
		rep := &nhv1alpha1.NodeReport{
			Name:              "patrol-del",
			Finalizers:        []string{ReportFinalizer},
			DeletionTimestamp: &delAt,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Action:   nhv1alpha1.ActionPatrol,
				Reason:   testPatrolReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: defaultDiagNamespace + "/" + job.Name,
			},
		}
		c := fake.NewClientBuilder().
			WithScheme(s).
			WithObjects(node, job, rep).
			WithStatusSubresource(rep).
			Build()
		r := &NodeReportReconciler{
			Client:   c,
			Scheme:   s,
			Policies: newTestPolicyStore(ResolvedPolicy{Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1}}, node),
			Now:      func() time.Time { return now },
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatal(err)
		}
		var gotNode corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&gotNode, DefaultSuspectedTaintKey) {
			t.Fatal("deleting Patrol report must NOT strip suspected taint")
		}
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: job.Name}, &batchv1.Job{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected Patrol diagnostic Job deleted on report deletion, got err=%v", err)
		}
	})
}

func TestPatrolIgnoredByAggregationAndSiblings(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 15, 0, 0, 0, time.UTC)
	node := makeNode(testNode1)

	suspRep := makeSiblingReport("nr-susp", testNode1, "ns-a/task-1", nhv1alpha1.ReportPhasePending, nhv1alpha1.ActionReport)
	suspRep.CreationTimestamp = metav1.NewTime(now)
	patrolRep := &nhv1alpha1.NodeReport{
		Name:              "nr-patrol",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Action:   nhv1alpha1.ActionPatrol,
			Reason:   testPatrolReason,
		},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhasePending},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, suspRep, patrolRep).
		WithStatusSubresource(suspRep, patrolRep).
		Build()
	r := &NodeReportReconciler{
		Client: c,
		Scheme: s,
		Policies: newTestPolicyStore(ResolvedPolicy{
			MinDistinctTasks:  2,
			AggregationWindow: 30 * time.Minute,
			Budget:            QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		}, node),
		Now: func() time.Time { return now },
	}

	cnt, err := r.countDistinctTasks(context.Background(), testNode1, 30*time.Minute, now, false)
	if err != nil {
		t.Fatal(err)
	}
	if cnt != 1 {
		t.Fatalf("expected ActionPatrol excluded from countDistinctTasks (want 1), got %d", cnt)
	}

	// Patrol report must not be enqueued as a pending sibling and must not wake pending fault siblings.
	if reqs := siblingPendingReportRequests([]nhv1alpha1.NodeReport{*suspRep, *patrolRep}, "other"); len(reqs) != 1 || reqs[0].Name != suspRep.Name {
		t.Fatalf("unexpected siblingPendingReportRequests: %+v", reqs)
	}
	if reqs := r.mapNodeReportToPendingSiblings(context.Background(), patrolRep); len(reqs) != 0 {
		t.Fatalf("expected patrol creation not to enqueue fault siblings, got %+v", reqs)
	}

	// Settling a fault report must leave active Patrol report untouched.
	settled := &nhv1alpha1.NodeReport{
		Name: "nr-confirmed",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName:       testNode1,
			Severity:       nhv1alpha1.SeverityConfirmed,
			SkipDiagnostic: true,
			Reason:         testNCCLReason,
		},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseConfirmedUnhealthy, Message: "confirmed"},
	}
	if err := r.settleSiblingReports(context.Background(), settled, "ConfirmedUnhealthy", now); err != nil {
		t.Fatal(err)
	}
	var gotPatrol nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: patrolRep.Name}, &gotPatrol); err != nil {
		t.Fatal(err)
	}
	if gotPatrol.Status.Phase != nhv1alpha1.ReportPhasePending {
		t.Fatalf("expected ActionPatrol report untouched by settleSiblingReports, got phase=%s", gotPatrol.Status.Phase)
	}
}

func TestRequireDistinctNamespacesAggregation(t *testing.T) {
	now := time.Date(2026, 12, 22, 16, 0, 0, 0, time.UTC)

	t.Run("same namespace tenant-pod reports count as 1 and stay Pending", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1)
		rep1 := &nhv1alpha1.NodeReport{
			Name:              "rep-ns-a-1",
			CreationTimestamp: metav1.NewTime(now),
			Annotations: map[string]string{
				EvidenceSourceAnnotation: evidenceSourceTenantPod,
				SourceEventAnnotation:    "team-a/ev-1",
			},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  "team-a/train-1",
				Reason:   testPreflightHWReason,
			},
		}
		rep2 := &nhv1alpha1.NodeReport{
			Name:              "rep-ns-a-2",
			CreationTimestamp: metav1.NewTime(now),
			Annotations: map[string]string{
				EvidenceSourceAnnotation: evidenceSourceTenantPod,
			},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  "team-a/train-2",
				Reason:   testPreflightHWReason,
			},
		}
		c := fake.NewClientBuilder().
			WithScheme(s).
			WithObjects(node, rep1, rep2).
			WithStatusSubresource(rep1, rep2).
			Build()
		r := &NodeReportReconciler{
			Client: c,
			Scheme: s,
			Policies: newTestPolicyStore(ResolvedPolicy{
				MinDistinctTasks:          2,
				AggregationWindow:         30 * time.Minute,
				RequireDistinctNamespaces: true,
				Budget:                    QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
				DefaultProfile:            DiagnosticProfileConfig{Image: testDiagImage},
			}, node),
			Now: func() time.Time { return now },
		}

		ctx := context.Background()
		if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep2.Name}); err != nil {
			t.Fatal(err)
		}
		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(ctx, types.NamespacedName{Name: rep2.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhasePending || gotRep.Status.DistinctTasks != 1 {
			t.Fatalf("expected Pending with distinctTasks=1 for same namespace, got phase=%s distinct=%d",
				gotRep.Status.Phase, gotRep.Status.DistinctTasks)
		}
		var gotNode corev1.Node
		if err := c.Get(ctx, types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotNode, DefaultSuspectedTaintKey) {
			t.Fatal("same-namespace tenant-pod reports must NOT trigger L2 suspected taint when RequireDistinctNamespaces=true")
		}

		// Adding a 3rd report from a DIFFERENT namespace ("team-b") crosses minDistinctTasks=2 and triggers quarantine.
		rep3 := &nhv1alpha1.NodeReport{
			Name:              "rep-ns-b-1",
			CreationTimestamp: metav1.NewTime(now),
			Annotations: map[string]string{
				SourceEventAnnotation: "team-b/ev-3",
			},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  "team-b/train-1",
				Reason:   "PreflightCommFault",
			},
		}
		if err := c.Create(ctx, rep3); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep3.Name}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, types.NamespacedName{Name: rep3.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing || gotRep.Status.DistinctTasks != 2 {
			t.Fatalf("expected Diagnosing with distinctTasks=2 across team-a & team-b, got phase=%s distinct=%d",
				gotRep.Status.Phase, gotRep.Status.DistinctTasks)
		}
		if err := c.Get(ctx, types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&gotNode, DefaultSuspectedTaintKey) {
			t.Fatal("expected suspected taint after reports from 2 distinct namespaces")
		}
	})

	t.Run("non-event reports and slashless TaskRef edge cases", func(t *testing.T) {
		nonEvent1 := &nhv1alpha1.NodeReport{Spec: nhv1alpha1.NodeReportSpec{TaskRef: "ops/check-1"}}
		nonEvent2 := &nhv1alpha1.NodeReport{Spec: nhv1alpha1.NodeReportSpec{TaskRef: "ops/check-2"}}
		if taskAggregationKey(nonEvent1, true) == taskAggregationKey(nonEvent2, true) {
			t.Fatal("non-event trusted reports without tenant-pod provenance should remain distinct by full taskRef")
		}

		noSlash := &nhv1alpha1.NodeReport{
			Annotations: map[string]string{EvidenceSourceAnnotation: evidenceSourceTenantPod},
			Spec:        nhv1alpha1.NodeReportSpec{TaskRef: "orphan-job"},
		}
		emptyNSTenant := &nhv1alpha1.NodeReport{
			Annotations: map[string]string{EvidenceSourceAnnotation: evidenceSourceTenantPod},
			Spec:        nhv1alpha1.NodeReportSpec{TaskRef: "/orphan-job"},
		}
		eventSpoofed := &nhv1alpha1.NodeReport{
			Annotations: map[string]string{SourceEventAnnotation: "team-a/ev-1"},
			Spec:        nhv1alpha1.NodeReportSpec{TaskRef: "forged-ns/job"},
		}
		if got := taskAggregationKey(noSlash, true); got != unspecifiedTaskBucket {
			t.Fatalf("slashless tenant taskRef key = %q, want %q", got, unspecifiedTaskBucket)
		}
		if got := taskAggregationKey(emptyNSTenant, true); got != unspecifiedTaskBucket {
			t.Fatalf("empty-ns tenant taskRef key = %q, want %q", got, unspecifiedTaskBucket)
		}
		if got := taskAggregationKey(eventSpoofed, true); got != "team-a" {
			t.Fatalf("event-bridged report must bind to SourceEventAnnotation namespace, got %q want team-a", got)
		}
	})
}

func TestPolicyCompilePriorityClassPendingTimeoutAndDistinctNamespaces(t *testing.T) {
	store := NewPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}, nil)

	good := &nhv1alpha1.NodeHealthPolicy{
		Name:       "patrol-pool",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolGPU: annotationValueTrue}},
			Aggregation: &nhv1alpha1.AggregationSpec{
				RequireDistinctNamespaces: new(true),
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: testPatrolProfile,
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:                  testPatrolProfile,
					MatchReasons:          []string{testPatrolReason},
					Image:                 testDiagImage,
					PriorityClassName:     testPatrolPriorityClass,
					PendingTimeoutSeconds: 90,
				}},
			},
		},
	}
	if err := store.UpsertPolicy(good); err != nil {
		t.Fatalf("expected valid patrol policy to compile, got: %v", err)
	}
	node := &corev1.Node{Name: testGPUNode1, Labels: map[string]string{testPoolGPU: annotationValueTrue}}
	resolved, ok := store.ResolveForNode(node)
	if !ok || !resolved.RequireDistinctNamespaces {
		t.Fatalf("expected RequireDistinctNamespaces=true, got ok=%v val=%v", ok, resolved.RequireDistinctNamespaces)
	}
	prof := resolved.SelectDiagnosticProfile(testPatrolReason)
	if prof.PriorityClassName != testPatrolPriorityClass || prof.PendingTimeoutSeconds != 90 {
		t.Fatalf("unexpected compiled profile: %+v", prof)
	}

	// Invalid priorityClassName rejected.
	for _, badPC := range []string{"BAD_UPPER", "bad/slash", "-leading-dash"} {
		bad := good.DeepCopy()
		bad.Name = "bad-pc-" + badPC
		bad.Spec.Diagnostics.Profiles[0].PriorityClassName = badPC
		if err := store.UpsertPolicy(bad); err == nil {
			t.Fatalf("expected invalid priorityClassName %q to be rejected", badPC)
		}
	}

	// Invalid pendingTimeoutSeconds rejected.
	for _, badPT := range []int64{-1, 3601} {
		bad := good.DeepCopy()
		bad.Name = "bad-pt"
		bad.Generation++
		bad.Spec.Diagnostics.Profiles[0].PendingTimeoutSeconds = badPT
		if err := store.UpsertPolicy(bad); err == nil {
			t.Fatalf("expected invalid pendingTimeoutSeconds %d to be rejected", badPT)
		}
	}

	// Touch Prometheus collector check for patrol metrics labels so no panic occurs.
	reg := prometheus.NewRegistry()
	_ = reg
}

func TestFaultReportDoesNotAttachToCompletedPatrolJobSameSecond(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 7, 42, 55, 0, time.UTC)
	node := makeNode(testGPUNode1)
	patrolJob := &batchv1.Job{
		Name:              "diag-patrol-1",
		Namespace:         defaultDiagNamespace,
		CreationTimestamp: metav1.NewTime(now),
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			NodeLabel:      SafeLabelValue(testGPUNode1),
			ReportLabel:    "patrol-1",
		},
		Annotations: map[string]string{
			NodeNameAnnotation:     testGPUNode1,
			ReportActionAnnotation: string(nhv1alpha1.ActionPatrol),
		},
		Status: batchv1.JobStatus{
			Succeeded: 1,
			Conditions: []batchv1.JobCondition{
				{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
			},
		},
	}
	rep1 := &nhv1alpha1.NodeReport{
		Name:              "fault-rep-1",
		UID:               "uid-fault-1",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testGPUNode1,
			Action:   nhv1alpha1.ActionReport,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "team-a/job-1",
			Reason:   testPreflightHWReason,
		},
	}
	rep2 := &nhv1alpha1.NodeReport{
		Name:              "fault-rep-2",
		UID:               "uid-fault-2",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testGPUNode1,
			Action:   nhv1alpha1.ActionReport,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "team-b/job-2",
			Reason:   testPreflightHWReason,
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, patrolJob, rep1, rep2).
		WithStatusSubresource(rep1, rep2).
		Build()

	defaults := ResolvedPolicy{
		Budget:                    QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		MinDistinctTasks:          2,
		AggregationWindow:         30 * time.Minute,
		RequireDistinctNamespaces: true,
		DefaultProfile: DiagnosticProfileConfig{
			Image:        testDiagImage,
			TmpSizeLimit: DefaultTmpSizeLimit,
		},
	}
	r := &NodeReportReconciler{
		Client:   cl,
		Scheme:   s,
		Policies: newTestPolicyStore(defaults, node),
		Now:      func() time.Time { return now },
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep2.Name}); err != nil {
		t.Fatalf("reconcile fault report: %v", err)
	}

	var gotNode corev1.Node
	if err := cl.Get(context.Background(), types.NamespacedName{Name: testGPUNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&gotNode, DefaultSuspectedTaintKey) {
		t.Fatalf("expected suspected taint to remain applied rather than clearing via completed Patrol Job; taints=%+v", gotNode.Spec.Taints)
	}

	var gotRep nhv1alpha1.NodeReport
	if err := cl.Get(context.Background(), types.NamespacedName{Name: rep2.Name}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
		t.Fatalf("expected phase Diagnosing, got %s (%s)", gotRep.Status.Phase, gotRep.Status.Message)
	}
	if gotRep.Status.DiagnosticJob == defaultDiagNamespace+"/"+patrolJob.Name {
		t.Fatalf("fault report must not attach to completed Patrol Job %s", gotRep.Status.DiagnosticJob)
	}
}
