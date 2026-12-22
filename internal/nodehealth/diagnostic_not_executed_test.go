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

	dto "github.com/prometheus/client_model/go"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

func readInconclusiveReasonCounter(t *testing.T, reason string) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.DiagnosticInconclusiveTotal.WithLabelValues(reason).Write(&m); err != nil {
		t.Fatalf("read DiagnosticInconclusiveTotal(%s): %v", reason, err)
	}
	return m.GetCounter().GetValue()
}

func makeDiagPod(ns, jobName string, status corev1.PodStatus, createdAt time.Time) *corev1.Pod {
	return &corev1.Pod{
		Name:              jobName + "-pod",
		Namespace:         ns,
		CreationTimestamp: metav1.NewTime(createdAt),
		Labels: map[string]string{
			ManagedByLabel:   ManagedByValue,
			NodeLabel:        SafeLabelValue(testNode1),
			testJobNameLabel: jobName,
		},
		Annotations: map[string]string{
			NodeNameAnnotation: testNode1,
		},
		Spec:   corev1.PodSpec{NodeName: testNode1},
		Status: status,
	}
}

func TestClassifyDiagnosticFailureMatrix(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	t.Run("active Pod waiting and startup states", func(t *testing.T) {
		tests := []struct {
			name       string
			pod        corev1.Pod
			grace      time.Duration
			wantMatch  bool
			wantReason string
			wantMetric string
			wantRetry  bool
		}{
			{
				name: "InvalidImageName triggers immediately despite grace",
				pod: *makeDiagPod(defaultDiagNamespace, "j1", corev1.PodStatus{
					Phase: corev1.PodPending,
					ContainerStatuses: []corev1.ContainerStatus{{
						Name: diagnosticContainerName,
						State: corev1.ContainerState{
							Waiting: &corev1.ContainerStateWaiting{
								Reason:  "InvalidImageName",
								Message: "Failed to apply default image tag",
							},
						},
					}},
				}, now.Add(-5*time.Second)),
				grace:      60 * time.Second,
				wantMatch:  true,
				wantReason: ReasonDiagnosticImagePullFailed,
				wantMetric: metricReasonImagePullFailed,
			},
			{
				name: "CreateContainerConfigError triggers immediately",
				pod: *makeDiagPod(defaultDiagNamespace, "j2", corev1.PodStatus{
					Phase: corev1.PodPending,
					ContainerStatuses: []corev1.ContainerStatus{{
						Name: diagnosticContainerName,
						State: corev1.ContainerState{
							Waiting: &corev1.ContainerStateWaiting{
								Reason:  "CreateContainerConfigError",
								Message: "secret missing",
							},
						},
					}},
				}, now.Add(-2*time.Second)),
				grace:      60 * time.Second,
				wantMatch:  true,
				wantReason: ReasonDiagnosticContainerStartFailed,
				wantMetric: metricReasonContainerStartFailed,
			},
			{
				name: "ErrImagePull waits during grace measured from PodScheduled",
				pod: *makeDiagPod(defaultDiagNamespace, "j3", corev1.PodStatus{
					Phase: corev1.PodPending,
					Conditions: []corev1.PodCondition{{
						Type:               corev1.PodScheduled,
						Status:             corev1.ConditionTrue,
						LastTransitionTime: metav1.NewTime(now.Add(-20 * time.Second)),
					}},
					ContainerStatuses: []corev1.ContainerStatus{{
						Name: diagnosticContainerName,
						State: corev1.ContainerState{
							Waiting: &corev1.ContainerStateWaiting{
								Reason:  "ErrImagePull",
								Message: "registry timeout",
							},
						},
					}},
				}, now.Add(-10*time.Minute)),
				grace:     60 * time.Second,
				wantMatch: false,
				wantRetry: true,
			},
			{
				name: "ImagePullBackOff triggers after grace elapses",
				pod: *makeDiagPod(defaultDiagNamespace, "j4", corev1.PodStatus{
					Phase: corev1.PodPending,
					Conditions: []corev1.PodCondition{{
						Type:               corev1.PodScheduled,
						Status:             corev1.ConditionTrue,
						LastTransitionTime: metav1.NewTime(now.Add(-65 * time.Second)),
					}},
					ContainerStatuses: []corev1.ContainerStatus{{
						Name: diagnosticContainerName,
						State: corev1.ContainerState{
							Waiting: &corev1.ContainerStateWaiting{
								Reason:  waitingReasonImagePullBackOff,
								Message: "Back-off pulling image",
							},
						},
					}},
				}, now.Add(-5*time.Minute)),
				grace:      60 * time.Second,
				wantMatch:  true,
				wantReason: ReasonDiagnosticImagePullFailed,
				wantMetric: metricReasonImagePullFailed,
			},
			{
				name: "StartError terminated container triggers ContainerStartFailed",
				pod: *makeDiagPod(defaultDiagNamespace, "j5", corev1.PodStatus{
					Phase: corev1.PodFailed,
					ContainerStatuses: []corev1.ContainerStatus{{
						Name: diagnosticContainerName,
						State: corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{
								ExitCode: 128,
								Reason:   "StartError",
								Message:  "failed to create shim task",
							},
						},
					}},
				}, now.Add(-10*time.Second)),
				grace:      60 * time.Second,
				wantMatch:  true,
				wantReason: ReasonDiagnosticContainerStartFailed,
				wantMetric: metricReasonContainerStartFailed,
			},
			{
				name: "Evicted pod before start triggers NotExecuted",
				pod: *makeDiagPod(defaultDiagNamespace, "j6", corev1.PodStatus{
					Phase:   corev1.PodFailed,
					Reason:  "Evicted",
					Message: "node had condition disk-pressure",
				}, now.Add(-10*time.Second)),
				grace:      60 * time.Second,
				wantMatch:  true,
				wantReason: ReasonDiagnosticNotExecuted,
				wantMetric: metricReasonNotExecuted,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				got, retry := classifyActivePodNotExecuted([]corev1.Pod{tc.pod}, tc.grace, now)
				if got.Matched != tc.wantMatch {
					t.Fatalf("matched = %v, want %v (got=%+v)", got.Matched, tc.wantMatch, got)
				}
				if tc.wantRetry && retry <= 0 {
					t.Fatalf("expected positive retry duration during grace, got %s", retry)
				}
				if tc.wantMatch {
					if got.ConditionReason != tc.wantReason || got.MetricReason != tc.wantMetric {
						t.Fatalf("got reason=%q/%q, want %q/%q", got.ConditionReason, got.MetricReason, tc.wantReason, tc.wantMetric)
					}
				}
			})
		}
	})

	t.Run("failed Job classification distinguishes execution vs non-execution", func(t *testing.T) {
		deadlineJob := &batchv1.Job{
			Name:              "diag-1",
			Namespace:         defaultDiagNamespace,
			CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
			Status: batchv1.JobStatus{
				Conditions: []batchv1.JobCondition{{
					Type:   batchv1.JobFailed,
					Status: corev1.ConditionTrue,
					Reason: jobReasonDeadlineExceeded,
				}},
			},
		}

		// DeadlineExceeded with no Pods and no DiagnosticStartedAt -> fail-safe Inconclusive.
		notExec, res := classifyFailedDiagnosticJob(&nhv1alpha1.NodeReport{}, deadlineJob, nil, now)
		if !notExec || res.ConditionReason != ReasonDiagnosticPendingTimeout {
			t.Fatalf("expected PendingTimeout fail-safe, got notExec=%v res=%+v", notExec, res)
		}

		// DeadlineExceeded WITH DiagnosticStartedAt -> real execution hang -> NOT notExec.
		started := metav1.NewTime(now.Add(-4 * time.Minute))
		notExec, _ = classifyFailedDiagnosticJob(&nhv1alpha1.NodeReport{
			Status: nhv1alpha1.NodeReportStatus{DiagnosticStartedAt: &started},
		}, deadlineJob, nil, now)
		if notExec {
			t.Fatal("expected execution hang with DiagnosticStartedAt to be classified as real execution failure")
		}

		// Real non-zero exit with StartedAt set -> real execution failure.
		ranPod := *makeDiagPod(defaultDiagNamespace, "diag-1", corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: diagnosticContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:  1,
						Reason:    terminatedReasonError,
						StartedAt: metav1.NewTime(now.Add(-time.Minute)),
					},
				},
			}},
		}, now.Add(-2*time.Minute))
		notExec, _ = classifyFailedDiagnosticJob(&nhv1alpha1.NodeReport{}, deadlineJob, []corev1.Pod{ranPod}, now)
		if notExec {
			t.Fatal("expected pod with non-zero Terminated.StartedAt and Reason=Error to be classified as real execution failure")
		}
	})
}

func TestTransformPodForCachePreservesDiagnosticFailureFields(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	longMsg := strings.Repeat("x", 1024)
	pod := &corev1.Pod{
		Name:      "diag-pod-1",
		Namespace: defaultDiagNamespace,
		Labels:    map[string]string{ManagedByLabel: ManagedByValue, testJobNameLabel: "diag-job-1"},
		Annotations: map[string]string{
			NodeNameAnnotation:    testNode1,
			lastAppliedAnnotation: "huge-blob",
		},
		Spec: corev1.PodSpec{
			NodeName: testNode1,
			Containers: []corev1.Container{{
				Name:  diagnosticContainerName,
				Image: testDiagImage,
				Env:   []corev1.EnvVar{{Name: "SECRET", Value: "big"}},
			}},
		},
		Status: corev1.PodStatus{
			Phase:   corev1.PodPending,
			Reason:  "Unschedulable",
			Message: longMsg,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: longMsg, LastTransitionTime: now},
				{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "ContainersNotReady"},
			},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        diagnosticContainerName,
				Image:       testDiagImage,
				ImageID:     "docker-pullable://sha256:abcdef",
				ContainerID: "containerd://123456",
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{
						Reason:  waitingReasonImagePullBackOff,
						Message: longMsg,
					},
				},
			}},
		},
	}

	out, err := TransformPodForCache(pod)
	if err != nil {
		t.Fatalf("TransformPodForCache: %v", err)
	}
	got := out.(*corev1.Pod)
	if got.Spec.NodeName != testNode1 || len(got.Spec.Containers) != 0 {
		t.Fatalf("unexpected cached Pod.Spec: %+v", got.Spec)
	}
	if got.Annotations[NodeNameAnnotation] != testNode1 || got.Annotations[lastAppliedAnnotation] != "" {
		t.Fatalf("unexpected cached annotations: %+v", got.Annotations)
	}
	if len(got.Status.Message) != maxCachedStatusMsgLen {
		t.Fatalf("expected Pod.Status.Message truncated to %d, got %d", maxCachedStatusMsgLen, len(got.Status.Message))
	}
	if len(got.Status.Conditions) != 1 || got.Status.Conditions[0].Type != corev1.PodScheduled {
		t.Fatalf("expected only PodScheduled condition retained, got %+v", got.Status.Conditions)
	}
	if len(got.Status.ContainerStatuses) != 1 {
		t.Fatalf("expected 1 compact ContainerStatus, got %d", len(got.Status.ContainerStatuses))
	}
	cs := got.Status.ContainerStatuses[0]
	if cs.Image != "" || cs.ImageID != "" || cs.ContainerID != "" {
		t.Fatalf("expected heavy container fields stripped, got %+v", cs)
	}
	if cs.State.Waiting == nil || cs.State.Waiting.Reason != waitingReasonImagePullBackOff ||
		len(cs.State.Waiting.Message) != maxCachedStatusMsgLen {
		t.Fatalf("unexpected Waiting state: %+v", cs.State.Waiting)
	}
}

func TestReportImagePullFailureKeepsSuspectedAndAlerts(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	curNow := now

	node := makeNode(testNode1)
	rep1 := &nhv1alpha1.NodeReport{
		Name:              "nr-img-1",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ml/job-1",
			Reason:   testNCCLReason,
		},
	}
	rep2 := &nhv1alpha1.NodeReport{
		Name:              "nr-img-2",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ml/job-2",
			Reason:   testNCCLReason,
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, rep1, rep2).
		WithStatusSubresource(rep1, rep2).
		Build()

	notif := &recordingNotifier{}
	r := &NodeReportReconciler{
		Client:   c,
		Scheme:   s,
		Notifier: notif,
		Now:      func() time.Time { return curNow },
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget:           QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
			MinDistinctTasks: 2,
			DefaultProfile: DiagnosticProfileConfig{
				Image:                 "registry.invalid/diag:broken",
				StartTimeoutSeconds:   1800,
				ImagePullGraceSeconds: 60,
				TimeoutSeconds:        300,
			},
		}, node),
	}

	ctx := context.Background()
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep1.Name}); err != nil {
		t.Fatal(err)
	}

	var gotRep1 nhv1alpha1.NodeReport
	if err := c.Get(ctx, types.NamespacedName{Name: rep1.Name}, &gotRep1); err != nil {
		t.Fatal(err)
	}
	ns, jobName, _ := strings.Cut(gotRep1.Status.DiagnosticJob, "/")

	// Verify ActiveDeadlineSeconds combines execution timeout + start timeout.
	var job batchv1.Job
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job); err != nil {
		t.Fatal(err)
	}
	if job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != 2100 {
		t.Fatalf("ActiveDeadlineSeconds = %v, want 2100", job.Spec.ActiveDeadlineSeconds)
	}
	if job.Spec.Template.Annotations[NodeNameAnnotation] != testNode1 {
		t.Fatalf("expected NodeNameAnnotation on Pod template, got %v", job.Spec.Template.Annotations)
	}

	// Create a Pending Pod stuck in ImagePullBackOff; at +20s still inside 60s grace.
	pod := makeDiagPod(ns, jobName, corev1.PodStatus{
		Phase: corev1.PodPending,
		Conditions: []corev1.PodCondition{{
			Type:               corev1.PodScheduled,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(now),
		}},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: diagnosticContainerName,
			State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{
					Reason:  waitingReasonImagePullBackOff,
					Message: "Back-off pulling image registry.invalid/diag:broken",
				},
			},
		}},
	}, now)
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}

	curNow = now.Add(20 * time.Second)
	res, err := r.Reconcile(ctx, ctrl.Request{Name: rep1.Name})
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != diagPollRequeue {
		t.Fatalf("during grace period expected RequeueAfter=%s, got %s", diagPollRequeue, res.RequeueAfter)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: rep1.Name}, &gotRep1); err != nil {
		t.Fatal(err)
	}
	if gotRep1.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
		t.Fatalf("phase during grace = %s, want Diagnosing", gotRep1.Status.Phase)
	}

	// Advance past 60s grace -> must delete Job, keep suspected, NEVER escalate unhealthy,
	// set manual intervention annotation, settle sibling, and emit DiagnosticInconclusive.
	beforeInc := readDiagCounter(t, "inconclusive")
	beforeReason := readInconclusiveReasonCounter(t, metricReasonImagePullFailed)
	curNow = now.Add(65 * time.Second)
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep1.Name}); err != nil {
		t.Fatal(err)
	}

	if got := readDiagCounter(t, "inconclusive") - beforeInc; got != 1 {
		t.Fatalf("inconclusive verdict delta = %v, want 1", got)
	}
	if got := readInconclusiveReasonCounter(t, metricReasonImagePullFailed) - beforeReason; got != 1 {
		t.Fatalf("image_pull_failed counter delta = %v, want 1", got)
	}

	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job); !apierrors.IsNotFound(err) {
		t.Fatalf("expected stuck Job deleted, got err=%v", err)
	}

	var gotNode corev1.Node
	if err := c.Get(ctx, types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&gotNode, DefaultSuspectedTaintKey) {
		t.Fatal("expected suspected taint preserved after image pull failure")
	}
	if HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatal("MUST NOT apply unhealthy taint when diagnostic image pull fails")
	}
	if ManualInterventionReason(&gotNode) != ReasonDiagnosticImagePullFailed {
		t.Fatalf("manual-intervention-reason = %q, want %q", ManualInterventionReason(&gotNode), ReasonDiagnosticImagePullFailed)
	}

	assertReportsInconclusive(t, c, []string{rep1.Name, rep2.Name}, ReasonDiagnosticImagePullFailed)
	assertInconclusiveWebhookOnly(t, notif.snapshot(), testNode1)
}

func assertReportsInconclusive(t *testing.T, c client.Client, names []string, wantReason string) {
	t.Helper()
	for _, name := range names {
		var rep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: name}, &rep); err != nil {
			t.Fatal(err)
		}
		if rep.Status.Phase != nhv1alpha1.ReportPhaseInconclusive {
			t.Fatalf("report %s phase = %s, want Inconclusive", name, rep.Status.Phase)
		}
		cond := meta.FindStatusCondition(rep.Status.Conditions, conditionTypeReady)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != wantReason {
			t.Fatalf("report %s Ready condition = %+v, want False/%s", name, cond, wantReason)
		}
	}
}

func assertInconclusiveWebhookOnly(t *testing.T, evts []notify.EventPayload, nodeName string) {
	t.Helper()
	foundInc := false
	for _, ev := range evts {
		if ev.Event == notify.EventDiagnosticInconclusive && ev.Node == nodeName && ev.Layer == "L3" {
			foundInc = true
		}
		if ev.Event == notify.EventDiagnosticFailed {
			t.Fatalf("must not emit DiagnosticFailed when diagnostic did not run: %+v", ev)
		}
	}
	if !foundInc {
		t.Fatalf("expected DiagnosticInconclusive webhook event, got %+v", evts)
	}
}

func TestReportPendingTimeoutAndUnschedulableKeepSuspected(t *testing.T) {
	tests := []struct {
		name           string
		unschedulable  bool
		wantCondReason string
		wantMetric     string
	}{
		{
			name:           "plain pending queue timeout",
			unschedulable:  false,
			wantCondReason: ReasonDiagnosticPendingTimeout,
			wantMetric:     metricReasonPendingTimeout,
		},
		{
			name:           "unschedulable pending timeout",
			unschedulable:  true,
			wantCondReason: ReasonDiagnosticUnschedulable,
			wantMetric:     metricReasonUnschedulable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := testScheme(t)
			now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
			curNow := now

			node := makeNode(testNode1)
			rep := &nhv1alpha1.NodeReport{
				Name:              "nr-queue",
				CreationTimestamp: metav1.NewTime(now),
				Spec: nhv1alpha1.NodeReportSpec{
					NodeName: testNode1,
					Severity: nhv1alpha1.SeverityConfirmed,
					Reason:   testNCCLReason,
				},
			}
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, rep).WithStatusSubresource(rep).Build()
			r := &NodeReportReconciler{
				Client: c,
				Scheme: s,
				Now:    func() time.Time { return curNow },
				Policies: newTestPolicyStore(ResolvedPolicy{
					Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
					DefaultProfile: DiagnosticProfileConfig{
						Image:               testDiagImage,
						StartTimeoutSeconds: 60,
						TimeoutSeconds:      300,
					},
				}, node),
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

			podStatus := corev1.PodStatus{Phase: corev1.PodPending}
			if tc.unschedulable {
				podStatus.Conditions = []corev1.PodCondition{{
					Type:    corev1.PodScheduled,
					Status:  corev1.ConditionFalse,
					Reason:  corev1.PodReasonUnschedulable,
					Message: "0/1 nodes are available: 1 Insufficient nvidia.com/gpu",
				}}
			}
			if err := c.Create(ctx, makeDiagPod(ns, jobName, podStatus, now)); err != nil {
				t.Fatal(err)
			}

			before := readInconclusiveReasonCounter(t, tc.wantMetric)
			curNow = now.Add(61 * time.Second)
			if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
				t.Fatal(err)
			}

			if got := readInconclusiveReasonCounter(t, tc.wantMetric) - before; got != 1 {
				t.Fatalf("counter %s delta = %v, want 1", tc.wantMetric, got)
			}
			if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
				t.Fatal(err)
			}
			if gotRep.Status.Phase != nhv1alpha1.ReportPhaseInconclusive {
				t.Fatalf("phase = %s, want Inconclusive", gotRep.Status.Phase)
			}
			cond := meta.FindStatusCondition(gotRep.Status.Conditions, conditionTypeReady)
			if cond == nil || cond.Reason != tc.wantCondReason {
				t.Fatalf("Ready condition = %+v, want reason %s", cond, tc.wantCondReason)
			}

			var gotNode corev1.Node
			if err := c.Get(ctx, types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
				t.Fatal(err)
			}
			if !HasTaint(&gotNode, DefaultSuspectedTaintKey) || HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
				t.Fatalf("expected node to stay suspected only, taints=%+v", gotNode.Spec.Taints)
			}
		})
	}
}

func TestReportExecutionTimeoutEscalatesUnhealthy(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	curNow := now

	node := makeNode(testNode1)
	rep := &nhv1alpha1.NodeReport{
		Name:              "nr-hang",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   testNCCLReason,
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, rep).WithStatusSubresource(rep).Build()
	r := &NodeReportReconciler{
		Client: c,
		Scheme: s,
		Now:    func() time.Time { return curNow },
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Image:               testDiagImage,
				StartTimeoutSeconds: 1800,
				TimeoutSeconds:      120,
			},
		}, node),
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

	// Pod waited 10m in queue, then started running at +10m.
	startTime := now.Add(10 * time.Minute)
	pod := makeDiagPod(ns, jobName, corev1.PodStatus{
		Phase: corev1.PodRunning,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: diagnosticContainerName,
			State: corev1.ContainerState{
				Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(startTime)},
			},
		}},
	}, now)
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}

	// At +10m30s: running for 30s -> records DiagnosticStartedAt and stays Diagnosing.
	curNow = startTime.Add(30 * time.Second)
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing || gotRep.Status.DiagnosticStartedAt == nil {
		t.Fatalf("expected Diagnosing with DiagnosticStartedAt set, got %+v", gotRep.Status)
	}

	// At +12m05s (125s after start > 120s exec timeout): hung benchmark escalates to ConfirmedUnhealthy.
	curNow = startTime.Add(125 * time.Second)
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy {
		t.Fatalf("phase = %s, want ConfirmedUnhealthy after execution hang", gotRep.Status.Phase)
	}
	cond := meta.FindStatusCondition(gotRep.Status.Conditions, conditionTypeReady)
	if cond == nil || cond.Reason != ReasonDiagnosticExecutionTimeout {
		t.Fatalf("Ready condition = %+v, want %s", cond, ReasonDiagnosticExecutionTimeout)
	}
	var gotNode corev1.Node
	if err := c.Get(ctx, types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatal("expected unhealthy taint after execution timeout")
	}
}

func TestJobCreateDeterministicRejectionEndsInconclusive(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	node := makeNode(testNode1)
	rep := &nhv1alpha1.NodeReport{
		Name:              "nr-quota",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   testNCCLReason,
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, rep).
		WithStatusSubresource(rep).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*batchv1.Job); ok {
					return apierrors.NewForbidden(
						schema.GroupResource{Group: "batch", Resource: "jobs"},
						obj.GetName(),
						apierrors.NewBadRequest("exceeded quota"),
					)
				}
				return cl.Create(ctx, obj, opts...)
			},
		}).
		Build()

	r := &NodeReportReconciler{
		Client: c,
		Scheme: s,
		Now:    func() time.Time { return now },
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget:         QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
		}, node),
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
		t.Fatalf("deterministic rejection should settle Inconclusive without requeue error, got: %v", err)
	}
	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseInconclusive {
		t.Fatalf("phase = %s, want Inconclusive", gotRep.Status.Phase)
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&gotNode, DefaultSuspectedTaintKey) || HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected suspected taint kept without unhealthy escalation, taints=%+v", gotNode.Spec.Taints)
	}
}

func TestManualInterventionGuardAndRecoveryPaths(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	node := makeNode(testNode1)
	EnsureTaint(node, DefaultSuspectedTaintKey, TaintValueTrue)
	SetManualInterventionAnnotation(node, ReasonDiagnosticImagePullFailed)

	repSuspected := &nhv1alpha1.NodeReport{
		Name:              "nr-blocked-reentry",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ml/job-9",
			Reason:   testNCCLReason,
		},
	}
	repConfirmedSkip := &nhv1alpha1.NodeReport{
		Name:              "nr-manual-confirm",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName:       testNode1,
			Severity:       nhv1alpha1.SeverityConfirmed,
			SkipDiagnostic: true,
			Reason:         "ManualHardwareFault",
		},
	}

	ev := &eventsv1.Event{
		Name:      "ev-suspected-1",
		Namespace: "ml",
		UID:       "uid-ev-1",
		Type:      corev1.EventTypeWarning,
		Reason:    SuspectedNodeFaultEventReason,
		Note:      "NCCL timeout",
		Regarding: corev1.ObjectReference{Kind: "Job", Namespace: "ml", Name: "train-pod-1"},
		Related:   &corev1.ObjectReference{Kind: "Node", Name: testNode1},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, repSuspected, repConfirmedSkip, ev).
		WithStatusSubresource(repSuspected, repConfirmedSkip).
		Build()
	store := newTestPolicyStore(ResolvedPolicy{
		Budget:           QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		MinDistinctTasks: 1,
		DefaultProfile:   DiagnosticProfileConfig{Image: testDiagImage},
	}, node)

	// 1. EventBridge skips nodes awaiting manual intervention.
	eb := &EventBridgeReconciler{
		Client:   c,
		Policies: store,
		Now:      func() time.Time { return now },
	}
	if _, err := eb.Reconcile(context.Background(), ctrl.Request{
		Namespace: ev.Namespace,
		Name:      ev.Name,
	}); err != nil {
		t.Fatal(err)
	}
	var repsBefore nhv1alpha1.NodeReportList
	if err := c.List(context.Background(), &repsBefore); err != nil {
		t.Fatal(err)
	}
	if len(repsBefore.Items) != 2 {
		t.Fatalf("expected EventBridge not to create NodeReport for manual-intervention node, got %d reports", len(repsBefore.Items))
	}

	// 2. Suspected report settles as Inconclusive(ManualInterventionRequired) without creating any Job.
	notif := &recordingNotifier{}
	r := &NodeReportReconciler{
		Client:   c,
		Scheme:   s,
		Policies: store,
		Notifier: notif,
		Now:      func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: repSuspected.Name}); err != nil {
		t.Fatal(err)
	}
	var gotSusp nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: repSuspected.Name}, &gotSusp); err != nil {
		t.Fatal(err)
	}
	if gotSusp.Status.Phase != nhv1alpha1.ReportPhaseInconclusive {
		t.Fatalf("phase = %s, want Inconclusive", gotSusp.Status.Phase)
	}
	cond := meta.FindStatusCondition(gotSusp.Status.Conditions, conditionTypeReady)
	if cond == nil || cond.Reason != ReasonManualInterventionRequired {
		t.Fatalf("Ready condition = %+v, want %s", cond, ReasonManualInterventionRequired)
	}
	var jobs batchv1.JobList
	if err := c.List(context.Background(), &jobs); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 0 {
		t.Fatalf("expected 0 Jobs created while awaiting manual intervention, got %d", len(jobs.Items))
	}
	if len(notif.snapshot()) != 0 {
		t.Fatalf("expected no duplicate webhook alert on re-entry block, got %+v", notif.snapshot())
	}

	// 2b. A Diagnosing report retrying after annotation write preserves the
	// original failure reason and settles Pending siblings without double alerts.
	repDiagRetry := &nhv1alpha1.NodeReport{
		Name:              "nr-diag-retry",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ml/job-diag-retry",
			Reason:   testNCCLReason,
		},
		Status: nhv1alpha1.NodeReportStatus{
			Phase:         nhv1alpha1.ReportPhaseDiagnosing,
			DiagnosticJob: defaultDiagNamespace + "/diag-nr-diag-retry",
		},
	}
	repPendingSib := &nhv1alpha1.NodeReport{
		Name:              "nr-pending-sib",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ml/job-pending-sib",
			Reason:   testNCCLReason,
		},
		Status: nhv1alpha1.NodeReportStatus{
			Phase: nhv1alpha1.ReportPhasePending,
		},
	}
	if err := c.Create(context.Background(), repDiagRetry); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(context.Background(), repPendingSib); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: repDiagRetry.Name}); err != nil {
		t.Fatal(err)
	}
	assertReportsInconclusive(t, c, []string{repDiagRetry.Name, repPendingSib.Name}, ReasonDiagnosticImagePullFailed)
	if len(notif.snapshot()) != 0 {
		t.Fatalf("expected no duplicate webhook alert on Diagnosing retry settlement, got %+v", notif.snapshot())
	}

	// 3. Confirmed + SkipDiagnostic penetrates the guard, escalates to unhealthy, and clears manual annotation.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: repConfirmedSkip.Name}); err != nil {
		t.Fatal(err)
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&gotNode, DefaultUnhealthyTaintKey) || HasTaint(&gotNode, DefaultSuspectedTaintKey) {
		t.Fatalf("expected escalation to unhealthy taint, got %+v", gotNode.Spec.Taints)
	}
	if NeedsManualIntervention(&gotNode) {
		t.Fatalf("expected manual intervention annotation cleared on escalation, got %v", gotNode.Annotations)
	}
}

func TestVerifyAndPatrolInconclusiveHandling(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	t.Run("Verify image pull failure preserves unhealthy taint and ends Inconclusive", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1)
		EnsureTaint(node, DefaultUnhealthyTaintKey, TaintValueTrue)
		rep := &nhv1alpha1.NodeReport{
			Name:              "nr-verify-img",
			CreationTimestamp: metav1.NewTime(now),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Action:   nhv1alpha1.ActionVerify,
				Reason:   "PostRepairVerify",
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, rep).WithStatusSubresource(rep).Build()
		r := &NodeReportReconciler{
			Client: c,
			Scheme: s,
			Now:    func() time.Time { return now },
			Policies: newTestPolicyStore(ResolvedPolicy{
				DefaultProfile: DiagnosticProfileConfig{Image: "registry.invalid/diag:bad"},
			}, node),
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
		pod := makeDiagPod(ns, jobName, corev1.PodStatus{
			Phase: corev1.PodPending,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: diagnosticContainerName,
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{Reason: waitingReasonImagePullBackOff, Message: "404 Not Found"},
				},
			}},
		}, now)
		if err := c.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseInconclusive {
			t.Fatalf("Verify phase = %s, want Inconclusive", gotRep.Status.Phase)
		}
		var gotNode corev1.Node
		if err := c.Get(ctx, types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&gotNode, DefaultUnhealthyTaintKey) || NeedsManualIntervention(&gotNode) {
			t.Fatalf("Verify must preserve unhealthy taint without setting manual-intervention annotation: taints=%+v ann=%+v",
				gotNode.Spec.Taints, gotNode.Annotations)
		}
	})

	t.Run("Patrol image pull failure ends Inconclusive without tainting healthy node", func(t *testing.T) {
		s := testScheme(t)
		node := makeNode(testNode1)
		rep := &nhv1alpha1.NodeReport{
			Name:              "nr-patrol-img",
			CreationTimestamp: metav1.NewTime(now),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Action:   nhv1alpha1.ActionPatrol,
				Reason:   testPatrolReason,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, rep).WithStatusSubresource(rep).Build()
		notif := &recordingNotifier{}
		r := &NodeReportReconciler{
			Client:   c,
			Scheme:   s,
			Notifier: notif,
			Now:      func() time.Time { return now },
			Policies: newTestPolicyStore(ResolvedPolicy{
				Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
				DefaultProfile: DiagnosticProfileConfig{
					Image:                 "registry.invalid/patrol:bad",
					PendingTimeoutSeconds: 60,
				},
			}, node),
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
		pod := makeDiagPod(ns, jobName, corev1.PodStatus{
			Phase: corev1.PodPending,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: diagnosticContainerName,
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{Reason: waitingReasonImagePullBackOff, Message: "unauthorized"},
				},
			}},
		}, now)
		if err := c.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(ctx, ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseInconclusive {
			t.Fatalf("Patrol image pull failure phase = %s, want Inconclusive (not NodeBusy or ConfirmedUnhealthy)", gotRep.Status.Phase)
		}
		var gotNode corev1.Node
		if err := c.Get(ctx, types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotNode, DefaultUnhealthyTaintKey) || HasTaint(&gotNode, DefaultSuspectedTaintKey) || NeedsManualIntervention(&gotNode) {
			t.Fatalf("Patrol image pull failure must leave healthy node completely untouched: taints=%+v ann=%+v",
				gotNode.Spec.Taints, gotNode.Annotations)
		}
		if evts := notif.snapshot(); len(evts) != 1 || evts[0].Event != notify.EventDiagnosticInconclusive {
			t.Fatalf("expected DiagnosticInconclusive webhook for Patrol image pull failure, got %+v", evts)
		}
	})
}

func TestReportTrackerCountsInconclusiveAndPodPredicate(t *testing.T) {
	tr := NewReportTracker()
	rep := &nhv1alpha1.NodeReport{
		Name:   "nr-inc-track",
		Spec:   nhv1alpha1.NodeReportSpec{NodeName: testNode1},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseInconclusive},
	}
	tr.UpdateReport(rep)
	if got := tr.ReportPhaseCount(nhv1alpha1.ReportPhaseInconclusive); got != 1 {
		t.Fatalf("Inconclusive phase count = %d, want 1", got)
	}
	tr.DeleteReport(rep.Name)
	if got := tr.ReportPhaseCount(nhv1alpha1.ReportPhaseInconclusive); got != 0 {
		t.Fatalf("Inconclusive phase count after delete = %d, want 0", got)
	}

	pred := DiagnosticPodPredicate()
	p1 := makeDiagPod(defaultDiagNamespace, "j1", corev1.PodStatus{Phase: corev1.PodPending}, time.Now())
	p2 := p1.DeepCopy()
	if pred.Update(event.UpdateEvent{ObjectOld: p1, ObjectNew: p2}) {
		t.Fatal("expected identical diagnostic Pod update to be filtered out")
	}
	p2.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  diagnosticContainerName,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: waitingReasonImagePullBackOff}},
	}}
	if !pred.Update(event.UpdateEvent{ObjectOld: p1, ObjectNew: p2}) {
		t.Fatal("expected ImagePullBackOff transition to trigger diagnostic Pod predicate")
	}

	// Verify mapDiagnosticPodToReports falls back to ReportUIDAnnotation / ReportLabel
	// when the NodeReport informer cache has not yet reflected Status.DiagnosticJob.
	s := testScheme(t)
	unboundRep := &nhv1alpha1.NodeReport{
		Name: "nr-pod-fallback",
		UID:  types.UID("uid-pod-fallback"),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(unboundRep).Build()
	r := &NodeReportReconciler{Client: c, Scheme: s}
	p2.Annotations[ReportUIDAnnotation] = string(unboundRep.UID)
	reqs := r.mapDiagnosticPodToReports(context.Background(), p2)
	if len(reqs) != 1 || reqs[0].Name != unboundRep.Name {
		t.Fatalf("expected Pod fallback mapping to %s, got %+v", unboundRep.Name, reqs)
	}
}
