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
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

func TestSameSecondSubsequentReportDoesNotAttachToAlreadySettledJob(t *testing.T) {
	const testProfile = "gpu-diag"
	s := testScheme(t)
	now := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	node := makeNode(testGPUNode1)

	priorRep := &nhv1alpha1.NodeReport{
		Name:              "prior-rep",
		UID:               types.UID("uid-prior"),
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testGPUNode1,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   testNCCLReason,
		},
		Status: nhv1alpha1.NodeReportStatus{
			Phase:         nhv1alpha1.ReportPhaseCleared,
			DiagnosticJob: defaultDiagNamespace + "/diag-prior-rep",
		},
	}
	priorJob := &batchv1.Job{
		Name:              "diag-prior-rep",
		Namespace:         defaultDiagNamespace,
		CreationTimestamp: metav1.NewTime(now),
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			NodeLabel:      SafeLabelValue(testGPUNode1),
			ReportLabel:    SafeLabelValue(priorRep.Name),
		},
		Annotations: map[string]string{
			NodeNameAnnotation:          testGPUNode1,
			ReportActionAnnotation:      string(nhv1alpha1.ActionReport),
			ReportUIDAnnotation:         string(priorRep.UID),
			DiagnosticProfileAnnotation: testProfile,
		},
		Status: batchv1.JobStatus{
			Succeeded: 1,
			Conditions: []batchv1.JobCondition{{
				Type:   batchv1.JobComplete,
				Status: corev1.ConditionTrue,
			}},
		},
	}
	newRep := &nhv1alpha1.NodeReport{
		Name:              "new-incident-rep",
		UID:               types.UID("uid-new"),
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testGPUNode1,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   testNCCLReason,
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
		WithObjects(node, priorRep, priorJob, newRep).
		WithStatusSubresource(priorRep, newRep).
		Build()

	r := &NodeReportReconciler{
		Client:       cl,
		Scheme:       s,
		UseNodeIndex: true,
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Name:         testProfile,
				Image:        testDiagImage,
				TmpSizeLimit: DefaultTmpSizeLimit,
			},
		}, node),
		Now: func() time.Time { return now },
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: newRep.Name}); err != nil {
		t.Fatalf("Reconcile newRep: %v", err)
	}
	var got nhv1alpha1.NodeReport
	if err := cl.Get(context.Background(), types.NamespacedName{Name: newRep.Name}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
		t.Fatalf("expected new same-second report to enter Diagnosing with fresh Job, got phase=%s job=%q msg=%q",
			got.Status.Phase, got.Status.DiagnosticJob, got.Status.Message)
	}
	if got.Status.DiagnosticJob == priorRep.Status.DiagnosticJob {
		t.Fatalf("new report must not attach to already-settled Job %q", priorRep.Status.DiagnosticJob)
	}

	// Verify an in-flight racing sibling (when owner still holds ReportFinalizer) STILL attaches.
	settlingRep := &nhv1alpha1.NodeReport{
		Name:              "settling-owner",
		UID:               types.UID("uid-settling"),
		CreationTimestamp: metav1.NewTime(now),
		Finalizers:        []string{ReportFinalizer},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode2,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   testNCCLReason,
		},
		Status: nhv1alpha1.NodeReportStatus{
			Phase:         nhv1alpha1.ReportPhaseCleared,
			DiagnosticJob: defaultDiagNamespace + "/diag-settling-owner",
		},
	}
	settlingJob := &batchv1.Job{
		Name:              "diag-settling-owner",
		Namespace:         defaultDiagNamespace,
		CreationTimestamp: metav1.NewTime(now),
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			NodeLabel:      SafeLabelValue(testNode2),
			ReportLabel:    SafeLabelValue(settlingRep.Name),
		},
		Annotations: map[string]string{
			NodeNameAnnotation:          testNode2,
			ReportActionAnnotation:      string(nhv1alpha1.ActionReport),
			ReportUIDAnnotation:         string(settlingRep.UID),
			DiagnosticProfileAnnotation: testProfile,
		},
		Status: batchv1.JobStatus{
			Succeeded: 1,
			Conditions: []batchv1.JobCondition{{
				Type:   batchv1.JobComplete,
				Status: corev1.ConditionTrue,
			}},
		},
	}
	if isFinishedJobOwnerAlreadySettled(settlingJob, []nhv1alpha1.NodeReport{*settlingRep}) {
		t.Fatal("job whose owner still carries ReportFinalizer must NOT be treated as already settled")
	}
}

func TestNodeDeletedMidDiagnosisCleansUpDiagnosticAndGoldenPeerJobs(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 23, 8, 5, 0, 0, time.UTC)

	diagJob := &batchv1.Job{
		Name:      "diag-rep-delnode",
		Namespace: defaultDiagNamespace,
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			NodeLabel:      SafeLabelValue(testGPUNode1),
		},
		Annotations: map[string]string{
			NodeNameAnnotation: testGPUNode1,
		},
	}
	peerJob := &batchv1.Job{
		Name:      GoldenPeerJobName("rep-delnode"),
		Namespace: defaultDiagNamespace,
		Labels: map[string]string{
			ManagedByLabel:      ManagedByValue,
			GoldenPeerRoleLabel: goldenPeerRoleResponder,
		},
		Annotations: map[string]string{
			GoldenPeerTargetNodeAnnotation: testGPUNode1,
		},
	}
	rep := &nhv1alpha1.NodeReport{
		Name:       "rep-delnode",
		Finalizers: []string{ReportFinalizer},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testGPUNode1,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   testNCCLReason,
		},
		Status: nhv1alpha1.NodeReportStatus{
			Phase:         nhv1alpha1.ReportPhaseDiagnosing,
			DiagnosticJob: defaultDiagNamespace + "/" + diagJob.Name,
		},
	}

	// Node intentionally absent (deleted mid-diagnosis).
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
		WithObjects(diagJob, peerJob, rep).
		WithStatusSubresource(rep).
		Build()

	r := &NodeReportReconciler{
		Client:         cl,
		Scheme:         s,
		UseNodeIndex:   true,
		GoldenPeerPool: NewFailoverNodeIndex("", "", "", "", nil, nil),
		Policies:       NewStaticPolicyStore(ResolvedPolicy{Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1}}),
		Now:            func() time.Time { return now },
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
		t.Fatalf("Reconcile deleted node report: %v", err)
	}
	var got nhv1alpha1.NodeReport
	if err := cl.Get(context.Background(), types.NamespacedName{Name: rep.Name}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy || len(got.Finalizers) != 0 {
		t.Fatalf("expected ConfirmedUnhealthy with 0 finalizers, got phase=%s finalizers=%v", got.Status.Phase, got.Finalizers)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: diagJob.Name}, &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected primary diagnostic Job deleted on NodeNotFound, got err=%v", err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: peerJob.Name}, &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected GoldenPeer responder Job deleted on NodeNotFound, got err=%v", err)
	}
}

func TestNodeDeletedWithTwoSiblingDiagnosingReportsStillDeletesJob(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 23, 8, 10, 0, 0, time.UTC)

	diagJob := &batchv1.Job{
		Name:      "diag-sibling-shared",
		Namespace: defaultDiagNamespace,
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			NodeLabel:      SafeLabelValue(testGPUNode1),
		},
		Annotations: map[string]string{NodeNameAnnotation: testGPUNode1},
	}
	jobRef := defaultDiagNamespace + "/" + diagJob.Name
	rep1 := &nhv1alpha1.NodeReport{
		Name:       "rep-sib-1",
		Finalizers: []string{ReportFinalizer},
		Spec:       nhv1alpha1.NodeReportSpec{NodeName: testGPUNode1, Severity: nhv1alpha1.SeveritySuspected, TaskRef: "ml/t1", Reason: testNCCLReason},
		Status:     nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing, DiagnosticJob: jobRef},
	}
	rep2 := &nhv1alpha1.NodeReport{
		Name:       "rep-sib-2",
		Finalizers: []string{ReportFinalizer},
		Spec:       nhv1alpha1.NodeReportSpec{NodeName: testGPUNode1, Severity: nhv1alpha1.SeveritySuspected, TaskRef: "ml/t2", Reason: testNCCLReason},
		Status:     nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing, DiagnosticJob: jobRef},
	}

	// Node absent (deleted mid-diagnosis while BOTH siblings are still Diagnosing).
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
		WithObjects(diagJob, rep1, rep2).
		WithStatusSubresource(rep1, rep2).
		Build()

	r := &NodeReportReconciler{
		Client:       cl,
		Scheme:       s,
		UseNodeIndex: true,
		Policies:     NewStaticPolicyStore(ResolvedPolicy{Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1}}),
		Now:          func() time.Time { return now },
	}

	// Even when reconciling ONLY the first sibling while the second is still Diagnosing,
	// the shared Job must be deleted immediately so concurrent workers can never both skip cleanup.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep1.Name}); err != nil {
		t.Fatalf("Reconcile rep1: %v", err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: diagJob.Name}, &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected shared diagnostic Job deleted immediately on NodeNotFound with sibling reports, got err=%v", err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep2.Name}); err != nil {
		t.Fatalf("Reconcile rep2: %v", err)
	}
	for _, name := range []string{rep1.Name, rep2.Name} {
		var got nhv1alpha1.NodeReport
		if err := cl.Get(context.Background(), types.NamespacedName{Name: name}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy || len(got.Finalizers) != 0 {
			t.Fatalf("expected %s ConfirmedUnhealthy with 0 finalizers, got phase=%s finalizers=%v", name, got.Status.Phase, got.Finalizers)
		}
	}
}

func TestNodeDeletedRightAfterJobCreateBeforeStatusPersistedDeletesJob(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 23, 8, 15, 0, 0, time.UTC)

	repName := "rep-unbound-race"
	repUID := types.UID("uid-unbound-race")
	diagJob := &batchv1.Job{
		Name:      DiagnosticJobName(repName),
		Namespace: defaultDiagNamespace,
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			NodeLabel:      SafeLabelValue(testGPUNode1),
			ReportLabel:    SafeLabelValue(repName),
		},
		Annotations: map[string]string{
			NodeNameAnnotation:  testGPUNode1,
			ReportUIDAnnotation: string(repUID),
		},
	}
	// Report has ReportFinalizer (added before Job creation) but Status.DiagnosticJob
	// is still empty (simulating a 409 Conflict on Status().Update right before Node deletion).
	rep := &nhv1alpha1.NodeReport{
		Name:       repName,
		UID:        repUID,
		Finalizers: []string{ReportFinalizer},
		Spec:       nhv1alpha1.NodeReportSpec{NodeName: testGPUNode1, Severity: nhv1alpha1.SeverityConfirmed, Reason: testNCCLReason},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
		WithObjects(diagJob, rep).
		WithStatusSubresource(rep).
		Build()

	r := &NodeReportReconciler{
		Client:       cl,
		Scheme:       s,
		UseNodeIndex: true,
		Policies:     NewStaticPolicyStore(ResolvedPolicy{Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1}}),
		Now:          func() time.Time { return now },
	}
	r.recordActiveNodeJob(testGPUNode1, defaultDiagNamespace+"/"+diagJob.Name)

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: diagJob.Name}, &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected unbound diagnostic Job deleted on NodeNotFound, got err=%v", err)
	}
	var got nhv1alpha1.NodeReport
	if err := cl.Get(context.Background(), types.NamespacedName{Name: rep.Name}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy || len(got.Finalizers) != 0 {
		t.Fatalf("expected ConfirmedUnhealthy with 0 finalizers, got phase=%s finalizers=%v", got.Status.Phase, got.Finalizers)
	}
}

func TestNodeAbortPredicateAndMapping(t *testing.T) {
	s := testScheme(t)
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
	})
	if err := store.UpsertPolicy(&nhv1alpha1.NodeHealthPolicy{
		Name: "p-pool", Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	activeRep := &nhv1alpha1.NodeReport{
		Name:   "rep-active",
		Spec:   nhv1alpha1.NodeReportSpec{NodeName: testGPUNode1, Reason: testNCCLReason},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing},
	}
	doneRep := &nhv1alpha1.NodeReport{
		Name:   "rep-done",
		Spec:   nhv1alpha1.NodeReportSpec{NodeName: testGPUNode1, Reason: testNCCLReason},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseCleared},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
		WithObjects(activeRep, doneRep).
		Build()

	r := &NodeReportReconciler{
		Client:       cl,
		UseNodeIndex: true,
		Policies:     store,
	}
	pred := r.NodeAbortPredicate()

	base := makeNode(testGPUNode1)
	base.Labels = map[string]string{testPoolKey: testPoolH100}

	// Create and steady-state heartbeat/unrelated label updates must be filtered out.
	if pred.Create(event.CreateEvent{Object: base}) {
		t.Fatal("Create must be ignored by NodeAbortPredicate")
	}
	heartbeat := base.DeepCopy()
	heartbeat.ResourceVersion = "2"
	heartbeat.Labels["nvidia.com/gfd.timestamp"] = "123456"
	if pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: heartbeat}) {
		t.Fatal("steady-state heartbeat / unrelated label update must be ignored")
	}

	// Exempt transition, unhealthy escalation, policy label change, and Delete must be admitted.
	exempted := base.DeepCopy()
	exempted.Annotations = map[string]string{ExemptAnnotation: "true"}
	if !pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: exempted}) {
		t.Fatal("transition to exempt must trigger NodeAbortPredicate")
	}
	unhealthy := base.DeepCopy()
	EnsureTaint(unhealthy, DefaultUnhealthyTaintKey, TaintValueTrue)
	if !pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: unhealthy}) {
		t.Fatal("permanent unhealthy taint addition must trigger NodeAbortPredicate")
	}
	outOfPool := base.DeepCopy()
	delete(outOfPool.Labels, testPoolKey)
	if !pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: outOfPool}) {
		t.Fatal("policy-relevant label removal must trigger NodeAbortPredicate")
	}
	if !pred.Delete(event.DeleteEvent{Object: base}) {
		t.Fatal("node deletion must trigger NodeAbortPredicate")
	}

	reqs := r.mapNodeAbortToReports(context.Background(), base)
	if len(reqs) != 1 || reqs[0].Name != activeRep.Name {
		t.Fatalf("expected only non-terminal report %q enqueued, got %+v", activeRep.Name, reqs)
	}
}
