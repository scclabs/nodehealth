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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

func makeSiblingReport(name, node, taskRef string, phase nhv1alpha1.NodeReportPhase, action nhv1alpha1.NodeReportAction) *nhv1alpha1.NodeReport {
	rep := &nhv1alpha1.NodeReport{
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: node,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  taskRef,
			Reason:   testNCCLReason,
			Action:   action,
		},
		Status: nhv1alpha1.NodeReportStatus{Phase: phase},
	}
	rep.Name = name
	return rep
}

func TestMapNodeReportToPendingSiblingsUsesNodeIndex(t *testing.T) {
	s := testScheme(t)
	newReport := makeSiblingReport("nr-new", testNode1, "ns/task-c", nhv1alpha1.ReportPhasePending, "")
	pendingA := makeSiblingReport("nr-a", testNode1, "ns/task-a", nhv1alpha1.ReportPhasePending, "")
	pendingB := makeSiblingReport("nr-b", testNode1, "ns/task-b", nhv1alpha1.ReportPhasePending, "")
	blocked := makeSiblingReport("nr-blocked", testNode1, "ns/task-d", nhv1alpha1.ReportPhaseBlockedByBudget, "")
	diagnosing := makeSiblingReport("nr-diag", testNode1, "ns/task-e", nhv1alpha1.ReportPhaseDiagnosing, "")
	terminal := makeSiblingReport("nr-done", testNode1, "ns/task-f", nhv1alpha1.ReportPhaseCleared, "")
	verify := makeSiblingReport("nr-verify", testNode1, "ns/task-g", nhv1alpha1.ReportPhasePending, nhv1alpha1.ActionVerify)
	deleting := makeSiblingReport("nr-deleting", testNode1, "ns/task-h", nhv1alpha1.ReportPhasePending, "")
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	deleting.Finalizers = []string{ReportFinalizer}
	otherNode := makeSiblingReport("nr-other", testNode2, "ns/task-i", nhv1alpha1.ReportPhasePending, "")

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
		WithObjects(newReport, pendingA, pendingB, blocked, diagnosing, terminal, verify, deleting, otherNode).
		Build()
	r := &NodeReportReconciler{Client: c, UseNodeIndex: true}

	reqs := r.mapNodeReportToPendingSiblings(context.Background(), newReport)
	if len(reqs) != 2 {
		t.Fatalf("expected 2 Pending siblings, got %+v", reqs)
	}
	got := map[string]bool{}
	for _, req := range reqs {
		got[req.Name] = true
	}
	if !got["nr-a"] || !got["nr-b"] {
		t.Fatalf("expected nr-a and nr-b to be enqueued, got %+v", reqs)
	}

}

func TestNodeReportSiblingRefreshPredicate(t *testing.T) {
	pred := NodeReportSiblingRefreshPredicate()

	created := makeSiblingReport("nr-new", testNode1, "ns/task-c", "", "")
	if !pred.Create(event.CreateEvent{Object: created}) {
		t.Fatal("expected Create of non-terminal report to trigger sibling refresh")
	}
	terminalCreate := makeSiblingReport("nr-term", testNode1, "ns/task-c", nhv1alpha1.ReportPhaseCleared, "")
	if pred.Create(event.CreateEvent{Object: terminalCreate}) {
		t.Fatal("expected terminal report Create to be ignored")
	}

	oldRep := makeSiblingReport("nr-a", testNode1, "ns/task-a", nhv1alpha1.ReportPhasePending, "")
	oldRep.Generation = 1
	statusOnly := oldRep.DeepCopy()
	statusOnly.Status.DistinctTasks = 2
	statusOnly.ResourceVersion = "2"
	if pred.Update(event.UpdateEvent{ObjectOld: oldRep, ObjectNew: statusOnly}) {
		t.Fatal("expected status-only self-update to be ignored")
	}
	specChanged := oldRep.DeepCopy()
	specChanged.Generation = 2
	if !pred.Update(event.UpdateEvent{ObjectOld: oldRep, ObjectNew: specChanged}) {
		t.Fatal("expected spec generation change to trigger sibling refresh")
	}
	if pred.Update(event.UpdateEvent{ObjectOld: oldRep, ObjectNew: oldRep}) {
		t.Fatal("expected no-op update to be ignored")
	}
	if pred.Delete(event.DeleteEvent{Object: oldRep}) || pred.Generic(event.GenericEvent{Object: oldRep}) {
		t.Fatal("expected Delete and Generic events to be ignored")
	}
}
