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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
)

func TestSiblingPendingReportDistinctTasksRefreshesOnNewTaskReport(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}
	const (
		diagNS = "nodehealth-sibling-refresh-diag"
		suite  = "sibling-refresh"
		node   = "sibling-refresh-node-1"
	)

	h := startE2EManager(t, diagNS, suite, func(context.Context, string, string, string) (string, error) {
		return "{\"metric\":{\"name\":\"ecc-uncorrected\",\"value\":0}}\n# Avg bus bandwidth : 260.0\n", nil
	}, nil, nil, 0, time.Minute)
	defer h.stop(t)

	c := ctx(t)
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: node,
			Labels: map[string]string{
				"e2e-suite":              suite,
				nodehealth.HostnameLabel: node,
			},
		},
	}
	if err := k8sClient.Create(c, n); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), n) })

	repA := &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "sibling-refresh-rep-a"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: node,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ml/task-a",
			Reason:   "NCCLTimeout",
		},
	}
	repB := &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "sibling-refresh-rep-b"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: node,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ml/task-b",
			Reason:   "NCCLTimeout",
		},
	}
	t.Cleanup(func() {
		_ = k8sClient.Delete(context.Background(), repA)
		_ = k8sClient.Delete(context.Background(), repB)
	})

	if err := k8sClient.Create(c, repA); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 10*time.Second, "rep-a Pending with distinctTasks=1", func() bool {
		var cur nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: repA.Name}, &cur); err != nil {
			return false
		}
		return cur.Status.Phase == nhv1alpha1.ReportPhasePending && cur.Status.DistinctTasks == 1
	})

	if err := k8sClient.Create(c, repB); err != nil {
		t.Fatal(err)
	}
	// The aggregation window is 30m; sibling refresh must happen promptly on the
	// new report event rather than waiting for rep-a's own RequeueAfter.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var curA, curB nhv1alpha1.NodeReport
		errA := k8sClient.Get(c, types.NamespacedName{Name: repA.Name}, &curA)
		errB := k8sClient.Get(c, types.NamespacedName{Name: repB.Name}, &curB)
		if errA == nil && curA.Status.DistinctTasks == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for rep-a distinctTasks refreshed to 2 after rep-b arrives; rep-a phase=%q distinct=%d err=%v, rep-b phase=%q distinct=%d err=%v",
				curA.Status.Phase, curA.Status.DistinctTasks, errA, curB.Status.Phase, curB.Status.DistinctTasks, errB)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
