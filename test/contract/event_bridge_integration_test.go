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
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
)

func TestEventBridgeSuspectedNodeFaultEndToEnd(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}

	const (
		diagNS  = "nodehealth-evbridge-diag"
		taskNS  = "nodehealth-evbridge-ml"
		suite   = "evbridge-e2e"
		nodeStr = "evbridge-gpu-node-1"
	)

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for _, ns := range []string{diagNS, taskNS} {
		if err := k8sClient.Create(runCtx, &corev1.Namespace{Name: ns}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatalf("create namespace %s: %v", ns, err)
		}
	}

	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(batchv1.AddToScheme(s))
	utilruntime.Must(nhv1alpha1.AddToScheme(s))

	diagSel := labels.SelectorFromSet(labels.Set{nodehealth.ManagedByLabel: nodehealth.ManagedByValue})
	mgr, err := ctrl.NewManager(envCfg, ctrl.Options{
		Scheme:                 s,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller: ctrlconfig.Controller{
			SkipNameValidation: new(true),
		},
		Cache: cache.Options{
			DefaultTransform: nodehealth.TransformStripHeavyMetadata,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Transform: nodehealth.TransformNodeForCache},
				&corev1.Pod{}:  {Namespaces: map[string]cache.Config{diagNS: {}}, Label: diagSel, Transform: nodehealth.TransformPodForCache},
				&batchv1.Job{}: {Namespaces: map[string]cache.Config{diagNS: {}}, Label: diagSel},
				&eventsv1.Event{}: {
					Field:     fields.OneTermEqualSelector("reason", nodehealth.SuspectedNodeFaultEventReason),
					Transform: nodehealth.TransformEventForCache,
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	poolSel := labels.SelectorFromSet(labels.Set{"evbridge-suite": suite})
	poolTracker := nodehealth.NewPoolTracker(poolSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
	poolTracker.SetBudgetParams(50, 1)
	policyStore := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
		Budget: nodehealth.QuarantineBudget{
			MaxUnhealthyPercent: 50,
			MinAllowed:          1,
			PoolSelector:        poolSel,
			Tracker:             poolTracker,
		},
		MinDistinctTasks:  2,
		AggregationWindow: 30 * time.Minute,
		DefaultProfile: nodehealth.DiagnosticProfileConfig{
			Image:        "busybox:1.36",
			TmpSizeLimit: nodehealth.DefaultTmpSizeLimit,
		},
	}, poolTracker)

	nodeInf, err := mgr.GetCache().GetInformer(runCtx, &corev1.Node{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nodeInf.AddEventHandler(policyStore.NodeEventHandler()); err != nil {
		t.Fatal(err)
	}

	if err := (&nodehealth.NodeReportReconciler{
		Client:              mgr.GetClient(),
		APIReader:           mgr.GetAPIReader(),
		Scheme:              mgr.GetScheme(),
		Policies:            policyStore,
		DiagnosticNamespace: diagNS,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}

	if err := (&nodehealth.EventBridgeReconciler{
		Client:             mgr.GetClient(),
		Policies:           policyStore,
		AllowedControllers: []string{"training"},
		AllowedKinds:       []string{"TrainTask"},
		AllowedNamespaces:  []string{taskNS},
		MaxEventAge:        nodehealth.DefaultEventBridgeMaxAge,
		UseNodeIndex:       true,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}

	errCh := make(chan error, 1)
	go func() { errCh <- mgr.Start(runCtx) }()
	if !mgr.GetCache().WaitForCacheSync(runCtx) {
		t.Fatal("manager cache failed to sync")
	}
	defer func() {
		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("manager exited with error: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("manager did not stop in time")
		}
	}()

	c := ctx(t)
	node := &corev1.Node{
		Name: nodeStr,
		Labels: map[string]string{
			"evbridge-suite":         suite,
			nodehealth.HostnameLabel: nodeStr,
		},
	}
	if err := k8sClient.Create(c, node); err != nil {
		t.Fatalf("create node: %v", err)
	}
	t.Cleanup(func() {
		_ = k8sClient.Delete(context.Background(), node)
		var reps nhv1alpha1.NodeReportList
		if err := k8sClient.List(context.Background(), &reps); err == nil {
			for i := range reps.Items {
				if reps.Items[i].Spec.NodeName == nodeStr {
					_ = k8sClient.Delete(context.Background(), &reps.Items[i])
				}
			}
		}
	})

	now := time.Now().UTC()
	// Emit an unrelated Warning Event (wrong reason) to verify server-side FieldSelector ignores it.
	unrelatedEv := &eventsv1.Event{
		Namespace:           taskNS,
		Name:                "unrelated-ev-1",
		EventTime:           metav1.NewMicroTime(now),
		Type:                corev1.EventTypeWarning,
		Reason:              "BackOff",
		Action:              "BackOff",
		ReportingController: "training",
		ReportingInstance:   "training-ctrl-0",
		Regarding: corev1.ObjectReference{
			APIVersion: "training.scclabs.dev/v1alpha1",
			Kind:       "TrainTask",
			Namespace:  taskNS,
			Name:       "job-unrelated",
		},
		Related: &corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       "Node",
			Name:       nodeStr,
		},
		Note: "unrelated warning",
	}
	if err := k8sClient.Create(c, unrelatedEv); err != nil {
		t.Fatalf("create unrelated event: %v", err)
	}

	// Task 1 emits SuspectedNodeFault Warning Event in scclabs/training format.
	ev1 := &eventsv1.Event{
		Namespace:           taskNS,
		Name:                "job-alpha-fault-1",
		EventTime:           metav1.NewMicroTime(now),
		Type:                corev1.EventTypeWarning,
		Reason:              nodehealth.SuspectedNodeFaultEventReason,
		Action:              nodehealth.SuspectedNodeFaultEventReason,
		ReportingController: "training",
		ReportingInstance:   "training-ctrl-0",
		Regarding: corev1.ObjectReference{
			APIVersion: "training.scclabs.dev/v1alpha1",
			Kind:       "TrainTask",
			Namespace:  taskNS,
			Name:       "job-alpha",
		},
		Related: &corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       "Node",
			Name:       nodeStr,
		},
		Note: "node=" + nodeStr + " source=training reason=SuspectedHardwareOrCommFault run=1 round=1: Xid 79 fallen off bus",
	}
	if err := k8sClient.Create(c, ev1); err != nil {
		t.Fatalf("create ev1: %v", err)
	}

	listNodeReports := func() []nhv1alpha1.NodeReport {
		var list nhv1alpha1.NodeReportList
		if err := k8sClient.List(c, &list); err != nil {
			return nil
		}
		var out []nhv1alpha1.NodeReport
		for _, item := range list.Items {
			if item.Spec.NodeName == nodeStr {
				out = append(out, item)
			}
		}
		return out
	}

	waitUntil(t, 10*time.Second, "1 Pending NodeReport from job-alpha", func() bool {
		reps := listNodeReports()
		return len(reps) == 1 &&
			reps[0].Spec.TaskRef == taskNS+"/job-alpha" &&
			reps[0].Spec.Reason == "SuspectedHardwareOrCommFault" &&
			reps[0].Spec.Severity == nhv1alpha1.SeveritySuspected &&
			reps[0].Status.Phase == nhv1alpha1.ReportPhasePending &&
			reps[0].Status.DistinctTasks == 1
	})

	// Duplicate event from the SAME task (job-alpha) must be deduplicated.
	ev1Dup := ev1.DeepCopy()
	ev1Dup.Name = "job-alpha-fault-2"
	ev1Dup.ResourceVersion = ""
	ev1Dup.UID = ""
	if err := k8sClient.Create(c, ev1Dup); err != nil {
		t.Fatalf("create ev1Dup: %v", err)
	}

	// Task 2 emits a second SuspectedNodeFault Warning Event -> crosses minDistinctTasks=2,
	// applies suspected taint, and launches L3 diagnostic Job.
	ev2 := &eventsv1.Event{
		Namespace:           taskNS,
		Name:                "job-beta-fault-1",
		EventTime:           metav1.NewMicroTime(now),
		Type:                corev1.EventTypeWarning,
		Reason:              nodehealth.SuspectedNodeFaultEventReason,
		Action:              nodehealth.SuspectedNodeFaultEventReason,
		ReportingController: "training",
		ReportingInstance:   "training-ctrl-0",
		Regarding: corev1.ObjectReference{
			APIVersion: "training.scclabs.dev/v1alpha1",
			Kind:       "TrainTask",
			Namespace:  taskNS,
			Name:       "job-beta",
		},
		Related: &corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       "Node",
			Name:       nodeStr,
		},
		Note: "node=" + nodeStr + " source=training reason=StartupTimeout run=1 round=1: pod unready",
	}
	if err := k8sClient.Create(c, ev2); err != nil {
		t.Fatalf("create ev2: %v", err)
	}

	waitUntil(t, 10*time.Second, "suspected taint and diagnostic Job launched from 2 bridged events", func() bool {
		var curNode corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: nodeStr}, &curNode); err != nil {
			return false
		}
		if !nodehealth.HasTaint(&curNode, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		var jobs batchv1.JobList
		if err := k8sClient.List(c, &jobs, client.InNamespace(diagNS)); err != nil {
			return false
		}
		for i := range jobs.Items {
			if jobs.Items[i].Annotations[nodehealth.NodeNameAnnotation] == nodeStr {
				return true
			}
		}
		return false
	})

	reps := listNodeReports()
	if len(reps) != 2 {
		t.Fatalf("expected exactly 2 bridged NodeReports (ev1Dup deduplicated, unrelatedEv ignored), got %d", len(reps))
	}
}

func TestLayer1PatrolAndDistinctNamespaceBridgeEndToEnd(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}

	suffix := fmt.Sprintf("-%d", time.Now().UnixNano()%1_000_000)
	diagNS := "nodehealth-layer1-diag"
	tenantA := "nodehealth-tenant-a" + suffix
	tenantB := "nodehealth-tenant-b" + suffix
	suite := "layer1-e2e" + suffix
	nodeName := "layer1-gpu-node" + suffix
	const patrolPC = "nodehealth-patrol-low"

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for _, ns := range []string{diagNS, tenantA, tenantB} {
		if err := k8sClient.Create(runCtx, &corev1.Namespace{Name: ns}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatalf("create namespace %s: %v", ns, err)
		}
	}

	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(batchv1.AddToScheme(s))
	utilruntime.Must(nhv1alpha1.AddToScheme(s))

	diagSel := labels.SelectorFromSet(labels.Set{nodehealth.ManagedByLabel: nodehealth.ManagedByValue})
	mgr, err := ctrl.NewManager(envCfg, ctrl.Options{
		Scheme:                 s,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller: ctrlconfig.Controller{
			SkipNameValidation: new(true),
		},
		Cache: cache.Options{
			DefaultTransform: nodehealth.TransformStripHeavyMetadata,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Transform: nodehealth.TransformNodeForCache},
				&corev1.Pod{}:  {Namespaces: map[string]cache.Config{diagNS: {}}, Label: diagSel, Transform: nodehealth.TransformPodForCache},
				&batchv1.Job{}: {Namespaces: map[string]cache.Config{diagNS: {}}, Label: diagSel},
				&eventsv1.Event{}: {
					Field:     fields.OneTermEqualSelector("reason", nodehealth.SuspectedNodeFaultEventReason),
					Transform: nodehealth.TransformEventForCache,
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	poolSel := labels.SelectorFromSet(labels.Set{"layer1-suite": suite})
	poolTracker := nodehealth.NewPoolTracker(poolSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
	poolTracker.SetBudgetParams(50, 1)
	policyStore := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
		Budget: nodehealth.QuarantineBudget{
			MaxUnhealthyPercent: 50,
			MinAllowed:          1,
			PoolSelector:        poolSel,
			Tracker:             poolTracker,
		},
		MinDistinctTasks:          2,
		AggregationWindow:         30 * time.Minute,
		RequireDistinctNamespaces: true,
		DefaultProfile: nodehealth.DiagnosticProfileConfig{
			Image:             "busybox:1.36",
			PriorityClassName: patrolPC,
			TmpSizeLimit:      nodehealth.DefaultTmpSizeLimit,
		},
	}, poolTracker)

	nodeInf, err := mgr.GetCache().GetInformer(runCtx, &corev1.Node{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nodeInf.AddEventHandler(policyStore.NodeEventHandler()); err != nil {
		t.Fatal(err)
	}

	if err := (&nodehealth.NodeReportReconciler{
		Client:              mgr.GetClient(),
		APIReader:           mgr.GetAPIReader(),
		Scheme:              mgr.GetScheme(),
		Policies:            policyStore,
		DiagnosticNamespace: diagNS,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&nodehealth.EventBridgeReconciler{
		Client:             mgr.GetClient(),
		Policies:           policyStore,
		AllowedControllers: []string{"training"},
		AllowedKinds:       []string{"TrainTask"},
		AllowedNamespaces:  []string{tenantA, tenantB},
		MaxEventAge:        nodehealth.DefaultEventBridgeMaxAge,
		UseNodeIndex:       true,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}

	errCh := make(chan error, 1)
	go func() { errCh <- mgr.Start(runCtx) }()
	if !mgr.GetCache().WaitForCacheSync(runCtx) {
		t.Fatal("manager cache failed to sync")
	}
	defer func() {
		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("manager exited with error: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("manager did not stop in time")
		}
	}()

	c := ctx(t)
	node := &corev1.Node{
		Name: nodeName,
		Labels: map[string]string{
			"layer1-suite":           suite,
			nodehealth.HostnameLabel: nodeName,
		},
	}
	if err := k8sClient.Create(c, node); err != nil {
		t.Fatalf("create node: %v", err)
	}
	t.Cleanup(func() {
		_ = k8sClient.Delete(context.Background(), node)
		var reps nhv1alpha1.NodeReportList
		if err := k8sClient.List(context.Background(), &reps); err == nil {
			for i := range reps.Items {
				if reps.Items[i].Spec.NodeName == nodeName {
					_ = k8sClient.Delete(context.Background(), &reps.Items[i])
				}
			}
		}
	})

	// 1) ActionPatrol passes without tainting node, renders PriorityClassName,
	//    writes last-patrolled-at, and leaves diag-history untouched.
	patrolRep := &nhv1alpha1.NodeReport{
		Name: "layer1-patrol" + suffix,
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: nodeName,
			Action:   nhv1alpha1.ActionPatrol,
			Reason:   "IdlePatrol",
		},
	}
	if err := k8sClient.Create(c, patrolRep); err != nil {
		t.Fatalf("create patrol report: %v", err)
	}

	var patrolJob batchv1.Job
	waitUntil(t, 10*time.Second, "patrol diagnostic Job created without tainting node", func() bool {
		var curNode corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &curNode); err != nil {
			return false
		}
		if nodehealth.HasTaint(&curNode, nodehealth.DefaultSuspectedTaintKey) {
			t.Errorf("Patrol must not apply suspected taint")
			return false
		}
		var jobs batchv1.JobList
		if err := k8sClient.List(c, &jobs, client.InNamespace(diagNS)); err != nil {
			return false
		}
		for i := range jobs.Items {
			if jobs.Items[i].Annotations[nodehealth.NodeNameAnnotation] == nodeName {
				patrolJob = jobs.Items[i]
				return true
			}
		}
		return false
	})
	if patrolJob.Spec.Template.Spec.PriorityClassName != patrolPC {
		t.Fatalf("Patrol Job PriorityClassName = %q, want %q", patrolJob.Spec.Template.Spec.PriorityClassName, patrolPC)
	}

	patrolJob.Status.Succeeded = 1
	nowTime := metav1.Now()
	patrolJob.Status.StartTime = &nowTime
	patrolJob.Status.CompletionTime = &nowTime
	patrolJob.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
		{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
	}
	if err := k8sClient.Status().Update(c, &patrolJob); err != nil {
		t.Fatalf("update patrol job status: %v", err)
	}

	waitUntil(t, 10*time.Second, "patrol Cleared with last-patrolled-at and no diag-history", func() bool {
		var rep nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: patrolRep.Name}, &rep); err != nil {
			return false
		}
		if rep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
			return false
		}
		var curNode corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &curNode); err != nil {
			return false
		}
		_, hasPatrol := nodehealth.LastPatrolledAt(&curNode)
		return hasPatrol && curNode.Annotations[nodehealth.DiagHistoryAnnotation] == ""
	})

	// 2) Event Bridge provenance forwarding + RequireDistinctNamespaces anti-abuse.
	now := time.Now().UTC()
	makeTenantEv := func(ns, evName, taskName string) *eventsv1.Event {
		return &eventsv1.Event{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: ns,
				Name:      evName,
				Annotations: map[string]string{
					"training.scclabs.dev/evidence-source": "tenant-pod",
				},
			},
			EventTime:           metav1.NewMicroTime(now),
			Type:                corev1.EventTypeWarning,
			Reason:              nodehealth.SuspectedNodeFaultEventReason,
			Action:              nodehealth.SuspectedNodeFaultEventReason,
			ReportingController: "training",
			ReportingInstance:   "training-ctrl-0",
			Regarding: corev1.ObjectReference{
				APIVersion: "training.scclabs.dev/v1alpha1",
				Kind:       "TrainTask",
				Namespace:  ns,
				Name:       taskName,
			},
			Related: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "Node",
				Name:       nodeName,
			},
			Note: "node=" + nodeName + " source=training reason=PreflightHardwareFault: gpu missing",
		}
	}

	// Two tasks in tenantA must both carry evidence-source=tenant-pod and stay Pending (distinctTasks=1).
	for _, tc := range []struct{ ev, task string }{
		{"tenant-a-ev-1", "job-1"},
		{"tenant-a-ev-2", "job-2"},
	} {
		if err := k8sClient.Create(c, makeTenantEv(tenantA, tc.ev, tc.task)); err != nil {
			t.Fatalf("create %s: %v", tc.ev, err)
		}
	}

	waitUntil(t, 10*time.Second, "2 bridged reports in tenantA with evidence-source=tenant-pod and distinctTasks=1", func() bool {
		var list nhv1alpha1.NodeReportList
		if err := k8sClient.List(c, &list); err != nil {
			return false
		}
		count := 0
		for _, item := range list.Items {
			if item.Spec.NodeName != nodeName || item.Spec.Action != nhv1alpha1.ActionReport {
				continue
			}
			if item.Annotations[nodehealth.EvidenceSourceAnnotation] != "tenant-pod" {
				return false
			}
			if item.Status.Phase != nhv1alpha1.ReportPhasePending || item.Status.DistinctTasks != 1 {
				return false
			}
			count++
		}
		return count == 2
	})

	// Verify node still holds NO suspected taint from single-namespace reports.
	var midNode corev1.Node
	if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &midNode); err != nil {
		t.Fatal(err)
	}
	if nodehealth.HasTaint(&midNode, nodehealth.DefaultSuspectedTaintKey) {
		t.Fatal("2 tasks in same namespace must not trigger suspected taint when RequireDistinctNamespaces=true")
	}

	// A 3rd event from tenantB crosses distinct namespace threshold=2 -> applies suspected taint.
	if err := k8sClient.Create(c, makeTenantEv(tenantB, "tenant-b-ev-1", "job-3")); err != nil {
		t.Fatalf("create tenant-b event: %v", err)
	}
	waitUntil(t, 10*time.Second, "suspected taint applied once tenantB reports same node", func() bool {
		var curNode corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &curNode); err != nil {
			return false
		}
		return nodehealth.HasTaint(&curNode, nodehealth.DefaultSuspectedTaintKey)
	})
}
