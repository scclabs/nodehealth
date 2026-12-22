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

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
)

func TestStandbyFailoverFullLifecycleAgainstRealAPIServer(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}

	const (
		diagNS = "nh-failover-diag"
		workNS = "nh-failover-work"
	)
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for _, ns := range []string{diagNS, workNS} {
		if err := k8sClient.Create(runCtx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatalf("create namespace %s: %v", ns, err)
		}
	}

	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(batchv1.AddToScheme(s))
	utilruntime.Must(nhv1alpha1.AddToScheme(s))

	diagSel := labels.SelectorFromSet(labels.Set{nodehealth.ManagedByLabel: nodehealth.ManagedByValue})
	stableLabels := nodehealth.DefaultFailoverStableOwnerLabelKeys()
	targetResources := nodehealth.DefaultFailoverTargetResources()
	matchLabels := nodehealth.DefaultFailoverMatchNodeLabels()
	topoLabels := nodehealth.DefaultFailoverTopologyLabels()

	mgr, err := ctrl.NewManager(envCfg, ctrl.Options{
		Scheme:                 s,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: new(true)},
		Cache: cache.Options{
			DefaultTransform: nodehealth.TransformStripHeavyMetadata,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Transform: nodehealth.TransformNodeForCache},
				&corev1.Pod{}:  {Transform: nodehealth.NewFailoverPodTransform(diagNS, stableLabels, targetResources)},
				&batchv1.Job{}: {Namespaces: map[string]cache.Config{diagNS: {}}, Label: diagSel},
			},
		},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	condRules, err := nodehealth.ParseConditionRules([]string{"GPUXidError=True"})
	if err != nil {
		t.Fatal(err)
	}
	poolSel := labels.SelectorFromSet(labels.Set{"failover-it": "true"})
	poolTracker := nodehealth.NewPoolTracker(poolSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
	poolTracker.SetBudgetParams(50, 2)
	policyStore := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
		UnhealthyConditions:      condRules,
		StandbyTargetPerTopology: 1,
		Budget: nodehealth.QuarantineBudget{
			MaxUnhealthyPercent: 50,
			MinAllowed:          2,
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

	victimTracker := nodehealth.NewNodeVictimTracker(targetResources, stableLabels, 10*time.Minute)
	nodeIndex := nodehealth.NewFailoverNodeIndex(
		nodehealth.DefaultUnhealthyTaintKey,
		nodehealth.DefaultSuspectedTaintKey,
		nodehealth.DefaultStandbyTaintKey,
		nodehealth.DefaultReservedTaintKey,
		matchLabels,
		topoLabels,
	)

	nodeInf, err := mgr.GetCache().GetInformer(runCtx, &corev1.Node{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nodeInf.AddEventHandler(policyStore.NodeEventHandler()); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeInf.AddEventHandler(nodeIndex); err != nil {
		t.Fatal(err)
	}
	podInf, err := mgr.GetCache().GetInformer(runCtx, &corev1.Pod{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := podInf.AddEventHandler(victimTracker); err != nil {
		t.Fatal(err)
	}

	failoverRec := &nodehealth.StandbyFailoverReconciler{
		Client:              mgr.GetClient(),
		Policies:            policyStore,
		VictimTracker:       victimTracker,
		NodeIndex:           nodeIndex,
		ReservationTTL:      5 * time.Minute,
		MatchNodeLabels:     matchLabels,
		TopologyMatchLabels: topoLabels,
	}
	if err := failoverRec.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeConditionReconciler{
		Client:        mgr.GetClient(),
		Policies:      policyStore,
		VictimTracker: victimTracker,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeReportReconciler{
		Client:              mgr.GetClient(),
		APIReader:           mgr.GetAPIReader(),
		Scheme:              mgr.GetScheme(),
		Policies:            policyStore,
		DiagnosticNamespace: diagNS,
		VictimTracker:       victimTracker,
		StandbyRefill:       failoverRec,
		LogReader: func(context.Context, string, string, string) (string, error) {
			return "ok\n", nil
		},
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}

	mgrDone := make(chan struct{})
	go func() {
		defer close(mgrDone)
		_ = mgr.Start(runCtx)
	}()
	t.Cleanup(func() {
		cancel()
		<-mgrDone
	})
	if !mgr.GetCache().WaitForCacheSync(runCtx) {
		t.Fatal("cache failed to sync")
	}

	makeNode := func(name string, taints ...corev1.Taint) *corev1.Node {
		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
				Labels: map[string]string{
					"failover-it":                 "true",
					"nvidia.com/gpu.product":      "RTX-5090",
					"topology.kubernetes.io/zone": "az-1",
				},
			},
			Spec: corev1.NodeSpec{Taints: taints},
		}
		if err := k8sClient.Create(runCtx, n); err != nil {
			t.Fatalf("create node %s: %v", name, err)
		}
		n.Status.Conditions = []corev1.NodeCondition{{
			Type:   corev1.NodeReady,
			Status: corev1.ConditionTrue,
		}}
		if err := k8sClient.Status().Update(runCtx, n); err != nil {
			t.Fatalf("update status node %s: %v", name, err)
		}
		return n
	}

	makeNode("fo-gn-1")
	makeNode("fo-gn-2")
	makeNode("fo-spare-1", corev1.Taint{
		Key:    nodehealth.DefaultStandbyTaintKey,
		Value:  nodehealth.TaintValueTrue,
		Effect: corev1.TaintEffectNoSchedule,
	})

	// Create a TrainTask GPU pod running on fo-gn-1.
	ctrlTrue := true
	gpuQty := resource.MustParse("8")
	pod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: workNS,
			Name:      "train-alpha-r1-0",
			Labels:    map[string]string{nodehealth.DefaultTrainTaskLabelKey: "train-alpha"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       "train-alpha-r1",
				UID:        "job-uid-r1",
				Controller: &ctrlTrue,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "fo-gn-1",
			Containers: []corev1.Container{{
				Name:  "node",
				Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{"nvidia.com/gpu": gpuQty},
					Limits:   corev1.ResourceList{"nvidia.com/gpu": gpuQty},
				},
			}},
		},
	}
	if err := k8sClient.Create(runCtx, pod1); err != nil {
		t.Fatalf("create victim pod: %v", err)
	}
	pod1.Status.Phase = corev1.PodRunning
	if err := k8sClient.Status().Update(runCtx, pod1); err != nil {
		t.Fatalf("set pod running: %v", err)
	}
	wantVictimID := nodehealth.DeriveFailoverID(pod1, stableLabels)

	// Wait until victim tracker observes pod1 on fo-gn-1.
	waitUntil(t, 10*time.Second, "victim tracker observes train-alpha on fo-gn-1", func() bool {
		id, ok := victimTracker.VictimForNode("fo-gn-1", time.Now())
		return ok && id == wantVictimID
	})

	// T3 race test: workload deletes its old pod BEFORE L1 condition triggers node-unhealthy.
	if err := k8sClient.Delete(runCtx, pod1, client.GracePeriodSeconds(0)); err != nil {
		t.Fatalf("delete victim pod: %v", err)
	}
	waitUntil(t, 10*time.Second, "victim pod removed", func() bool {
		var p corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(runCtx, client.ObjectKeyFromObject(pod1), &p))
	})

	// Flip GPUXidError=True on fo-gn-1 -> L1 quarantines node-unhealthy -> Failover reserves fo-spare-1 for wantVictimID.
	var badNode corev1.Node
	if err := k8sClient.Get(runCtx, client.ObjectKey{Name: "fo-gn-1"}, &badNode); err != nil {
		t.Fatal(err)
	}
	badNode.Status.Conditions = append(badNode.Status.Conditions, corev1.NodeCondition{
		Type:   "GPUXidError",
		Status: corev1.ConditionTrue,
	})
	if err := k8sClient.Status().Update(runCtx, &badNode); err != nil {
		t.Fatalf("flip GPUXidError on fo-gn-1: %v", err)
	}

	waitUntil(t, 15*time.Second, "fo-spare-1 reserved for train-alpha", func() bool {
		var sp corev1.Node
		if err := k8sClient.Get(runCtx, client.ObjectKey{Name: "fo-spare-1"}, &sp); err != nil {
			return false
		}
		val, ok := nodehealth.TaintValue(&sp, nodehealth.DefaultReservedTaintKey)
		return ok && val == wantVictimID && !nodehealth.HasTaint(&sp, nodehealth.DefaultStandbyTaintKey)
	})

	// T2 claim test: round-2 pod of train-alpha lands on fo-spare-1 -> reservation taint removed automatically.
	pod2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: workNS,
			Name:      "train-alpha-r2-0",
			Labels:    map[string]string{nodehealth.DefaultTrainTaskLabelKey: "train-alpha"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       "train-alpha-r2",
				UID:        "job-uid-r2",
				Controller: &ctrlTrue,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "fo-spare-1",
			Tolerations: []corev1.Toleration{{
				Key:      nodehealth.DefaultReservedTaintKey,
				Operator: corev1.TolerationOpEqual,
				Value:    wantVictimID,
				Effect:   corev1.TaintEffectNoSchedule,
			}},
			Containers: []corev1.Container{{
				Name:  "node",
				Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{"nvidia.com/gpu": gpuQty},
					Limits:   corev1.ResourceList{"nvidia.com/gpu": gpuQty},
				},
			}},
		},
	}
	if err := k8sClient.Create(runCtx, pod2); err != nil {
		t.Fatalf("create round-2 pod: %v", err)
	}
	pod2.Status.Phase = corev1.PodRunning
	if err := k8sClient.Status().Update(runCtx, pod2); err != nil {
		t.Fatalf("set round-2 pod running: %v", err)
	}

	waitUntil(t, 15*time.Second, "fo-spare-1 claimed and reservation taint cleared", func() bool {
		var sp corev1.Node
		if err := k8sClient.Get(runCtx, client.ObjectKey{Name: "fo-spare-1"}, &sp); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&sp, nodehealth.DefaultReservedTaintKey) &&
			!nodehealth.HasTaint(&sp, nodehealth.DefaultStandbyTaintKey)
	})

	// T8 refill test: clear GPUXidError on fo-gn-1 and submit Verify NodeReport -> diagnostic Job succeeds ->
	// fo-gn-1 clears node-unhealthy AND atomically refills standby=true because az-1 standby count (0) < target (1).
	if err := k8sClient.Get(runCtx, client.ObjectKey{Name: "fo-gn-1"}, &badNode); err != nil {
		t.Fatal(err)
	}
	badNode.Status.Conditions = []corev1.NodeCondition{{
		Type:   corev1.NodeReady,
		Status: corev1.ConditionTrue,
	}}
	if err := k8sClient.Status().Update(runCtx, &badNode); err != nil {
		t.Fatalf("clear GPUXidError on fo-gn-1: %v", err)
	}

	verifyRep := &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "verify-fo-gn-1"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "fo-gn-1",
			Action:   nhv1alpha1.ActionVerify,
			Reason:   "PostRepairVerify",
		},
	}
	if err := k8sClient.Create(runCtx, verifyRep); err != nil {
		t.Fatalf("create verify report: %v", err)
	}

	var diagJobName string
	waitUntil(t, 15*time.Second, "verify diagnostic job created for fo-gn-1", func() bool {
		var rep nhv1alpha1.NodeReport
		if err := k8sClient.Get(runCtx, client.ObjectKey{Name: "verify-fo-gn-1"}, &rep); err != nil {
			return false
		}
		if rep.Status.DiagnosticJob == "" {
			return false
		}
		diagJobName = rep.Status.DiagnosticJob[len(diagNS)+1:]
		return true
	})

	// Complete diagnostic Job successfully (also verify standby toleration was rendered on the Job).
	var job batchv1.Job
	if err := k8sClient.Get(runCtx, client.ObjectKey{Namespace: diagNS, Name: diagJobName}, &job); err != nil {
		t.Fatalf("get diagnostic job: %v", err)
	}
	hasStandbyTol := false
	for _, tol := range job.Spec.Template.Spec.Tolerations {
		if tol.Key == nodehealth.DefaultStandbyTaintKey {
			hasStandbyTol = true
			break
		}
	}
	if !hasStandbyTol {
		t.Fatalf("expected diagnostic Job to tolerate %s, got %+v", nodehealth.DefaultStandbyTaintKey, job.Spec.Template.Spec.Tolerations)
	}
	nowMeta := metav1.Now()
	job.Status.StartTime = &nowMeta
	job.Status.CompletionTime = &nowMeta
	job.Status.Succeeded = 1
	job.Status.Conditions = []batchv1.JobCondition{
		{
			Type:   batchv1.JobSuccessCriteriaMet,
			Status: corev1.ConditionTrue,
		},
		{
			Type:   batchv1.JobComplete,
			Status: corev1.ConditionTrue,
		},
	}
	if err := k8sClient.Status().Update(runCtx, &job); err != nil {
		t.Fatalf("complete verify job: %v", err)
	}

	waitUntil(t, 15*time.Second, "fo-gn-1 cleared unhealthy and atomically refilled standby=true", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(runCtx, client.ObjectKey{Name: "fo-gn-1"}, &n); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.HasTaint(&n, nodehealth.DefaultStandbyTaintKey)
	})
}
