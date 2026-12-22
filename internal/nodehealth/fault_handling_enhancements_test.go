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
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	testNode7Card   = "gpu-7card"
	testNode8Card   = "gpu-8card"
	testNodeDrain1  = "gpu-drain-1"
	testNodeRem1    = "gpu-rem-1"
	testModelH100   = "H100-SXM"
	testStandbyGP   = "gpu-standby-1"
	testReportGP1   = "rep-gp-1"
	testBadLowNode  = "gpu-bad-low"
	testBadHighNode = "gpu-bad-high"
	testSpareNode1  = "gpu-spare-1"
)

type enhancementRecordingNotifier struct {
	mu     sync.Mutex
	events []notify.EventPayload
}

func (n *enhancementRecordingNotifier) Notify(p notify.EventPayload) {
	n.mu.Lock()
	n.events = append(n.events, p)
	n.mu.Unlock()
}

func (n *enhancementRecordingNotifier) countEvent(eventName string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := 0
	for _, e := range n.events {
		if e.Event == eventName {
			c++
		}
	}
	return c
}

func newEnhancementTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := batchv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := nhv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestTransformNodeForCachePreservesAbnormalConditionMsgAndExtendedAllocatable(t *testing.T) {
	const customHealthyCond = corev1.NodeConditionType("CustomGPUHealthy")
	node := &corev1.Node{
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Message: testKubeletReadyMsg},
				{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse, Message: "kubelet has sufficient memory"},
				{Type: "GPUThrottled", Status: corev1.ConditionTrue, Message: "gpu3:hw_thermal_slowdown temp=89C"},
				{Type: customHealthyCond, Status: corev1.ConditionFalse, Message: "gpu0:row_remap_failure=1"},
				{Type: testXidCond, Status: corev1.ConditionFalse, Message: "No fatal GPU Xid error detected"},
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("64"),
				corev1.ResourceMemory:                 resource.MustParse("512Gi"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("7"),
				corev1.ResourceName("rdma/hca"):       resource.MustParse("8"),
			},
		},
	}
	node.Name = "gpu-cache-1"

	raw, err := TransformNodeForCache(node)
	if err != nil {
		t.Fatalf("TransformNodeForCache: %v", err)
	}
	out := raw.(*corev1.Node)

	msgByType := make(map[corev1.NodeConditionType]string)
	for _, c := range out.Status.Conditions {
		msgByType[c.Type] = c.Message
	}
	if msgByType[corev1.NodeReady] != "" || msgByType[corev1.NodeMemoryPressure] != "" || msgByType[testXidCond] != "" {
		t.Fatalf("expected nominal heartbeat/healthy condition messages stripped, got %+v", msgByType)
	}
	if msgByType["GPUThrottled"] != "gpu3:hw_thermal_slowdown temp=89C" {
		t.Fatalf("expected abnormal GPUThrottled message preserved, got %q", msgByType["GPUThrottled"])
	}
	if msgByType[customHealthyCond] != "gpu0:row_remap_failure=1" {
		t.Fatalf("expected inverted-polarity *Healthy=False message preserved, got %q", msgByType[customHealthyCond])
	}
	if _, hasCPU := out.Status.Allocatable[corev1.ResourceCPU]; hasCPU {
		t.Fatal("expected base cpu stripped from cached Allocatable")
	}
	if got := out.Status.Allocatable[corev1.ResourceName("nvidia.com/gpu")]; got.Cmp(resource.MustParse("7")) != 0 {
		t.Fatalf("expected nvidia.com/gpu=7 preserved, got %s", got.String())
	}
	if got := out.Status.Allocatable[corev1.ResourceName("rdma/hca")]; got.Cmp(resource.MustParse("8")) != 0 {
		t.Fatalf("expected rdma/hca=8 preserved, got %s", got.String())
	}
}

func TestDomainCorrelationSuppressesToRBurstWithoutExhaustingBudget(t *testing.T) {
	s := newEnhancementTestScheme(t)
	now := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)

	makeNode := func(name, tor string, linkDown bool) *corev1.Node {
		conds := []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		if linkDown {
			conds = append(conds, corev1.NodeCondition{
				Type:               "RDMALinkDown",
				Status:             corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(now.Add(-1 * time.Minute)),
			})
		}
		n := &corev1.Node{
			Status: corev1.NodeStatus{Conditions: conds},
		}
		n.Name = name
		n.Labels = map[string]string{"pool": testPoolGPU, "network.scclabs.dev/tor": tor}
		return n
	}

	nodes := []*corev1.Node{
		makeNode("a1", "tor-a", true),
		makeNode("a2", "tor-a", true),
		makeNode("a3", "tor-a", true),
		makeNode("a4", "tor-a", true),
		makeNode("b1", "tor-b", true),
		makeNode("b2", "tor-b", false),
		makeNode("b3", "tor-b", false),
		makeNode("b4", "tor-b", false),
		makeNode("b5", "tor-b", false),
		makeNode("b6", "tor-b", false),
	}
	objs := make([]runtime.Object, 0, len(nodes))
	for _, n := range nodes {
		objs = append(objs, n)
	}
	cli := fake.NewClientBuilder().WithScheme(s).WithRuntimeObjects(objs...).Build()

	rules, err := ParseConditionRules([]string{benchRDMACond})
	if err != nil {
		t.Fatal(err)
	}
	store := NewStaticPolicyStore(ResolvedPolicy{
		UnhealthyConditions: rules,
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 50,
			MinAllowed:          1,
		},
		DomainCorrelation: DomainCorrelationConfig{
			TopologyLabels:   []string{"network.scclabs.dev/tor"},
			Window:           2 * time.Minute,
			MinAffectedNodes: 3,
			Cooldown:         10 * time.Minute,
		},
	})
	for _, n := range nodes {
		store.UpdateNode(n)
	}

	notif := &enhancementRecordingNotifier{}
	rec := &NodeConditionReconciler{
		Client:        cli,
		Policies:      store,
		DomainTracker: NewDomainCorrelationTracker(),
		Notifier:      notif,
		Now:           func() time.Time { return now },
	}

	for _, name := range []string{"a1", "a2", "a3", "a4", "b1"} {
		if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: name}); err != nil {
			t.Fatalf("reconcile %s: %v", name, err)
		}
	}

	checkTainted := func(name string) bool {
		var n corev1.Node
		if err := cli.Get(context.Background(), types.NamespacedName{Name: name}, &n); err != nil {
			t.Fatal(err)
		}
		return HasTaint(&n, DefaultUnhealthyTaintKey)
	}
	if !checkTainted("a1") || !checkTainted("a2") {
		t.Fatal("expected first two nodes on tor-a to be quarantined before correlation threshold")
	}
	if checkTainted("a3") || checkTainted("a4") {
		t.Fatal("expected a3 and a4 on tor-a to be suppressed by domain correlation")
	}
	if !checkTainted("b1") {
		t.Fatal("expected isolated fault on unrelated tor-b (b1) to still be quarantined")
	}
	if got := notif.countEvent(notify.EventDomainFaultDetected); got != 1 {
		t.Fatalf("expected exactly 1 deduplicated DomainFaultDetected webhook, got %d", got)
	}
}

func TestExpectedAllocatableCapacityDriftGuard(t *testing.T) {
	s := newEnhancementTestScheme(t)
	now := time.Date(2026, 12, 23, 8, 10, 0, 0, time.UTC)

	node := &corev1.Node{
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Allocatable: corev1.ResourceList{
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("7"),
			},
		},
	}
	node.Name = testNode7Card
	healthy := &corev1.Node{
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Allocatable: corev1.ResourceList{
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
			},
		},
	}
	healthy.Name = testNode8Card
	cli := fake.NewClientBuilder().WithScheme(s).WithRuntimeObjects(node, healthy).Build()

	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		ExpectedAllocatable: ExpectedAllocatableConfig{
			Resources:    corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8")},
			Action:       nhv1alpha1.ConditionActionUnhealthy,
			HoldDuration: 2 * time.Minute,
		},
	})
	store.UpdateNode(node)
	store.UpdateNode(healthy)

	curTime := now
	rec := &NodeConditionReconciler{
		Client:   cli,
		Policies: store,
		Now:      func() time.Time { return curTime },
	}

	res, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testNode7Card})
	if err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	if res.RequeueAfter != 2*time.Minute {
		t.Fatalf("expected RequeueAfter=2m during hold, got %s", res.RequeueAfter)
	}
	var got corev1.Node
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testNode7Card}, &got); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&got, DefaultUnhealthyTaintKey) {
		t.Fatal("expected no taint before capacity deficit holdDuration elapses")
	}

	curTime = now.Add(2*time.Minute + time.Second)
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testNode7Card}); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testNode7Card}, &got); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&got, DefaultUnhealthyTaintKey) {
		t.Fatal("expected unhealthy taint after capacity deficit hold elapsed")
	}
	if !strings.Contains(got.Annotations[QuarantineReasonAnnotation], "CapacityDeficit") {
		t.Fatalf("expected CapacityDeficit quarantine reason, got %q", got.Annotations[QuarantineReasonAnnotation])
	}

	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testNode8Card}); err != nil {
		t.Fatal(err)
	}
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testNode8Card}, &got); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&got, DefaultUnhealthyTaintKey) {
		t.Fatal("expected healthy 8-GPU node untainted")
	}
}

func TestPreDrainGracePeriodWaitsThenEvicts(t *testing.T) {
	s := newEnhancementTestScheme(t)
	now := time.Date(2026, 12, 23, 8, 20, 0, 0, time.UTC)

	node := &corev1.Node{
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: DefaultUnhealthyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule}},
		},
	}
	node.Name = testNodeDrain1
	pod := &corev1.Pod{
		Spec:   corev1.PodSpec{NodeName: testNodeDrain1},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	pod.Name = "train-0"
	pod.Namespace = "ml"
	cli := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&corev1.Pod{}, PodNodeNameIndexField, ExtractPodNodeName).
		WithRuntimeObjects(node, pod).
		Build()

	store := NewStaticPolicyStore(ResolvedPolicy{
		DrainEnabled:        true,
		DrainTimeout:        30 * time.Minute,
		DrainPreGracePeriod: 2 * time.Minute,
	})
	store.UpdateNode(node)

	notif := &enhancementRecordingNotifier{}
	curTime := now
	rec := &NodeDrainReconciler{
		Client:   cli,
		Policies: store,
		Notifier: notif,
		Now:      func() time.Time { return curTime },
	}

	res, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testNodeDrain1})
	if err != nil {
		t.Fatalf("reconcile pre-drain: %v", err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("expected positive RequeueAfter in PreDrainWait, got %s", res.RequeueAfter)
	}
	var got corev1.Node
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testNodeDrain1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[DrainStateAnnotation] != DrainStatePreDrainWait {
		t.Fatalf("expected drain-state=%s, got %q", DrainStatePreDrainWait, got.Annotations[DrainStateAnnotation])
	}
	if notif.countEvent(notify.EventNodeDrainPending) != 1 {
		t.Fatalf("expected 1 NodeDrainPending webhook, got %d", notif.countEvent(notify.EventNodeDrainPending))
	}

	if err := cli.Delete(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	curTime = now.Add(20 * time.Second)
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testNodeDrain1}); err != nil {
		t.Fatalf("reconcile after graceful exit: %v", err)
	}
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testNodeDrain1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[DrainStateAnnotation] != DrainStateDrained {
		t.Fatalf("expected drain-state=%s after pod exited during grace period, got %q",
			DrainStateDrained, got.Annotations[DrainStateAnnotation])
	}
}

func TestTieredRemediationLadderVerifyAndRMAEscalation(t *testing.T) {
	s := newEnhancementTestScheme(t)
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)

	node := &corev1.Node{
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: DefaultUnhealthyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	node.Name = testNodeRem1
	node.Annotations = map[string]string{
		QuarantineReasonAnnotation: "GPUXidResettable=True",
		DrainStateAnnotation:       DrainStateDrained,
	}
	cli := fake.NewClientBuilder().WithScheme(s).WithRuntimeObjects(node).WithStatusSubresource(&nhv1alpha1.NodeReport{}).Build()

	store := NewStaticPolicyStore(ResolvedPolicy{
		Remediation: RemediationConfig{
			Enabled: true,
			Steps: []RemediationStepConfig{
				{Action: nhv1alpha1.RemediationActionGPUReset, Timeout: 5 * time.Minute},
				{Action: nhv1alpha1.RemediationActionNodeReboot, Timeout: 10 * time.Minute},
			},
			MatchReasons:                  []string{"GPUXidResettable"},
			RequireDrained:                true,
			MaxConcurrent:                 1,
			MaxAttemptsPerWindow:          2,
			Window:                        24 * time.Hour,
			TriggerVerifyAfterRemediation: true,
		},
	})
	store.UpdateNode(node)

	notif := &enhancementRecordingNotifier{}
	curTime := now
	rec := &NodeRemediationReconciler{
		Client:   cli,
		Policies: store,
		Notifier: notif,
		Now:      func() time.Time { return curTime },
	}

	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testNodeRem1}); err != nil {
		t.Fatalf("reconcile step 0: %v", err)
	}
	var got corev1.Node
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testNodeRem1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[RemediationActionAnnotation] != string(nhv1alpha1.RemediationActionGPUReset) ||
		got.Annotations[RemediationStateAnnotation] != RemediationStateRequested {
		t.Fatalf("expected GPUReset Requested, got action=%q state=%q",
			got.Annotations[RemediationActionAnnotation], got.Annotations[RemediationStateAnnotation])
	}

	got.Annotations[RemediationStateAnnotation] = RemediationStateSucceeded
	if err := cli.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	curTime = now.Add(1 * time.Minute)
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testNodeRem1}); err != nil {
		t.Fatalf("reconcile after GPUReset succeeded: %v", err)
	}
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testNodeRem1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[RemediationStateAnnotation] != RemediationStateVerifying {
		t.Fatalf("expected state Verifying, got %q", got.Annotations[RemediationStateAnnotation])
	}
	verifyName := got.Annotations[RemediationVerifyReportAnnotation]
	if verifyName == "" {
		t.Fatal("expected remediation-verify-report annotation set")
	}

	var verRep nhv1alpha1.NodeReport
	if err := cli.Get(context.Background(), types.NamespacedName{Name: verifyName}, &verRep); err != nil {
		t.Fatalf("get verify report %q: %v", verifyName, err)
	}
	if verRep.Spec.Action != nhv1alpha1.ActionVerify || verRep.Spec.Source != RemediationReportSource {
		t.Fatalf("unexpected verify report spec: %+v", verRep.Spec)
	}
	verRep.Status.Phase = nhv1alpha1.ReportPhaseConfirmedUnhealthy
	if err := cli.Status().Update(context.Background(), &verRep); err != nil {
		t.Fatal(err)
	}
	curTime = now.Add(3 * time.Minute)
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testNodeRem1}); err != nil {
		t.Fatalf("reconcile after verify failed: %v", err)
	}
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testNodeRem1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[RemediationActionAnnotation] != string(nhv1alpha1.RemediationActionNodeReboot) ||
		got.Annotations[RemediationStepAnnotation] != "1" {
		t.Fatalf("expected escalation to step 1 NodeReboot, got action=%q step=%q",
			got.Annotations[RemediationActionAnnotation], got.Annotations[RemediationStepAnnotation])
	}

	got.Annotations[RemediationStateAnnotation] = RemediationStateFailed
	if err := cli.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	curTime = now.Add(5 * time.Minute)
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testNodeRem1}); err != nil {
		t.Fatalf("reconcile after NodeReboot failed: %v", err)
	}
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testNodeRem1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[RemediationStateAnnotation] != RemediationStateExhausted ||
		got.Annotations[RepairRequiredAnnotation] != annotationValueTrue {
		t.Fatalf("expected Exhausted + repair-required=true, got state=%q repair=%q",
			got.Annotations[RemediationStateAnnotation], got.Annotations[RepairRequiredAnnotation])
	}
	if notif.countEvent(notify.EventNodeRepairRequired) != 1 {
		t.Fatalf("expected 1 NodeRepairRequired webhook, got %d", notif.countEvent(notify.EventNodeRepairRequired))
	}
}

func TestGoldenPeerDiagnosticBorrowsStandbyAndCleansUp(t *testing.T) {
	s := newEnhancementTestScheme(t)
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	gpuLabel := DefaultFailoverMatchNodeLabels()[0]
	topoLabel := DefaultFailoverTopologyLabels()[0]

	target := &corev1.Node{
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	target.Name = "gpu-bad-1"
	target.Labels = map[string]string{gpuLabel: testModelH100, topoLabel: "az-1"}

	spare := &corev1.Node{
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: DefaultStandbyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	spare.Name = testStandbyGP
	spare.Labels = map[string]string{gpuLabel: testModelH100, topoLabel: "az-1"}

	report := &nhv1alpha1.NodeReport{
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "gpu-bad-1",
			Severity: nhv1alpha1.SeveritySuspected,
			Action:   nhv1alpha1.ActionReport,
			Source:   StragglerDetectorReportSource,
			Reason:   "NCCLTimeout",
		},
	}
	report.Name = testReportGP1
	report.CreationTimestamp = metav1.NewTime(now)

	cli := fake.NewClientBuilder().WithScheme(s).
		WithRuntimeObjects(target, spare, report).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).Build()

	foIdx := NewFailoverNodeIndex("", "", "", "", []string{gpuLabel}, []string{topoLabel})
	foIdx.UpdateNode(spare)

	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget:           QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		MinDistinctTasks: 1,
		TrustedSources:   []string{StragglerDetectorReportSource},
		DefaultProfile: DiagnosticProfileConfig{
			Name:             "rdma-gp",
			Image:            "ghcr.io/scclabs/nodehealth-diag:v1",
			Command:          []string{"/opt/diag/bin/check_rdma_perftest.sh"},
			Args:             []string{"--mode", "responder"},
			PeerMode:         DiagnosticPeerModeGoldenPeer,
			PeerFallbackMode: PeerFallbackModeLocal,
			PeerPort:         18515,
			TimeoutSeconds:   300,
		},
	})
	store.UpdateNode(target)
	store.UpdateNode(spare)

	rec := &NodeReportReconciler{
		Client:              cli,
		Scheme:              s,
		Policies:            store,
		DiagnosticNamespace: defaultDiagNamespace,
		GoldenPeerPool:      foIdx,
		Now:                 func() time.Time { return now },
	}

	res, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testReportGP1})
	if err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	if res.RequeueAfter != goldenPeerWaitRequeue {
		t.Fatalf("expected RequeueAfter=%s waiting for golden peer, got %s", goldenPeerWaitRequeue, res.RequeueAfter)
	}
	peerJobName := GoldenPeerJobName(testReportGP1)
	var peerJob batchv1.Job
	if err := cli.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: peerJobName}, &peerJob); err != nil {
		t.Fatalf("expected golden peer responder Job created: %v", err)
	}
	if peerJob.Annotations[GoldenPeerNodeAnnotation] != testStandbyGP {
		t.Fatalf("expected peer job pinned to %s, got %q", testStandbyGP, peerJob.Annotations[GoldenPeerNodeAnnotation])
	}
	if cands := foIdx.SelectStandbyNames(target, true, false, nil); len(cands) != 0 {
		t.Fatalf("expected leased golden peer excluded from failover selection, got %v", cands)
	}

	peerPod := &corev1.Pod{
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.244.1.55"},
	}
	peerPod.Name = peerJobName + "-abc"
	peerPod.Namespace = defaultDiagNamespace
	peerPod.Labels = map[string]string{ManagedByLabel: ManagedByValue, podJobNameLabel: peerJobName}
	if err := cli.Create(context.Background(), peerPod); err != nil {
		t.Fatal(err)
	}

	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testReportGP1}); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	var targetJob batchv1.Job
	if err := cli.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: DiagnosticJobName(testReportGP1)}, &targetJob); err != nil {
		t.Fatalf("expected target diagnostic Job created: %v", err)
	}
	envMap := map[string]string{}
	for _, ev := range targetJob.Spec.Template.Spec.Containers[0].Env {
		envMap[ev.Name] = ev.Value
	}
	if envMap["RDMA_TEST_MODE"] != "responder" || envMap["RDMA_RESPONDER_HOST"] != "10.244.1.55" ||
		envMap["DIAG_GOLDEN_PEER_NODE"] != testStandbyGP {
		t.Fatalf("expected Golden Peer env vars injected into target Job, got %+v", envMap)
	}

	targetJob.Status.Succeeded = 1
	targetJob.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	if err := cli.Status().Update(context.Background(), &targetJob); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testReportGP1}); err != nil {
		t.Fatalf("reconcile 3: %v", err)
	}
	if err := cli.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: peerJobName}, &peerJob); err == nil {
		t.Fatal("expected golden peer responder Job deleted after target diagnostic finished")
	}
	if cands := foIdx.SelectStandbyNames(target, true, false, nil); len(cands) != 1 || cands[0] != testStandbyGP {
		t.Fatalf("expected %s released back to standby index, got %v", testStandbyGP, cands)
	}
}

func TestFailoverMinWorkloadPriorityGatesLowPriorityWorkloads(t *testing.T) {
	s := newEnhancementTestScheme(t)
	now := time.Date(2026, 12, 23, 10, 30, 0, 0, time.UTC)
	gpuLabel := DefaultFailoverMatchNodeLabels()[0]

	badLow := &corev1.Node{
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: DefaultUnhealthyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	badLow.Name = testBadLowNode
	badLow.Labels = map[string]string{gpuLabel: testModelH100}
	badLow.Annotations = map[string]string{QuarantinedAtAnnotation: now.Format(time.RFC3339)}

	badHigh := badLow.DeepCopy()
	badHigh.Name = testBadHighNode

	spare := &corev1.Node{
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: DefaultStandbyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	spare.Name = testSpareNode1
	spare.Labels = map[string]string{gpuLabel: testModelH100}

	lowPrio := int32(10)
	highPrio := int32(1000)
	lowPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeName: testBadLowNode,
			Priority: &lowPrio,
			Containers: []corev1.Container{{
				Name:      "c",
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	lowPod.Name = "exp-0"
	lowPod.Namespace = "dev"
	lowPod.UID = "uid-low"
	lowPod.Labels = map[string]string{"training.scclabs.dev/task": "exp-job"}

	highPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeName: testBadHighNode,
			Priority: &highPrio,
			Containers: []corev1.Container{{
				Name:      "c",
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	highPod.Name = "prod-0"
	highPod.Namespace = "ml"
	highPod.UID = "uid-high"
	highPod.Labels = map[string]string{"training.scclabs.dev/task": "pretrain-llm"}

	cli := fake.NewClientBuilder().WithScheme(s).WithRuntimeObjects(badLow, badHigh, spare, lowPod, highPod).Build()
	vt := NewNodeVictimTracker(nil, nil, 10*time.Minute)
	vt.ObservePod(lowPod)
	vt.ObservePod(highPod)

	idx := NewFailoverNodeIndex("", "", "", "", []string{gpuLabel}, nil)
	idx.UpdateNode(spare)

	minPrio := int32(500)
	rec := &StandbyFailoverReconciler{
		Client:              cli,
		VictimTracker:       vt,
		NodeIndex:           idx,
		MatchNodeLabels:     []string{gpuLabel},
		MinWorkloadPriority: &minPrio,
		Now:                 func() time.Time { return now },
	}

	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testBadLowNode}); err != nil {
		t.Fatalf("reconcile badLow: %v", err)
	}
	var gotSpare corev1.Node
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testSpareNode1}, &gotSpare); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&gotSpare, DefaultStandbyTaintKey) || HasTaint(&gotSpare, DefaultReservedTaintKey) {
		t.Fatal("expected standby node untouched for below-priority workload")
	}

	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testBadHighNode}); err != nil {
		t.Fatalf("reconcile badHigh: %v", err)
	}
	if err := cli.Get(context.Background(), types.NamespacedName{Name: testSpareNode1}, &gotSpare); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&gotSpare, DefaultReservedTaintKey) {
		t.Fatal("expected standby node reserved for high-priority workload")
	}
}
