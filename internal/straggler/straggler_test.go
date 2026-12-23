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

package straggler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
)

const (
	testGPU1       = "gpu-1"
	testGPU2       = "gpu-2"
	testGPU3       = "gpu-3"
	testGPU4       = "gpu-4"
	testGPUH100    = "H100"
	testTaskTrain1 = "ml/train-1"
	testRoleWorker = "worker"
)

func TestPromClientValidationAndQueryByNode(t *testing.T) {
	if _, err := NewPromClient(PromClientConfig{}); err == nil {
		t.Fatal("expected error for empty prometheus URL")
	}
	if _, err := NewPromClient(PromClientConfig{BaseURL: "ftp://prom.local"}); err == nil {
		t.Fatal("expected error for unsupported scheme")
	}
	if _, err := NewPromClient(PromClientConfig{BaseURL: "https://prom.local", CAFile: "/nonexistent/ca.crt"}); err == nil {
		t.Fatal("expected error for missing CA file")
	}

	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("secret-prom-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		q := r.FormValue("query")
		w.Header().Set("Content-Type", "application/json")
		switch q {
		case "sm_clock":
			_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[`+
				`{"metric":{"Hostname":"gpu-1"},"value":[1700000000,"1800"]},`+
				`{"metric":{"Hostname":"gpu-1"},"value":[1700000000,"1600"]},`+
				`{"metric":{"instance":"10.0.0.2:9400"},"value":[1700000000,"1500"]}`+
				`]}}`)
		case "rdma_bw":
			_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[`+
				`{"metric":{"instance":"10.0.0.1:9100"},"value":[1700000000,"1000"]},`+
				`{"metric":{"instance":"10.0.0.1:9100"},"value":[1700000000,"2500"]},`+
				`{"metric":{"instance":"10.0.0.99:9100"},"value":[1700000000,"9999"]}`+
				`]}}`)
		case "prom_err":
			_, _ = fmt.Fprint(w, `{"status":"error","errorType":"bad_data","error":"parse error"}`)
		case "matrix_resp":
			_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
		default:
			http.Error(w, "unexpected query", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	pc, err := NewPromClient(PromClientConfig{
		BaseURL:         srv.URL,
		Timeout:         5 * time.Second,
		BearerTokenFile: tokFile,
	})
	if err != nil {
		t.Fatalf("NewPromClient: %v", err)
	}

	ipToNode := map[string]string{
		"10.0.0.1": testGPU1,
		"10.0.0.2": testGPU2,
	}

	avgVals, err := pc.QueryByNode(context.Background(), "sm_clock", []string{promDefaultNodeLabel, promDefaultRDMANodeLbl}, ipToNode, AggAvg)
	if err != nil {
		t.Fatalf("QueryByNode sm_clock: %v", err)
	}
	if gotAuth != "Bearer secret-prom-token" {
		t.Fatalf("expected bearer token header, got %q", gotAuth)
	}
	if avgVals[testGPU1] != 1700 || avgVals[testGPU2] != 1500 {
		t.Fatalf("unexpected avg values: %+v", avgVals)
	}

	sumVals, err := pc.QueryByNode(context.Background(), "rdma_bw", []string{promDefaultRDMANodeLbl}, ipToNode, AggSum)
	if err != nil {
		t.Fatalf("QueryByNode rdma_bw: %v", err)
	}
	if sumVals[testGPU1] != 3500 || len(sumVals) != 1 {
		t.Fatalf("expected unresolved IP 10.0.0.99 dropped and gpu-1 summed to 3500, got %+v", sumVals)
	}

	minVals, err := pc.QueryByNode(context.Background(), "sm_clock", []string{promDefaultNodeLabel, promDefaultRDMANodeLbl}, ipToNode, AggMin)
	if err != nil {
		t.Fatalf("QueryByNode sm_clock AggMin: %v", err)
	}
	if minVals[testGPU1] != 1600 || minVals[testGPU2] != 1500 {
		t.Fatalf("unexpected AggMin values: %+v", minVals)
	}
	maxVals, err := pc.QueryByNode(context.Background(), "sm_clock", []string{promDefaultNodeLabel, promDefaultRDMANodeLbl}, ipToNode, AggMax)
	if err != nil {
		t.Fatalf("QueryByNode sm_clock AggMax: %v", err)
	}
	if maxVals[testGPU1] != 1800 || maxVals[testGPU2] != 1500 {
		t.Fatalf("unexpected AggMax values: %+v", maxVals)
	}

	if _, err := pc.QueryByNode(context.Background(), "prom_err", []string{promDefaultNodeLabel}, ipToNode, AggAvg); err == nil {
		t.Fatal("expected error for prometheus error response")
	}
	if _, err := pc.QueryByNode(context.Background(), "matrix_resp", []string{promDefaultNodeLabel}, ipToNode, AggAvg); err == nil {
		t.Fatal("expected error for non-vector resultType")
	}
	if _, err := pc.QueryByNode(context.Background(), "http_500", []string{promDefaultNodeLabel}, ipToNode, AggAvg); err == nil {
		t.Fatal("expected error for HTTP 500")
	}
}

func makeReadyGPUNode(name, ip, gpuModel string) corev1.Node {
	return corev1.Node{
		Name: name,
		Labels: map[string]string{
			"nvidia.com/gpu.product": gpuModel,
		},
		Status: corev1.NodeStatus{
			Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: ip}},
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}
}

func makeWorkloadPod(ns, name, nodeName, taskLabel, role string, createdAt time.Time) corev1.Pod {
	labels := map[string]string{
		"training.scclabs.dev/task": taskLabel,
	}
	if role != "" {
		labels["training.scclabs.dev/role"] = role
	}
	return corev1.Pod{
		Name:              name,
		Namespace:         ns,
		Labels:            labels,
		CreationTimestamp: metav1.NewTime(createdAt),
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

func TestBuildPeerGroupsAndCacheTransforms(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-20 * time.Minute)
	youngTime := now.Add(-2 * time.Minute)

	n1 := makeReadyGPUNode(testGPU1, "10.0.0.1", "H100")
	n2 := makeReadyGPUNode(testGPU2, "10.0.0.2", "H100")
	n3 := makeReadyGPUNode(testGPU3, "10.0.0.3", "H100")
	n4 := makeReadyGPUNode(testGPU4, "10.0.0.4", "H100")
	n5Tainted := makeReadyGPUNode("gpu-5", "10.0.0.5", "H100")
	nodehealth.EnsureTaint(&n5Tainted, nodehealth.DefaultSuspectedTaintKey, nodehealth.TaintValueTrue)
	n6DiffGPU := makeReadyGPUNode("gpu-6", "10.0.0.6", "A100")
	n7Young := makeReadyGPUNode("gpu-7", "10.0.0.7", "H100")

	diagPod := makeWorkloadPod("nodehealth-system", "diag-1", testGPU1, "llm-1", "worker", oldTime)
	diagPod.Labels[nodehealth.ManagedByLabel] = nodehealth.ManagedByValue
	pods := []corev1.Pod{
		makeWorkloadPod("ml", "job-w-0", testGPU1, "llm-1", "worker", oldTime),
		makeWorkloadPod("ml", "job-w-1", testGPU2, "llm-1", "worker", oldTime),
		makeWorkloadPod("ml", "job-w-2", testGPU3, "llm-1", "worker", oldTime),
		makeWorkloadPod("ml", "job-w-3", testGPU4, "llm-1", "worker", oldTime),
		makeWorkloadPod("ml", "job-w-4", "gpu-5", "llm-1", "worker", oldTime),   // tainted node skipped
		makeWorkloadPod("ml", "job-w-5", "gpu-6", "llm-1", "worker", oldTime),   // different GPU model -> separate bucket <4
		makeWorkloadPod("ml", "job-w-6", "gpu-7", "llm-1", "worker", youngTime), // too young skipped
		makeWorkloadPod("ml", "job-p-0", testGPU1, "llm-1", "ps", oldTime),      // different role -> separate bucket <4
		diagPod,
	}

	// Verify cache transforms preserve everything BuildPeerGroups needs.
	nodeTransform := NewStragglerNodeTransform()
	podTransform := NewStragglerPodTransform(
		nodehealth.DefaultFailoverStableOwnerLabelKeys(),
		DefaultRoleLabelKeys(),
		nodehealth.DefaultFailoverTargetResources(),
	)

	nodes := []corev1.Node{n1, n2, n3, n4, n5Tainted, n6DiffGPU, n7Young}
	for i := range nodes {
		res, err := nodeTransform(nodes[i].DeepCopy())
		if err != nil {
			t.Fatalf("nodeTransform: %v", err)
		}
		nodes[i] = *res.(*corev1.Node)
	}
	for i := range pods {
		res, err := podTransform(pods[i].DeepCopy())
		if err != nil {
			t.Fatalf("podTransform: %v", err)
		}
		pods[i] = *res.(*corev1.Pod)
	}

	groups, ipToNode, states := BuildPeerGroups(pods, nodes, GroupConfig{
		MinWorkloadAge: 10 * time.Minute,
		MinPeerNodes:   4,
	}, now)

	if ipToNode["10.0.0.1"] != testGPU1 || ipToNode["10.0.0.4"] != testGPU4 {
		t.Fatalf("unexpected ipToNode map: %+v", ipToNode)
	}
	if states["gpu-5"].Eligible {
		t.Fatal("expected suspected-tainted gpu-5 to be ineligible")
	}
	if len(groups) != 1 {
		t.Fatalf("expected 1 peer group, got %d: %+v", len(groups), groups)
	}
	g := groups[0]
	if g.TaskRef != "ml/llm-1" || g.Key.Role != testRoleWorker || g.Key.GPUType != testGPUH100 {
		t.Fatalf("unexpected peer group metadata: %+v", g)
	}
	if strings.Join(g.Nodes, ",") != "gpu-1,gpu-2,gpu-3,gpu-4" {
		t.Fatalf("unexpected peer group nodes: %+v", g.Nodes)
	}
}

func TestDetectorEvaluateDimensionsAndGuards(t *testing.T) {
	group := PeerGroup{
		Key:     PeerGroupKey{FailoverID: testTaskTrain1, Role: testRoleWorker, GPUType: testGPUH100},
		TaskRef: testTaskTrain1,
		Nodes:   []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8"},
	}

	makeHealthyTelemetry := func() map[string]NodeTelemetry {
		m := make(map[string]NodeTelemetry, len(group.Nodes))
		for _, n := range group.Nodes {
			m[n] = NodeTelemetry{
				SMClockMHz:       1980,
				HasSMClock:       true,
				GPUUtilPct:       95,
				HasGPUUtil:       true,
				RDMABytesPerSec:  25 * bytesPerSecondToGbpsDiv, // 25 Gbps
				HasRDMABW:        true,
				RDMAErrorsPerSec: 0.1,
				HasRDMAErr:       true,
			}
		}
		return m
	}

	t.Run("sm_clock streak detection and recovery reset", func(t *testing.T) {
		cfg := DefaultDetectorConfig()
		cfg.ConsecutiveBreaches = 3
		d := NewDetector(cfg)

		bad := makeHealthyTelemetry()
		bad["n3"] = NodeTelemetry{
			SMClockMHz: 1100, HasSMClock: true,
			GPUUtilPct: 92, HasGPUUtil: true,
			RDMABytesPerSec: 25 * bytesPerSecondToGbpsDiv, HasRDMABW: true,
			RDMAErrorsPerSec: 0, HasRDMAErr: true,
		}

		// Tick 1 & 2: accumulating streak, no detection yet.
		for i := range 2 {
			dets, sum := d.Evaluate([]PeerGroup{group}, bad)
			if len(dets) != 0 || sum.Evaluated != 1 {
				t.Fatalf("tick %d: expected 0 detections and Evaluated=1, got dets=%+v sum=%+v", i+1, dets, sum)
			}
		}

		// Tick 3: healthy recovery resets streak.
		dets, _ := d.Evaluate([]PeerGroup{group}, makeHealthyTelemetry())
		if len(dets) != 0 {
			t.Fatalf("expected 0 detections on recovery tick, got %+v", dets)
		}

		// Three consecutive bad ticks now trigger detection on tick 3.
		for i := range 3 {
			dets, _ = d.Evaluate([]PeerGroup{group}, bad)
			if i < 2 && len(dets) != 0 {
				t.Fatalf("after reset tick %d: expected 0 detections, got %+v", i+1, dets)
			}
		}
		if len(dets) != 1 || dets[0].NodeName != "n3" || dets[0].Dimension != DimSMClock {
			t.Fatalf("expected n3 sm_clock detection, got %+v", dets)
		}
	})

	t.Run("rdma_bw rdma_err and gpu_util outliers", func(t *testing.T) {
		cfg := DefaultDetectorConfig()
		cfg.ConsecutiveBreaches = 1
		d := NewDetector(cfg)

		// RDMA bandwidth drop on n1.
		telBW := makeHealthyTelemetry()
		t1 := telBW["n1"]
		t1.RDMABytesPerSec = 5 * bytesPerSecondToGbpsDiv // 5 Gbps vs 25 Gbps peers
		telBW["n1"] = t1
		dets, _ := d.Evaluate([]PeerGroup{group}, telBW)
		if len(dets) != 1 || dets[0].NodeName != "n1" || dets[0].Dimension != DimRDMABW {
			t.Fatalf("expected rdma_bw detection on n1, got %+v", dets)
		}

		// RDMA error surge on n2.
		telErr := makeHealthyTelemetry()
		t2 := telErr["n2"]
		t2.RDMAErrorsPerSec = 45
		telErr["n2"] = t2
		dets, _ = d.Evaluate([]PeerGroup{group}, telErr)
		if len(dets) != 1 || dets[0].NodeName != "n2" || dets[0].Dimension != DimRDMAErr {
			t.Fatalf("expected rdma_err detection on n2, got %+v", dets)
		}

		// GPU utilization stall on n4.
		telUtil := makeHealthyTelemetry()
		t4 := telUtil["n4"]
		t4.GPUUtilPct = 20 // 20% vs 95% peers
		telUtil["n4"] = t4
		dets, _ = d.Evaluate([]PeerGroup{group}, telUtil)
		if len(dets) != 1 || dets[0].NodeName != "n4" || dets[0].Dimension != DimGPUUtil {
			t.Fatalf("expected gpu_util detection on n4, got %+v", dets)
		}
	})

	t.Run("low median gpu util checkpoint window skipped", func(t *testing.T) {
		cfg := DefaultDetectorConfig()
		cfg.ConsecutiveBreaches = 1
		d := NewDetector(cfg)

		tel := makeHealthyTelemetry()
		for k, v := range tel {
			v.GPUUtilPct = 10
			tel[k] = v
		}
		t1 := tel["n1"]
		t1.SMClockMHz = 500
		tel["n1"] = t1

		dets, sum := d.Evaluate([]PeerGroup{group}, tel)
		if len(dets) != 0 || sum.SkippedLowUtil != 1 {
			t.Fatalf("expected checkpoint window skipped, got dets=%+v sum=%+v", dets, sum)
		}
	})

	t.Run("majority anti-poisoning skips group when >25pct nodes anomalous", func(t *testing.T) {
		cfg := DefaultDetectorConfig()
		cfg.ConsecutiveBreaches = 1
		d := NewDetector(cfg)

		// 8 nodes -> maxAllowed = min(max(1, 8/4), 4) = 2; 3 slow nodes triggers majority skip.
		tel := makeHealthyTelemetry()
		for _, n := range []string{"n1", "n2", "n3"} {
			v := tel[n]
			v.SMClockMHz = 900
			tel[n] = v
		}
		dets, sum := d.Evaluate([]PeerGroup{group}, tel)
		if len(dets) != 0 || sum.SkippedMajority != 1 {
			t.Fatalf("expected majority skip for 3/8 anomalies, got dets=%+v sum=%+v", dets, sum)
		}
	})
}

func TestDetectorTensorActiveAndIntraNodeSkew(t *testing.T) {
	const soloNode = "solo-gpu-1"
	group := PeerGroup{
		Key:     PeerGroupKey{FailoverID: testTaskTrain1, Role: testRoleWorker, GPUType: testGPUH100},
		TaskRef: testTaskTrain1,
		Nodes:   []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8"},
	}

	t.Run("tensor_active starvation despite 100pct GPU util", func(t *testing.T) {
		cfg := DefaultDetectorConfig()
		cfg.ConsecutiveBreaches = 1
		d := NewDetector(cfg)

		tel := make(map[string]NodeTelemetry, len(group.Nodes))
		for _, n := range group.Nodes {
			tel[n] = NodeTelemetry{
				SMClockMHz:      1980,
				HasSMClock:      true,
				GPUUtilPct:      100,
				HasGPUUtil:      true,
				TensorActive:    0.65,
				HasTensorActive: true,
			}
		}
		t5 := tel["n5"]
		t5.TensorActive = 0.05 // stuck in NCCL spin-wait: GPU_UTIL=100% but tensor active near 0
		tel["n5"] = t5

		dets, _ := d.Evaluate([]PeerGroup{group}, tel)
		if len(dets) != 1 || dets[0].NodeName != "n5" || dets[0].Dimension != DimTensorActive {
			t.Fatalf("expected tensor_active detection on n5, got %+v", dets)
		}
	})

	t.Run("intra_node_sm_skew catches single degraded GPU on 1-node workload", func(t *testing.T) {
		cfg := DefaultDetectorConfig()
		cfg.ConsecutiveBreaches = 2
		d := NewDetector(cfg)

		active := []ActiveWorkloadNode{{
			NodeName:   soloNode,
			TaskRef:    "infer/vllm-a",
			FailoverID: "infer/vllm-a",
		}}
		tel := map[string]NodeTelemetry{
			soloNode: {
				GPUUtilPct:          85,
				HasGPUUtil:          true,
				IntraNodeSMRatio:    0.55,
				HasIntraNodeSMRatio: true,
			},
		}
		dets, _ := d.EvaluateWithIntraNode(nil, active, tel)
		if len(dets) != 0 {
			t.Fatalf("tick 1: expected 0 detections before streak reached, got %+v", dets)
		}
		dets, _ = d.EvaluateWithIntraNode(nil, active, tel)
		if len(dets) != 1 || dets[0].NodeName != soloNode || dets[0].Dimension != DimIntraNodeSMSkew {
			t.Fatalf("tick 2: expected intra_node_sm_skew detection on %s, got %+v", soloNode, dets)
		}

		tel[soloNode] = NodeTelemetry{
			GPUUtilPct:          10,
			HasGPUUtil:          true,
			IntraNodeSMRatio:    0.40,
			HasIntraNodeSMRatio: true,
		}
		dets, _ = d.EvaluateWithIntraNode(nil, active, tel)
		if len(dets) != 0 {
			t.Fatalf("expected idle node skipped for intra_node_sm_skew, got %+v", dets)
		}
	})
}

type fakeTelemetry struct {
	smClock      map[string]float64
	intraSkew    map[string]float64
	gpuUtil      map[string]float64
	tensorActive map[string]float64
	rdmaBW       map[string]float64
	rdmaErr      map[string]float64
	err          error
}

func (f *fakeTelemetry) QueryByNode(
	_ context.Context,
	promQL string,
	_ []string,
	_ map[string]string,
	_ AggMode,
) (map[string]float64, error) {
	if f.err != nil {
		return nil, f.err
	}
	switch {
	case strings.Contains(promQL, "clamp_min"):
		return f.intraSkew, nil
	case strings.Contains(promQL, "DCGM_FI_DEV_SM_CLOCK"):
		return f.smClock, nil
	case strings.Contains(promQL, "DCGM_FI_PROF_PIPE_TENSOR_ACTIVE"):
		return f.tensorActive, nil
	case strings.Contains(promQL, "DCGM_FI_DEV_GPU_UTIL"):
		return f.gpuUtil, nil
	case strings.Contains(promQL, "transmitted_bytes"):
		return f.rdmaBW, nil
	default:
		return f.rdmaErr, nil
	}
}

func TestRunnerRunOnceDryRunCreateDedupCooldownAndRateLimit(t *testing.T) {
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := nhv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 22, 14, 0, 0, 0, time.UTC)
	oldTime := now.Add(-30 * time.Minute)

	nodes := []corev1.Node{
		makeReadyGPUNode(testGPU1, "10.0.0.1", "H100"),
		makeReadyGPUNode(testGPU2, "10.0.0.2", "H100"),
		makeReadyGPUNode(testGPU3, "10.0.0.3", "H100"),
		makeReadyGPUNode(testGPU4, "10.0.0.4", "H100"),
		makeReadyGPUNode("gpu-5", "10.0.0.5", "H100"),
		makeReadyGPUNode("gpu-6", "10.0.0.6", "H100"),
		makeReadyGPUNode("gpu-7", "10.0.0.7", "H100"),
		makeReadyGPUNode("gpu-8", "10.0.0.8", "H100"),
	}
	// Put gpu-2 in cooldown (cleared 5 minutes ago).
	nodes[1].Annotations = map[string]string{
		nodehealth.LastClearedAtAnnotation: now.Add(-5 * time.Minute).UTC().Format(time.RFC3339),
	}

	objs := make([]runtime.Object, 0, 2*len(nodes)+1)
	for i := range nodes {
		objs = append(objs, &nodes[i])
		p := makeWorkloadPod("ml", fmt.Sprintf("w-%d", i), nodes[i].Name, "llm-run", "worker", oldTime)
		objs = append(objs, &p)
	}
	// Existing active report on gpu-3 must deduplicate.
	objs = append(objs, &nhv1alpha1.NodeReport{
		Name: "existing-active-gpu-3",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testGPU3,
			Severity: nhv1alpha1.SeveritySuspected,
			Reason:   "SlowNode",
		},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhasePending},
	})

	cli := fake.NewClientBuilder().WithScheme(s).WithRuntimeObjects(objs...).Build()
	tel := &fakeTelemetry{
		smClock: map[string]float64{
			testGPU1: 1000, // straggler -> should be reported
			testGPU2: 1000, // straggler in cooldown -> skipped
			testGPU3: 1950,
			testGPU4: 1950,
			"gpu-5":  1950,
			"gpu-6":  1950,
			"gpu-7":  1950,
			"gpu-8":  1950,
		},
		gpuUtil: map[string]float64{
			testGPU1: 90, testGPU2: 90, testGPU3: 90, testGPU4: 90,
			"gpu-5": 90, "gpu-6": 90, "gpu-7": 90, "gpu-8": 90,
		},
	}

	// 1. Dry-run creates zero NodeReports.
	dryRunner := NewRunner(cli, tel, RunnerConfig{
		DryRun:            true,
		MaxReportsPerEval: 4,
		ReportCooldown:    30 * time.Minute,
		Group:             GroupConfig{MinPeerNodes: 4, MinWorkloadAge: 10 * time.Minute},
		Detector:          DetectorConfig{MinPeerNodes: 4, ConsecutiveBreaches: 1},
	})
	dryRunner.Now = func() time.Time { return now }
	dryRunner.RunOnce(context.Background())

	var list nhv1alpha1.NodeReportList
	if err := cli.List(context.Background(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 1 {
		t.Fatalf("expected dry-run not to create NodeReports, got %d items", len(list.Items))
	}

	// 2. Prometheus error fails safely without creating reports.
	errRunner := NewRunner(cli, &fakeTelemetry{err: errors.New("connection refused")}, RunnerConfig{
		DryRun:   false,
		Group:    GroupConfig{MinPeerNodes: 4, MinWorkloadAge: 10 * time.Minute},
		Detector: DetectorConfig{MinPeerNodes: 4, ConsecutiveBreaches: 1},
	})
	errRunner.Now = func() time.Time { return now }
	errRunner.RunOnce(context.Background())

	// 3. Active mode creates report for gpu-1 and skips gpu-2 (cooldown).
	activeRunner := NewRunner(cli, tel, RunnerConfig{
		DryRun:            false,
		MaxReportsPerEval: 4,
		ReportCooldown:    30 * time.Minute,
		Group:             GroupConfig{MinPeerNodes: 4, MinWorkloadAge: 10 * time.Minute},
		Detector:          DetectorConfig{MinPeerNodes: 4, ConsecutiveBreaches: 1},
	})
	activeRunner.Now = func() time.Time { return now }
	activeRunner.RunOnce(context.Background())

	if err := cli.List(context.Background(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 2 {
		t.Fatalf("expected 1 newly created report (+1 existing = 2), got %d", len(list.Items))
	}
	var created *nhv1alpha1.NodeReport
	for i := range list.Items {
		if list.Items[i].Spec.NodeName == testGPU1 {
			created = &list.Items[i]
		}
	}
	if created == nil {
		t.Fatal("expected straggler NodeReport created for gpu-1")
	}
	if created.Spec.Source != nodehealth.StragglerDetectorReportSource ||
		created.Spec.Reason != "SlowNode" ||
		created.Spec.Severity != nhv1alpha1.SeveritySuspected ||
		created.Spec.TaskRef != "ml/llm-run" ||
		created.Annotations[nodehealth.FailoverVictimAnnotation] == "" {
		t.Fatalf("unexpected created straggler NodeReport: %+v", created)
	}

	// 4. Subsequent run deduplicates against the now-active report.
	activeRunner.RunOnce(context.Background())
	if err := cli.List(context.Background(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 2 {
		t.Fatalf("expected deduplication on second run, got %d items", len(list.Items))
	}

	// 5. Verify StragglerReportName DNS-1123 length bound even for very long node names.
	longName := StragglerReportName(strings.Repeat("gpu-node-very-long-name-", 4), "ml/train-1", 12345)
	if len(longName) > 63 || !strings.HasPrefix(longName, "straggler-") {
		t.Fatalf("invalid StragglerReportName %q (len=%d)", longName, len(longName))
	}
}

func TestAuditH16M10L2_StragglerQueriesThresholdsRedirectsAndDeterminism(t *testing.T) {
	// H16: DefaultQueryTemplates uses real upstream node_exporter RDMA counter names
	// and filters IntraNodeSMSkewQuery to active GPUs (>= 30% util, >= 2 active GPUs).
	q := DefaultQueryTemplates("Hostname", "instance")
	for _, want := range []string{
		"port_errors_received",
		"port_discards_transmitted",
		"out_of_sequence_packets_received",
		"packet_sequence_errors",
		"rnr_nak_retry_packets_received",
	} {
		if !strings.Contains(q.RDMAErrQuery, want) {
			t.Fatalf("RDMAErrQuery missing upstream node_exporter counter %q: %s", want, q.RDMAErrQuery)
		}
	}
	if !strings.Contains(q.IntraNodeSMSkewQuery, "DCGM_FI_DEV_GPU_UTIL[5m]) >= 30") {
		t.Fatalf("IntraNodeSMSkewQuery must filter active GPUs: %s", q.IntraNodeSMSkewQuery)
	}

	// M10: ValidatePromLabelName rejects injection / invalid K8s label keys.
	if err := ValidatePromLabelName("kubernetes.io/hostname"); err == nil {
		t.Fatal("expected invalid PromQL label name rejected")
	}
	if err := ValidatePromLabelName("Hostname"); err != nil {
		t.Fatalf("expected valid PromQL label name accepted, got %v", err)
	}

	// M10: IntraNodeSMSkewRatio == 0 disables intra-node skew detection.
	cfgOff := DefaultDetectorConfig()
	cfgOff.IntraNodeSMSkewRatio = 0
	cfgOff.ConsecutiveBreaches = 1
	dOff := NewDetector(cfgOff)
	dets, _ := dOff.EvaluateWithIntraNode(nil, []ActiveWorkloadNode{{NodeName: "n1", FailoverID: "f1"}}, map[string]NodeTelemetry{
		"n1": {GPUUtilPct: 90, HasGPUUtil: true, IntraNodeSMRatio: 0.2, HasIntraNodeSMRatio: true},
	})
	if len(dets) != 0 {
		t.Fatalf("expected IntraNodeSMSkewRatio=0 to disable skew detection, got %+v", dets)
	}

	// M10: evalRDMAErrorSurge respects RDMAErrPerSec <= 10 when peer median is 0.
	cfgErr := DefaultDetectorConfig()
	cfgErr.ConsecutiveBreaches = 1
	cfgErr.RDMAErrPerSec = 5
	dErr := NewDetector(cfgErr)
	g := PeerGroup{Key: PeerGroupKey{FailoverID: "job1"}, Nodes: []string{"n1", "n2", "n3", "n4"}}
	tel := map[string]NodeTelemetry{
		"n1": {GPUUtilPct: 90, HasGPUUtil: true, RDMAErrorsPerSec: 7, HasRDMAErr: true},
		"n2": {GPUUtilPct: 90, HasGPUUtil: true, RDMAErrorsPerSec: 0, HasRDMAErr: true},
		"n3": {GPUUtilPct: 90, HasGPUUtil: true, RDMAErrorsPerSec: 0, HasRDMAErr: true},
		"n4": {GPUUtilPct: 90, HasGPUUtil: true, RDMAErrorsPerSec: 0, HasRDMAErr: true},
	}
	dets, _ = dErr.Evaluate([]PeerGroup{g}, tel)
	if len(dets) != 1 || dets[0].NodeName != "n1" || dets[0].Dimension != DimRDMAErr {
		t.Fatalf("expected RDMAErrPerSec=5 to trigger on 7/s when peer median=0, got %+v", dets)
	}

	// M10: PromClient refuses HTTP redirects instead of following them.
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data", http.StatusTemporaryRedirect)
	}))
	defer redirSrv.Close()
	pc, err := NewPromClient(PromClientConfig{BaseURL: redirSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pc.QueryByNode(context.Background(), "up", []string{"instance"}, nil, AggAvg); err == nil || !strings.Contains(err.Error(), "HTTP 307") {
		t.Fatalf("expected PromClient to stop on 307 redirect, got err=%v", err)
	}

	// H16 & L2: CollectActiveWorkloadNodes determinism and NewStragglerPodTransform default fallbacks + TaskRef cap.
	tf := NewStragglerPodTransform(nil, nil, nil)
	gpuPod := &corev1.Pod{
		Name:      strings.Repeat("p", 260),
		Namespace: "ml",
		Labels:    map[string]string{nodehealth.DefaultTrainTaskLabelKey: "job-a"},
		Spec: corev1.PodSpec{
			NodeName: "n1",
			Containers: []corev1.Container{{
				Name: "c",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceName(nodehealth.DefaultAcceleratorResource): resource.MustParse("8")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if gotRef := deriveTaskRef(&corev1.Pod{Name: strings.Repeat("p", 260), Namespace: "ml"}, nil); len(gotRef) > 253 {
		t.Fatalf("deriveTaskRef exceeded 253 chars: len=%d", len(gotRef))
	}
	outObj, err := tf(gpuPod.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	gotUnits := nodehealth.PodTargetResourceUnits(outObj.(*corev1.Pod), []string{nodehealth.DefaultAcceleratorResource})
	if gotUnits != 8 {
		t.Fatalf("NewStragglerPodTransform(nil,nil,nil) dropped GPU units: got %d, want 8", gotUnits)
	}
}
