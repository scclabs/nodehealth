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
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/scclabs/nodehealth/internal/nodehealth"
)

const (
	defaultRoleValue = "_default"
	defaultGPUModel  = "unknown"
)

// DefaultRoleLabelKeys returns ordered Pod labels distinguishing heterogeneous
// workload roles so peer comparisons only compare like-for-like roles.
func DefaultRoleLabelKeys() []string {
	return []string{
		"training.scclabs.dev/role",
		"jobset.sigs.k8s.io/replicatedjob-name",
		"ray.io/node-type",
	}
}

// GroupConfig configures how active workload Pods are grouped into peer buckets.
type GroupConfig struct {
	TargetResources      []string
	StableOwnerLabelKeys []string
	RoleLabelKeys        []string
	GPUModelLabel        string
	UnhealthyTaintKey    string
	SuspectedTaintKey    string
	AllowControlPlane    bool
	MinWorkloadAge       time.Duration
	MinPeerNodes         int
}

// PeerGroupKey identifies one homogeneous multi-node peer group.
type PeerGroupKey struct {
	FailoverID string
	Role       string
	GPUType    string
}

// PeerGroup holds the sorted eligible Node names participating in one workload role.
type PeerGroup struct {
	Key     PeerGroupKey
	TaskRef string
	Nodes   []string
}

// NodeState captures the lightweight eligibility metadata needed per Node.
type NodeState struct {
	Name        string
	GPUType     string
	Eligible    bool
	LastCleared time.Time
	HasCleared  bool
}

// BuildPeerGroups builds homogeneous multi-node peer groups from cached Pods and Nodes,
// alongside an InternalIP -> NodeName lookup map for Prometheus instance label resolution.
func BuildPeerGroups(
	pods []corev1.Pod,
	nodes []corev1.Node,
	cfg GroupConfig,
	now time.Time,
) ([]PeerGroup, map[string]string, map[string]NodeState) {
	norm := normalizeGroupConfig(cfg)
	ipToNode, nodeStates := collectNodeStates(nodes, norm)

	type bucketAcc struct {
		taskRef string
		nodes   map[string]struct{}
	}
	buckets := make(map[PeerGroupKey]*bucketAcc)
	for i := range pods {
		p := &pods[i]
		ns, failoverID, ok := resolveEligiblePod(p, nodeStates, norm, now)
		if !ok {
			continue
		}
		key := PeerGroupKey{
			FailoverID: failoverID,
			Role:       derivePodRole(p, norm.roleKeys),
			GPUType:    ns.GPUType,
		}
		acc := buckets[key]
		if acc == nil {
			acc = &bucketAcc{
				taskRef: deriveTaskRef(p, norm.stableKeys),
				nodes:   make(map[string]struct{}, 8),
			}
			buckets[key] = acc
		}
		acc.nodes[p.Spec.NodeName] = struct{}{}
	}

	groups := make([]PeerGroup, 0, len(buckets))
	for key, acc := range buckets {
		if len(acc.nodes) < norm.minPeers {
			continue
		}
		nodeList := make([]string, 0, len(acc.nodes))
		for n := range acc.nodes {
			nodeList = append(nodeList, n)
		}
		slices.Sort(nodeList)
		groups = append(groups, PeerGroup{
			Key:     key,
			TaskRef: acc.taskRef,
			Nodes:   nodeList,
		})
	}
	sortPeerGroups(groups)
	return groups, ipToNode, nodeStates
}

// CollectActiveWorkloadNodes returns one deduplicated ActiveWorkloadNode entry
// per eligible GPU Node running a mature workload Pod (including 1-3 node
// inference/fine-tuning jobs) for intra-node GPU SM clock skew evaluation.
func CollectActiveWorkloadNodes(
	pods []corev1.Pod,
	nodeStates map[string]NodeState,
	cfg GroupConfig,
	now time.Time,
) []ActiveWorkloadNode {
	norm := normalizeGroupConfig(cfg)
	byNode := make(map[string]ActiveWorkloadNode)
	for i := range pods {
		p := &pods[i]
		ns, failoverID, ok := resolveEligiblePod(p, nodeStates, norm, now)
		if !ok {
			continue
		}
		cand := ActiveWorkloadNode{
			NodeName:   ns.Name,
			TaskRef:    deriveTaskRef(p, norm.stableKeys),
			FailoverID: failoverID,
		}
		if prev, exists := byNode[ns.Name]; exists {
			if prev.FailoverID < cand.FailoverID || (prev.FailoverID == cand.FailoverID && prev.TaskRef <= cand.TaskRef) {
				continue
			}
		}
		byNode[ns.Name] = cand
	}
	out := make([]ActiveWorkloadNode, 0, len(byNode))
	for _, entry := range byNode {
		out = append(out, entry)
	}
	slices.SortFunc(out, func(a, b ActiveWorkloadNode) int {
		return strings.Compare(a.NodeName, b.NodeName)
	})
	return out
}

type normalizedGroupConfig struct {
	unhealthyKey      string
	suspectedKey      string
	gpuLabel          string
	targetRes         []string
	stableKeys        []string
	roleKeys          []string
	allowControlPlane bool
	minWorkloadAge    time.Duration
	minPeers          int
}

func normalizeGroupConfig(cfg GroupConfig) normalizedGroupConfig {
	gpuLabel := strings.TrimSpace(cfg.GPUModelLabel)
	if gpuLabel == "" {
		gpuLabel = "nvidia.com/gpu.product"
	}
	targetRes := cfg.TargetResources
	if len(targetRes) == 0 {
		targetRes = nodehealth.DefaultFailoverTargetResources()
	}
	stableKeys := cfg.StableOwnerLabelKeys
	if len(stableKeys) == 0 {
		stableKeys = nodehealth.DefaultFailoverStableOwnerLabelKeys()
	}
	roleKeys := cfg.RoleLabelKeys
	if len(roleKeys) == 0 {
		roleKeys = DefaultRoleLabelKeys()
	}
	return normalizedGroupConfig{
		unhealthyKey:      nodehealth.ResolveTaintKey(cfg.UnhealthyTaintKey, nodehealth.DefaultUnhealthyTaintKey),
		suspectedKey:      nodehealth.ResolveTaintKey(cfg.SuspectedTaintKey, nodehealth.DefaultSuspectedTaintKey),
		gpuLabel:          gpuLabel,
		targetRes:         targetRes,
		stableKeys:        stableKeys,
		roleKeys:          roleKeys,
		allowControlPlane: cfg.AllowControlPlane,
		minWorkloadAge:    cfg.MinWorkloadAge,
		minPeers:          max(cfg.MinPeerNodes, 2),
	}
}

func collectNodeStates(nodes []corev1.Node, norm normalizedGroupConfig) (map[string]string, map[string]NodeState) {
	ipToNode := make(map[string]string, len(nodes))
	nodeStates := make(map[string]NodeState, len(nodes))
	for i := range nodes {
		n := &nodes[i]
		for _, addr := range n.Status.Addresses {
			if addr.Type == corev1.NodeInternalIP && addr.Address != "" {
				ipToNode[addr.Address] = n.Name
			}
		}
		gpuType := strings.TrimSpace(n.Labels[norm.gpuLabel])
		if gpuType == "" {
			gpuType = defaultGPUModel
		}
		lastCleared, hasCleared := nodehealth.LastClearedAt(n)
		eligible := isNodeReady(n) &&
			!n.Spec.Unschedulable &&
			!nodehealth.HasTaint(n, norm.unhealthyKey) &&
			!nodehealth.HasTaint(n, norm.suspectedKey) &&
			!nodehealth.IsExemptNode(n) &&
			(norm.allowControlPlane || !nodehealth.IsControlPlaneNode(n))
		nodeStates[n.Name] = NodeState{
			Name:        n.Name,
			GPUType:     gpuType,
			Eligible:    eligible,
			LastCleared: lastCleared,
			HasCleared:  hasCleared,
		}
	}
	return ipToNode, nodeStates
}

func resolveEligiblePod(
	p *corev1.Pod,
	nodeStates map[string]NodeState,
	norm normalizedGroupConfig,
	now time.Time,
) (NodeState, string, bool) {
	if p.Status.Phase != corev1.PodRunning || p.Spec.NodeName == "" {
		return NodeState{}, "", false
	}
	if p.Labels[nodehealth.ManagedByLabel] == nodehealth.ManagedByValue ||
		nodehealth.IsDaemonSetPod(p) ||
		nodehealth.IsStaticOrMirrorPod(p) {
		return NodeState{}, "", false
	}
	if norm.minWorkloadAge > 0 && !p.CreationTimestamp.IsZero() && now.Sub(p.CreationTimestamp.Time) < norm.minWorkloadAge {
		return NodeState{}, "", false
	}
	if nodehealth.PodTargetResourceUnits(p, norm.targetRes) <= 0 {
		return NodeState{}, "", false
	}
	ns, ok := nodeStates[p.Spec.NodeName]
	if !ok || !ns.Eligible {
		return NodeState{}, "", false
	}
	failoverID := nodehealth.DeriveFailoverID(p, norm.stableKeys)
	if failoverID == "" {
		return NodeState{}, "", false
	}
	return ns, failoverID, true
}

func sortPeerGroups(groups []PeerGroup) {
	slices.SortFunc(groups, func(a, b PeerGroup) int {
		if a.Key.FailoverID != b.Key.FailoverID {
			return strings.Compare(a.Key.FailoverID, b.Key.FailoverID)
		}
		if a.Key.Role != b.Key.Role {
			return strings.Compare(a.Key.Role, b.Key.Role)
		}
		return strings.Compare(a.Key.GPUType, b.Key.GPUType)
	})
}

func isNodeReady(n *corev1.Node) bool {
	if n == nil {
		return false
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func derivePodRole(p *corev1.Pod, roleKeys []string) string {
	for _, k := range roleKeys {
		if v := strings.TrimSpace(p.Labels[strings.TrimSpace(k)]); v != "" {
			return v
		}
	}
	return defaultRoleValue
}

const maxTaskRefLen = 253

func truncateTaskRef(s string) string {
	if len(s) <= maxTaskRefLen {
		return s
	}
	return s[:maxTaskRefLen]
}

func deriveTaskRef(p *corev1.Pod, stableKeys []string) string {
	ns := strings.TrimSpace(p.Namespace)
	for _, k := range stableKeys {
		if v := strings.TrimSpace(p.Labels[strings.TrimSpace(k)]); v != "" {
			if ns != "" {
				return truncateTaskRef(ns + "/" + v)
			}
			return truncateTaskRef(v)
		}
	}
	if ns != "" {
		return truncateTaskRef(ns + "/" + p.Name)
	}
	return truncateTaskRef(p.Name)
}

// NewStragglerNodeTransform strips heavy Node fields while preserving InternalIP
// addresses, Labels, Taints, Ready condition, and nodehealth annotations.
func NewStragglerNodeTransform() func(any) (any, error) {
	return func(obj any) (any, error) {
		node, ok := obj.(*corev1.Node)
		if !ok {
			return nodehealth.TransformStripHeavyMetadata(obj)
		}
		var internalIPs []corev1.NodeAddress
		for _, a := range node.Status.Addresses {
			if a.Type == corev1.NodeInternalIP {
				internalIPs = append(internalIPs, a)
			}
		}
		transformed, err := nodehealth.TransformNodeForCache(node)
		if err != nil {
			return nil, err
		}
		if n, ok := transformed.(*corev1.Node); ok {
			n.Status.Addresses = internalIPs
			return n, nil
		}
		return transformed, nil
	}
}

// NewStragglerPodTransform strips workload Pods down to the compact fields needed
// for peer-group construction (~350 B per Pod).
func NewStragglerPodTransform(stableKeys, roleKeys, targetResources []string) func(any) (any, error) {
	if len(stableKeys) == 0 {
		stableKeys = nodehealth.DefaultFailoverStableOwnerLabelKeys()
	}
	if len(roleKeys) == 0 {
		roleKeys = DefaultRoleLabelKeys()
	}
	if len(targetResources) == 0 {
		targetResources = nodehealth.DefaultFailoverTargetResources()
	}
	keptLabels := make(map[string]struct{}, len(stableKeys)+len(roleKeys)+2)
	keptLabels[nodehealth.FailoverEligibleLabel] = struct{}{}
	keptLabels[nodehealth.ManagedByLabel] = struct{}{}
	for _, k := range stableKeys {
		if t := strings.TrimSpace(k); t != "" {
			keptLabels[t] = struct{}{}
		}
	}
	for _, k := range roleKeys {
		if t := strings.TrimSpace(k); t != "" {
			keptLabels[t] = struct{}{}
		}
	}
	canonicalRes := corev1.ResourceName(nodehealth.DefaultAcceleratorResource)
	for _, r := range targetResources {
		if t := strings.TrimSpace(r); t != "" && t != "*" {
			canonicalRes = corev1.ResourceName(t)
			break
		}
	}
	return func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return nodehealth.TransformStripHeavyMetadata(obj)
		}
		units := nodehealth.PodTargetResourceUnits(pod, targetResources)
		nodeName := pod.Spec.NodeName
		phase := pod.Status.Phase

		pod.ManagedFields = nil
		pod.Annotations = nil
		pod.Finalizers = nil
		if len(pod.Labels) > 0 {
			var kept map[string]string
			for k, v := range pod.Labels {
				if _, keep := keptLabels[k]; keep {
					if kept == nil {
						kept = make(map[string]string, 4)
					}
					kept[k] = v
				}
			}
			pod.Labels = kept
		}
		var containers []corev1.Container
		if units > 0 {
			qty := *resource.NewQuantity(units, resource.DecimalSI)
			containers = []corev1.Container{{
				Name: "r",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{canonicalRes: qty},
				},
			}}
		}
		pod.Spec = corev1.PodSpec{
			NodeName:   nodeName,
			Containers: containers,
		}
		pod.Status = corev1.PodStatus{Phase: phase}
		return pod, nil
	}
}
