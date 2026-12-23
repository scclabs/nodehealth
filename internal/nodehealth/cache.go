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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	lastAppliedAnnotation    = "kubectl.kubernetes.io/last-applied-configuration"
	gfdTimestampLabel        = "nvidia.com/gfd.timestamp"
	maxCachedNodeCondMsgLen  = 256
	maxCachedExtendedResKeys = 32
)

func isNominalHeartbeatCondition(c corev1.NodeCondition) bool {
	switch c.Type {
	case corev1.NodeReady:
		return c.Status == corev1.ConditionTrue
	case corev1.NodeMemoryPressure,
		corev1.NodeDiskPressure,
		corev1.NodePIDPressure,
		corev1.NodeNetworkUnavailable:
		return c.Status == corev1.ConditionFalse
	default:
		if strings.HasSuffix(string(c.Type), "Healthy") {
			return c.Status == corev1.ConditionTrue
		}
		// NPD permanent conditions report False when healthy; strip their
		// steady-state messages to avoid cache bloat on healthy nodes.
		return c.Status == corev1.ConditionFalse
	}
}

func truncateNodeConditionMsg(msg string) string {
	if len(msg) <= maxCachedNodeCondMsgLen {
		return msg
	}
	return msg[:maxCachedNodeCondMsgLen]
}

// compactExtendedAllocatable retains extended device resources (keys containing
// "/" such as nvidia.com/gpu, amd.com/gpu, rdma/hca) in deterministic key order
// so ExpectedAllocatable capacity-drift checks operate reliably from the
// informer cache without retaining standard cpu/memory/ephemeral-storage entries.
func compactExtendedAllocatable(alloc corev1.ResourceList) corev1.ResourceList {
	if len(alloc) == 0 {
		return nil
	}
	var keys []corev1.ResourceName
	for k := range alloc {
		if strings.Contains(string(k), "/") {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	if len(keys) > maxCachedExtendedResKeys {
		slices.Sort(keys)
		keys = keys[:maxCachedExtendedResKeys]
	}
	kept := make(corev1.ResourceList, len(keys))
	for _, k := range keys {
		kept[k] = alloc[k]
	}
	return kept
}

// TransformStripHeavyMetadata strips managedFields and last-applied-configuration
// annotations from any cached Kubernetes object to reduce informer memory usage.
func TransformStripHeavyMetadata(obj any) (any, error) {
	if accessor, ok := obj.(metav1.Object); ok {
		accessor.SetManagedFields(nil)
		if ann := accessor.GetAnnotations(); len(ann) > 0 {
			delete(ann, lastAppliedAnnotation)
			if len(ann) == 0 {
				accessor.SetAnnotations(nil)
			}
		}
	}
	return obj, nil
}

// TransformNodeForCache strips unused heavy Node fields (images, volumes,
// addresses, nodeInfo, condition messages/reasons, external annotations, and
// metadata bloat) while preserving fields required for reconciliation (Name,
// Labels, nodehealth.scclabs.dev/* Annotations, DeletionTimestamp, Spec.Taints,
// Spec.Unschedulable, and Condition Type/Status/LastTransitionTime tuples).
func TransformNodeForCache(obj any) (any, error) {
	if _, err := TransformStripHeavyMetadata(obj); err != nil {
		return obj, err
	}
	node, ok := obj.(*corev1.Node)
	if !ok {
		return obj, nil
	}
	if len(node.Labels) > 0 {
		delete(node.Labels, gfdTimestampLabel)
	}
	if len(node.Annotations) > 0 {
		var kept map[string]string
		for k, v := range node.Annotations {
			if strings.HasPrefix(k, DefaultAnnotationPrefix) {
				if kept == nil {
					kept = make(map[string]string, 4)
				}
				kept[k] = v
			}
		}
		node.Annotations = kept
	}
	node.Spec.PodCIDR = ""
	node.Spec.PodCIDRs = nil
	node.Spec.ProviderID = ""

	if len(node.Status.Conditions) > 0 {
		compact := make([]corev1.NodeCondition, len(node.Status.Conditions))
		for i, c := range node.Status.Conditions {
			msg := ""
			if !isNominalHeartbeatCondition(c) && c.Message != "" {
				msg = truncateNodeConditionMsg(c.Message)
			}
			compact[i] = corev1.NodeCondition{
				Type:               c.Type,
				Status:             c.Status,
				LastTransitionTime: c.LastTransitionTime,
				Message:            msg,
			}
		}
		node.Status.Conditions = compact
	}
	node.Status.Images = nil
	node.Status.VolumesAttached = nil
	node.Status.VolumesInUse = nil
	node.Status.Addresses = nil
	node.Status.Capacity = nil
	node.Status.Allocatable = compactExtendedAllocatable(node.Status.Allocatable)
	node.Status.NodeInfo = corev1.NodeSystemInfo{}
	node.Status.DaemonEndpoints = corev1.NodeDaemonEndpoints{}
	node.Status.RuntimeHandlers = nil
	node.Status.Features = nil
	node.Status.DeclaredFeatures = nil
	return node, nil
}

// NewShardAwareNodeTransform returns an Informer cache transform that preserves
// reconciliation fields for nodes owned by shard and strips foreign-shard nodes
// down to a minimal ObjectMeta shell (Name + ResourceVersion + UID) so multi-shard
// deployments scale memory linearly down with shard count.
func NewShardAwareNodeTransform(shard ShardConfig) func(any) (any, error) {
	if !shard.Enabled() {
		return TransformNodeForCache
	}
	return func(obj any) (any, error) {
		node, ok := obj.(*corev1.Node)
		if !ok {
			return TransformStripHeavyMetadata(obj)
		}
		if shard.OwnsNode(node.Name) {
			return TransformNodeForCache(node)
		}
		node.Labels = nil
		node.Annotations = nil
		node.ManagedFields = nil
		node.Finalizers = nil
		node.OwnerReferences = nil
		node.Spec = corev1.NodeSpec{}
		node.Status = corev1.NodeStatus{}
		return node, nil
	}
}

// NewShardAwareReportTransform returns an Informer cache transform that strips
// heavy metadata on owned NodeReports and minimizes foreign-shard NodeReports
// down to Name, ResourceVersion, UID, and Spec.NodeName.
func NewShardAwareReportTransform(shard ShardConfig) func(any) (any, error) {
	if !shard.Enabled() {
		return TransformStripHeavyMetadata
	}
	return func(obj any) (any, error) {
		rep, ok := obj.(*nhv1alpha1.NodeReport)
		if !ok {
			return TransformStripHeavyMetadata(obj)
		}
		if shard.OwnsNode(rep.Spec.NodeName) {
			return TransformStripHeavyMetadata(rep)
		}
		nodeName := rep.Spec.NodeName
		rep.Labels = nil
		rep.Annotations = nil
		rep.ManagedFields = nil
		rep.Finalizers = nil
		rep.OwnerReferences = nil
		rep.Spec = nhv1alpha1.NodeReportSpec{NodeName: nodeName}
		rep.Status = nhv1alpha1.NodeReportStatus{}
		return rep, nil
	}
}

const maxCachedStatusMsgLen = 512

func truncateStatusMessage(msg string) string {
	if len(msg) <= maxCachedStatusMsgLen {
		return msg
	}
	return msg[:maxCachedStatusMsgLen]
}

func compactContainerStatuses(statuses []corev1.ContainerStatus) []corev1.ContainerStatus {
	if len(statuses) == 0 {
		return nil
	}
	out := make([]corev1.ContainerStatus, len(statuses))
	for i := range statuses {
		s := &statuses[i]
		compact := corev1.ContainerStatus{
			Name:    s.Name,
			Started: s.Started,
		}
		if s.State.Waiting != nil {
			compact.State.Waiting = &corev1.ContainerStateWaiting{
				Reason:  s.State.Waiting.Reason,
				Message: truncateStatusMessage(s.State.Waiting.Message),
			}
		}
		if s.State.Running != nil {
			compact.State.Running = &corev1.ContainerStateRunning{
				StartedAt: s.State.Running.StartedAt,
			}
		}
		if s.State.Terminated != nil {
			compact.State.Terminated = &corev1.ContainerStateTerminated{
				ExitCode:   s.State.Terminated.ExitCode,
				Reason:     s.State.Terminated.Reason,
				Message:    truncateStatusMessage(s.State.Terminated.Message),
				StartedAt:  s.State.Terminated.StartedAt,
				FinishedAt: s.State.Terminated.FinishedAt,
			}
		}
		out[i] = compact
	}
	return out
}

func compactPodConditions(conds []corev1.PodCondition) []corev1.PodCondition {
	if len(conds) == 0 {
		return nil
	}
	var out []corev1.PodCondition
	for i := range conds {
		c := &conds[i]
		if c.Type != corev1.PodScheduled && c.Type != corev1.PodInitialized && c.Type != corev1.DisruptionTarget {
			continue
		}
		out = append(out, corev1.PodCondition{
			Type:               c.Type,
			Status:             c.Status,
			Reason:             c.Reason,
			Message:            truncateStatusMessage(c.Message),
			LastTransitionTime: c.LastTransitionTime,
		})
	}
	return out
}

// TransformPodForCache strips heavy Pod fields (container specs, env, volumes,
// image IDs, and extraneous conditions) while preserving ObjectMeta and the
// compact Status fields needed to distinguish diagnostic execution failures
// from image pull, scheduling, or container startup failures.
func TransformPodForCache(obj any) (any, error) {
	if _, err := TransformStripHeavyMetadata(obj); err != nil {
		return obj, err
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	nodeName := pod.Spec.NodeName
	pod.Spec = corev1.PodSpec{NodeName: nodeName}
	pod.Status = corev1.PodStatus{
		Phase:                 pod.Status.Phase,
		PodIP:                 pod.Status.PodIP,
		Reason:                pod.Status.Reason,
		Message:               truncateStatusMessage(pod.Status.Message),
		Conditions:            compactPodConditions(pod.Status.Conditions),
		InitContainerStatuses: compactContainerStatuses(pod.Status.InitContainerStatuses),
		ContainerStatuses:     compactContainerStatuses(pod.Status.ContainerStatuses),
	}
	return pod, nil
}

// NewFailoverPodTransform returns a Pod cache transform used when standby failover is
// enabled across the cluster: controller-owned diagnostic Pods retain full compact
// diagnostic status via TransformPodForCache, while all other workload Pods are stripped
// down to an ultra-compact shell (~300 B) containing only Name, Namespace, UID,
// CreationTimestamp, OwnerReferences, failover/owner Labels, Spec.NodeName, summed
// target resource units, and Status.Phase.
func NewFailoverPodTransform(diagNamespace string, stableOwnerLabelKeys, targetResources []string) func(any) (any, error) {
	return NewShardAwareFailoverPodTransform(diagNamespace, ShardConfig{}, stableOwnerLabelKeys, targetResources)
}

// NewShardAwareFailoverPodTransform extends NewFailoverPodTransform with deterministic
// hash sharding: when shard.Enabled() is true, workload Pods already scheduled onto
// foreign-shard Nodes (and foreign-shard diagnostic Pods) are stripped to minimal
// ObjectMeta shells so per-replica Pod cache memory scales linearly down with shard count.
func NewShardAwareFailoverPodTransform(
	diagNamespace string,
	shard ShardConfig,
	stableOwnerLabelKeys, targetResources []string,
) func(any) (any, error) {
	if len(stableOwnerLabelKeys) == 0 {
		stableOwnerLabelKeys = DefaultFailoverStableOwnerLabelKeys()
	}
	if len(targetResources) == 0 {
		targetResources = DefaultFailoverTargetResources()
	}
	keptLabelKeys := make(map[string]struct{}, len(stableOwnerLabelKeys)+2)
	keptLabelKeys[FailoverEligibleLabel] = struct{}{}
	keptLabelKeys[ManagedByLabel] = struct{}{}
	for _, k := range stableOwnerLabelKeys {
		if trimmed := strings.TrimSpace(k); trimmed != "" {
			keptLabelKeys[trimmed] = struct{}{}
		}
	}
	var canonicalRes corev1.ResourceName
	for _, r := range targetResources {
		if trimmed := strings.TrimSpace(r); trimmed != "" && trimmed != failoverWildcardResource {
			canonicalRes = corev1.ResourceName(trimmed)
			break
		}
	}
	if canonicalRes == "" {
		canonicalRes = corev1.ResourceName(DefaultAcceleratorResource)
	}

	return func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return TransformStripHeavyMetadata(obj)
		}
		if pod.Namespace == diagNamespace && pod.Labels[ManagedByLabel] == ManagedByValue {
			if shard.Enabled() {
				nodeName := pod.Annotations[NodeNameAnnotation]
				if nodeName == "" {
					nodeName = pod.Spec.NodeName
				}
				if nodeName != "" && !shard.OwnsNode(nodeName) {
					return stripForeignShardPod(pod), nil
				}
			}
			return TransformPodForCache(pod)
		}
		if shard.Enabled() && pod.Spec.NodeName != "" && !shard.OwnsNode(pod.Spec.NodeName) {
			return stripForeignShardPod(pod), nil
		}
		units := PodTargetResourceUnits(pod, targetResources)
		nodeName := pod.Spec.NodeName
		priority := pod.Spec.Priority
		phase := pod.Status.Phase

		pod.ManagedFields = nil
		pod.Annotations = nil
		pod.Finalizers = nil
		if len(pod.Labels) > 0 {
			var kept map[string]string
			for k, v := range pod.Labels {
				if _, keep := keptLabelKeys[k]; keep {
					if kept == nil {
						kept = make(map[string]string, 2)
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
			Priority:   priority,
			Containers: containers,
		}
		pod.Status = corev1.PodStatus{Phase: phase}
		return pod, nil
	}
}

func stripForeignShardPod(pod *corev1.Pod) *corev1.Pod {
	pod.Labels = nil
	pod.Annotations = nil
	pod.ManagedFields = nil
	pod.Finalizers = nil
	pod.OwnerReferences = nil
	pod.Spec = corev1.PodSpec{}
	pod.Status = corev1.PodStatus{}
	return pod
}

// TransformEventForCache strips unused metadata from cached events.k8s.io/v1
// Events while preserving fields and evidence-source annotations required by
// EventBridgeReconciler.
func TransformEventForCache(obj any) (any, error) {
	if _, err := TransformStripHeavyMetadata(obj); err != nil {
		return obj, err
	}
	ev, ok := obj.(*eventsv1.Event)
	if !ok {
		return obj, nil
	}
	ev.Labels = nil
	var kept map[string]string
	for _, key := range []string{
		EvidenceSourceAnnotation,
		genericEvidenceSourceAnnotation,
		legacyTrainingEvidenceSourceAnnotation,
	} {
		if v, exists := ev.Annotations[key]; exists {
			if kept == nil {
				kept = make(map[string]string, 1)
			}
			kept[key] = v
		}
	}
	ev.Annotations = kept
	ev.Finalizers = nil
	ev.OwnerReferences = nil
	return ev, nil
}

// NewShardAwareEventTransform returns an Informer cache transform that strips
// unused metadata on owned SuspectedNodeFault Events and minimizes foreign-shard
// or non-Node-targeted Events down to a minimal ObjectMeta shell.
func NewShardAwareEventTransform(shard ShardConfig) func(any) (any, error) {
	return func(obj any) (any, error) {
		ev, ok := obj.(*eventsv1.Event)
		if !ok {
			return TransformStripHeavyMetadata(obj)
		}
		nodeName, hasTarget := extractEventTargetNode(ev)
		if hasTarget && (!shard.Enabled() || shard.OwnsNode(nodeName)) {
			return TransformEventForCache(ev)
		}
		if !hasTarget && !shard.Enabled() {
			return TransformEventForCache(ev)
		}
		ev.Labels = nil
		ev.Annotations = nil
		ev.ManagedFields = nil
		ev.Finalizers = nil
		ev.OwnerReferences = nil
		ev.Note = ""
		ev.Regarding = corev1.ObjectReference{}
		ev.Related = nil
		ev.Series = nil
		return ev, nil
	}
}
