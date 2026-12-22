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
	"strings"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration"
	gfdTimestampLabel     = "nvidia.com/gfd.timestamp"
)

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
			compact[i] = corev1.NodeCondition{
				Type:               c.Type,
				Status:             c.Status,
				LastTransitionTime: c.LastTransitionTime,
			}
		}
		node.Status.Conditions = compact
	}
	node.Status.Images = nil
	node.Status.VolumesAttached = nil
	node.Status.VolumesInUse = nil
	node.Status.Addresses = nil
	node.Status.Capacity = nil
	node.Status.Allocatable = nil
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

// TransformPodForCache strips heavy Pod fields (container specs, env, volumes,
// conditions, and container statuses) while preserving ObjectMeta and Status.Phase
// needed to select diagnostic pods for log reading.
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
	phase := pod.Status.Phase
	pod.Status = corev1.PodStatus{Phase: phase}
	return pod, nil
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
	for _, key := range []string{trainingEvidenceSourceAnnotation, genericEvidenceSourceAnnotation} {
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
// Events down to a minimal ObjectMeta shell when hash sharding is enabled.
func NewShardAwareEventTransform(shard ShardConfig) func(any) (any, error) {
	if !shard.Enabled() {
		return TransformEventForCache
	}
	return func(obj any) (any, error) {
		ev, ok := obj.(*eventsv1.Event)
		if !ok {
			return TransformStripHeavyMetadata(obj)
		}
		if nodeName, ok := extractEventTargetNode(ev); !ok || shard.OwnsNode(nodeName) {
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
