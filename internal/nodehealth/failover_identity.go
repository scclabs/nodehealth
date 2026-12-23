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
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// DefaultStandbyTaintKey is the NoSchedule taint applied to idle hot-standby nodes.
	DefaultStandbyTaintKey = "scclabs.dev/standby"

	// DefaultReservedTaintKey is the NoSchedule taint applied to a standby node
	// reserved exclusively for a recovering workload identity (<id>).
	DefaultReservedTaintKey = "scclabs.dev/reserved-for"

	// FailoverEligibleLabel explicitly opts a Pod out of standby failover when set to "false".
	FailoverEligibleLabel = "scclabs.dev/failover-eligible"

	// FailoverVictimAnnotation records the snapshotted primary workload failover ID
	// on a NodeReport or quarantined Node so failover survives fast Pod deletion and restarts.
	FailoverVictimAnnotation = DefaultAnnotationPrefix + "failover-victim"

	// FailoverVictimPriorityAnnotation records the snapshotted primary workload Pod
	// Priority alongside FailoverVictimAnnotation so MinWorkloadPriority enforcement
	// survives Pod exit and controller restarts.
	FailoverVictimPriorityAnnotation = DefaultAnnotationPrefix + "failover-victim-priority"

	// FailoverAllocatedAnnotation records the idempotent standby allocation outcome
	// on a quarantined Node (<faultToken>:<spareNode|none>).
	FailoverAllocatedAnnotation = DefaultAnnotationPrefix + "failover-allocated"

	// ReservedUntilAnnotation records the RFC3339 expiration deadline of a standby reservation on a Node.
	ReservedUntilAnnotation = DefaultAnnotationPrefix + "reserved-until"

	// ReservedAtAnnotation records the RFC3339 creation timestamp of a standby reservation on a Node.
	ReservedAtAnnotation = DefaultAnnotationPrefix + "reserved-at"

	// ReservedForBadNodeAnnotation links a reserved standby Node back to the triggering
	// unhealthy Node and fault token (<badNode>/<faultToken>) for crash-safe idempotency.
	ReservedForBadNodeAnnotation = DefaultAnnotationPrefix + "reserved-for-bad-node"

	// DefaultFailoverReservationTTL is the default timeout before an unclaimed standby reservation returns to standby.
	DefaultFailoverReservationTTL = 10 * time.Minute

	// DefaultFailoverVictimRetention is the default window for retaining a node's abnormally departed primary workload ID.
	DefaultFailoverVictimRetention = 10 * time.Minute

	// DefaultTrainTaskLabelKey is the stable task name label emitted by scclabs/training on worker Pods.
	DefaultTrainTaskLabelKey = "training.scclabs.dev/task"

	// DefaultJobSetNameLabelKey is the stable workload label emitted by JobSet on child Pods.
	DefaultJobSetNameLabelKey = "jobset.sigs.k8s.io/jobset-name"

	// FailoverWebhookPath is the HTTP path served by the built-in Pod mutating webhook.
	FailoverWebhookPath = "/mutate-v1-pod"

	// FailoverTemplateWebhookPath is the HTTP path served by the built-in Job/JobSet template mutating webhook
	// so Kueue Topology-Aware Scheduling (TAS) sees scclabs.dev/reserved-for tolerations before Pod creation.
	FailoverTemplateWebhookPath = "/mutate-failover-template"

	failoverWildcardResource = "*"
	ownerKindDaemonSet       = "DaemonSet"
)

// DefaultFailoverTargetResources returns a fresh copy of the default accelerator resource names
// eligible for standby failover tracking and webhook toleration injection.
func DefaultFailoverTargetResources() []string {
	return []string{
		"nvidia.com/gpu",
		"amd.com/gpu",
		"huawei.com/Ascend910",
	}
}

// DefaultFailoverStableOwnerLabelKeys returns a fresh copy of the default ordered list of
// precise top-level workload labels used to derive stable failover IDs across Pod/Job rebuilds.
func DefaultFailoverStableOwnerLabelKeys() []string {
	return []string{
		DefaultTrainTaskLabelKey,
		DefaultJobSetNameLabelKey,
		"leaderworkerset.sigs.k8s.io/name",
		"ray.io/cluster",
		"training.kubeflow.org/job-name",
	}
}

// DefaultFailoverMatchNodeLabels returns a fresh copy of the default Node labels that must
// strictly match between an unhealthy Node and a replacement standby Node.
func DefaultFailoverMatchNodeLabels() []string {
	return []string{"nvidia.com/gpu.product"}
}

// DefaultFailoverTopologyLabels returns a fresh copy of the default Node topology labels
// matched when selecting a replacement standby Node.
func DefaultFailoverTopologyLabels() []string {
	return []string{"topology.kubernetes.io/zone"}
}

// ShortFailoverHash returns a deterministic 16-char lowercase hex digest suitable
// for Kubernetes taint values (<=63 chars, alphanumeric).
func ShortFailoverHash(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:8])
}

// DeriveFailoverID derives a deterministic, stable 16-char workload identity from native Pod metadata.
// Both the Pod mutating webhook and standby failover controller invoke this exact function.
// IsStaticOrMirrorPod reports whether pod is a kubelet static/mirror pod
// (annotated with kubernetes.io/config.mirror or owned by a Node controller).
func IsStaticOrMirrorPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if _, ok := pod.Annotations[mirrorPodAnnotation]; ok {
		return true
	}
	for i := range pod.OwnerReferences {
		ref := &pod.OwnerReferences[i]
		if ref.Controller != nil && *ref.Controller && ref.Kind == kindNode {
			return true
		}
	}
	return false
}

// Returns "" for pods that must not trigger failover (nil, opt-out, DaemonSet, static/mirror, or orphan bare pods).
func DeriveFailoverID(pod *corev1.Pod, stableLabelKeys []string) string {
	if pod == nil || IsStaticOrMirrorPod(pod) {
		return ""
	}
	if strings.EqualFold(strings.TrimSpace(pod.Labels[FailoverEligibleLabel]), "false") {
		return ""
	}

	var ctrlOwner *metav1.OwnerReference
	for i := range pod.OwnerReferences {
		ref := &pod.OwnerReferences[i]
		if ref.Controller != nil && *ref.Controller {
			if ref.Kind == ownerKindDaemonSet {
				return ""
			}
			ctrlOwner = ref
			break
		}
	}

	keys := stableLabelKeys
	if len(keys) == 0 {
		keys = DefaultFailoverStableOwnerLabelKeys()
	}
	ns := strings.TrimSpace(pod.Namespace)
	for _, key := range keys {
		k := strings.TrimSpace(key)
		if k == "" {
			continue
		}
		if val := strings.TrimSpace(pod.Labels[k]); val != "" {
			return ShortFailoverHash(ns + "\x00label:" + k + "\x00" + val)
		}
	}

	if ctrlOwner != nil && ctrlOwner.UID != "" {
		return ShortFailoverHash(ns + "\x00uid:" + string(ctrlOwner.UID))
	}
	return ""
}

// DeriveFailoverIDFromTaskRef derives the matching failover ID for a SuspectedNodeFault
// task reference formatted as "<namespace>/<name>" as a restart-safe fallback.
func DeriveFailoverIDFromTaskRef(taskRef string, stableLabelKeys []string) string {
	return DeriveFailoverIDFromTaskRefWithKind(taskRef, "", stableLabelKeys)
}

// DeriveFailoverIDFromTaskRefWithKind derives the matching failover ID for a
// task reference formatted as "<namespace>/<name>", mapping standard Kubernetes
// workload Kinds (JobSet, LeaderWorkerSet, RayCluster, Kubeflow jobs, TrainTask)
// to their corresponding label key in stableLabelKeys before falling back to
// stableLabelKeys[0].
func DeriveFailoverIDFromTaskRefWithKind(taskRef, kind string, stableLabelKeys []string) string {
	ns, name, ok := strings.Cut(strings.TrimSpace(taskRef), "/")
	ns = strings.TrimSpace(ns)
	name = strings.TrimSpace(name)
	if !ok || ns == "" || name == "" {
		return ""
	}
	keys := stableLabelKeys
	if len(keys) == 0 {
		keys = DefaultFailoverStableOwnerLabelKeys()
	}
	labelKey := labelKeyForWorkloadKind(kind, keys)
	if labelKey == "" {
		return ""
	}
	return ShortFailoverHash(ns + "\x00label:" + labelKey + "\x00" + name)
}

func labelKeyForWorkloadKind(kind string, keys []string) string {
	trimmedKind := strings.ToLower(strings.TrimSpace(kind))
	if trimmedKind == "" {
		for _, k := range keys {
			if trimmed := strings.TrimSpace(k); trimmed != "" {
				return trimmed
			}
		}
		return ""
	}
	var preferred string
	switch trimmedKind {
	case "jobset":
		preferred = DefaultJobSetNameLabelKey
	case "leaderworkerset":
		preferred = "leaderworkerset.sigs.k8s.io/name"
	case "raycluster":
		preferred = "ray.io/cluster"
	case "pytorchjob", "tfjob", "xgboostjob", "mpijob", "mxjob", "paddlejob":
		preferred = "training.kubeflow.org/job-name"
	case "traintask":
		preferred = DefaultTrainTaskLabelKey
	default:
		// Non-label workload kinds (e.g. Pod, Job, Deployment, ReplicaSet, StatefulSet)
		// cannot match a stable label key on recovering Pods; return "" instead of
		// synthesizing an unclaimable training.scclabs.dev/task hash.
		return ""
	}
	if slices.Contains(keys, preferred) {
		return preferred
	}
	return ""
}

// PodTargetResourceUnits returns the effective total units of targetResources requested by pod.
// If targetResources contains "*", any non-nil pod returns 1.
func PodTargetResourceUnits(pod *corev1.Pod, targetResources []string) int64 {
	if pod == nil || len(targetResources) == 0 {
		return 0
	}
	if slices.Contains(targetResources, failoverWildcardResource) {
		return 1
	}

	var total int64
	for _, resStr := range targetResources {
		resName := corev1.ResourceName(strings.TrimSpace(resStr))
		if resName == "" {
			continue
		}
		var containerSum int64
		for i := range pod.Spec.Containers {
			containerSum += containerResourceUnits(&pod.Spec.Containers[i], resName)
		}
		var maxRegularInit int64
		for i := range pod.Spec.InitContainers {
			ic := &pod.Spec.InitContainers[i]
			units := containerResourceUnits(ic, resName)
			if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways {
				containerSum += units
			} else if units > maxRegularInit {
				maxRegularInit = units
			}
		}
		total += max(containerSum, maxRegularInit)
	}
	return total
}

func containerResourceUnits(c *corev1.Container, resName corev1.ResourceName) int64 {
	if c == nil {
		return 0
	}
	var req, lim int64
	if q, ok := c.Resources.Requests[resName]; ok && q.Sign() > 0 {
		req = q.Value()
	}
	if q, ok := c.Resources.Limits[resName]; ok && q.Sign() > 0 {
		lim = q.Value()
	}
	return max(req, lim)
}

// TaintValue returns the value of the first taint on node matching key, if present.
func TaintValue(node *corev1.Node, key string) (string, bool) {
	if node == nil || key == "" {
		return "", false
	}
	for _, t := range node.Spec.Taints {
		if t.Key == key {
			return t.Value, true
		}
	}
	return "", false
}

// IsDaemonSetPod reports whether pod is controlled by a DaemonSet.
func IsDaemonSetPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for i := range pod.OwnerReferences {
		ref := &pod.OwnerReferences[i]
		if ref.Controller != nil && *ref.Controller && ref.Kind == ownerKindDaemonSet {
			return true
		}
	}
	return false
}

// HasDaemonSetOwner reports whether pod carries any DaemonSet OwnerReference
// (used conservatively by safe drain so DaemonSet pods are never evicted).
func HasDaemonSetOwner(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for i := range pod.OwnerReferences {
		if pod.OwnerReferences[i].Kind == ownerKindDaemonSet {
			return true
		}
	}
	return false
}
