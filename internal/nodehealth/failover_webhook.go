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
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

const (
	jobKind          = "Job"
	jobSetAPIGroup   = "jobset.x-k8s.io"
	jobSetAPIVersion = "v1alpha2"
	jobSetKind       = "JobSet"
)

// FailoverPodDefaulter injects a deterministic workload-scoped NoSchedule toleration
// (scclabs.dev/reserved-for=<id>:NoSchedule) onto eligible Pods at CREATE admission
// so any workload (TrainTask, Devbox, Inference, Deployment, StatefulSet, LWS) can
// claim a standby node reserved for it without modifying workload manifests or controllers.
type FailoverPodDefaulter struct {
	// ReservedTaintKey defaults to DefaultReservedTaintKey.
	ReservedTaintKey string
	// TargetResources restricts injection to Pods requesting at least one of these
	// resources (or "*" for all non-system workload Pods).
	TargetResources []string
	// StableOwnerLabelKeys lists precise top-level workload labels checked before OwnerReferences.
	StableOwnerLabelKeys []string
}

var _ admission.Defaulter[*corev1.Pod] = (*FailoverPodDefaulter)(nil)

// Default implements admission.Defaulter[*corev1.Pod] using pure in-memory O(1) derivation.
func (d *FailoverPodDefaulter) Default(ctx context.Context, pod *corev1.Pod) error {
	if pod == nil {
		return nil
	}
	if pod.Labels[ManagedByLabel] == ManagedByValue {
		return nil
	}

	targetResources := d.TargetResources
	if len(targetResources) == 0 {
		targetResources = DefaultFailoverTargetResources()
	}
	if PodTargetResourceUnits(pod, targetResources) <= 0 {
		return nil
	}

	reservedKey := ResolveTaintKey(d.ReservedTaintKey, DefaultReservedTaintKey)
	for i := range pod.Spec.Tolerations {
		if pod.Spec.Tolerations[i].Key == reservedKey {
			return nil
		}
	}

	// If metadata.namespace is not yet populated inside the Pod object (e.g. kubectl create -n),
	// borrow req.Namespace from the AdmissionRequest context for hashing without mutating metadata.namespace.
	effectivePod := pod
	if strings.TrimSpace(pod.Namespace) == "" {
		if req, err := admission.RequestFromContext(ctx); err == nil && strings.TrimSpace(req.Namespace) != "" {
			cp := *pod
			cp.Namespace = req.Namespace
			effectivePod = &cp
		}
	}

	id := DeriveFailoverID(effectivePod, d.StableOwnerLabelKeys)
	if id == "" {
		return nil
	}

	pod.Spec.Tolerations = append(pod.Spec.Tolerations, corev1.Toleration{
		Key:      reservedKey,
		Operator: corev1.TolerationOpEqual,
		Value:    id,
		Effect:   corev1.TaintEffectNoSchedule,
	})
	return nil
}

// NewFailoverPodWebhook constructs the controller-runtime admission Webhook handler for FailoverPodDefaulter.
func NewFailoverPodWebhook(scheme *runtime.Scheme, d *FailoverPodDefaulter) *admission.Webhook {
	return admission.WithDefaulter(scheme, d)
}

// FailoverTemplateHandler injects the exact same deterministic scclabs.dev/reserved-for=<id>:NoSchedule
// toleration into batch/v1 Job and jobset.x-k8s.io/v1alpha2 JobSet PodTemplateSpecs at CREATE time.
// This ensures Kueue Topology-Aware Scheduling (TAS) evaluates Workload PodSets with the reserved-for
// toleration BEFORE admitting the Job/JobSet and creating Pods.
type FailoverTemplateHandler struct {
	Defaulter *FailoverPodDefaulter
}

var _ admission.Handler = (*FailoverTemplateHandler)(nil)

// NewFailoverTemplateWebhook constructs the admission Webhook handler for Job and JobSet PodTemplates.
func NewFailoverTemplateWebhook(d *FailoverPodDefaulter) *admission.Webhook {
	return &admission.Webhook{Handler: &FailoverTemplateHandler{Defaulter: d}}
}

// Handle implements admission.Handler in fail-open mode so malformed objects are never rejected.
func (h *FailoverTemplateHandler) Handle(_ context.Context, req admission.Request) admission.Response {
	if h == nil || h.Defaulter == nil || len(req.Object.Raw) == 0 {
		return admission.Allowed("skip empty failover template request")
	}

	var rawObj map[string]any
	dec := json.NewDecoder(bytes.NewReader(req.Object.Raw))
	dec.UseNumber()
	if err := dec.Decode(&rawObj); err != nil {
		return admission.Allowed("skip unparseable failover template object")
	}

	ns := strings.TrimSpace(req.Namespace)
	objName := ""
	if metaMap, ok := rawObj["metadata"].(map[string]any); ok {
		if ns == "" {
			ns, _ = metaMap["namespace"].(string)
			ns = strings.TrimSpace(ns)
		}
		objName, _ = metaMap["name"].(string)
		objName = strings.TrimSpace(objName)
	}

	var mutated bool
	switch {
	case req.Kind.Group == batchv1.GroupName && req.Kind.Kind == jobKind:
		mutated = h.mutateJob(rawObj, ns)
	case req.Kind.Group == jobSetAPIGroup && req.Kind.Kind == jobSetKind:
		mutated = h.mutateJobSet(rawObj, ns, objName)
	default:
		return admission.Allowed("skip unsupported kind")
	}

	if !mutated {
		return admission.Allowed("no failover toleration needed")
	}
	mutatedBytes, err := json.Marshal(rawObj)
	if err != nil {
		return admission.Allowed("skip unmarshalable failover template patch")
	}
	return admission.PatchResponseFromRaw(req.Object.Raw, mutatedBytes)
}

func (h *FailoverTemplateHandler) mutateJob(rawObj map[string]any, ns string) bool {
	specMap, ok := rawObj["spec"].(map[string]any)
	if !ok {
		return false
	}
	tmplMap, ok := specMap["template"].(map[string]any)
	if !ok {
		return false
	}
	return h.mutatePodTemplateMap(tmplMap, ns, nil)
}

func (h *FailoverTemplateHandler) mutateJobSet(rawObj map[string]any, ns, jobSetName string) bool {
	specMap, ok := rawObj["spec"].(map[string]any)
	if !ok {
		return false
	}
	rjs, ok := specMap["replicatedJobs"].([]any)
	if !ok {
		return false
	}
	var extraLabels map[string]string
	if jobSetName != "" {
		extraLabels = map[string]string{DefaultJobSetNameLabelKey: jobSetName}
	}
	mutated := false
	for _, entry := range rjs {
		rjMap, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		jobTmpl, ok := rjMap["template"].(map[string]any)
		if !ok {
			continue
		}
		jobSpec, ok := jobTmpl["spec"].(map[string]any)
		if !ok {
			continue
		}
		podTmpl, ok := jobSpec["template"].(map[string]any)
		if !ok {
			continue
		}
		if h.mutatePodTemplateMap(podTmpl, ns, extraLabels) {
			mutated = true
		}
	}
	return mutated
}

func (h *FailoverTemplateHandler) mutatePodTemplateMap(
	tmplMap map[string]any,
	ns string,
	extraLabels map[string]string,
) bool {
	podSpecMap, ok := tmplMap["spec"].(map[string]any)
	if !ok {
		return false
	}
	tmplBytes, err := json.Marshal(tmplMap)
	if err != nil {
		return false
	}
	var tmpl corev1.PodTemplateSpec
	if err := json.Unmarshal(tmplBytes, &tmpl); err != nil {
		return false
	}
	if tmpl.Labels[ManagedByLabel] == ManagedByValue {
		return false
	}

	targetResources := h.Defaulter.TargetResources
	if len(targetResources) == 0 {
		targetResources = DefaultFailoverTargetResources()
	}

	mergedLabels := make(map[string]string, len(tmpl.Labels)+len(extraLabels))
	maps.Copy(mergedLabels, extraLabels)
	maps.Copy(mergedLabels, tmpl.Labels)

	synthPod := &corev1.Pod{
		Namespace: ns,
		Labels:    mergedLabels,
		Spec:      tmpl.Spec,
	}
	if PodTargetResourceUnits(synthPod, targetResources) <= 0 {
		return false
	}

	reservedKey := ResolveTaintKey(h.Defaulter.ReservedTaintKey, DefaultReservedTaintKey)
	for i := range tmpl.Spec.Tolerations {
		if tmpl.Spec.Tolerations[i].Key == reservedKey {
			return false
		}
	}

	id := DeriveFailoverID(synthPod, h.Defaulter.StableOwnerLabelKeys)
	if id == "" {
		return false
	}

	tolEntry := map[string]any{
		"key":      reservedKey,
		"operator": string(corev1.TolerationOpEqual),
		"value":    id,
		"effect":   string(corev1.TaintEffectNoSchedule),
	}
	if existing, ok := podSpecMap["tolerations"].([]any); ok {
		podSpecMap["tolerations"] = append(existing, tolEntry)
	} else {
		podSpecMap["tolerations"] = []any{tolEntry}
	}
	return true
}
