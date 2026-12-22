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
	"encoding/json"
	"fmt"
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

type templateMetaEnvelope struct {
	Name      string            `json:"name"`
	Namespace string            `json:"namespace"`
	Labels    map[string]string `json:"labels"`
}

type jobTemplateEnvelope struct {
	Metadata templateMetaEnvelope `json:"metadata"`
	Spec     struct {
		Template corev1.PodTemplateSpec `json:"template"`
	} `json:"spec"`
}

type jobSetTemplateEnvelope struct {
	Metadata templateMetaEnvelope `json:"metadata"`
	Spec     struct {
		ReplicatedJobs []struct {
			Template struct {
				Spec struct {
					Template corev1.PodTemplateSpec `json:"template"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"replicatedJobs"`
	} `json:"spec"`
}

type rawJSONPatchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value"`
}

// Handle implements admission.Handler in fail-open mode, constructing compact
// RFC 6902 JSON patches directly without full-object re-serialization or diffing.
func (h *FailoverTemplateHandler) Handle(_ context.Context, req admission.Request) admission.Response {
	if h == nil || h.Defaulter == nil || len(req.Object.Raw) == 0 {
		return admission.Allowed("skip empty failover template request")
	}

	var ops []rawJSONPatchOp
	switch {
	case req.Kind.Group == batchv1.GroupName && req.Kind.Kind == jobKind:
		var job jobTemplateEnvelope
		if err := json.Unmarshal(req.Object.Raw, &job); err != nil {
			return admission.Allowed("skip unparseable failover Job object")
		}
		if isTemplateOptedOut(job.Metadata.Labels) {
			return admission.Allowed("failover opted out on Job metadata")
		}
		ns := effectiveTemplateNamespace(req.Namespace, job.Metadata.Namespace)
		if op, ok := h.buildTemplatePatchOp(&job.Spec.Template, ns, nil, "/spec/template/spec/tolerations"); ok {
			ops = append(ops, op)
		}
	case req.Kind.Group == jobSetAPIGroup && req.Kind.Kind == jobSetKind:
		var js jobSetTemplateEnvelope
		if err := json.Unmarshal(req.Object.Raw, &js); err != nil {
			return admission.Allowed("skip unparseable failover JobSet object")
		}
		if isTemplateOptedOut(js.Metadata.Labels) {
			return admission.Allowed("failover opted out on JobSet metadata")
		}
		ns := effectiveTemplateNamespace(req.Namespace, js.Metadata.Namespace)
		var extraLabels map[string]string
		if name := strings.TrimSpace(js.Metadata.Name); name != "" {
			extraLabels = map[string]string{DefaultJobSetNameLabelKey: name}
		}
		for i := range js.Spec.ReplicatedJobs {
			path := fmt.Sprintf("/spec/replicatedJobs/%d/template/spec/template/spec/tolerations", i)
			if op, ok := h.buildTemplatePatchOp(&js.Spec.ReplicatedJobs[i].Template.Spec.Template, ns, extraLabels, path); ok {
				ops = append(ops, op)
			}
		}
	default:
		return admission.Allowed("skip unsupported kind")
	}

	if len(ops) == 0 {
		return admission.Allowed("no failover toleration needed")
	}
	patchBytes, err := json.Marshal(ops)
	if err != nil {
		return admission.Allowed("skip unmarshalable failover template patch")
	}
	resp := admission.Allowed("")
	if err := json.Unmarshal(patchBytes, &resp.Patches); err != nil {
		return admission.Allowed("skip invalid failover template patch")
	}
	return resp
}

func isTemplateOptedOut(lbls map[string]string) bool {
	if len(lbls) == 0 {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(lbls[FailoverEligibleLabel]), "false") ||
		lbls[ManagedByLabel] == ManagedByValue
}

func effectiveTemplateNamespace(reqNS, metaNS string) string {
	if ns := strings.TrimSpace(reqNS); ns != "" {
		return ns
	}
	return strings.TrimSpace(metaNS)
}

func (h *FailoverTemplateHandler) buildTemplatePatchOp(
	tmpl *corev1.PodTemplateSpec,
	ns string,
	extraLabels map[string]string,
	tolerationsPath string,
) (rawJSONPatchOp, bool) {
	if tmpl == nil || tmpl.Labels[ManagedByLabel] == ManagedByValue {
		return rawJSONPatchOp{}, false
	}

	targetResources := h.Defaulter.TargetResources
	if len(targetResources) == 0 {
		targetResources = DefaultFailoverTargetResources()
	}

	mergedLabels := tmpl.Labels
	if len(extraLabels) > 0 {
		mergedLabels = make(map[string]string, len(tmpl.Labels)+len(extraLabels))
		maps.Copy(mergedLabels, extraLabels)
		maps.Copy(mergedLabels, tmpl.Labels)
	}

	synthPod := &corev1.Pod{
		Namespace: ns,
		Labels:    mergedLabels,
		Spec:      tmpl.Spec,
	}
	if PodTargetResourceUnits(synthPod, targetResources) <= 0 {
		return rawJSONPatchOp{}, false
	}

	reservedKey := ResolveTaintKey(h.Defaulter.ReservedTaintKey, DefaultReservedTaintKey)
	for i := range tmpl.Spec.Tolerations {
		if tmpl.Spec.Tolerations[i].Key == reservedKey {
			return rawJSONPatchOp{}, false
		}
	}

	id := DeriveFailoverID(synthPod, h.Defaulter.StableOwnerLabelKeys)
	if id == "" {
		return rawJSONPatchOp{}, false
	}

	tol := corev1.Toleration{
		Key:      reservedKey,
		Operator: corev1.TolerationOpEqual,
		Value:    id,
		Effect:   corev1.TaintEffectNoSchedule,
	}
	if len(tmpl.Spec.Tolerations) > 0 {
		return rawJSONPatchOp{
			Op:    "add",
			Path:  tolerationsPath + "/-",
			Value: tol,
		}, true
	}
	return rawJSONPatchOp{
		Op:    "add",
		Path:  tolerationsPath,
		Value: []corev1.Toleration{tol},
	}, true
}
