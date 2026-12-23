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

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

func ensureResourceMaps(resources *corev1.ResourceRequirements) {
	if resources.Requests == nil {
		resources.Requests = corev1.ResourceList{}
	}
	if resources.Limits == nil {
		resources.Limits = corev1.ResourceList{}
	}
}

func applyDiagnosticResourceLimits(resources *corev1.ResourceRequirements, prof DiagnosticProfileConfig) {
	if extraCPU, exists := prof.ExtraResources[corev1.ResourceCPU]; (!exists || extraCPU.Sign() <= 0) &&
		prof.CPULimit != "" && prof.CPULimit != "0" {
		if limitQty, err := resource.ParseQuantity(prof.CPULimit); err == nil && limitQty.Sign() > 0 {
			ensureResourceMaps(resources)
			resources.Limits[corev1.ResourceCPU] = limitQty
			reqMilli := min(max(limitQty.MilliValue()/4, minDiagCPUReqMilli), limitQty.MilliValue())
			resources.Requests[corev1.ResourceCPU] = *resource.NewMilliQuantity(reqMilli, resource.DecimalSI)
		}
	}
	if extraMem, exists := prof.ExtraResources[corev1.ResourceMemory]; (!exists || extraMem.Sign() <= 0) &&
		prof.MemoryLimit != "" && prof.MemoryLimit != "0" {
		if limitQty, err := resource.ParseQuantity(prof.MemoryLimit); err == nil && limitQty.Sign() > 0 {
			ensureResourceMaps(resources)
			resources.Limits[corev1.ResourceMemory] = limitQty
			reqBytes := min(max(limitQty.Value()/4, minDiagMemReqBytes), limitQty.Value())
			resources.Requests[corev1.ResourceMemory] = *resource.NewQuantity(reqBytes, resource.BinarySI)
		}
	}
}

func resolveDiagnosticJobDeadline(action nhv1alpha1.NodeReportAction, prof DiagnosticProfileConfig) int64 {
	execTimeout := prof.TimeoutSeconds
	if execTimeout <= 0 {
		execTimeout = defaultDiagTimeoutSec
	}
	queueBudget := prof.StartTimeoutSeconds
	if action == nhv1alpha1.ActionPatrol && prof.PendingTimeoutSeconds > 0 {
		queueBudget = prof.PendingTimeoutSeconds
	}
	if queueBudget > 0 {
		return min(execTimeout+queueBudget, maxDiagDeadlineSec)
	}
	return execTimeout
}

const diagStoragePathEnvVar = "DIAG_STORAGE_PATH"

func buildDiagnosticVolumes(prof DiagnosticProfileConfig) ([]corev1.Volume, []corev1.VolumeMount) {
	var volumes []corev1.Volume
	var volumeMounts []corev1.VolumeMount
	tmpSize := strings.TrimSpace(prof.TmpSizeLimit)
	if tmpSize == "" {
		tmpSize = DefaultTmpSizeLimit
	}
	if tmpSize != "0" {
		if tmpQty, err := resource.ParseQuantity(tmpSize); err == nil && tmpQty.Sign() > 0 {
			volumes = append(volumes, corev1.Volume{
				Name: "tmp",
				EmptyDir: &corev1.EmptyDirVolumeSource{
					SizeLimit: &tmpQty,
				},
			})
			volumeMounts = append(volumeMounts, corev1.VolumeMount{
				Name:      "tmp",
				MountPath: "/tmp",
			})
		}
	}
	if prof.ShmSize != "" {
		if shmQty, err := resource.ParseQuantity(prof.ShmSize); err == nil && shmQty.Sign() > 0 {
			volumes = append(volumes, corev1.Volume{
				Name: "dshm",
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium:    corev1.StorageMediumMemory,
					SizeLimit: &shmQty,
				},
			})
			volumeMounts = append(volumeMounts, corev1.VolumeMount{
				Name:      "dshm",
				MountPath: "/dev/shm",
			})
		}
	}
	if prof.StorageTestPath != "" {
		volumes = append(volumes, corev1.Volume{
			Name: "storage-test",
			HostPath: &corev1.HostPathVolumeSource{
				Path: prof.StorageTestPath,
				Type: new(corev1.HostPathDirectory),
			},
		})
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      "storage-test",
			MountPath: prof.StorageTestPath,
		})
	}
	return volumes, volumeMounts
}

func buildDiagnosticEnv(prof DiagnosticProfileConfig) []corev1.EnvVar {
	var envVars []corev1.EnvVar
	hasDiagStoragePathEnv := false
	if len(prof.Env) > 0 {
		keys := make([]string, 0, len(prof.Env))
		for k := range prof.Env {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		envVars = make([]corev1.EnvVar, 0, len(keys)+1)
		for _, k := range keys {
			if k == diagStoragePathEnvVar {
				hasDiagStoragePathEnv = true
			}
			envVars = append(envVars, corev1.EnvVar{Name: k, Value: prof.Env[k]})
		}
	}
	if prof.StorageTestPath != "" && !hasDiagStoragePathEnv {
		envVars = append(envVars, corev1.EnvVar{
			Name:  diagStoragePathEnvVar,
			Value: prof.StorageTestPath,
		})
	}
	return envVars
}

// buildDiagnosticJob renders a Job pinned to the target Node via required
// NodeAffinity (rather than PodSpec.NodeName) so kube-scheduler queues the Pod
// cleanly until existing workloads finish releasing GPUs.
func (r *NodeReportReconciler) buildDiagnosticJob(report *nhv1alpha1.NodeReport, namespace, name string, prof DiagnosticProfileConfig) *batchv1.Job {
	var containerCmd, containerArgs []string
	if len(prof.Args) > 0 || len(prof.Command) > 1 {
		containerCmd = prof.Command
		containerArgs = prof.Args
	} else {
		cmd := prof.Command
		if len(cmd) == 0 {
			cmd = DefaultDiagnosticCommand()
		}
		containerCmd = []string{"/bin/sh", "-c", strings.Join(cmd, "\n")}
	}
	timeout := resolveDiagnosticJobDeadline(report.Spec.Action, prof)
	tolerations := make([]corev1.Toleration, 0, 3+len(r.ExtraTolerationKeys))
	tolerations = append(tolerations,
		corev1.Toleration{Key: r.suspectedKey(), Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
		corev1.Toleration{Key: r.unhealthyKey(), Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
		corev1.Toleration{Key: r.standbyKey(), Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
	)
	for _, k := range r.ExtraTolerationKeys {
		tolerations = append(tolerations, corev1.Toleration{
			Key: k, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
		})
	}
	resources := corev1.ResourceRequirements{}
	if prof.GPUCount > 0 || len(prof.ExtraResources) > 0 {
		ensureResourceMaps(&resources)
	}
	if prof.GPUCount > 0 {
		accelRes := prof.AcceleratorResource
		if accelRes == "" {
			accelRes = DefaultAcceleratorResource
		}
		resName := corev1.ResourceName(accelRes)
		qty := *resource.NewQuantity(int64(prof.GPUCount), resource.DecimalSI)
		resources.Requests[resName] = qty
		resources.Limits[resName] = qty.DeepCopy()
	}
	for k, v := range prof.ExtraResources {
		resources.Requests[k] = v.DeepCopy()
		resources.Limits[k] = v.DeepCopy()
	}
	applyDiagnosticResourceLimits(&resources, prof)

	volumes, volumeMounts := buildDiagnosticVolumes(prof)
	envVars := buildDiagnosticEnv(prof)

	capabilities := &corev1.Capabilities{
		Drop: []corev1.Capability{"ALL"},
	}
	if prof.AllowIPCLock {
		capabilities.Add = []corev1.Capability{"IPC_LOCK"}
	}

	var pullSecrets []corev1.LocalObjectReference
	for _, secretName := range prof.ImagePullSecrets {
		if trimmed := strings.TrimSpace(secretName); trimmed != "" {
			pullSecrets = append(pullSecrets, corev1.LocalObjectReference{Name: trimmed})
		}
	}

	var runtimeClassName *string
	if rc := strings.TrimSpace(prof.RuntimeClassName); rc != "" {
		runtimeClassName = &rc
	}

	podSecurityContext := &corev1.PodSecurityContext{
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
	if prof.RunAsNonRoot {
		podSecurityContext.RunAsNonRoot = new(true)
		if prof.RunAsUser != nil && *prof.RunAsUser > 0 {
			uid := *prof.RunAsUser
			podSecurityContext.RunAsUser = &uid
		}
	}

	backoff := int32(0)
	ttl := int32(3600)
	jobLabels := map[string]string{
		ManagedByLabel: ManagedByValue,
		NodeLabel:      SafeLabelValue(report.Spec.NodeName),
		ReportLabel:    SafeLabelValue(report.Name),
	}
	reportAction := report.Spec.Action
	if reportAction == "" {
		reportAction = nhv1alpha1.ActionReport
	}
	jobAnnotations := map[string]string{
		NodeNameAnnotation:          report.Spec.NodeName,
		ReportUIDAnnotation:         string(report.UID),
		ReportActionAnnotation:      string(reportAction),
		DiagnosticProfileAnnotation: prof.Name,
	}
	return &batchv1.Job{
		Name:        name,
		Namespace:   namespace,
		Labels:      jobLabels,
		Annotations: jobAnnotations,
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			ActiveDeadlineSeconds:   &timeout,
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: jobLabels,
					Annotations: map[string]string{
						NodeNameAnnotation:  report.Spec.NodeName,
						ReportUIDAnnotation: string(report.UID),
					},
				},
				Spec: corev1.PodSpec{
					PriorityClassName:            strings.TrimSpace(prof.PriorityClassName),
					RuntimeClassName:             runtimeClassName,
					AutomountServiceAccountToken: new(false),
					EnableServiceLinks:           new(false),
					ShareProcessNamespace:        new(false),
					HostNetwork:                  prof.HostNetwork,
					ImagePullSecrets:             pullSecrets,
					SecurityContext:              podSecurityContext,
					Affinity: &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{{
									MatchExpressions: []corev1.NodeSelectorRequirement{{
										Key:      HostnameLabel,
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{report.Spec.NodeName},
									}},
								}},
							},
						},
					},
					RestartPolicy: corev1.RestartPolicyNever,
					Tolerations:   tolerations,
					Volumes:       volumes,
					Containers: []corev1.Container{{
						Name:         diagnosticContainerName,
						Image:        prof.Image,
						Command:      containerCmd,
						Args:         containerArgs,
						Env:          envVars,
						Resources:    resources,
						VolumeMounts: volumeMounts,
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false),
							ReadOnlyRootFilesystem:   new(true),
							Capabilities:             capabilities,
						},
					}},
				},
			},
		},
	}
}
