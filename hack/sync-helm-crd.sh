#!/usr/bin/env bash
set -euo pipefail

src="config/crd/bases/nodehealth.scclabs.dev_nodereports.yaml"
dst="charts/nodehealth/templates/crd.yaml"

ver="$(sed -n 's/^    controller-gen\.kubebuilder\.io\/version: //p' "$src" | head -n1)"
ver="${ver:-v0.22.0}"
{
  echo '{{- if .Values.crds.install }}'
  cat <<EOF
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: nodereports.nodehealth.scclabs.dev
  labels:
    app.kubernetes.io/name: nodehealth
    app.kubernetes.io/part-of: nodehealth
  annotations:
    controller-gen.kubebuilder.io/version: ${ver}
    {{- if .Values.crds.keep }}
    helm.sh/resource-policy: keep
    {{- end }}
EOF
  sed -n '/^spec:/,$p' "$src"
  echo '{{- end }}'
} > "$dst"
