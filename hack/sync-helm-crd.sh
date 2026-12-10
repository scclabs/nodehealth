#!/usr/bin/env bash
set -euo pipefail

crd_dir="config/crd/bases"
dst="charts/nodehealth/templates/crd.yaml"

shopt -s nullglob
crd_files=()
while IFS= read -r f; do
  crd_files+=("$f")
done < <(LC_ALL=C ls -1 "${crd_dir}"/*.yaml)

if [ "${#crd_files[@]}" -eq 0 ]; then
  echo "No CRD files found in ${crd_dir}" >&2
  exit 1
fi

{
  echo '{{- if .Values.crds.install }}'
  first=1
  for src in "${crd_files[@]}"; do
    ver="$(sed -n 's/^    controller-gen\.kubebuilder\.io\/version: //p' "$src" | head -n1)"
    ver="${ver:-v0.22.0}"
    name="$(awk '
      /^metadata:/ { in_meta=1; next }
      /^spec:/     { in_meta=0 }
      in_meta && /^  name: / { print $2; exit }
    ' "$src")"
    if [ -z "$name" ]; then
      echo "Failed to extract metadata.name from ${src}" >&2
      exit 1
    fi
    if [ "$first" -eq 0 ]; then
      echo '---'
    fi
    first=0
    cat <<EOF
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: ${name}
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
  done
  echo '{{- end }}'
} > "${dst}.tmp"
mv "${dst}.tmp" "$dst"
