#!/usr/bin/env bash
set -euo pipefail

src="config/rbac/role.yaml"
dst="charts/nodehealth/templates/rbac.yaml"

rules="$(sed -n '/^rules:/,$p' "$src" | tail -n +2 | sed 's/^/  /')"

{
  cat <<'EOF'
{{- if .Values.serviceAccount.create }}
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ .Values.serviceAccount.name }}
  namespace: {{ .Release.Namespace }}
{{- end }}
---
{{- if .Values.rbac.create }}
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ .Release.Name }}-nodehealth
rules:
EOF
  printf '%s\n' "$rules"
  cat <<'EOF'
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ .Release.Name }}-nodehealth
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ .Release.Name }}-nodehealth
subjects:
  - kind: ServiceAccount
    name: {{ .Values.serviceAccount.name }}
    namespace: {{ .Release.Namespace }}
{{- end }}
EOF
} > "${dst}.tmp"
mv "${dst}.tmp" "$dst"

metrics_src="config/rbac/metrics_auth_role.yaml"
metrics_dst="charts/nodehealth/templates/metrics-auth-rbac.yaml"
metrics_rules="$(sed -n '/^rules:/,$p' "$metrics_src" | tail -n +2 | sed 's/^/  /')"

{
  cat <<'EOF'
{{- if and .Values.rbac.create .Values.metrics.enabled .Values.metrics.secure }}
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ .Release.Name }}-nodehealth-metrics-auth
rules:
EOF
  printf '%s\n' "$metrics_rules"
  cat <<'EOF'
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ .Release.Name }}-nodehealth-metrics-auth
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ .Release.Name }}-nodehealth-metrics-auth
subjects:
  - kind: ServiceAccount
    name: {{ .Values.serviceAccount.name }}
    namespace: {{ .Release.Namespace }}
{{- end }}
EOF
} > "${metrics_dst}.tmp"
mv "${metrics_dst}.tmp" "$metrics_dst"
