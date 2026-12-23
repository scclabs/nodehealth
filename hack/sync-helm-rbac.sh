#!/usr/bin/env bash
set -euo pipefail

src="config/rbac/role.yaml"
dst="charts/nodehealth/templates/rbac.yaml"

# Split ClusterRole rules (first document) and Role rules (second document) from controller-gen output.
cluster_rules="$(awk '
  /^kind: ClusterRole$/ { in_cluster=1; in_role=0; show=0; next }
  /^kind: Role$/        { in_cluster=0; in_role=1; show=0; next }
  /^---$/               { in_cluster=0; in_role=0; show=0; next }
  in_cluster && /^rules:/ { show=1; next }
  in_cluster && show    { print "  " $0 }
' "$src")"

ns_rules="$(awk '
  /^kind: ClusterRole$/ { in_cluster=1; in_role=0; show=0; next }
  /^kind: Role$/        { in_cluster=0; in_role=1; show=0; next }
  /^---$/               { in_cluster=0; in_role=0; show=0; next }
  in_role && /^rules:/  { show=1; next }
  in_role && show       { print "  " $0 }
' "$src")"

rbac_tmp="$(mktemp)"
metrics_tmp="$(mktemp)"
trap 'rm -f "${rbac_tmp}" "${metrics_tmp}"' EXIT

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
  printf '%s\n' "$cluster_rules"
  cat <<'EOF'
{{- if and .Values.controller.drain .Values.controller.drain.enabled }}
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["list"]
  - apiGroups: [""]
    resources: ["pods/eviction"]
    verbs: ["create"]
{{- end }}
{{- if and .Values.controller.eventBridge .Values.controller.eventBridge.enabled }}
  - apiGroups: ["events.k8s.io"]
    resources: ["events"]
    verbs: ["get", "list", "watch"]
{{- end }}
{{- if and .Values.controller.failover .Values.controller.failover.enabled }}
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get", "list", "watch"]
{{- end }}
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
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ .Release.Name }}-nodehealth
  namespace: {{ .Release.Namespace }}
rules:
EOF
  printf '%s\n' "$ns_rules"
  cat <<'EOF'
{{- if .Values.leaderElection }}
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
{{- end }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ .Release.Name }}-nodehealth
  namespace: {{ .Release.Namespace }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ .Release.Name }}-nodehealth
subjects:
  - kind: ServiceAccount
    name: {{ .Values.serviceAccount.name }}
    namespace: {{ .Release.Namespace }}
{{- end }}
EOF
} > "${rbac_tmp}"
mv "${rbac_tmp}" "$dst"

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
} > "${metrics_tmp}"
mv "${metrics_tmp}" "$metrics_dst"
