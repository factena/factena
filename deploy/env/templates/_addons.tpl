{{- define "env.component" -}}
{{ include "env.labels" .root }}
app.kubernetes.io/component: {{ .name }}
{{- end }}

{{- define "env.addon" -}}
{{- $labels := include "env.component" . }}
{{- if .ports }}
---
apiVersion: v1
kind: Service
metadata:
  name: {{ .name }}
  labels: {{- $labels | nindent 4 }}
spec:
  selector: {{- $labels | nindent 4 }}
  ports:
    {{- range .ports }}
    - {name: tcp-{{ . }}, port: {{ . }}}
    {{- end }}
{{- end }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .name }}
  labels: {{- $labels | nindent 4 }}
spec:
  replicas: {{ default 1 .replicas }}
  strategy: {type: Recreate}
  selector:
    matchLabels: {{- $labels | nindent 6 }}
  template:
    metadata:
      labels: {{- $labels | nindent 8 }}
    spec:
      automountServiceAccountToken: false
      enableServiceLinks: false
      {{- if .fsGroup }}
      securityContext: {fsGroup: {{ .fsGroup }}}
      {{- end }}
      containers:
        - name: {{ .name }}
          securityContext:
            allowPrivilegeEscalation: false
            capabilities: {drop: [ALL]}
{{- end }}
