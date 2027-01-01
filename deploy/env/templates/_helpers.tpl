{{- define "env.labels" -}}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/name: kcli-env
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
kcli.backend: {{ .Values.backend }}
{{- end }}

{{- define "env.database" -}}
{{ include "env.labels" . }}
app.kubernetes.io/component: database
{{- end }}

{{- define "env.adapter" -}}
{{ include "env.labels" . }}
app.kubernetes.io/component: adapter
{{- end }}

{{- define "env.password" -}}
- name: POSTGRES_PASSWORD
  valueFrom:
    secretKeyRef: {name: database-password, key: password}
{{- end }}
