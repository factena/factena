{{- if and (eq .Values.phase "ready") (ne .Values.addons "none") }}
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: monitoring
  labels: {{- include "env.component" (dict "root" . "name" "monitoring") | nindent 4 }}
  annotations:
    traefik.ingress.kubernetes.io/router.entrypoints: websecure
    traefik.ingress.kubernetes.io/router.tls: "true"
spec:
  ingressClassName: traefik
  tls:
    - hosts: [{{ .Values.host | quote }}]
      secretName: kcli-tls
  rules:
    - host: {{ .Values.host | quote }}
      http:
        paths:
          - path: /grafana/
            pathType: Prefix
            backend:
              service: {name: grafana, port: {number: 3000}}
          - path: /prometheus/
            pathType: Prefix
            backend:
              service: {name: prometheus, port: {number: 9090}}
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: adapter-addons
  labels: {{- include "env.component" (dict "root" . "name" "adapter-addons") | nindent 4 }}
spec:
  podSelector:
    matchLabels: {{- include "env.adapter" . | nindent 6 }}
  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector:
            matchLabels: {{- include "env.component" (dict "root" . "name" "prometheus") | nindent 14 }}
        {{- if eq .Values.addons "lab" }}
        - podSelector:
            matchLabels: {{- include "env.component" (dict "root" . "name" "toxiproxy") | nindent 14 }}
        {{- end }}
      ports: [{protocol: TCP, port: 2113}]
{{- range $name, $port := dict "grafana" 3000 "prometheus" 9090 }}
{{- $labels := include "env.component" (dict "root" $ "name" $name) }}
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ $name }}
  labels: {{- $labels | nindent 4 }}
spec:
  podSelector:
    matchLabels: {{- $labels | nindent 6 }}
  policyTypes: [Ingress]
  ingress:
    - from:
        - namespaceSelector:
            matchLabels: {kubernetes.io/metadata.name: kube-system}
          podSelector:
            matchLabels: {app.kubernetes.io/name: traefik}
        {{- if eq $name "prometheus" }}
        - podSelector:
            matchLabels: {{- include "env.component" (dict "root" $ "name" "grafana") | nindent 14 }}
        {{- end }}
      ports: [{protocol: TCP, port: {{ $port }}}]
{{- end }}
{{- end }}
