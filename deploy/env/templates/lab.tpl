{{- if and (eq .Values.phase "ready") (eq .Values.addons "lab") }}
{{- $proxy := dict "root" . "name" "toxiproxy" "ports" (list 8474 2113) }}
{{- $worker := dict "root" . "name" "lab-worker" "replicas" 2 }}
apiVersion: v1
kind: ConfigMap
metadata:
  name: toxiproxy
  labels: {{- include "env.component" $proxy | nindent 4 }}
data:
  proxies.json: |
    [{"name":"adapter","listen":"0.0.0.0:2113","upstream":"adapter:2113","enabled":true}]
{{ include "env.addon" $proxy }}
          image: ghcr.io/shopify/toxiproxy:2.12.0
          args: [-host=0.0.0.0, -config=/config/proxies.json]
          readinessProbe:
            tcpSocket: {port: 2113}
          volumeMounts:
            - {name: config, mountPath: /config}
      volumes:
        - {name: config, configMap: {name: toxiproxy}}
{{ include "env.addon" $worker }}
          image: {{ printf "%s:%s" (ternary "kcli" "factena-cli" (hasPrefix "kurrentdb-adapter:kcli-" .Values.image)) (last (splitList ":" .Values.image)) | quote }}
          imagePullPolicy: Never
          # Do not invoke either lab entry point, including after a restart.
          command: [node, -e, "setInterval(() => {}, 60000)"]
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: lab-worker
  labels: {{- include "env.component" $worker | nindent 4 }}
spec:
  podSelector:
    matchLabels: {{- include "env.component" $worker | nindent 6 }}
  policyTypes: [Ingress]
  ingress: []
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: toxiproxy
  labels: {{- include "env.component" $proxy | nindent 4 }}
spec:
  podSelector:
    matchLabels: {{- include "env.component" $proxy | nindent 6 }}
  policyTypes: [Ingress, Egress]
  ingress:
    - from:
        - podSelector:
            matchLabels: {{- include "env.component" $worker | nindent 14 }}
      ports: [{protocol: TCP, port: 2113}, {protocol: TCP, port: 8474}]
  egress:
    - to:
        - podSelector:
            matchLabels: {{- include "env.adapter" . | nindent 14 }}
      ports: [{protocol: TCP, port: 2113}]
    - to:
        - namespaceSelector:
            matchLabels: {kubernetes.io/metadata.name: kube-system}
          podSelector:
            matchLabels: {k8s-app: kube-dns}
      ports: [{protocol: UDP, port: 53}, {protocol: TCP, port: 53}]
{{- end }}
