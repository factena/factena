{{- if and (eq .Values.phase "ready") (ne .Values.addons "none") }}
{{- $prom := dict "root" . "name" "prometheus" "ports" (list 9090) "fsGroup" 65534 }}
apiVersion: v1
kind: ConfigMap
metadata:
  name: prometheus
  labels: {{- include "env.component" $prom | nindent 4 }}
data:
  prometheus.yml: |
    global: {scrape_interval: 5s, scrape_timeout: 4s}
    scrape_configs:
      - job_name: adapter
        metrics_path: /metrics
        static_configs:
          - targets: ['adapter:2113']
{{ include "env.addon" $prom }}
          image: prom/prometheus:v3.17.0@sha256:a6f2ddb4d32d78318cb4b13444db5bc15121785be19b74599ae1067a9a20761c
          args:
            - --config.file=/etc/prometheus/prometheus.yml
            - --storage.tsdb.path=/prometheus
            - --storage.tsdb.retention.time=24h
            - --storage.tsdb.retention.size=512MB
            - --web.external-url=https://{{ .Values.host }}:8443/prometheus/
            - --web.route-prefix=/prometheus
          readinessProbe:
            httpGet: {port: 9090, path: /prometheus/-/ready}
          resources:
            limits: {cpu: 500m, memory: 512Mi}
          volumeMounts:
            - {name: config, mountPath: /etc/prometheus}
            - {name: data, mountPath: /prometheus}
      volumes:
        - {name: config, configMap: {name: prometheus}}
        - {name: data, emptyDir: {}}
{{- $grafana := dict "root" . "name" "grafana" "ports" (list 3000) "fsGroup" 472 }}
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: grafana
  labels: {{- include "env.component" $grafana | nindent 4 }}
data:
  adapter.json: |
{{ .Files.Get "files/adapter.json" | indent 4 }}
  adapter.yml: |
    apiVersion: 1
    providers:
      - name: adapter
        type: file
        editable: false
        options: {path: /etc/grafana/dashboards}
  prometheus.yml: |
    apiVersion: 1
    datasources:
      - name: Prometheus
        uid: lab-prometheus
        type: prometheus
        access: proxy
        url: http://prometheus:9090/prometheus
        isDefault: true
        editable: false
        jsonData: {httpMethod: GET, timeInterval: 5s}
{{ include "env.addon" $grafana }}
          image: grafana/grafana:13.3.3@sha256:0446304a3080a17bd1a795e37471547791d04ca3a72f40279013202e04a61e64
          readinessProbe:
            httpGet: {port: 3000, path: /grafana/api/health}
          env:
            - {name: GF_SERVER_ROOT_URL, value: "https://{{ .Values.host }}:8443/grafana/"}
            - {name: GF_SERVER_SERVE_FROM_SUB_PATH, value: "true"}
            - {name: GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH, value: /etc/grafana/dashboards/adapter.json}
            - {name: GF_AUTH_ANONYMOUS_ENABLED, value: "true"}
            - {name: GF_AUTH_ANONYMOUS_ORG_ROLE, value: Viewer}
            - {name: GF_AUTH_DISABLE_LOGIN_FORM, value: "true"}
            - {name: GF_SECURITY_DISABLE_INITIAL_ADMIN_CREATION, value: "true"}
            - {name: GF_USERS_ALLOW_SIGN_UP, value: "false"}
            - {name: GF_PLUGINS_PREINSTALL_DISABLED, value: "true"}
            - {name: GF_ANALYTICS_REPORTING_ENABLED, value: "false"}
          volumeMounts:
            - {name: data, mountPath: /var/lib/grafana}
            - {name: config, subPath: adapter.json, mountPath: /etc/grafana/dashboards/adapter.json}
            - {name: config, subPath: adapter.yml, mountPath: /etc/grafana/provisioning/dashboards/adapter.yml}
            - {name: config, subPath: prometheus.yml, mountPath: /etc/grafana/provisioning/datasources/prometheus.yml}
      volumes:
        - {name: data, emptyDir: {}}
        - {name: config, configMap: {name: grafana}}
{{- end }}
