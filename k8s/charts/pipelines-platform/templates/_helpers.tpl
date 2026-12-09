{{- define "platform.labels" -}}
app.kubernetes.io/part-of: airflow-pipelines
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{- define "platform.selector" -}}
app.kubernetes.io/name: {{ . }}
{{- end -}}

{{/* PVC template shared by the stateful components. Args: (dict "root" $ "size" "1Gi") */}}
{{- define "platform.pvc" -}}
- metadata:
    name: data
  spec:
    accessModes: ["ReadWriteOnce"]
    {{- with .root.Values.global.storageClass }}
    storageClassName: {{ . }}
    {{- end }}
    resources:
      requests:
        storage: {{ .size }}
{{- end -}}

{{- define "platform.warehouseSecret" -}}
{{ .Values.warehouse.existingSecret | default "warehouse-credentials" }}
{{- end -}}

{{- define "platform.s3Secret" -}}
{{ .Values.s3.existingSecret | default "s3-credentials" }}
{{- end -}}

{{- define "platform.podSecurity" -}}
seccompProfile:
  type: RuntimeDefault
{{- end -}}
