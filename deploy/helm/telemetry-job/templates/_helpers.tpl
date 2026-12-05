{{- define "telemetry-job.name" -}}
{{- printf "telemetry-%s" .Values.job | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "telemetry-job.labels" -}}
app.kubernetes.io/name: {{ include "telemetry-job.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{/* true when the Rust job owns the primary output topic */}}
{{- define "telemetry-job.isPrimary" -}}
{{- if and .Values.cutover.enabled (not .Values.rollback.enabled) -}}true{{- end -}}
{{- end -}}

{{- define "telemetry-job.outputTopic" -}}
{{- if include "telemetry-job.isPrimary" . -}}
{{- .Values.kafka.outputTopic -}}
{{- else -}}
{{- printf "%s%s" .Values.kafka.outputTopic .Values.kafka.shadowSuffix -}}
{{- end -}}
{{- end -}}
