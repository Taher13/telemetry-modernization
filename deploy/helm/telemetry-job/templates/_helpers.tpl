{{- define "telemetry-job.fullname" -}}
{{- printf "%s-%s" .Values.job .Values.implementation | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "telemetry-job.labels" -}}
app.kubernetes.io/name: telemetry-job
app.kubernetes.io/instance: {{ include "telemetry-job.fullname" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
telemetry.example/job: {{ .Values.job }}
telemetry.example/implementation: {{ .Values.implementation }}
{{- end -}}

{{- define "telemetry-job.outputTopic" -}}
{{- if and .Values.shadow.enabled (not .Values.cutover.enabled) -}}
{{- printf "%s%s" .Values.kafka.outputTopic .Values.shadow.topicSuffix -}}
{{- else -}}
{{- .Values.kafka.outputTopic -}}
{{- end -}}
{{- end -}}
