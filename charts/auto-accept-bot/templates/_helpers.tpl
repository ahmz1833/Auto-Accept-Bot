{{- define "auto-accept.fullname" -}}
{{- printf "%s-worker" .Release.Name | trunc 38 | trimSuffix "-" -}}
{{- end }}
{{- define "auto-accept.labels" -}}
app.kubernetes.io/name: auto-accept-bot
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}
