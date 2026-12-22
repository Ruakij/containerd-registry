{{- define "containerd-registry.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "containerd-registry.fullname" -}}
{{- $name := include "containerd-registry.name" . -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "containerd-registry.scheme" -}}
{{- ternary "https" "http" (or (not (empty (.Values.tls).existingSecret)) (not (empty .Values.config.http.tls))) -}}
{{- end -}}

{{- define "containerd-registry.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "containerd-registry.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "containerd-registry.selectorLabels" -}}
app.kubernetes.io/name: {{ include "containerd-registry.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
