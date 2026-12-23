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

{{/* GOMEMLIMIT: goMemLimit, else 70% of the memory limit, which leaves room for
kernel socket buffers and other memory the Go runtime does not count. Empty
without a limit, or with one in a unit not listed here. */}}
{{- define "containerd-registry.goMemLimit" -}}
{{- $limit := ((.Values.resources).limits).memory -}}
{{- if .Values.goMemLimit -}}
{{- if kindIs "float64" .Values.goMemLimit -}}
{{- printf "%.0f" .Values.goMemLimit -}}
{{- else -}}
{{- .Values.goMemLimit -}}
{{- end -}}
{{- else if $limit -}}
{{- $quantity := toString $limit -}}
{{- if kindIs "float64" $limit -}}
{{- $quantity = printf "%.0f" $limit -}}
{{- end -}}
{{- $number := regexFind "^[0-9]*[.]?[0-9]+" $quantity -}}
{{- $unit := trimPrefix $number $quantity -}}
{{- $units := dict "" 1 "k" 1000 "M" 1000000 "G" 1000000000 "T" 1000000000000 "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 "Ti" 1099511627776 -}}
{{- if and $number (hasKey $units $unit) -}}
{{- printf "%.0f" (floor (mulf $number (get $units $unit) 0.7)) -}}
{{- end -}}
{{- end -}}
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
