{{- define "blinkut.labels" -}}
app.kubernetes.io/part-of: blinkut
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{- define "blinkut.dbURL" -}}
{{- $db := .db -}}
postgres://{{ $db }}:$({{ upper $db }}_DB_PASSWORD)@{{ .root.Values.infra.postgresHost }}:5432/{{ $db }}?sslmode=disable
{{- end -}}
