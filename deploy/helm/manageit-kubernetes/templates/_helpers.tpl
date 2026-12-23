{{- define "manageit.labels" -}}
app.kubernetes.io/part-of: manageit-kubernetes
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "manageit.secretName" -}}
{{- .Values.existingSecret | default "manageit" }}
{{- end }}

{{- define "manageit.apiEnv" -}}
- name: MANAGEIT_TOKEN
  valueFrom:
    secretKeyRef: {name: {{ include "manageit.secretName" . }}, key: token}
- name: MANAGEIT_PROJECT
  valueFrom:
    secretKeyRef: {name: {{ include "manageit.secretName" . }}, key: project}
- name: MANAGEIT_REQUESTS_PER_MINUTE
  value: {{ .Values.requestsPerMinute | quote }}
{{- with .Values.apiUrl }}
- name: MANAGEIT_API_URL
  value: {{ . | quote }}
{{- end }}
{{- end }}

{{- define "manageit.restricted" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end }}
