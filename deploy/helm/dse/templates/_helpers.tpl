{{/*
Validate coordination and state store modes.
*/}}
{{- define "dse.validateValues" -}}
{{- if and (ne .Values.coordination.mode "pg") (ne .Values.coordination.mode "k8s") -}}
{{- fail (printf "coordination.mode must be 'pg' or 'k8s', got '%s'" .Values.coordination.mode) -}}
{{- end -}}
{{- if and (ne .Values.stateStore.mode "pg") (ne .Values.stateStore.mode "doris") (ne .Values.stateStore.mode "s3") -}}
{{- fail (printf "stateStore.mode must be 'pg', 'doris', or 's3', got '%s' (a local store is per process and cannot be shared by server and workers)" .Values.stateStore.mode) -}}
{{- end -}}
{{- if eq .Values.coordination.mode "k8s" -}}
{{- if not .Values.coordination.k8s.rpcSecret.existingSecret -}}
{{- fail "coordination.k8s.rpcSecret.existingSecret is required in k8s mode" -}}
{{- end -}}
{{- if ge (int .Values.coordination.k8s.renewDeadlineSeconds) (int .Values.coordination.k8s.leaseDurationSeconds) -}}
{{- fail "coordination.k8s.renewDeadlineSeconds must be strictly less than leaseDurationSeconds" -}}
{{- end -}}
{{- end -}}
{{- if and (eq .Values.coordination.mode "k8s") (eq .Values.stateStore.mode "pg") -}}
{{- fail "stateStore.mode=pg needs coordination.mode=pg (only pg mode provides DSE_PG_URL); with coordination.mode=k8s use stateStore.mode=doris or s3" -}}
{{- end -}}
{{- if and (eq .Values.coordination.mode "k8s") (eq .Values.stateStore.mode "s3") -}}
{{- fail "stateStore.mode=s3 cannot be used with coordination.mode=k8s: the workers' shared ConfigStore lives in the Doris meta database, so with s3 every pod would keep its own config; use stateStore.mode=doris with coordination.mode=k8s, or coordination.mode=pg with s3" -}}
{{- end -}}
{{- if and (eq .Values.stateStore.mode "doris") (not .Values.secrets.doris.enabled) -}}
{{- fail "secrets.doris.enabled is required when stateStore.mode=doris (server and workers read the Doris password from it)" -}}
{{- end -}}
{{- if eq .Values.stateStore.mode "s3" -}}
{{- if not .Values.secrets.s3.existingSecret -}}
{{- fail "secrets.s3.existingSecret is required when stateStore.mode=s3" -}}
{{- end -}}
{{- if or (not .Values.secrets.s3.endpoint) (not .Values.secrets.s3.bucket) -}}
{{- fail "secrets.s3.endpoint and secrets.s3.bucket are required when stateStore.mode=s3" -}}
{{- end -}}
{{- end -}}
{{- $cookieSecure := toString .Values.server.cookieSecure -}}
{{- if and (ne $cookieSecure "") (ne $cookieSecure "true") (ne $cookieSecure "false") -}}
{{- fail (printf "server.cookieSecure must be empty, true or false, got '%s'" $cookieSecure) -}}
{{- end -}}
{{- if .Values.server.oidc.enabled -}}
{{- if not (include "dse.publicUrl" .) -}}
{{- fail "OIDC needs a public URL for its redirect URI: set server.publicUrl or server.ingress.host" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "dse.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "dse.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "dse.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "dse.labels" -}}
helm.sh/chart: {{ include "dse.chart" . }}
app.kubernetes.io/name: {{ include "dse.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "dse.selectorLabels" -}}
app.kubernetes.io/name: {{ include "dse.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "dse.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "dse.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "dse.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{- define "dse.automountSaToken" -}}
{{- if not (kindIs "invalid" .Values.serviceAccount.automountServiceAccountToken) -}}
{{- .Values.serviceAccount.automountServiceAccountToken -}}
{{- else if eq .Values.coordination.mode "k8s" -}}
true
{{- else -}}
false
{{- end -}}
{{- end -}}

{{/*
Common Downward API + coordination + stateStore environment variables shared by
server and worker pods. All credentials come strictly from SecretKeyRef.
*/}}
{{- define "dse.commonEnv" -}}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: POD_IP
  valueFrom:
    fieldRef:
      fieldPath: status.podIP
- name: DSE_COORD_MODE
  value: {{ .Values.coordination.mode | quote }}
- name: DSE_STATE_STORE_MODE
  value: {{ .Values.stateStore.mode | quote }}
{{- if eq .Values.coordination.mode "pg" }}
- name: DSE_STORE_MODE
  value: "pg"
- name: DSE_PG_URL
  valueFrom:
    secretKeyRef:
      name: {{ required "secrets.postgres.existingSecret is required in pg mode" .Values.secrets.postgres.existingSecret }}
      key: {{ .Values.secrets.postgres.urlKey }}
{{- else if eq .Values.coordination.mode "k8s" }}
- name: DSE_K8S_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: DSE_K8S_LEASE_NAME
  value: {{ .Values.coordination.k8s.leaseName | quote }}
- name: DSE_K8S_LEASE_DURATION_SECS
  value: {{ .Values.coordination.k8s.leaseDurationSeconds | quote }}
- name: DSE_K8S_RENEW_DEADLINE_SECS
  value: {{ .Values.coordination.k8s.renewDeadlineSeconds | quote }}
- name: DSE_K8S_RETRY_PERIOD_SECS
  value: {{ .Values.coordination.k8s.retryPeriodSeconds | quote }}
- name: DSE_K8S_RPC_BIND
  value: "$(POD_IP):{{ .Values.coordination.k8s.rpcPort }}"
- name: DSE_K8S_RPC_ADVERTISE_ADDR
  value: "http://$(POD_IP):{{ .Values.coordination.k8s.rpcPort }}"
- name: DSE_K8S_RPC_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ .Values.coordination.k8s.rpcSecret.existingSecret }}
      key: {{ .Values.coordination.k8s.rpcSecret.key }}
{{- end }}
{{- if eq .Values.stateStore.mode "doris" }}
{{- with .Values.stateStore.doris }}
{{- if .host }}
- name: DSE_DORIS_MYSQL_HOST
  value: {{ .host | quote }}
{{- end }}
{{- if .port }}
- name: DSE_DORIS_MYSQL_PORT
  value: {{ .port | quote }}
{{- end }}
{{- if .user }}
- name: DSE_DORIS_USER
  value: {{ .user | quote }}
{{- end }}
- name: DSE_DORIS_META_DB
  value: {{ .metaDb | default "dse_meta" | quote }}
- name: DSE_DORIS_PASSWORD_SECRET_REF
  # Passwordless Doris users are allowed (empty secret value).
  value: "env-allow-empty:DSE_DORIS_PASSWORD"
{{- end }}
{{- end }}
{{- if or .Values.secrets.s3.enabled (eq .Values.stateStore.mode "s3") }}
- name: DSE_S3_ENDPOINT
  value: {{ .Values.secrets.s3.endpoint | quote }}
- name: DSE_S3_BUCKET
  value: {{ .Values.secrets.s3.bucket | quote }}
- name: DSE_S3_REGION
  value: {{ .Values.secrets.s3.region | quote }}
- name: DSE_S3_PATH_STYLE
  value: {{ .Values.secrets.s3.pathStyle | quote }}
- name: DSE_S3_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.s3.existingSecret }}
      key: {{ .Values.secrets.s3.accessKeyKey }}
- name: DSE_S3_SECRET_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.s3.existingSecret }}
      key: {{ .Values.secrets.s3.secretKeyKey }}
{{- end }}
{{- end -}}

{{/*
Public URL of the console: server.publicUrl, else derived from the ingress host and TLS.
*/}}
{{- define "dse.publicUrl" -}}
{{- if .Values.server.publicUrl -}}
{{- .Values.server.publicUrl -}}
{{- else if and .Values.server.ingress.enabled .Values.server.ingress.host -}}
{{- if .Values.server.ingress.tls.enabled -}}https://{{- else -}}http://{{- end -}}{{ .Values.server.ingress.host }}
{{- end -}}
{{- end -}}

{{/*
OIDC role map rendered as "value=role,value=role" (order is precedence).
*/}}
{{- define "dse.oidcRoleMap" -}}
{{- $out := list -}}
{{- range .Values.server.oidc.roleMap -}}
{{- $out = append $out (printf "%s=%s" .value .role) -}}
{{- end -}}
{{- join "," $out -}}
{{- end -}}
