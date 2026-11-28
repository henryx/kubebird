{{/*
Kubebird's own helpers. Unlike the generated templates, this file survives
re-running the Kubebuilder Helm plugin (see hack/helm-chart.sh, which makes
the generated templates use them).
*/}}

{{/*
The namespaces the operator watches, comma-separated as WATCH_NAMESPACE
takes them: watchNamespaces, deduplicated, or the release namespace when
it's empty.
*/}}
{{- define "kubebird.watchNamespaces" -}}
{{- $namespaces := list }}
{{- range .Values.watchNamespaces }}
{{- $ns := trim (toString .) }}
{{- if not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $ns) }}
{{- fail (printf "watchNamespaces: %q is not a valid namespace name" $ns) }}
{{- end }}
{{- $namespaces = append $namespaces $ns }}
{{- end }}
{{- if empty $namespaces }}
{{- $namespaces = list .Release.Namespace }}
{{- end }}
{{- $namespaces | uniq | join "," }}
{{- end }}

{{/*
Fails when manager.env or manager.envOverrides sets WATCH_NAMESPACE, which
the chart always sets from watchNamespaces.
*/}}
{{- define "kubebird.checkEnv" -}}
{{- range .Values.manager.env }}
{{- if eq (toString .name) "WATCH_NAMESPACE" }}
{{- fail "manager.env: set watchNamespaces instead of WATCH_NAMESPACE" }}
{{- end }}
{{- end }}
{{- if and (kindIs "map" .Values.manager.envOverrides) (hasKey .Values.manager.envOverrides "WATCH_NAMESPACE") }}
{{- fail "manager.envOverrides: set watchNamespaces instead of WATCH_NAMESPACE" }}
{{- end }}
{{- end }}
