#!/bin/sh
# Post-processes the Helm chart the Kubebuilder helm/v2-alpha plugin
# generates (run by "make helm-chart", right after the plugin), so the
# operator can watch the namespaces listed in the chart's watchNamespaces
# value rather than only the release namespace:
#
# - the manager Deployment's WATCH_NAMESPACE comes from watchNamespaces
#   (the kubebird.watchNamespaces helper in templates/_kubebird.tpl);
# - the manager Role and RoleBinding (generated from the controller's
#   namespaced RBAC markers) are rendered once per watched namespace.
#
# The plugin regenerates these templates on every run, but keeps
# values.yaml, Chart.yaml and templates of our own (_kubebird.tpl), so the
# changes are re-applied here each time. The script fails, rather than
# guessing, if a template no longer has the shape it expects.
set -eu

chart=${1:-dist/chart}
marker='Post-processed by hack/helm-chart.sh'
trap 'rm -f "$chart"/templates/*/*.tmp' EXIT

fail() {
	echo "helm-chart.sh: $*" >&2
	exit 1
}

# processed reports whether file was already post-processed.
processed() {
	grep -q "$marker" "$1"
}

# per_namespace renders the namespaced RBAC template file once per
# watched namespace: its metadata.namespace (the first namespace line;
# a RoleBinding's subject keeps the release namespace) becomes the
# namespace, and "with $" keeps the root context for the rest.
per_namespace() {
	file=$chart/templates/rbac/$1
	[ -f "$file" ] || fail "$file not found"
	processed "$file" && return
	grep -q '^  namespace: {{ .Release.Namespace }}$' "$file" || fail "$file: no release namespace in its metadata"
	tmp=$file.tmp
	{
		echo "{{- /* $marker: one per watched namespace */}}"
		echo '{{- range $ns := splitList "," (include "kubebird.watchNamespaces" .) }}'
		echo '{{- with $ }}'
		echo '---'
		awk '!done && $0 == "  namespace: {{ .Release.Namespace }}" { print "  namespace: {{ $ns }}"; done = 1; next } { print }' "$file"
		echo '{{- end }}'
		echo '{{- end }}'
	} >"$tmp"
	mv "$tmp" "$file"
}

# watch_namespace_env replaces the manager container's env block (from
# "env:" up to "image:") with WATCH_NAMESPACE from watchNamespaces,
# followed by manager.env and manager.envOverrides as the generated block
# rendered them.
watch_namespace_env() {
	file=$chart/templates/manager/manager.yaml
	[ -f "$file" ] || fail "$file not found"
	processed "$file" && return
	tmp=$file.tmp
	{
		echo "{{- /* $marker: WATCH_NAMESPACE from watchNamespaces */}}"
		awk '
			$0 == "        env:" && !replaced {
				print
				print "        {{- include \"kubebird.checkEnv\" . }}"
				print "        - name: WATCH_NAMESPACE"
				print "          value: {{ include \"kubebird.watchNamespaces\" . | quote }}"
				print "        {{- with .Values.manager.env }}"
				print "        {{- toYaml . | nindent 8 }}"
				print "        {{- end }}"
				print "        {{- if kindIs \"map\" .Values.manager.envOverrides }}"
				print "        {{- range $k, $v := .Values.manager.envOverrides }}"
				print "        - name: {{ $k }}"
				print "          value: {{ $v | quote }}"
				print "        {{- end }}"
				print "        {{- end }}"
				skipping = 1
				replaced = 1
				next
			}
			skipping && /^        image: / { skipping = 0 }
			!skipping { print }
			END { if (!replaced || skipping) exit 1 }
		' "$file" || fail "$file: no env block followed by image"
	} >"$tmp"
	mv "$tmp" "$file"
}

[ -f "$chart/templates/_kubebird.tpl" ] || fail "$chart/templates/_kubebird.tpl not found"
per_namespace manager-role.yaml
per_namespace manager-rolebinding.yaml
watch_namespace_env
