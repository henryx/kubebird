#!/bin/sh
# Tests the Helm chart against a throwaway Kind cluster (run by "make
# test-chart"): installs it with the manager image built from this
# checkout and two watched namespaces outside the release namespace, then
# checks that an Instance in a watched namespace becomes Ready (so the
# per-namespace Role works), that one in an unwatched namespace is left
# alone, that deletion completes, and that uninstalling keeps the CRD.
#
# The cluster ($KIND_CLUSTER) is created if missing and deleted at the end.
# Never point this at a real cluster.
set -eu

KIND=${KIND:-kind}
KIND_CLUSTER=${KIND_CLUSTER:-kubebird-test-chart}
HELM=${HELM:-helm}
HELM_CHART_DIR=${HELM_CHART_DIR:-dist/chart}
FIREBIRD_VERSION=${FIREBIRD_VERSION:-5.0.4}

img_repo=kubebird/operator
img_tag=test-chart
release=kubebird
release_ns=kubebird-system
watched=chart-test-watched
unwatched=chart-test-unwatched

cleanup() {
	status=$?
	if [ "$status" -ne 0 ]; then
		echo "--- test-chart failed, manager logs:"
		kubectl logs -n "$release_ns" deploy/$release-controller-manager --tail=100 || true
		kubectl get instances -A -o wide || true
	fi
	"$KIND" delete cluster --name "$KIND_CLUSTER"
	exit "$status"
}

case "$("$KIND" get clusters)" in
*"$KIND_CLUSTER"*) echo "Kind cluster '$KIND_CLUSTER' already exists, reusing it" ;;
*) "$KIND" create cluster --name "$KIND_CLUSTER" ;;
esac
trap cleanup EXIT
kubectl config use-context "kind-$KIND_CLUSTER"

make docker-build IMG="$img_repo:$img_tag"
"$KIND" load docker-image "$img_repo:$img_tag" --name "$KIND_CLUSTER"

"$HELM" lint "$HELM_CHART_DIR"

# Every watched namespace must exist before the chart creates its Role.
kubectl create namespace "$watched"
kubectl create namespace chart-test-other
kubectl create namespace "$unwatched"

"$HELM" install "$release" "$HELM_CHART_DIR" \
	--namespace "$release_ns" --create-namespace \
	--set manager.image.repository="$img_repo" \
	--set manager.image.tag="$img_tag" \
	--set-json "watchNamespaces=[\"$watched\",\"chart-test-other\"]" \
	--wait --timeout 5m

echo "--- checking WATCH_NAMESPACE and the per-namespace Roles"
env=$(kubectl get deploy -n "$release_ns" $release-controller-manager \
	-o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="WATCH_NAMESPACE")].value}')
[ "$env" = "$watched,chart-test-other" ] || { echo "WATCH_NAMESPACE = '$env'"; exit 1; }
for ns in "$watched" chart-test-other; do
	kubectl get role/$release-manager-role rolebinding/$release-manager-rolebinding -n "$ns"
done
if kubectl get role/$release-manager-role -n "$release_ns" >/dev/null 2>&1; then
	echo "the release namespace isn't watched, but has the manager Role"
	exit 1
fi

instance() {
	cat <<EOF
apiVersion: kubebird.github.io/v1
kind: Instance
metadata:
  name: chart-test
  namespace: $1
spec:
  image: firebirdsql/firebird
  version: $FIREBIRD_VERSION
  databases:
    - name: "chart.fdb"
  storage:
    primary:
      size: 1Gi
EOF
}

echo "--- reconciling an Instance in a watched namespace"
instance "$watched" | kubectl apply -f -
instance "$unwatched" | kubectl apply -f -
kubectl wait instance/chart-test -n "$watched" --for=jsonpath='{.status.phase}'=Ready --timeout=10m

echo "--- leaving the Instance in an unwatched namespace alone"
phase=$(kubectl get instance/chart-test -n "$unwatched" -o jsonpath='{.status.phase}')
[ -z "$phase" ] || { echo "unwatched Instance phase = '$phase'"; exit 1; }
if kubectl get statefulset -n "$unwatched" chart-test >/dev/null 2>&1; then
	echo "the unwatched Instance got a StatefulSet"
	exit 1
fi
kubectl delete instance/chart-test -n "$unwatched" --wait=false

echo "--- deleting the watched Instance"
kubectl delete instance/chart-test -n "$watched" --timeout=5m

echo "--- uninstalling the chart, keeping the CRD"
"$HELM" uninstall "$release" --namespace "$release_ns" --wait --timeout 5m
kubectl get crd instances.kubebird.github.io >/dev/null

echo "--- test-chart passed"
