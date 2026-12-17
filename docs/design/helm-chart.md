# Helm chart

Kubebird ships a Helm chart in `dist/chart` next to the plain manifests in `dist/install.yaml`.
Both come from the same source, the kustomize configuration under `config/`, so the chart never
describes a different operator from the one `make build-installer` produces. This document explains
how the chart is produced, which of its files may be edited by hand, what it adds on top of the
Kubebuilder output, and how it is tested.

## How the chart is produced

The chart is not written by hand. `make helm-chart` runs Kubebuilder's `helm/v2-alpha` plugin
(`kubebuilder edit --plugins=helm/v2-alpha`), which takes the manifests `make build-installer` renders
into `dist/install.yaml` and turns them into Helm templates. The `kubebuilder` binary that runs it is
pinned by `KUBEBUILDER_VERSION` in the Makefile, which must match the `cliVersion` recorded in
`PROJECT`, so the templates don't change shape from one machine to the next. Since the plugin
rebuilds `dist/install.yaml` with the `IMG` image along the way, run it as
`make helm-chart IMG=quay.io/kubebird/operator:dev` to keep the committed `dist/install.yaml`.

The plugin's output alone can't express what Kubebird needs (see "Watched namespaces" below), so
`make helm-chart` then runs `hack/helm-chart.sh` over the generated templates. The script is
idempotent: it stamps each template it has processed with a `Post-processed by hack/helm-chart.sh`
comment and skips it on a later run. It also refuses to guess. If a template no longer has the shape
it expects, which is likely after a plugin upgrade, it fails with the file at fault instead of
producing a chart that silently does something else.

Whenever an RBAC marker, the CRD or anything under `config/` changes, run `make helm-chart` again and
commit the result together with the change. CI enforces this: `test-chart.yml` regenerates the chart
and fails if `git diff` finds any difference in `dist/chart`.

## Generated and owned files

Because the plugin regenerates every template on each run, the files in `dist/chart` fall into two
groups. Everything under `dist/chart/templates/`, except `_kubebird.tpl`, is generated, and so is
`.helmignore`: a change made to them by hand is lost on the next `make helm-chart`. A change to one
of them belongs either in `config/` and the RBAC markers, where the plugin takes its input from, or
in `hack/helm-chart.sh`, which edits its output. The one exception is `templates/_helpers.tpl`: the
plugin creates it on its first run and leaves an existing copy alone afterwards. Kubebird hasn't
changed it, so its helpers keep the plugin's `kubebuilder.` prefix.

The files Kubebird owns, which the plugin never overwrites, are `Chart.yaml`, `values.yaml`,
`templates/_kubebird.tpl` and `hack/helm-chart.sh`. `Chart.yaml` names the chart `kubebird`, rather
than after `PROJECT`'s `projectName` (`kubebuilder`, which can't be edited). In the repository it
carries `version: 0.0.0-dev` and `appVersion: dev`, so installing the chart from a checkout runs the
`quay.io/kubebird/operator:dev` image, the rolling build of `main`, which matches the CRD that
checkout carries. The release workflow packages it with the release tag as both version and
appVersion (see [release.md](release.md)). `values.yaml` no longer has the plugin's
`rbac.namespaced` value: no template here reads it, since the controller's RBAC markers are
namespaced and the plugin therefore always emits a `Role`. `templates/_kubebird.tpl` holds the
chart's own helpers, described below.

## Watched namespaces

The operator only manages `Instance`s in the namespaces listed in its `WATCH_NAMESPACE` variable,
and only has permissions there through a namespaced `Role` (see "Namespace scoping" in `CLAUDE.md`).
The kustomize install ties both to `kubebird-system`. The chart instead adds its own value,
`watchNamespaces`, a list of namespace names: left empty, the operator watches the release namespace
only.

Two helpers in `templates/_kubebird.tpl` implement it. `kubebird.watchNamespaces` turns the value
into the comma-separated list `WATCH_NAMESPACE` expects. It checks each name is a valid namespace
name, drops duplicates, and falls back to the release namespace when the list is empty.
`kubebird.checkEnv` fails the render if `manager.env` or `manager.envOverrides` tries to set
`WATCH_NAMESPACE` itself, since the chart always sets it from `watchNamespaces`.

`hack/helm-chart.sh` wires those helpers into the generated templates in two places. It wraps
`manager-role.yaml` and `manager-rolebinding.yaml` in a `range` over the watched namespaces, so the
manager's Role and RoleBinding are rendered once in each of them. Inside the loop, `with $` restores
the chart's root context, so the rest of the generated template renders as it did before, and only
the object's own `metadata.namespace` changes: the RoleBinding's subject, the operator's
ServiceAccount, stays in the release namespace. In the manager Deployment, it replaces the
container's `env:` block with `WATCH_NAMESPACE` from `kubebird.watchNamespaces`, followed by
`manager.env` and `manager.envOverrides` rendered the way the generated block rendered them. Since
each watched namespace receives a Role, it has to exist before the chart is installed or upgraded.
The release namespace may be listed too, but it doesn't get a Role unless it is.

## Keeping the CRD on uninstall

The chart installs the `Instance` CRD as a template, with `crd.keep: true` in `values.yaml`, which
annotates it `helm.sh/resource-policy: keep`. `helm uninstall` therefore never deletes the CRD.
Deleting it would delete every `Instance` in the cluster along with it, so removing the operator and
removing the databases it manages stay two separate, deliberate steps.

## Testing

`make test-chart` runs `hack/test-chart.sh`, which CI runs as part of `test-chart.yml` after the
sync check described above. It creates a throwaway Kind cluster (`$KIND_CHART_CLUSTER`, default
`kubebird-test-chart`, deleted at the end), builds the manager image from the checkout and loads it
into the cluster, runs `helm lint`, and installs the chart into `kubebird-system` with two watched
namespaces, neither of them the release namespace.

It then checks the result from the outside. The manager's `WATCH_NAMESPACE` must list exactly the
two watched namespaces, each of them must have the manager Role and RoleBinding, and the release
namespace, which isn't watched, must have no Role. An `Instance` applied in a watched namespace must
reach the `Ready` phase (Firebird `5.0.4`, or `FIREBIRD_VERSION`), which proves the per-namespace
Role grants everything the reconcile needs. An identical `Instance` in an unwatched namespace must be
left alone, with no status and no StatefulSet. Finally the watched `Instance` is deleted, the chart
is uninstalled, and the CRD must still be there. If any step fails, the script prints the manager's
logs and every `Instance` before deleting the cluster.
