# Release and publishing

## Release/publishing

Kubebird publishes two kinds of builds from GitHub Actions: versioned releases, cut by pushing a
tag, and a rolling development image that follows `main`. Both are published to quay.io, and
neither is published unless every test suite passes on the commit first. The fencing sidecar has an
image and versions of its own. This document describes the workflows, what gates them, where the
images and the Helm chart go, and why the chart is pushed with `oras` rather than `helm push`.

### Two triggers

`.github/workflows/release.yml` runs only when a tag matching `[0-9]+.[0-9]+.[0-9]+` is pushed,
such as `0.5.0` (no `v` prefix). It builds the manager image twice and pushes it to
`quay.io/kubebird/operator`, tagged with the version and as `latest`. It renders
`dist/install.yaml` with `make build-installer` pointing at the versioned image, packages the Helm
chart (see "The Helm chart" below), and creates a GitHub Release with generated release notes and
two attachments: `dist/install.yaml` and the packaged chart, `kubebird-<version>.tgz`.

`.github/workflows/dev-image.yml` runs on every push to `main` and only builds and pushes
`quay.io/kubebird/operator:dev`. There is no versioned tag, no `latest` and no GitHub Release: the
`:dev` image is a rolling build that tracks `main`, for testing changes that haven't been released.
A chart installed from a checkout runs this image by default (see
[helm-chart.md](helm-chart.md#generated-and-owned-files)).

Both workflows log in to quay.io with the `QUAY_USERNAME` and `QUAY_PASSWORD` repository secrets,
a robot account (or user) name and its token.

### The fencing sidecar's image

The fencing sidecar ([replication.md](replication.md), "Fencing: the sidecar and the server wrapper")
has an image of its own, `quay.io/kubebird/fence`, versioned apart from the operator (tags decided on
2026-12-26): a new sidecar restarts every Firebird pod running one, so it must only change when its
code does.

- **Versions.** `.github/workflows/release-fence.yml` runs when a `fence-X.Y.Z` tag is pushed, and
  publishes `quay.io/kubebird/fence:X.Y.Z`. `release.yml` only matches plain `X.Y.Z` tags, so neither
  starts the other. There is no `latest` and no GitHub Release: only the operator uses the image, by
  the version it names, so a sidecar release must be cut before the operator release that uses it.
- **`:dev`.** The `dev-image-fence` job of `dev-image.yml` publishes it on a push to `main` that
  changes `cmd/fence`, `internal/fence`, `Dockerfile.fence`, `go.mod` or `go.sum`, comparing every
  commit of the push. It's a job there, not a workflow with a `paths` filter, so a push to `main`
  doesn't run lint and the tests twice. If that run fails before the job, re-run it: a later push that
  doesn't touch the sidecar won't publish it.

Both wait for the same four test workflows as the operator's: the e2e suite runs the sidecar, built
from the same commit, under the name the operator runs. That is the image `fence.DefaultImage` names
(`internal/fence`), `1.0.0` since 2026-12-27: **an operator release must name a released version
there**. So a sidecar change on `main` reaches the operator, its `:dev` image included, only once a new
`fence-X.Y.Z` is released and named there: until then the e2e suite tests that change, but the
operator runs the older image. An operator change that needs it must therefore wait for that release.
The `fence` repository must exist on quay.io, and the robot account must be allowed to push to it.

### Gating on the test workflows

Neither operator workflow publishes anything on its own judgement. Each calls the four test workflows,
`lint.yml`, `test.yml`, `test-e2e.yml` and `test-chart.yml`, as reusable workflows
(`uses: ./.github/workflows/<name>.yml`, which works because each of them also declares the
`workflow_call` trigger), and its build and publish job declares
`needs: [lint, test, test-e2e, test-chart]`. A tag or a push to `main` that fails lint, the
unit and envtest suite, any e2e leg or the chart test therefore never reaches quay.io and never cuts
a GitHub Release. The four test workflows also trigger on their own, for pull requests and for
pushes to any branch but `main` (`branches-ignore`, which also leaves tags out, since a `push`
trigger filtered on branches never fires for tags). Pushes to `main` and release tags run them only
through `dev-image.yml` and `release.yml`: until 2026-12-18 they also triggered on every push, so
each push to `main` ran them twice, the e2e matrix included.

A change that touches only documentation (any `*.md` file, `docs/` and `LICENSE`, through
`paths-ignore`) runs nothing: neither the four test workflows on a branch push or pull request, nor
`dev-image.yml` on a push to `main`, since none of those files reach the tests or the image (the
`.dockerignore` keeps everything but the Go sources out of the build). A push that touches any other
file runs everything, as before. Release tags ignore paths, so a release always runs the full suite.
`main` has no branch protection, so a skipped workflow leaves no required check waiting.

`test-e2e.yml` runs the e2e suite as a matrix over `FIREBIRD_VERSION` (`3.0.14`, `4.0.3` and
`5.0.4`), the version most e2e specs deploy, and over the suite's two halves, the replication specs
and all the others (see "Two halves in CI" in `testing.md`), so six legs, with one Kind cluster per
leg. The matrix is
`fail-fast: false`, so one version's failure doesn't hide whether the others pass, and
`needs: test-e2e` waits for every leg. Specs that pin their own versions, such as the version
upgrades and the incremental backups, run on every leg regardless.

### Image names and IMG defaults

Local builds target the same registry by default. The Makefile's `IMG` defaults to
`quay.io/kubebird/operator:latest`, and `config/manager/kustomization.yaml`'s `images:` transform
renames the `controller` image to `quay.io/kubebird/operator` (tag `dev` as committed), so
`make build-installer` and `make docker-build docker-push` without an explicit `IMG=` also target
`quay.io/kubebird/operator`. Note that `make build-installer` (and so `make helm-chart`) rewrites
that kustomization with `IMG`, which is why `make helm-chart` is run with
`IMG=quay.io/kubebird/operator:dev` to keep the committed files unchanged.

### The Helm chart

`release.yml` packages `dist/chart` with `helm package --version <tag> --app-version <tag>`, so the
released chart's version and default image tag are both the release version, and pushes it to
`oci://quay.io/kubebird/charts` (installed with `oras-project/setup-oras`, oras 1.4.0, which logs in
with the same `QUAY_*` secrets). The `charts` repository must exist on quay.io, and the robot account
must be allowed to push to it. `make install-helm`, generated by the Kubebuilder plugin, only
installs Helm when it's missing, which it isn't on GitHub's runners.

The chart is pushed with `oras` because `helm push` can't push it there: it always appends the
chart's name to the destination, so `oci://quay.io/kubebird/charts` becomes
`quay.io/kubebird/charts/kubebird`. That is what happened to 0.5.0's first release attempt, which
failed with a 401 on that repository. `oras push` writes to the exact repository instead, as
`quay.io/kubebird/charts:<version>`, using the media types `helm push` would: the config is
`Chart.yaml` converted to JSON with `yq` (`application/vnd.cncf.helm.config.v1+json`), and the single
layer is the packaged chart (`application/vnd.cncf.helm.chart.content.v1.tar+gzip`). It was
confirmed against a local registry that Helm 4 pulls and renders a chart pushed this way; `helm pull`
names the downloaded file `charts-<version>.tgz`, after the repository.
