# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project overview

Kubebird is a Kubernetes operator, scaffolded with Kubebuilder v4 (go.kubebuilder.io/v4, single-group layout), that installs and manages [Firebird RDBMS](https://firebirdsql.org/) instances via a namespaced `Instance` custom resource in API group `kubebird.github.io/v1`.

`InstanceSpec` (`api/v1/instance_types.go`) and the `Reconcile()` loop (`internal/controller/instance_controller.go`) implement the shape documented in README.md:

```yaml
apiVersion: kubebird.github.io/v1
kind: Instance
metadata:
  name: test
spec:
  image: firebirdsql/firebird
  version: 3.0.14
  databases:
    - name: "instance.fdb"
      shadow: false
      owner: exampleUser # need to be declared in authentication section. if not specified, default is sysdba
      pageSize: 8192 # defaults to 8192; one of 4096, 8192, 16384
      charset: UTF8 # defaults to UTF8
      collation: UTF8 # defaults to UTF8
    - name: "shadowed.fdb"
      alias: "enforced" # if not specified, uses database name as alias
      shadow: true
  service:
    type: ClusterIP
    port: 3050 # port the Service exposes the instance on; defaults to 3050
  storage:
    primary:
      class: "" # if empty, uses the default storage class
      size: 3Gi
    shadow: # can be omitted if no database below has "shadow: true"
      class: ""
      size: 3Gi
  replicas: 1 # read-only replicas, not counting the primary; 0 or omitted disables replication. needs Firebird 4.0+, up to 8. each is seeded from the primary, which restarts and serves nothing while its databases are copied
  replication: # optional; only used when replicas > 0
    mode: sync # sync (primary pushes every change to each replica, default) or async (journal shipping over an RWX volume). can't change while replicas > 0
    storage: # each replica's data PVC; defaults to storage.primary
      class: ""
      size: 3Gi
    service: # the "<name>-ro" Service, load-balancing across the replicas
      type: ClusterIP
      port: 3050
    failover: # optional; today a failed primary is only reported, no replica is promoted yet
      enabled: true # defaults to true; false when the replicas only scale reads
      after: 5m # how long the primary may be not ready before it has failed; at least 1m, defaults to 5m
    async: # required with mode: async, refused otherwise
      archiveTimeoutSeconds: 60 # seconds before a partial journal segment is archived; defaults to 60
      maxPendingSegments: 64 # journal segments (up to 16MiB each) that may wait on the primary's volume while the replication volume is unavailable; past it, replicas are seeded again. defaults to 64
      storage: # the "<name>-replication" PVC; its storage class must support ReadWriteMany
        class: ""
        size: 5Gi
  affinity: # optional corev1.Affinity, copied as is into the Firebird pods; changing it restarts them
    podAntiAffinity: # e.g. keep the primary and the replicas on different nodes
      preferredDuringSchedulingIgnoredDuringExecution:
        - weight: 100
          podAffinityTerm:
            topologyKey: kubernetes.io/hostname
            labelSelector:
              matchLabels: # select on both labels: the instance label alone also matches the scheduled backup Jobs' pods
                kubebird.github.io/instance: test
                app.kubernetes.io/component: firebird
  authentication: # optional; if omitted, a "<name>-user-sysdba" secret is generated
    sysdba:
      secretRef: "" # if empty, defaults to "<name>-user-sysdba"
    exampleUser: # any other key is a regular user
      secretRef: "" # if empty, defaults to "<name>-user-exampleuser", generated
  backup: # backup section
    enabled: true # enable or disable backup
    image: firebirdsql/firebird:3.0.14 # uses a specific image (default is the same image used for instance)
    backupOnDelete: true # if enabled, execute a last backup using gbak in configured destinations when CR is deleted. default is true
    compress: false # compress backup using gzip command. default is false
    source: primary # where scheduled backups (retention) are taken from: primary (default) or replica (a read-only replica through "<name>-ro", falling back to the primary when replicas is 0 or none answers). replica needs mode.type logical
    mode: # how scheduled backups (retention) are taken; the backupOnDelete backup is always made with gbak
      type: logical # can be logical with gbak or physical with nbackup. default is logical
      incremental: false # only when backup is physical: keep a pool of a level 0 backup plus level 1 incrementals, starting a new pool (and deleting the old one) once the level 0 is older than the retention. allows only one retention frequency. default is false
    destinations:
      - local: # use a dedicated PVC; whenever a local entry is present, deletion always backs up and preserves the PVC
          storage:
            class: ""
            size: 3Gi
      - s3: # optional; backs up to an S3-compatible bucket as plain objects, with the AWS CLI: copies the local entry's backups, or, without a local entry, streams every backup into it
          endpoint: "" # host[:port] or http(s):// URL; empty means AWS S3
          bucket: kubebird-backups # created if missing
          prefix: "" # defaults to "<namespace>/<name>"
          region: "" # signing region and bucket location; us-east-1 when empty
          forcePathStyle: false # s3.addressing_style = path; when false ("auto"), path style for a custom endpoint, virtual-hosted for AWS S3
          insecureSkipTLSVerify: false # aws --no-verify-ssl, e.g. for a self-signed certificate; plain HTTP is an http:// endpoint
          credentials:
            secretRef: "" # AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY; empty means the AWS CLI's default chain (IRSA, Pod Identity, instance profile, ...)
          image: "" # defaults to amazon/aws-cli:2.42.6
    retention: # time-based retention per frequency, as <n><unit> with unit h (hours), d (days), w (weeks), m (months), y (years). if omitted (or zero), that frequency is disabled. these backups are made with gbak, or nbackup when mode.type is physical
      hour: ""  # start every hour, e.g. "12h" deletes hourly backups older than 12 hours
      day: ""   # start at 00:00 of every day, e.g. "3d" deletes daily backups older than three days
      week: ""  # start every Sunday, e.g. "4w"
      month: "" # start first day of month, e.g. "6m"
      year: ""  # start first of January, e.g. "2y"
```

Treat the README sample as the source of truth for spec shape, and check with the user before diverging from it.

## Commands

```bash
make manifests generate   # after editing api/v1/*_types.go: regen CRDs/RBAC + DeepCopy methods
make fmt vet               # format and vet
make lint                  # golangci-lint (config: .golangci.yml; includes test/e2e via build-tags: [e2e])
make lint-fix               # golangci-lint --fix
make test                  # unit/envtest suite (runs manifests generate fmt vet setup-envtest first)
make test-e2e               # e2e suite against a Kind cluster (creates/tears down $KIND_CLUSTER, default "kubebuilder-test-e2e"); needs `kind` on PATH, else pass KIND=$PWD/bin/kind; runs with `-timeout 90m`, since the full suite outlasts go test's 10m default
make run                   # run the manager locally against the current kubeconfig context
make build-installer        # regen manifests + emit dist/install.yaml (CRD+RBAC+Deployment); IMG defaults to quay.io/kubebird/operator:latest
make docker-build-fence     # build the fencing sidecar's image (Dockerfile.fence, cmd/fence); FENCE_IMG defaults to quay.io/kubebird/fence:dev
make helm-chart             # regen dist/chart from config/ (Kubebuilder helm/v2-alpha plugin + hack/helm-chart.sh); also rewrites dist/install.yaml with IMG, so pass IMG=quay.io/kubebird/operator:dev to keep the committed one
make test-chart             # install dist/chart on a throwaway Kind cluster ($KIND_CHART_CLUSTER, default "kubebird-test-chart") and reconcile an Instance in a watched namespace (hack/test-chart.sh)
```

Run a single test (Ginkgo/Gomega BDD style, under envtest):

```bash
KUBEBUILDER_ASSETS="$(bin/setup-envtest use -p path)" go test ./internal/controller/... -run TestControllers -coverprofile cover.out
# or scope to one spec via Ginkgo focus, e.g. add an `F` prefix (FIt/FDescribe) or:
KUBEBUILDER_ASSETS="$(bin/setup-envtest use -p path)" go test ./internal/controller/... --ginkgo.focus="should reconcile the Service, ConfigMap and StatefulSet"
```

The e2e specs deploy Firebird `3.0.14` unless `FIREBIRD_VERSION` says otherwise (e.g. `FIREBIRD_VERSION=5.0.4 make test-e2e`; `firebirdVersion` in `test/e2e/instance_helpers_test.go`, with `securityDatabaseFile` deriving the matching `securityN.fdb`/`.fbk`). The version-upgrade, in-place upgrade and incremental-backup specs pin their own versions regardless, and the replication specs use 4.0.3 when `FIREBIRD_VERSION` is a 3.x release. CI runs each version in two halves by Ginkgo label: a new replication spec group needs `Label(replicationLabel)`; run one half with `E2E_LABEL_FILTER` (`'!replication'` or `'replication || manager'`).

`make test` excludes `./test/e2e/...` (`go list ./... | grep -v /e2e`). e2e tests are build-tagged `e2e` and require a Kind cluster — never point `test-e2e` at a real dev/prod cluster.

## Architecture

Standard Kubebuilder single-group layout — see `AGENTS.md` in this repo for the full scaffolding reference (file layout, marker conventions, RBAC markers, CLI commands for adding APIs/webhooks). Key points specific to this repo:

### Scaffolding commands

Recorded in `PROJECT` — never hand-edit that file either. The project was bootstrapped with `kubebuilder init --domain github.io --repo github.com/henryx/kubebird` (kubebuilder v4.15.0, single-group layout, namespaced), then the `Instance` CR was added with `kubebuilder create api --group kubebird --version v1 --kind Instance --resource --controller`. `kubebuilder edit --plugins=helm/v2-alpha` (recorded under `plugins:` in `PROJECT`) generates the Helm chart in `dist/chart`; run it through `make helm-chart`, never on its own (see "Helm chart" below). No `kubebuilder create webhook` has been run for `Instance` — `PROJECT` has no webhook entry and there's no `api/v1/instance_webhook.go`. Use the same two commands (never hand-write scaffolding) for any future API or webhook — see `AGENTS.md`'s CLI Commands Cheat Sheet for the full flag reference.

### API group wiring

`PROJECT` declares `group: kubebird`, `domain: github.io`; these compose to `kubebird.github.io`, which must stay consistent across `api/v1/groupversion_info.go` (`+groupName`), the RBAC markers in `internal/controller/instance_controller.go`, and any sample/manifest YAML. A mismatch here (e.g. a doubled `kubebird.github.io.github.io`) breaks the CRD/manifest wiring silently.

### Generated vs. owned files

`api/v1/zz_generated.deepcopy.go`, `config/crd/bases/*.yaml`, and `config/rbac/role.yaml` are produced by `make manifests generate` — never hand-edit them. `api/v1/instance_types.go` and `internal/controller/*.go` are the owned files to extend.

### Helm chart

`dist/chart` is generated by `make helm-chart` (Kubebuilder's `helm/v2-alpha` plugin, then `hack/helm-chart.sh`). Re-run it after any RBAC marker, CRD or `config/` change and commit the result: CI fails on any diff in `dist/chart`. Never hand-edit `dist/chart/templates/` (except `_kubebird.tpl`) or `.helmignore`; `Chart.yaml`, `values.yaml`, `templates/_kubebird.tpl` and `hack/helm-chart.sh` are owned. Details (`watchNamespaces`, the kept CRD, `make test-chart`): `docs/design/helm-chart.md`.

### Release/publishing

A semver tag (e.g. `0.6.0`) runs `release.yml` (image to `quay.io/kubebird/operator`, GitHub Release with `dist/install.yaml`, chart pushed with `oras` to `oci://quay.io/kubebird/charts`); every push to `main` runs `dev-image.yml` (`:dev` image). Both run only after lint, test, the e2e matrix (3.0.14, 4.0.3, 5.0.4) and the chart test pass. The fencing sidecar has its own image and versions: a `fence-X.Y.Z` tag runs `release-fence.yml` (`quay.io/kubebird/fence:X.Y.Z`), and a push to `main` changing the sidecar publishes its `:dev`. Details: `docs/design/release.md`.

### envtest CRD source

`internal/controller/suite_test.go` loads CRDs from `config/crd/bases/` for the test API server (`ErrorIfCRDPathMissing: true`), so `make manifests` must be run (and the CRD committed/present) before `make test` will pass.

### Namespace scoping

`cmd/main.go` requires a `WATCH_NAMESPACE` env var and configures the manager's cache to watch only that namespace (or comma-separated list) via `setupCacheNamespaces` — the manager will not start without it. Don't confuse this with where the operator itself runs: `config/default/kustomization.yaml` deploys the manager, RBAC and Service into the `kubebird-system` namespace (via `namespace:`/`namePrefix: kubebird-`), which must stay paired — kustomize requires `namePrefix` to match the text before the first `-` in `namespace`. The RBAC markers in `instance_controller.go` carry `namespace=kubebird-system`, so `config/rbac/role.yaml` is a `Role` in that namespace only: the kustomize install can only manage `Instance`s there (changing `WATCH_NAMESPACE` alone gets forbidden errors elsewhere). The Helm chart renders that `Role` into every namespace of its `watchNamespaces` value instead (see "Helm chart" below). The `app.kubernetes.io/name: kubebird` label/selector pair (`config/manager/manager.yaml`, `config/default/metrics_service.yaml`, `config/network-policy/allow-metrics-traffic.yaml`, `config/prometheus/monitor.yaml`) must also change together — it's how the metrics Service, NetworkPolicy and ServiceMonitor find the manager Pod.

### Logging convention

This repo follows the Kubernetes logging style guide (capitalized message, no trailing period, active/past voice, object type named explicitly) — enforced in part by the custom `logcheck` golangci-lint module in `.golangci.yml`.

## Design notes

What the controller does and why, step by step, with the Firebird behaviour each step relies on (and the images it was confirmed against) and the tests covering it, lives in `docs/design/` (index: `docs/design/README.md`). Read the relevant file before changing a feature, and update it in the same commit as the code:

| File | Covers |
| --- | --- |
| `reconcile-flow.md` | labels and selectors, user Secrets, core resources, SYSDBA password sync, database provisioning, regular users and owners, orphaned backup warnings, status fields, version label, finalizer, deletion-time backup and release, `spec.affinity` |
| `version-upgrades.md` | `spec.version` changes: same-major moves, rollouts with replicas, staged major upgrades |
| `scheduled-backups.md` | `spec.backup.retention` CronJobs, `spec.backup.mode` (physical, incremental), gzip, pruning |
| `s3-backups.md` | the `s3` destination: staged and streaming uploads, bootstrap restore, pruning |
| `replication.md` | `spec.replicas`/`spec.replication`: primary side, async mode, replica pods, seeding, missed changes |
| `replication-research.md` | the replication research log: Firebird behaviour confirmed before each part was built, rejected designs, decisions; code comments cite its sections ("section 4", "Phase 0") |
| `testing.md` | what each e2e and envtest spec covers |
| `helm-chart.md`, `release.md` | the chart and the release workflows |

## Rules that are easy to break

- **Selectors.** Every object Kubebird creates carries `kubebird.github.io/instance: <name>`, but backup Jobs and the delete-time backup Pod carry it too: select the primary's pod with `firebirdPodSelector` (adds `app.kubernetes.io/component: firebird`; replicas carry `firebird-replica`), never with the instance label alone. A member's StatefulSet selects on the instance and `kubebird.github.io/member` labels only (`memberSelector`), and its `serviceName` is the headless `<name>-members`: both are immutable and must not depend on the role, which a promotion moves. The role's labels (component, `kubebird.github.io/role`) live in the pod templates only (`memberPodLabels`); the `<name>` and `<name>-ro` Services select on the role (`primaryServiceSelector`, `replicaServiceSelector`), `<name>-members` on `kubebird.github.io/server`.
- **Backup gating.** "Backup enabled" means `hasBackupDestination(instance)` (`spec.backup.enabled` plus a `local` or `s3` destination); only the backup PVC and the scheduled backup `mkdir` are gated on `backupVolumeSpec` (a `local` entry) alone.
- **Ownership.** PVCs (every member's data and shadow, backup, replication) and user Secrets are never owner-referenced, so they outlive the `Instance`; the primary's PVCs are deleted explicitly on deletion (`releasePrimaryAndShadowStorage`), a moved legacy instance's `<name>-primary`/`<name>-shadow` once its new primary serves or on deletion (`releaseLegacyStorage`), replica members' when they're removed or the `Instance` deleted (`removeStaleMembers`, by the member label), the backup PVC and Secrets never.
- **Passwords never go into an exec's command** (it lands in API server audit logs): use `execInPodWithSecrets`.
- **Re-read status after every `Status().Update`**: it decodes the response into `instance`, replacing pointers such as `instance.Status.Upgrade`.
- **Waiting is not failing**: a step only waiting on the cluster returns a `waitingError` (`waiting(...)`), recorded in `status.message` and requeued, not in `status.error`.
- **Pod template changes restart pods.** Anything rendered into a pod template (init scripts, annotations, mounted config hashes) restarts that pod when it changes, including on an operator upgrade; changing a replica's scripts restarts every replica (and in sync mode reseeds them). Keep version labels and other volatile data out of templates and selectors.
- **Shell scripts run under `dash`** in the Firebird images: POSIX only (no `pipefail`, `expr` rather than `[ \< ]`). Every rendered script is tested by running it under `sh` with stub binaries (`gbak`, `isql`, `gfix`, `fbsvcmgr`, `aws`) on `PATH`.
- **Firebird behaviour is confirmed, not assumed**: check it against the real images (3.0.14, 4.0.3, 5.0.4, as relevant) before relying on it, and record what was confirmed in the design notes.
- **e2e**: never assert `status.error`/`status.message` with a single read after waiting for something else; use `expectNoReconcileError` or an `Eventually`. Specs counting scheduled backups must tolerate a real hourly tick (`expectNoActiveJobs`, `waitPastHourlyTick`).
