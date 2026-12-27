# Kubebird

## Overview
[Kubebird](https://github.com/henryx/kubebird) is a Kubernetes operator based on kubebuilder to install and manage [Firebird RDBMS](https://firebirdsql.org/) instances

## Features

- Deploys a Firebird instance as a single-replica StatefulSet from a namespaced `Instance` custom
  resource, exposed via a `ClusterIP` (or other) `Service`.
- Manages dedicated primary, backup, and shadow PVCs. The primary and shadow PVCs are always
  deleted along with the `Instance`; the backup volume — created when `spec.backup.enabled` is set
  *and* `spec.backup.destinations` has a `local` entry — always survives deletion instead, so its data can
  be restored later.
- Provisions and drops databases declared in `spec.databases` (including page size, charset,
  collation, and shadow files) as the list changes, without requiring a pod restart.
- Registers a Firebird alias per database automatically, so clients can connect by alias instead of
  in-pod filesystem path.
- Creates regular Firebird users declared in `spec.authentication`, each with its own generated (or
  supplied) password Secret, applies password changes without restarting the pod, and deletes a user
  once it's removed. A database can be owned by one of them (`spec.databases[].owner`).
- Generates a SYSDBA credentials Secret (or uses one you supply) and restarts the pod to apply the
  password whenever the Secret changes. The Secret is never removed when the `Instance` is deleted,
  so it (and its password) survive and are reused if an `Instance` with the same name is recreated.
- When a local backup volume is configured (`spec.backup.enabled` with a `local` entry in
  `spec.backup.destinations`) and `spec.backup.backupOnDelete` is `true` (the default), backs up
  every database with `gbak`, plus the security database itself (users/roles included) the same way,
  before releasing the primary/shadow storage on deletion — briefly stopping the pod first, since
  `gbak` can't back up a database while the live server has it open — then restores from those
  backups automatically if an `Instance` with the same name is recreated — including across a
  Firebird major-version bump (e.g. `3.0.14` to `4.0.3`), since `gbak` restores are forward-compatible
  with backups taken by an older version. Setting `spec.backup.backupOnDelete` to `false` skips that
  final backup while still releasing the primary/shadow storage. Without a backup volume, a
  recreated `Instance` starts fresh instead. See "Restoring an Instance" below for every case.
- Upgrades an `Instance` in place when `spec.version` changes: within a major version it just
  restarts the pod on the new image (downgrades included); to a newer major version it backs up
  every database and the security database with the old version, then restores them onto the new
  one, migrating the users per the Firebird 4.0 migration guide when coming from Firebird 3. A move
  to an older major version is refused. See "Upgrading an Instance" below.
- Warns via `status.warning`/`status.message` about orphaned backups left behind when a recreated
  `Instance` no longer declares a database that has a backup on disk.
- Independently of `backupOnDelete`, `spec.backup.retention` runs recurring scheduled backups (hourly,
  daily, weekly, monthly, and/or yearly) into the same local backup volume, deleting each
  frequency's backups once they're older than its configured retention (e.g. `3d`). Each enabled frequency gets its own native Kubernetes `CronJob`,
  which triggers a `gbak` backup of every database in `spec.databases` through the Services API,
  run by the instance's own live server, so, unlike the `backupOnDelete` backup, it never needs to
  stop the pod and the databases stay writable throughout; the result is then gzip-compressed when `spec.backup.compress` is `true`. The security database is deliberately excluded from
  these scheduled backups, since Firebird refuses to back it up remotely while the server has it open;
  it stays covered by the `backupOnDelete` backup instead.
- Schedules the Firebird pod with the `spec.affinity` you give it (a standard Kubernetes
  `Affinity`), e.g. to keep an instance's pods on different nodes.
- Surfaces `VERSION`, `STATUS`, `DATABASES`, `REPLICAS` and `MESSAGE` printer columns on
  `kubectl get instances` for at-a-glance visibility into each instance's state (`STATUS` is
  `Provisioning`, `Ready`, `Upgrading`, `Seeding` or `Deleting`).
- Runs read-only replicas (`spec.replicas`, Firebird 4.0+) kept up to date by Firebird's own sync
  replication, with the scale subresource (`kubectl scale instance`): each replica is seeded with a
  copy of the primary's databases (the security database included, so users and passwords follow),
  then streams every change, and clients read from it through the `<name>-ro` Service. Only
  `mode: sync` is implemented so far.

## Installation

### Prerequisites

- A Kubernetes 1.29 or later cluster (for native sidecar containers) you have `cluster-admin` on
  (needed to install the CRD and RBAC).
- `kubectl`, configured against that cluster, and Helm to install the chart.
- To build from source: Go (see `go.mod` for the required version), `make`, and a container tool
  (Docker or podman) if you also want to build/push your own manager image.

### From the latest release

Tagging the repository with a semver tag (e.g. `0.2.0`) triggers the `Release` GitHub Actions
workflow, which builds and pushes the manager image to `quay.io/kubebird/operator` (tagged with
both the release version and `latest`) and publishes a GitHub Release with a consolidated
`install.yaml` (CRD + RBAC + Deployment) attached.

Install the latest release directly:

```bash
kubectl apply -f https://github.com/henryx/kubebird/releases/latest/download/install.yaml
```

This deploys the operator into the `kubebird-system` namespace, managing `Instance` resources in that
namespace only: the manager's `WATCH_NAMESPACE` env var names the namespace, or comma-separated list
of namespaces, it reconciles, and its `Role` only grants access to `kubebird-system`. To manage
other namespaces, install with Helm (below), which sets both from one list.

Uninstall by deleting the same manifest (this also removes the CRD, and with it every `Instance`
resource cluster-wide):

```bash
kubectl delete -f https://github.com/henryx/kubebird/releases/latest/download/install.yaml
```

### With Helm

Every release also publishes a Helm chart to `oci://quay.io/kubebird/charts` (and attaches
it to the GitHub Release), versioned like the release:

```bash
helm install kubebird oci://quay.io/kubebird/charts --version <version> \
  --namespace kubebird-system --create-namespace \
  --set-json 'watchNamespaces=["firebird","firebird-staging"]'
```

`watchNamespaces` lists the namespaces whose `Instance` resources the operator manages; empty (the
default) means the release namespace only. Each listed namespace gets the manager's `Role` and
`RoleBinding`, so it must exist before installing or upgrading. `helm show values
oci://quay.io/kubebird/charts` lists every other setting (image, resources, metrics,
ServiceMonitor, NetworkPolicy, ...). The CRD is installed by the chart but kept by `helm uninstall`
(`crd.keep`), so uninstalling never deletes `Instance` resources or their data; remove it with
`kubectl delete crd instances.kubebird.github.io` once you're sure.

The chart is generated from `config/` into `dist/chart` by Kubebuilder's Helm plugin (`make
helm-chart`). Installed from a checkout, it defaults to the `dev` image below:

```bash
helm install kubebird dist/chart --namespace kubebird-system --create-namespace
```

Both the release and the `dev` build below only publish once lint, unit/envtest, e2e and chart tests
all pass on the triggering commit. The e2e tests run against Firebird `3.0.14`, `4.0.3` and `5.0.4`.

### Development builds

Every push to `main` also publishes `quay.io/kubebird/operator:dev`, a rolling image for trying
out unreleased changes. It's not attached to a versioned tag or a GitHub Release, so build your
own manifest against it:

```bash
make build-installer IMG=quay.io/kubebird/operator:dev
kubectl apply -f dist/install.yaml
```

### From source

Clone the repository, then either build a consolidated manifest yourself:

```bash
make build-installer IMG=<your-registry>/operator:<tag>
kubectl apply -f dist/install.yaml
```

or deploy directly against the cluster in your current `~/.kube/config` context:

```bash
make deploy IMG=<your-registry>/operator:<tag>
```

`IMG` defaults to `quay.io/kubebird/operator:latest` if omitted, so if you haven't built and pushed
your own image, set it to a registry you control (`make docker-build docker-push IMG=...`) first.
`make deploy` runs `make manifests` first, so it always installs the CRD matching your checked-out
code.

To install just the CRD, without the operator itself (useful when running the manager locally via
`make run`):

```bash
make install
```

Tear down what you deployed with the matching target: `make undeploy` for `make deploy`, or
`make uninstall` for `make install` (both accept `ignore-not-found=true`).

## Architecture
Project uses the namespaced CR `Instances` that defines Firebird instance.

This is a sample of `Instances`:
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
      owner: exampleUser # need to be declared in authentication section. use sysdba as default value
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
  authentication:
    sysdba:
      secretRef: "" # if empty, password is generated randomically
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
      - local: # use a dedicated PVC
          storage:
            class: ""
            size: 3Gi
      - s3: # optional; back up to an S3-compatible bucket as plain objects, with the AWS CLI. with a local entry, copies its backups; without one, streams them
          endpoint: "" # host[:port] or http(s):// URL; empty means AWS S3
          bucket: kubebird-backups # created if missing
          prefix: "" # path of the backups in the bucket; defaults to "<namespace>/<name>"
          region: "" # signing region and bucket location; us-east-1 when empty
          forcePathStyle: false # true forces path-style URLs; when false, the AWS CLI uses them for a custom endpoint, not for AWS S3
          insecureSkipTLSVerify: false # skip TLS certificate verification (e.g. self-signed); use an http:// endpoint for plain HTTP
          credentials:
            secretRef: "" # Secret with AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY; empty means the pod's ambient credentials (IRSA, EKS Pod Identity, instance profile, ...)
          image: "" # AWS CLI image; defaults to amazon/aws-cli:2.42.6
    retention: # time-based retention per frequency, as <n><unit> with unit h (hours), d (days), w (weeks), m (months), y (years). if omitted (or zero), that frequency is disabled. these backups are made with gbak, or nbackup when mode.type is physical
      hour: ""  # start every hour, e.g. "12h" deletes hourly backups older than 12 hours
      day: ""   # start at 00:00 of every day, e.g. "3d" deletes daily backups older than three days
      week: ""  # start every Sunday, e.g. "4w"
      month: "" # start first day of month, e.g. "6m"
      year: ""  # start first of January, e.g. "2y"
```

With this CR, Kubebird can:
- Deploy an instance of Firebird, in a StatefulSet mode using `image` and `version` specified, in whichever namespace the `Instance` itself is created in. The `firebird` container sets `allowPrivilegeEscalation: false` and a `RuntimeDefault` seccomp profile, satisfying the `baseline` Pod Security Standard; it does **not** run as non-root or drop capabilities, since the `firebirdsql/firebird` image's entrypoint needs root's full DAC override (e.g. to manage files owned by its own `firebird` user) whenever `FIREBIRD_ROOT_PASSWORD` is set, which Kubebird always does — so `Instance` pods can't satisfy the stricter `restricted` standard, and the namespace they run in must enforce `baseline` or looser.
- Schedule the Firebird pods with `affinity` (a standard Kubernetes `Affinity`, copied as is into their pod spec; changing it restarts them), e.g. a pod anti-affinity spreading the primary and its replicas across nodes. Select on both `kubebird.github.io/instance: <name>` and `app.kubernetes.io/component: firebird`: the scheduled backup Jobs' pods carry the instance label too and, with a `local` backup destination, must run on the Firebird pod's node, so a *required* anti-affinity term selecting on the instance label alone leaves them `Pending`. The backup Jobs and the delete-time backup Pod don't get `affinity` themselves: they follow the Firebird pod's volumes.
- Create a service for the instance. Default service type is `ClusterIP`, exposed on `service.port` (defaults to `3050`); the pod's container port is always `3050` regardless of this setting.
- Define the PVC used for the instance's primary data (`storage.primary`), named `<instance-name>-0-data` (`<instance-name>-primary` for an `Instance` created by Kubebird 0.5.0, see below), with specified size and storage class. If storage class isn't specified, it uses the default storage class. Size must be a valid Kubernetes quantity (e.g. `3Gi`, `500Mi`); the CRD rejects anything else. This PVC isn't owned by the `Instance` (so it isn't garbage-collected alongside it), but Kubebird always deletes it itself when the `Instance` is deleted — see "Deleting an Instance" below.
- Optionally define a `<instance-name>-backup` PVC, mounted into the pod at `/var/lib/firebird/backup`, sized via `backup.destinations[].local.storage` — created only when `backup.enabled` is `true` *and* `backup.destinations` has a `local` entry (an `s3` entry adds a copy of every backup in an S3 bucket, or, without a `local` entry, takes its place; see "Copying backups to S3" below). `backup.backupOnDelete` (defaults to `true`) controls whether deleting the `Instance` runs one last backup into it first; setting it to `false` skips that final backup, but never affects whether the PVC itself is created or retained. `backup.compress` (defaults to `false`) gzips every scheduled `backup.retention` backup right after it's taken (or, when streamed to S3, on the fly); the delete-time `gbak` backups are never compressed. `backup.mode` picks how the scheduled backups are taken: `gbak` (`type: logical`, the default) or `nbackup` (`type: physical`), the latter optionally `incremental`. See "Backups" and "Restoring an Instance" below for what Kubebird does with it.
- Declare a list of the databases managed by instance. Based by of the configuration, database can be instantiated in shadow mode; shadow files live on a second, separate PVC (`storage.shadow`, named `<instance-name>-0-shadow`, or `<instance-name>-shadow` for an `Instance` created by Kubebird 0.5.0), which is required if any database has `shadow: true`. Each database can also set `pageSize` (one of `4096`, `8192`, `16384`; defaults to `8192`), `charset` and `collation` (both default to `UTF8`).
- Register a Firebird alias for each database in `/opt/firebird/databases.conf` using a ConfigMap called `<instance-name>-aliases`, so clients can connect using that alias instead of the in-pod filesystem path. Uses `alias` if set, otherwise falls back to the database's own `name` (e.g. `instance.fdb`). Since this file replaces the image's own `databases.conf` rather than merging with it, Kubebird also adds a `security.db` alias for the instance's security database (`RemoteAccess = false`, so it's only reachable through the embedded/local connection Kubebird itself uses), which the image's default file would otherwise have provided.
- Keep the security database (`securityN.fdb`, `N` being the Firebird major version) on the primary PVC (`/var/lib/firebird/data`) instead of the image's own ephemeral install directory, so it survives a pod restart. A `security-database-init` init container seeds it there — on every fresh primary PVC, since Kubebird always deletes the previous one on `Instance` deletion — before the `firebird` container starts, either restoring it from a backup or seeding the image's own default (see "Restoring an Instance" below); the `security.db` alias above and a `FIREBIRD_CONF_SecurityDatabase` environment variable both point the engine at this same relocated path.
- Authentication is optional. `authentication` maps each Firebird user name to its credentials: the `sysdba` key configures SYSDBA itself, and any other key (a letter, then letters, digits or underscores, at most 31 characters) declares a regular user. Firebird user names are case-insensitive, so keys differing only in case are rejected. If a user's `secretRef` is specified, that Secret must already exist — Kubebird reads the password from its `password` key as-is (only adding the `kubebird.github.io/firebird-version` label described below) and fails reconciliation if it's missing, rather than creating it; if it isn't specified, Kubebird creates a `<instance-name>-user-<user>` secret (the user name lowercased, underscores turned into dashes, e.g. `<instance-name>-user-sysdba` or `<instance-name>-user-exampleuser`) with a random password if one doesn't already exist. For an `Instance` created by Kubebird 0.4.0 or earlier, whose generated SYSDBA secret is still named `<instance-name>-sysdba`, the new `<instance-name>-user-sysdba` secret is created with that secret's password, so SYSDBA's password doesn't change; the old secret is left in place and can be deleted afterwards. A generated secret has `username` (`SYSDBA`, or the user's key) and `password` keys, and Kubebird never deletes a user's secret, whether on its own or when the `Instance` is deleted — see "Deleting an Instance" below.
- Create each regular user in the security database once the Firebird pod is ready, through the server's Services API (`fbsvcmgr`), so it works on an `Instance` with no databases too. Changing a regular user's secret applies the new password on the running server, without restarting the pod (unlike SYSDBA's, see below); a password changed by other means is only put back the next time the secret changes. Removing a user from `authentication` deletes it from the security database; Kubebird only ever deletes users it created itself (recorded in `status.users`), never ones created by other means.
- Create each database as its `owner`: `sysdba` (the default) or a regular user declared in `authentication`, spelled exactly as its key. The database is created, and restored from its backup after a delete/recreate or an upgrade, as that user, so it's owned by it and the user has full rights on it. Firebird can't change a database's owner afterwards, so `owner` can't be set, changed or removed on a database already declared; to change it, remove the database and add it again (which drops it), or delete and recreate the `Instance` with the new owner, which restores it from its backup as the new owner.
- Label every object it creates (PVCs, Service, StatefulSet, the aliases ConfigMap, the user secrets, the scheduled backup CronJobs with their Jobs' pods, and the delete-time backup Pod) with `kubebird.github.io/instance: <name>`, so `kubectl get all,pvc,secrets,configmaps,cronjobs -l kubebird.github.io/instance=<name>` finds everything for one `Instance`. The `Service` only ever routes traffic to the `StatefulSet`'s own pod, never to a short-lived backup helper Pod/Job (scheduled or deletion-time) that happens to share that label, since its selector also requires a second `app.kubernetes.io/component: firebird` label that only the real pod carries.
- Label the Firebird server pod, the `StatefulSet`, the `Service`, the aliases ConfigMap, the PVCs, the user secrets, the scheduled backup CronJobs and the delete-time backup Pod with `kubebird.github.io/firebird-version: <version>`, the version the running server itself reports (e.g. `3.0.14`), also recorded in `status.firebirdVersion`. It's detected once per server pod, through the Services API (`fbsvcmgr -info_server_version`), so an `Instance` with no databases gets it too, and detected again whenever the pod is recreated (e.g. after changing `spec.version`). The PVCs and the user secrets (including ones you supply via `secretRef`) are created before the server runs and survive deleting the `Instance`, so Kubebird patches just this label onto them once the version is known and keeps it up to date: after recreating an `Instance` with a new `spec.version`, the retained backup PVC and secrets keep the old version's label until the new server's version is detected, then switch to it. That's the only change Kubebird ever makes to an existing PVC or secret. With `replicas`, each replica pod is labelled with the version its own server reports too, once it serves reads (it's seeded, and detected again when the pod is recreated), and the replicas' `StatefulSet`s, Services and aliases ConfigMap with `status.firebirdVersion`.
- Report the most recent error, if any, in `status.error` — surfaced without needing to check the operator's own logs, via the `MESSAGE` column below. It's cleared automatically once the `Instance` reconciles successfully again.
- Warn, in `status.warning`, when a database that's provisioned or restored (i.e. `spec.databases` has a pending entry) leaves behind an orphaned backup: a `.fbk` file in the backup volume's `base/` subdirectory whose database is no longer in `spec.databases` — typically because the `Instance` was recreated with a different database list, or a database was dropped after its backup was taken. The security database's own backup (`securityN.fbk`) is never reported this way, even though it sits in that same directory. Cleared automatically once no orphaned backup remains.
- Optionally back up to an S3-compatible bucket (AWS S3, MinIO, Silo, Ceph, R2, ...) as plain
  objects, with the [AWS CLI](https://aws.amazon.com/cli/): either copying every backup from
  the local backup volume, keeping the same retention as locally, or, without a local backup volume,
  streaming every backup straight into it. Either way, an `Instance` can be restored from the bucket
  alone, e.g. in a new cluster. See "Copying backups to S3" below.
- Surface `kubectl get instances` columns beyond the default `NAME`/`AGE`: `VERSION` (the Firebird version deployed, from `spec.version`), `STATUS` (`Provisioning`, `Ready`, or `Deleting`), `DATABASES` (the number of databases currently provisioned, i.e. `len(status.databases)`), and `MESSAGE` (the reconcile error if the last reconcile failed; otherwise `status.warning` if one is set; otherwise, while `Provisioning`/`Ready`, why it's currently in that phase; while `Deleting`, the specific operation deletion is currently performing, e.g. "Backing up databases into the backup volume" — see "Deleting an Instance" below).

### Object creation flow

When an `Instance` is created, Kubebird creates the objects below in order (steps 1-7); every one
except the primary/backup/shadow PVCs and the user Secrets is owned by the `Instance` and removed
automatically when the `Instance` is deleted (see "Deleting an Instance" below). Kubernetes then creates the Pod from the
`StatefulSet`'s template, and once the Pod becomes ready Kubebird creates the regular users and the
requested databases inside it (steps 8-9):

```mermaid
flowchart TD
    User(["kubectl apply -f cr.yaml"]) --> CR[/"Instance"/]
    CR --> Kubebird["Kubebird"]

    Kubebird -->|"1"| Secret["Secrets<br/>&lt;name&gt;-user-&lt;user&gt;"]
    Kubebird -->|"2"| CM["ConfigMap<br/>&lt;name&gt;-aliases"]
    Kubebird -->|"3"| Service["Service<br/>&lt;name&gt;"]
    Kubebird -->|"4"| PVCPrimary["PVC<br/>&lt;name&gt;-0-data"]
    Kubebird -->|"5: optional"| PVCBackup["PVC<br/>&lt;name&gt;-backup"]
    Kubebird -->|"6: optional"| PVCShadow["PVC<br/>&lt;name&gt;-0-shadow"]
    Kubebird -->|"7"| STS["StatefulSet<br/>&lt;name&gt;-0"]

    Secret -.->|SYSDBA password| STS
    CM -.->|database aliases| STS
    Service -.->|routes traffic to| STS
    PVCPrimary -.->|mounted by name| STS
    PVCBackup -.->|mounted by name| STS
    PVCShadow -.->|mounted by name| STS

    STS -->|Kubernetes creates| Pod["Pod<br/>&lt;name&gt;-0-0"]

    Kubebird -->|"8: waits for readiness"| Pod
    Kubebird -->|"9: creates the users and databases"| Pod

    classDef owned fill:#e6ecff,stroke:#3355ff,color:#000
    class CM,Service,STS owned
    classDef unowned fill:#fff4e6,stroke:#cc8800,color:#000
    class Secret,PVCPrimary,PVCBackup,PVCShadow unowned
```

The dotted arrows show how the `StatefulSet` uses the other objects (the SYSDBA password from the
secret, database aliases from the ConfigMap, traffic routing from the Service, primary/backup/shadow
data from the PVCs, referenced by name) rather than a separate creation step; the Pod, by contrast,
is created directly by Kubernetes from the `StatefulSet`'s template. The backup `PVC` only exists
when `backup.enabled` is set on the `Instance` *and* `backup.destinations` includes a `local` entry
(an `s3` entry alone streams its backups to S3 instead, with no backup `PVC`) — `backup.enabled` alone just turns on the
ability to back up, it doesn't by itself create anything (see "Backups" below). The
shadow `PVC` only exists when
`storage.shadow` is set. Before the `firebird` container in that Pod starts, a `security-database-init`
init container (mounting the primary PVC, plus the backup PVC too when it exists)
seeds the security database onto it if it isn't already there — see above.

The StatefulSet is the `Instance`'s first *member*, `<name>-0`, and its PVCs are named after it
(`<name>-0-data`, `<name>-0-shadow`): members are numbered so that, with read-only replicas, the
primary role can later move from one to another. An `Instance` created by Kubebird 0.5.0 keeps the
names 0.5.0 gave it, the `<name>` StatefulSet (pod `<name>-0`) on `<name>-primary` and
`<name>-shadow`, with nothing moved or restarted by the operator upgrade. `status.names` says which
(`Members` or `Legacy`), and `status.primaryMember` names the StatefulSet holding the primary role.
Enabling `replicas` on such an `Instance` moves it onto member names: `<name>-0` is seeded from the
`<name>` primary, which stays stopped from then on, and promoted to primary; then the `<name>`
StatefulSet is removed, `<name>-primary` and `<name>-shadow` are deleted once `<name>-0` serves, and
the replicas are seeded from it as `<name>-1`, `<name>-2`, ... Clients see two outages: from the
start of the first copy to `<name>-0` serving, then the replicas' seed, which holds `<name>-0` like
any seed.

Kubebird also reacts to updates on an existing `Instance`:
- Changing `spec.service.type`, `spec.service.port`, or `spec.version` reconciles the
  `Service`/`StatefulSet` in place.
- Adding an entry to `spec.databases` provisions just that new database (existing ones are left
  alone) and registers its alias immediately, without needing a pod restart.
- Removing an entry from `spec.databases` runs `DROP DATABASE` for just that database (Firebird
  removes its shadow file, if any, along with it), drops it from `status.databases`, and removes
  its alias from `databases.conf` — again without a pod restart.
- Adding a user to `authentication` creates it, rotating a regular user's secret changes its
  password, and removing a user deletes it, all on the running server without a pod restart.
- Rotating the SYSDBA secret's password (the auto-generated one, or a user-provided
  `authentication.sysdba.secretRef`) restarts the pod: the `StatefulSet`'s pod template carries an
  annotation hashing the secret's current password, so a rotation changes the template and the
  `StatefulSet` controller's own rolling update recreates the pod, letting the image's entrypoint
  apply the new password the same way it already does for a brand-new `Instance`. This causes a
  short disruption to every connection to the `Instance` while the pod restarts.
- Changing `replicas` (in the CR or with `kubectl scale instance <name> --replicas=<n>`) adds or
  removes replica pods; see "Read-only replicas" below.

### Read-only replicas (`replicas`, `replication`)

Replicas need Firebird 4.0 or later, in one of two modes (`replication.mode`, which can't change
while `replicas` is greater than 0):
- `sync` (the default): the primary pushes every change to each replica as it commits.
- `async`: the primary writes its changes to journal segments, which are shipped to the replicas
  through a ReadWriteMany volume and applied there; see "Async replication" below.

With `replicas` greater than 0, Kubebird:
- Prepares the primary: publishes every database for replication (and, from the
  `security-database-init` init container, the security database, so users and passwords replicate
  too), recording them in `status.replication.publishedDatabases`, and mounts a generated
  `/opt/firebird/replication.conf` from the `<name>-replication` Secret (a Secret, since it holds the
  SYSDBA password the primary uses to reach the replicas). The pod restarts once, and again
  whenever that file changes, since Firebird only reads it when a database is opened.
- Runs each replica as a member of its own, a single-pod StatefulSet numbered after the primary's
  (`<name>-1`, pod `<name>-1-0`, then `<name>-2`, ...; scaling down removes the replica added last),
  each with its own data PVC `<name>-<n>-data` (sized by `replication.storage`, else like
  `storage.primary`) and, with `storage.shadow`, its own shadow PVC `<name>-<n>-shadow` (sized
  like the primary's), both deleted along with its replica and with the `Instance`. A database with
  `shadow: true` gets a shadow on every replica too, created as the replica is seeded rather than
  copied from the primary, so a replica later promoted already has it. Their pods get
  `spec.affinity` too, don't set `FIREBIRD_ROOT_PASSWORD` (SYSDBA's password reaches them through
  the replicated security database), and only become ready once seeded (see below). A change to the
  replicas' pod template (e.g. `spec.affinity`) restarts them one at a time, each once the streaming
  replicas are ready again.
- Creates a headless `<name>-members` Service, through which the primary reaches each replica, and
  a `<name>-ro` Service (`replication.service`, defaulting like `service`) load-balancing clients
  across the ready replicas.
- Unless `failover.enabled` is `false`, runs the primary's server only while a sidecar (the `fence`
  init container) renews the `<name>-primary` Lease, so a primary cut off from the cluster stops. If
  the API server can't be reached, the primary keeps running as long as every replica's own sidecar
  confirms it, and stops about 30 seconds after one doesn't (a replica that's down counts). The
  sidecars talk on port 3055, signing with a key generated in the `<name>-fence` Secret: if you
  restrict the Firebird pods with a NetworkPolicy, allow 3055 between them.
- In sync mode, sends the primary's changes through the same sidecar, which gives up on a replica that
  doesn't answer. With `failover.enabled: false` a sync primary runs it for that alone.
- Lists every replica pod in `status.replication.replicas` with its state (`Pending` until it's
  seeded, then `Seeding`, `Streaming` or `Failed`), the databases it holds, and a message (e.g. the
  seed's progress), and counts the streaming ones in `status.replicas`, shown in the `REPLICAS`
  column of `kubectl get instances`.

Seeding copies the primary's database files to the replicas, which keeps every database's identity,
so the replicas can apply the primary's changes from then on. It needs the primary's server stopped,
so the copy is consistent and no change is missed:
- Once the primary is ready with every database published, the replicas waiting for a seed whose
  pod is up become its targets (`Seeding`), and the primary restarts into a `replica-seed` init
  container, serving nothing (reads included) until the copy is done. `status.phase` is `Seeding`
  from then until the primary is ready again.
- Each target restarts into its own `replica-seed` init container, and the operator copies every
  database (the security database included) to it through the API server's exec, checking each
  copy's sha256 against the primary's. Throughput is bound by the API server's exec streams (about
  75 MB/s on a single-node Kind cluster), so plan for the time a large database takes.
- Each target installs its copies as read-only replicas and becomes ready; then the primary's server
  starts, already sending its changes to every target, which becomes `Streaming` once the primary
  is ready. A target the primary fails to reach in between is `Failed`, and seeded again.

A replica added by scaling up gets every database, and a database added to `databases` while there
are replicas is copied to each of them (only that one): either way, the primary restarts, as does
every replica receiving a copy. A database removed from `databases` is dropped from every replica
too, through its server (disconnecting whatever is attached to it there), once the replica is
ready. The operator resumes a seed after a restart of its own, reusing the copies it already
verified. To abandon a seed that can't finish (e.g. a replica that never becomes ready), scale
`replicas` down to drop that replica, or to 0.

In sync mode, the SYSDBA password can't contain any of `@ # " { }`, nor start or end with a space,
while `replicas` is greater than 0: `replication.conf` can't hold it (refused in `status.error`). Generated
passwords never contain them. Setting `replicas` back to 0 deletes the replicas, their PVCs and
Services and the `<name>-replication` Secret, and restarts the primary without
`replication.conf`; its databases stay published, which is harmless.

With sync replication (confirmed against Firebird 4.0.3 and 5.0.4), a replica the primary can't
reach (e.g. restarted by a node drain or an eviction) never fails the primary's commits, but misses
whatever changed meanwhile. One that stops answering without refusing (e.g. its node is lost, or the
network is cut) holds a commit for about 3 seconds, or 10 when the session was already connected to it. The primary logs it in its `replication.log`, which Kubebird keeps on
the primary's PVC (`.kubebird-replication.log`, mounted at `/opt/firebird/replication.log`) and
reads every 30 seconds while there are replicas (the manager's `--replication-log-poll-interval`
flag, at least `1s`; with the Helm chart, add it to `manager.args`, e.g.
`--replication-log-poll-interval=2m`). A replica it names (as
`127.1.0.<n>`, the sidecar's address for `<name>-<n>`) is set `Failed` (with the error
in its message, and when in `failedAt`), taken out of `<name>-ro`, and seeded again with every
database once its pod is back, which restarts the primary once, into the seed. The primary keeps
sending it changes meanwhile (they're of no use, but it's how the seed avoids a second restart);
if the replica's server isn't back within 3 minutes, Kubebird takes it out of the primary's
`replication.conf` (restarting the primary), so that the primary stops trying to reach it. A seed's target named there
before the primary stopped for its copy gets every database copied too; one named after the copy,
while the primary is starting again, is set `Failed` like a streaming one.

When a session loses a replica it was already connected to, for instance in a network cut longer than
about 10 seconds, **every** replica is set `Failed` and seeded again: Firebird stops sending that
session's changes to all of them, and the primary serves nothing while they're copied.

#### Async replication

With `replication.mode: async`, a commit doesn't wait for the replicas, and a replica that's
unreachable for a while (restarted, rescheduled) misses nothing: it catches up once back, with no
seed. The price is lag, and a volume both sides can reach:
- Kubebird creates a `<name>-replication` PVC (`replication.async.storage`; its storage class must
  provision `ReadWriteMany` volumes, e.g. NFS), mounted into the primary and, each in its own
  `archive/<replica pod>/` directory, into every replica. It's deleted when `replicas` goes back to
  0, and when the `Instance` is.
- The primary journals every replicated database's changes on its own PVC
  (`.kubebird-journal/<database>`) and archives each segment (up to 16 MiB) once it's full, or after
  `replication.async.archiveTimeoutSeconds` (default 60) otherwise, copying it into
  each replica's directory; replicas apply what arrives and delete it. So a change reaches the
  replicas within about that timeout, plus a few seconds. Lower it for less lag, at the cost of
  more, smaller segments.
- Firebird runs as root in its pods, so the volume must not squash root (on NFS, export it with
  `no_root_squash`): Kubebird creates the directories there and gives them to the `firebird` user.
- While the replication volume can't be written to, segments wait on the primary's PVC, up to
  `replication.async.maxPendingSegments` per database (default 64, so up to about 1 GiB each: size
  `storage.primary` for it), without slowing commits down, and are shipped in order once it's back.
  Past that limit they're dropped, and every replica is set `Failed` and seeded again once the volume
  is back; until then the replicas keep serving what they have.
- An error in a replica's own `replication.log` (kept on its data PVC, e.g. a missing segment) sets
  that replica `Failed`, and it's seeded again.

Seeding, adding and removing databases and scaling work as in sync mode, and still stop the
primary's server for the copy: an online copy loses the database's replication sequence, so the
replica would wait forever for segments it'll never get. Async mode puts no restriction on the
SYSDBA password.

### Upgrading an Instance

Change `spec.version` on a live `Instance` to move it to another Firebird release. What Kubebird
does depends on how the version changes, compared with the version the `StatefulSet` currently runs:

- **Within the same major version** (e.g. `4.0.3` to `4.0.5`), in either direction: the `StatefulSet`
  simply restarts its pod on the new image, keeping the databases and the security database as they
  are. Downgrading (e.g. back to `4.0.3`) works the same way.

  With **async replicas**, the two sides move in turn, so a replica is never older than the primary
  while the primary ships changes to it: on an upgrade, the replicas restart on the new image one at
  a time while the primary keeps taking writes, then the primary follows; on a downgrade, the primary
  goes first. A replica restarting meanwhile catches up on what the primary journaled, with no new
  seed. Neither side moves while replicas are being seeded.

  With **sync replicas**, a replica restarted while the primary takes writes would miss changes, so
  the primary is held instead: it restarts on the new image but waits, its server stopped, while the
  replicas restart on it one at a time (`<name>-ro` keeps serving reads, from one replica at a time),
  and its server starts once every streaming replica is ready again. The primary serves
  nothing for the whole rollout, rather than for one restart, but no replica needs seeding again.
  `status.replication.rollout` shows its progress (`Holding`, `Restarting`, `Releasing`), and
  `status.phase` is `Upgrading` meanwhile. Neither side moves while replicas are being seeded.
- **To a newer major version** (e.g. `3.0.14` to `4.0.3`, or `4.0.3` to `5.0.4`): the on-disk
  structure changes between major versions, so Kubebird moves the data the same way deleting and
  recreating the `Instance` would, without deleting it. This needs a backup destination
  (`backup.enabled` with a `local` or `s3` entry in `backup.destinations`); without one, the upgrade
  is refused and reported in `status.error`. `status.phase` is `Upgrading` meanwhile, and
  `status.upgrade` records `fromVersion`, `toVersion` and the current `stage`:
  1. `BackingUp`: the pod is stopped and every database, plus the security database, is backed up
     with `gbak` by the old version's own image (the new version's engine can't open the old on-disk
     structure) into the backup volume's `base/` directory (or streamed into the S3 bucket, with
     `s3` only), exactly as on deletion, whatever `backup.backupOnDelete` says.
  2. `Releasing`: the primary and shadow PVCs are deleted.
  3. `Restoring`: the new version starts on fresh PVCs, restoring the security database and then
     every database from those backups (see "Restoring an Instance" below). Once it's all `Ready`,
     `status.upgrade` is cleared.

  When upgrading **from Firebird 3**, the security database isn't restored as is: its users are
  migrated into the new version's default security database (see "Restoring an Instance" below).
  Keep `spec.version` at the new version until the upgrade finishes; changing it meanwhile is
  refused.

  With **replicas**, they keep the old version and serve reads through `<name>-ro` (of what the
  primary held when it stopped) during `BackingUp` and `Releasing`. Once `Restoring` starts, the
  restored databases are new files the replicas' copies can't follow: every replica is set `Failed`,
  restarts on the new version, leaves `<name>-ro`, and is seeded again with every database once the
  upgrade is done (the primary restarting once more for that seed).
- **To an older major version** (e.g. `4.0.3` to `3.0.14`): refused, since a database, or a backup,
  written by a newer major version can't be read by an older one. Kubebird reports it in
  `status.error` and leaves the running server alone; set `spec.version` back to clear it.

A tag Kubebird can't read a major version from (e.g. `latest`) is treated like a change within the
same major version.

Deleting an `Instance` in the middle of a major upgrade is safe. While still `BackingUp`, the usual
delete-time backup is taken with the old version, as the upgrade itself would. Once past it, the
delete-time backup is skipped, since the backup volume already holds the upgrade's backup of the old
version and the fresh storage holds at most part of it restored.

### Deleting an Instance

Deleting an `Instance` relies on Kubernetes garbage collection of the objects Kubebird created for
it (the aliases ConfigMap, Service and StatefulSet are all owned by the `Instance`); the
operator itself just logs the deletion, reports `status.phase: Deleting`, and updates
`status.message` with the specific operation it's currently performing (e.g. "Deleting Instance",
or one of the backup-related steps described in "Backups" below), while that garbage
collection runs. The user Secrets (SYSDBA's and the regular users') are **not** removed with it —
Kubebird deliberately never sets an owner reference on them, so an `Instance`'s credentials survive
its deletion, and are reused, passwords included, if it's recreated. The primary and
shadow PVCs aren't owner-referenced either, but Kubebird explicitly deletes both of them itself as
part of every deletion, regardless of `spec.backup` — **without a backup destination (a `local` or
`s3` entry) configured, deleting an `Instance` permanently destroys its data.** The backup PVC, when it exists, is always
left behind rather than being deleted along with the primary/shadow storage — see "Backups" below,
and "Restoring an Instance" for what a recreated `Instance` does with it. Delete it and the Secrets
yourself once you're sure you no longer need them:
```bash
kubectl delete pvc,secret -l kubebird.github.io/instance=<name>
```

### Backups

A local backup volume exists only when `backup.enabled` is `true` *and* `backup.destinations` has a `local`
entry (an `s3` entry copies the backups taken there to S3, and an `s3` entry alone streams them there instead, see "Copying backups to S3" below) — `backup.enabled` alone just turns on
the ability to back up, it doesn't create anything by itself. When configured, Kubebird provisions
the `<instance-name>-backup` PVC described above and, like the primary/shadow PVCs, never
owner-references it — but unlike them, it's also never deleted by Kubebird itself, so once created
it survives every deletion of the `Instance` for its contents to be restored from later.
`backup.image` optionally overrides the image (including tag) used to run the short-lived helper Pod
that performs the deletion-time backup below; if unset, it defaults to the same `image:version` the
`Instance` itself runs.

**On deletion**, whenever a local backup volume exists *and* `backup.backupOnDelete` is `true` (the
default), Kubebird backs up every database (with an `s3` entry and no `local` one, the same backups
are streamed into the S3 bucket instead; see "S3 without a local destination" below) before releasing the primary/shadow storage (see
"Deleting an Instance" above): it first stops the pod (scaling the StatefulSet to 0 replicas), since
`gbak` can't back up a database — the security database included — while a live server still has it
open, then runs the short-lived helper Pod, mounting the same PVCs, which runs `gbak -backup -verify`
for every database in `status.databases` into a fixed `base` subdirectory of the backup volume
(`<mount>/base/<database>.fbk` — not named after the `Instance`, since the backup volume is already
a PVC dedicated to it), then the security database itself the same way, into that same directory as
`securityN.fbk`. Backing up the security database happens unconditionally, even when
`status.databases` is empty, since it always exists regardless of `spec.databases` — the only case
that skips the backup step entirely (besides `backup.backupOnDelete` being `false`) is the
StatefulSet no longer existing at all (e.g. already garbage-collected some other way), in which case
Kubebird just releases the storage directly. `status.message` tracks each step as it happens —
"Stopping the Firebird pod to back up its databases", then "Backing up databases into the backup
volume", then, always, "Releasing primary and shadow storage", then "Removing finalizer" — so
`kubectl get instances` shows real deletion progress rather than a stale pre-deletion message.
Setting `backup.backupOnDelete` to `false` skips only that final backup — the primary/shadow PVCs are
still released immediately regardless, so an already-existing backup PVC keeps whatever was in it
from an earlier backup, but nothing taken at delete time. Without any backup destination, none of this
runs at all: the primary and shadow PVCs are released immediately, and the `Instance`'s data (security
database included) is gone for good.

**On (re)creation**, an `Instance` with the same name restores its databases and its security
database from these backups; see "Restoring an Instance" below.

### Scheduled backups (`backup.retention`)

`backup.retention` runs recurring backups independently of `backupOnDelete` and the deletion flow
above, for as long as the `Instance` lives, into the same local backup volume — it requires a
backup destination just the same (`backup.enabled` *and* a `local` entry in `backup.destinations`, or
an `s3` one, see "S3 without a local destination" below) and has no effect without one. Each of its five fields (`hour`, `day`, `week`, `month`, `year`) is both the switch for that
frequency (empty, the default, or a zero duration such as `0d` disables it) and how long its backups
are kept, written as `<n><unit>` where the unit is `h` (hours), `d` (days), `w` (weeks), `m` (months)
or `y` (years). For example, `day: 3d` takes a backup every day at 00:00 UTC and deletes that
frequency's backups older than three days. Any other format is rejected by the CRD.

Kubebird creates one native Kubernetes `CronJob` per enabled frequency (`<name>-backup-<frequency>`,
e.g. `<name>-backup-hour`), on the fixed schedule its field name implies — hourly on the hour, daily at
00:00 UTC, weekly at 00:00 UTC on Sunday, monthly at 00:00 UTC on the 1st, yearly at 00:00 UTC on
January 1st — and removes it again if that frequency's retention is later unset. Kubernetes' own
CronJob controller takes it from there: Kubebird itself doesn't track or poll individual runs, so
`kubectl get cronjobs,jobs -l kubebird.github.io/instance=<name>` is the way to check a scheduled
backup's own run history or troubleshoot a failure. Each CronJob keeps its last successful Job and
its last 3 failed ones (a failed run isn't retried, so each failed Job reflects one distinct failed
attempt) for that troubleshooting.

Each run takes a `gbak` backup of every database in `status.databases`, writing
`<frequency>/<database>-<timestamp>.fbk` into the backup volume (e.g.
`hour/instance-20260924T100000Z.fbk`), where `<timestamp>` is the UTC time the run started; when
`backup.compress` is `true`, each one is then gzip-compressed to `<frequency>/<database>-<timestamp>.fbk.gz`
(gzip being the only compressor the `firebirdsql/firebird` image ships), otherwise it's left uncompressed.
Restore one with `gbak -create` (after `gunzip`, if compressed; see "Restoring a scheduled backup by
hand" below). Once every backup of the run
has succeeded, the same Job deletes every backup in that frequency's directory whose timestamp is
older than its retention (months and years follow the calendar rather than a fixed number of days),
including `.nbk` backups left by Kubebird 0.3.1 and earlier.
Files in that directory not following this naming are never touched. Since pruning only happens after
a successful run, a frequency whose runs keep failing never loses its older backups; still, pick a
retention comfortably longer than the frequency itself (e.g. `hour: 3h` rather than `hour: 1h`) so a
single missed run doesn't leave a gap. To reach the backup directory, the Job mounts the backup PVC
and, since that PVC is `ReadWriteOnce`, is scheduled onto the same node as the Firebird pod (a
required pod affinity).

**Overlapping runs.** Different frequencies regularly come due at the same moment — the hourly and
daily backups both at 00:00 UTC every day, all five on January 1st — and a Job created by hand from a
CronJob (`kubectl create job --from=cronjob/<name>-backup-<frequency> <job-name>`, e.g. to force an
out-of-band backup) can start while that CronJob's own scheduled run is still going. These runs simply
proceed side by side: `gbak` backups of the same database don't conflict with each other. Two runs of
the same frequency starting within the same second would pick the same file name, so each run first
claims its timestamp with an empty `.claim-<timestamp>` file in the frequency's directory, moving on to
the next second if another run already has it. The claim is removed when the run ends; one left
behind by a killed run is removed once it's older than the retention.

### Physical scheduled backups (`backup.mode`)

`backup.mode.type: physical` makes every scheduled run take an `nbackup` backup (`fbsvcmgr
-action_nbak`, still run by the live server through the Services API) instead of a `gbak` one,
written as `<frequency>/<database>-<timestamp>.nbk` (`.nbk.gz` when `backup.compress` is `true`) and
pruned under the same retention. A physical backup copies the database's pages, so it's faster to
take and to restore than a logical one, but it can only be restored (`nbackup -R`) by a server of the
same Firebird major version. While it runs, the database is in physical backup mode: it stays
writable (changes go to a delta file, merged back once the backup ends), but Firebird refuses a second
`nbackup` of the same database at the same time, so physical runs, across every frequency, wait for
each other on a shared `flock` (`.scheduled-backup.lock` at the root of the backup volume).

`backup.mode.incremental: true` (only allowed with `type: physical`) keeps backups in a pool instead.
A pool is a directory, `<frequency>/pool-<timestamp>`, named after the run that started it: that run
takes a full level 0 backup of each database (`<database>-level0.nbk`), every later run a level 1
backup (`<database>-level1-<timestamp>.nbk`) holding only the pages changed since that level 0. To
restore the database as of a given run, pass the level 0 and that run's level 1 to `nbackup -R`, e.g.
`nbackup -R restored.fdb pool-<ts>/instance-level0.nbk pool-<ts>/instance-level1-<ts2>.nbk` (after
`gunzip`, if compressed). Once the pool's level 0 is older than the frequency's retention, the next run
starts a new pool with a new level 0 and, once every backup of that run has succeeded, deletes the old
pool, so there's normally a single pool. A new pool is also started early whenever a database's
latest level 0 isn't the pool's own (e.g. after the `Instance` was recreated and the database
restored from its `gbak` backup), since Firebird always takes a level 1 backup relative to the
database's latest level 0. For the same reason, only one `backup.retention` frequency can be enabled
along with `incremental`; the CRD rejects more. A database added to `spec.databases` later gets its
own level 0 in the current pool on the next run.

On Firebird 4.0 and later, every level 0 backup taken this way also prunes the database's backup
history (`RDB$BACKUP_HISTORY`) down to itself (`-nbk_clean_history -nbk_keep_rows 1`), so starting a
new pool doesn't leave a row behind for every earlier run; the old pool's files don't need it to be
restored. Firebird 3.0 has no way to prune it (even SYSDBA can't delete from that system table), so
there the history keeps growing by one row per run. Kubebird picks between the two from the version the
running server reports (`status.firebirdVersion`), so the first runs right after the `Instance` starts
may not prune yet; if you set `backup.image`, use a 4.0 or later image there too.

Each scheduled backup Job is also given at most 6 hours, counted from its start, after which
Kubernetes stops it and marks it failed. This keeps a hung backup from silently stopping that
frequency's backups for good, since a CronJob never starts a new run while its previous one is still
active.

Unlike `backupOnDelete`'s backup, these scheduled runs never back up the security database:
Firebird refuses to back it up while a live server has it open, whether reached locally or remotely
through the Services API, and unlike `backupOnDelete` this flow can't stop the pod to work around
that. The security database therefore stays covered only by the `backupOnDelete` backup taken when
the `Instance` is deleted.

Unlike `backupOnDelete`'s backup, this never stops the pod, and it never locks the databases: `gbak`
reads each one inside a single snapshot transaction, so writes, and even schema changes, go on while
it runs, and the backup holds the database as it was when it started. Rather than running `gbak`
itself against the primary PVC, which a live server already has open, the CronJob's Job triggers the
backup through the [Services API](https://www.firebirdsql.org/file/documentation/html/en/firebirddocs/gbak/firebird-gbak.html)
(`fbsvcmgr -action_backup`), reaching the instance's own already-running server over the network
(through its `Service`, using the SYSDBA credentials from the Secret); the server performs the backup
and writes it directly into its own already-mounted backup volume. The Job mounts only the backup
PVC, and only to prune expired backups and, since `fbsvcmgr` can't compress its own output, to gzip
each new backup file right after it's written when `backup.compress` is `true`. Keep in mind that, as
with any long-running transaction, a backup of a large, busy database holds back garbage collection
of old record versions until it finishes.

### Scheduled backups from a replica (`backup.source`)

With read-only replicas (`replicas` greater than 0), `backup.source: replica` takes the scheduled
backups from a replica instead of the primary, so the primary's server doesn't spend its CPU and I/O
on them. Each run asks the `<name>-ro` Service, which only routes to ready replicas, whether a replica
answers (within 10 seconds), then streams every database's `gbak` backup from it with `gbak -backup
-se <name>-ro/<port>:service_mgr <database> stdout`, writing it into the same
`<frequency>/<database>-<timestamp>.fbk` file on the backup volume (or the same object in S3) a backup
from the primary would have. When no replica answers, or `replicas` is 0, the run backs up from the
primary instead and says so in its log (`kubectl logs job/<job>`); a replica failing in the middle of
a run fails that run, without trying the primary. The backup taken on deletion always comes from the
primary.

With more than one replica, Kubebird doesn't pick one: `<name>-ro` is a plain ClusterIP Service, so
Kubernetes picks a ready replica for each connection (at random with kube-proxy's default iptables
mode, round robin with IPVS). Each database's backup is a single connection, so it comes whole from
one replica, but the probe and each database of a run can each reach a different one, and the log
doesn't say which. In `sync` mode the replicas hold the same data; in `async` mode each applies the
journal at its own pace, so a run's databases may come from slightly different points in time (as
they already do from the primary, each database's backup being its own snapshot, taken in turn).

Keep in mind:
- Only `gbak` backups can come from a replica: the CRD refuses `source: replica` with `mode.type:
  physical`.
- A replica's backup holds the database as the replica has it: in `async` mode, that's behind the
  primary by up to `replication.async.archiveTimeoutSeconds` and the time to apply the journal.
- A database just added to `databases` is copied to the replicas by a seed, which takes them out of
  `<name>-ro` until it's done; a run starting in between can still fail on it.
- A backup taken from a replica restores as a read-only replica, refusing every write, unless restored
  with `gbak -create -replica none` (see "Restoring a scheduled backup by hand" below). Kubebird's own
  restores, after a delete/recreate or an upgrade, always pass `-replica none` on Firebird 4.0 and later.

### Copying backups to S3 (`destinations[].s3`)

An `s3` entry in `backup.destinations` backs up to an S3-compatible bucket, so the backups survive
losing the backup volume, its node or the whole cluster. Next to a `local` entry, the local volume
stays where every backup is taken, and the `s3` entry copies them; on its own, every backup is
streamed into the bucket instead, with no backup volume at all (see "S3 without a local destination"
below). Only one `s3` entry is allowed. Backups are uploaded by the [AWS CLI](https://aws.amazon.com/cli/)
(v2; `image`, `amazon/aws-cli:2.42.6` by default), as plain objects under
`prefix` (`<namespace>/<name>` by default) in `bucket`, which is created on first use when it doesn't
exist. Each object has the path, relative to `prefix`, its file has (or would have) relative to the
backup volume: `hour/<database>-<timestamp>.fbk[.gz]`, `base/<database>.fbk`, `base/securityN.fbk`,
and so on, so an object can be downloaded and restored with `aws s3` or any other S3 client. Kubebird doesn't encrypt the objects: if they must be encrypted at rest, turn on the bucket's
own default encryption. Every object records the Firebird version its backup was taken with in its
`firebird-version` metadata (`x-amz-meta-firebird-version`, e.g. `4.0.3`): the version the running
server reports (`status.firebirdVersion`), or `spec.version` until it's detected, and, for a major
upgrade's backup, the version upgraded from.

The S3 credentials come from the `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` keys of the
`credentials.secretRef` Secret, which must already exist, exposed to the AWS CLI as environment
variables of the same names. When `credentials.secretRef` is empty, the AWS CLI's default credential
chain is used: IAM roles for service accounts (IRSA), EKS Pod Identity, an EC2 instance profile, and
so on. `region` (`us-east-1` when empty) is the region requests are signed for, and the one a missing
bucket is created in. The Firebird pods and the backup Jobs need network access to the
endpoint, so allow that egress if a NetworkPolicy restricts it.

- **Scheduled backups.** Each `backup.retention` Job takes its backup first, as before, in an init
  container, then an `upload` container syncs that frequency's directory into the bucket
  (uploading only new or changed files, and leaving out the files of another run of the same
  frequency still in progress), and deletes the frequency's objects whose name's timestamp is older
  than its retention, the same way local backups are pruned. Objects not named like backups are never
  deleted. Syncing never deletes anything else, so a lost or emptied backup volume doesn't take
  the S3 copies with it. A failed upload fails the Job like a failed backup.
- **Delete-time and upgrade backups.** The `gbak` backup Pod's `upload` container syncs `base/`
  into the bucket, replacing the objects whose backup changed and leaving the others (e.g. an older
  Firebird version's `securityN.fbk`) alone. A failed upload fails the Pod, which Kubebird recreates,
  running the `gbak` backup and the upload again, so the deletion (or the major upgrade) waits until
  the upload succeeds, even though the backup is already safe on the backup volume. If the bucket is
  unreachable for good, set `backup.backupOnDelete: false` to delete the `Instance` without that last
  backup, or remove the `s3` entry (the only way past a stuck major upgrade, whose backup doesn't
  depend on `backupOnDelete`).
- **Restoring from S3.** The Firebird pod gets a `backup-restore` init container, which downloads the
  bucket's `base/` objects into an empty `base/` directory, e.g. after the backup PVC was lost; see
  "Restoring an Instance" below. Scheduled backups aren't restored automatically.
- **The security database** is only in the bucket as of the last deletion or major upgrade, since it
  can only be backed up while the server is stopped; see "Restoring an Instance" below for what that
  means for its users.

Adding an `s3` entry to an existing `Instance` changes the Firebird pod's template, so its pod restarts
once.

#### S3 without a local destination

With an `s3` entry and no `local` one, Kubebird creates no backup PVC: `gbak` writes each backup to
its standard output, and `aws s3 cp -` uploads it as the object it would have been copied to from
the backup volume (e.g. `hour/<database>-<timestamp>.fbk`). The Jobs and Pods taking backups run the
Firebird image (or `backup.image`), with the AWS CLI copied in by an `aws-install` init container from
the AWS CLI `image`: its whole self-contained distribution (about 280 MB, in an `emptyDir`), which
also brings its own CA bundle, so `https://` endpoints are verified although the Firebird images ship
no CA certificates of their own. Every backup is
uploaded as `<object>.partial` first, and only renamed to its final name once `gbak` succeeded and
the whole stream made it, so a failed or truncated backup never looks like a good one (a leftover
`.partial` object is never restored, and expires like a backup).

- **Scheduled backups.** Each `backup.retention` Job streams every database's backup from the live
  server, one object per database, named after the run's UTC start time, then deletes that
  frequency's expired objects, as next to a `local` entry. Two runs of the same frequency starting in
  the same second (e.g. a Job created by hand next to a scheduled one) never share a timestamp: each
  run claims its own first, with an empty `.claim-<timestamp>` object uploaded with
  `If-None-Match: *`, which the server only accepts once (on a server that ignores that header, the
  later run's backups replace the earlier one's). `backup.compress` gzips the stream on the fly,
  making `.fbk.gz` objects. The Jobs mount no volume, so they can run on any node. Streaming uploads
  128 MB parts, up to two at once, buffered in memory, which caps a backup at 1.25 TiB. `backup.mode.type: physical` isn't
  supported here (`nbackup` can't stream its backups), so the CRD requires a `local` entry for it.
- **Delete-time and upgrade backups.** The backup Pod streams every database and the security
  database into `base/` objects, replacing the previous ones. The primary volume is deleted right
  after, so these objects are the only copy, and the deletion (or the major upgrade) waits, retrying,
  until the upload succeeds, as next to a `local` entry. If the bucket is unreachable for good, set
  `backup.backupOnDelete: false` to delete the `Instance` without that last backup.
- **Restoring from S3.** Whenever the Firebird pod starts on a fresh primary volume, the backups are
  restored through a temporary `emptyDir`, deleted once every database is restored; a database added
  later restarts the pod to restore it the same way. See "Restoring an Instance" below. The node needs enough ephemeral storage for the backups meanwhile.

### Restoring an Instance

Kubebird restores automatically: there's no field asking for a restore. What decides it is what's
already on the `Instance`'s volumes and what its backup destinations hold.

#### When a restore happens

A restore only ever happens onto a **fresh primary PVC**, which is the case:

- when an `Instance` is created, including one recreated under the name of a deleted one, since
  deleting an `Instance` always deletes its primary (and shadow) PVC (see "Deleting an Instance"
  above);
- during a major version upgrade, whose `Restoring` stage starts the new version on fresh PVCs (see
  "Upgrading an Instance" above).

A plain restart of the Firebird pod (e.g. after rotating the SYSDBA password, a node drain or a
minor version change) never restores anything: the security database and the databases are still on
the primary PVC.

Restored backups are always the "base" ones, `base/<database>.fbk` and `base/security<N>.fbk`, written
by the delete-time backup and by a major upgrade (see "Backups" above). Scheduled backups are never
restored automatically (see "Restoring a scheduled backup by hand" below).

#### How it's decided

The Firebird pod goes through three steps before it's `Ready`:

1. **The `backup-restore` init container**, only with an `s3` destination, decides whether to fetch the
   backups from the bucket:

   | Destinations | Doesn't fetch when | Because |
   |---|---|---|
   | `local` and `s3` | the backup PVC's `base/` directory holds anything | the local backups are at least as recent as the bucket's |
   | `s3` only | the primary PVC holds `/var/lib/firebird/data/.kubebird-s3-restored` | that primary volume was already restored |

   Otherwise it lists the bucket's `base/` objects under `prefix`. If there are none (a new
   `Instance`), it logs `S3 holds no backup to restore` and carries on. If there are some, it
   downloads them (all but leftover `.partial` ones) into a temporary directory, then moves that into
   place as `base/` (the backup PVC, or a temporary `emptyDir` with `s3` only), so a failed download
   never leaves a half-filled `base/` behind. If the bucket can't be read (unreachable endpoint, wrong
   credentials), the init container fails and the pod doesn't start: it never assumes there's nothing
   to restore.
2. **The `security-database-init` init container** leaves a security database already on the primary
   PVC alone. Otherwise, with a backup destination, it restores the most recent `base/security<M>.fbk`
   of a Firebird major version `M` no newer than `spec.version`; from a Firebird 3 backup into a newer
   version, it migrates its users into the new version's default security database instead,
   following the
   [Firebird 4.0 migration guide](https://ib-aid.com/download/docs/fb4migrationguide.html#_migrating_user_list)
   (Srp and Legacy_UserManager users alike, passwords included, all but SYSDBA). Without a backup
   destination, or such a backup, it starts from the image's default security database.
3. **Kubebird itself**, once the pod is ready, goes through every database in `spec.databases` not
   yet in `status.databases`: one whose file is already on the primary PVC is just registered (this
   only happens when a previous reconcile was interrupted), one with a `base/<database>.fbk` backup
   is restored from it with `gbak -create` (as its `owner`, recreating its shadow file for a
   `shadow: true` database), and any other one is created empty. With `s3` only, once every database
   is done, the restored copies in `base/` are deleted (they'd only take up the node's disk) and the
   marker above is written, so a later restart of the pod doesn't need the bucket. A pod restarted
   before that restores again, so a database whose restore failed is restored on the next try rather
   than created empty. A database added to `spec.databases` after that, with `s3` only, makes Kubebird
   remove the marker and restart the pod, so step 1 fetches the backups again and it's restored if the
   bucket has a backup of it, as with a `local` destination. A failed restore is reported in
   `status.error` and retried.

Users and passwords follow the security database: users created directly in it come back with it,
and every regular user in `authentication` is then applied again from its Secret, which survives the
deletion, so they can always log in, even when the security database started fresh. SYSDBA's password
always comes from its Secret, never from the restored security database. A restored database is owned
by its `owner`, whoever owned it when it was backed up.

#### Scenarios

| Scenario | What happens |
|---|---|
| New `Instance`, no backup destination | Starts fresh: empty databases, the image's default security database. |
| New `Instance` whose destination holds no backup yet | Starts fresh, the same way. |
| Recreated under the same name, with a `local` destination | Restores from the backup PVC, which survived the deletion: the delete-time backup, or, with `backupOnDelete: false`, whatever an earlier backup left in `base/` (nothing, the first time). |
| Recreated under the same name, without a backup destination | Starts fresh: the data was deleted with the primary PVC. Users from `authentication` are created again, owning empty databases. |
| Recreated with a different `spec.databases` | A database in both lists is restored, a new one is created empty, and the backup of one no longer listed isn't restored but reported in `status.warning` (and the `MESSAGE` column). |
| Recreated with a newer `spec.version` | Restored as usual: `gbak` restores backups of older versions, and the security database comes from the older version's backup (migrated from Firebird 3). This doubles as a major upgrade, though changing `spec.version` in place does the same without deleting the `Instance`. |
| Recreated with an older major version | Not supported: a backup written by a newer major version can't be read by an older one. |
| In-place major upgrade | The `Restoring` stage restores from the backups the `BackingUp` stage just took, the same way (see "Upgrading an Instance" above). |
| Database added to a running `Instance` | Restored if there's a `base/<database>.fbk` backup of it, created empty otherwise. With `s3` only, `base/` is gone once the first restore is done, so Kubebird restarts the pod to fetch the bucket's backups again first (even when it has none of that database); with a `local` destination, the pod keeps running. |
| Backup PVC lost, with `local` and `s3` | The recreated `Instance` starts with an empty `base/`, so `backup-restore` fills it from the bucket first. |
| `s3` only | Every new or recreated `Instance` (and every major upgrade) checks the bucket, since its primary PVC is always fresh. |
| Another namespace or cluster | Only from S3: create the `Instance` there with `prefix` pointing at the original `Instance`'s (`<namespace>/<name>` by default). |
| Pod restart | Nothing is restored (see above). |

Since it's the backups that exist, not whether an `Instance` is meant to be new, that decide:

- **To start fresh under a name already used**, delete the retained backup PVC (`<name>-backup`) and,
  with `s3`, point `prefix` (or `bucket`) somewhere else or delete the `base/` objects under it first.
  The S3 prefix defaults to `<namespace>/<name>` in `bucket`, so it's shared by every `Instance` ever
  created under that name and namespace.
- **The security database** can only be backed up while the server is stopped, i.e. at deletion or
  during a major upgrade, never by scheduled backups. Users created directly in it since the last of
  those are lost by a restore; users declared in `authentication` are put back from their Secrets
  anyway.

#### Restoring a scheduled backup by hand

Scheduled backups are kept for you to restore by hand, into a new database or over an existing one:

- a `gbak` backup on the backup volume, `<frequency>/<database>-<timestamp>.fbk[.gz]`, with
  `gbak -create` (after `gunzip`, if compressed), adding `-replica none` on Firebird 4.0 and later
  when it may have been taken from a replica (`backup.source: replica`): otherwise the restored
  database is a read-only replica, refusing writes. It's harmless on a backup of the primary;
- a physical one, `<frequency>/<database>-<timestamp>.nbk[.gz]`, with `nbackup -R`, or, for
  `incremental` pools, the pool's level 0 plus a run's level 1 (see "Physical scheduled backups"
  above);
- from S3, by downloading the object, `<prefix>/<frequency>/<database>-<timestamp>.fbk[.gz]` (or
  `.nbk[.gz]`, or a pool's objects), with any S3 client, e.g.
  `aws s3 cp s3://<bucket>/<namespace>/<name>/hour/instance-20261128T000000Z.fbk - | gbak -create stdin instance.fdb`.
  A run's databases share its timestamp. The object's `firebird-version` metadata (`aws s3api head-object`) tells
  which Firebird version a backup needs to be restored with (that version or a newer one).

## License

Kubebird is licensed under the [Apache License 2.0](LICENSE).