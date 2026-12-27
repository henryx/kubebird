# Changelog

## Unreleased

### Added

- `spec.backup.source` (`primary`, the default, or `replica`): with read-only replicas, scheduled
  backups are taken from a replica through `<name>-ro`, streamed with `gbak` into the same files (or
  objects), to keep their load off the primary. A run backs up from the primary when `replicas` is 0
  or no replica answers within 10 seconds as it starts. The CRD refuses `replica` with
  `mode.type: physical`. A replica's backup restores as a read-only replica unless restored with
  `gbak -create -replica none`; Kubebird's own restores now pass `-replica none` on Firebird 4.0 and
  later.
- `spec.affinity`, a standard Kubernetes `Affinity` copied as is into the Firebird pod (e.g. a pod
  anti-affinity spreading an instance's pods across nodes). Changing it restarts the pod. The
  scheduled backup Jobs and the delete-time backup Pod don't get it. In a *required* pod
  anti-affinity term, select on `app.kubernetes.io/component: firebird` as well as
  `kubebird.github.io/instance`: the backup Jobs' pods carry the instance label too and, with a
  `local` destination, must run on the Firebird pod's node, so they'd otherwise stay `Pending`.
- The API for read-only replicas, kept up to date by Firebird's own replication (Firebird 4.0+):
  `spec.replicas` (0 to 8, not counting the primary) and `spec.replication` (`mode` `sync` or
  `async`, each replica's `storage`, the `<name>-ro` `service`, and `async`'s archive timeout,
  `maxPendingSegments` (journal segments that may wait for archiving, 64 by default) and
  ReadWriteMany volume). The CRD refuses `replicas` on a `3.x` version, requires
  `replication.async` exactly when `mode` is `async`, and refuses changing `mode` while `replicas` is
  greater than 0. `Instance` gains the scale subresource (`kubectl scale instance <name>
  --replicas=<n>`) and a `REPLICAS` printer column (`status.replicas`, the number of streaming
  replicas).
- `spec.replication.failover` (`enabled`, true by default, and `after`, `5m` by default and at least
  `1m`): with a streaming replica, a primary whose pod is not ready for longer than `after` is
  reported as failed (`Available` condition, reason `PrimaryFailed`). No replica is promoted yet.
- Fencing of the primary, with replicas and failover enabled: a sidecar (`quay.io/kubebird/fence`, or
  the manager's `FENCE_IMAGE`) renews the `<name>-primary` Lease as the new `<name>-firebird`
  ServiceAccount, and the server only runs while it does. While the API server can't be reached, it
  keeps running as long as every replica confirms, through a sidecar of its own on port 3055, and is
  stopped 30 seconds after one doesn't. Every member also renews a Lease of its own, `<name>-<n>`.
  Needs Kubernetes 1.29 or later; the operator gains permissions on Leases,
  ServiceAccounts, Roles and RoleBindings.
- In sync mode, a replica that stops answering (e.g. its node is lost) holds the primary's commits for
  about 3 seconds, or 10 on a session already connected to it, instead of minutes: the primary reaches
  its replicas through a proxy in the `fence` sidecar, which a sync primary now runs even with
  `failover.enabled: false`. The operator needs a sidecar image that has the proxy. A session that
  loses a replica it was connected to gets every replica seeded again, since Firebird stops sending
  its changes to all of them; so does a network cut longer than about 10 seconds.
- In async mode, segments the replication volume can't take are kept on the primary's PVC and shipped
  once it's back, so commits no longer wait for it, and an idle database catches up too.
- In async mode, only the current primary can ship journal segments: each move of the primary role
  raises `status.replication.epoch`, and an older primary's archive command refuses to run.
- Liveness and readiness probes (TCP on 3050) on every primary: a hung server is restarted, and the
  `<name>` Service only routes to a server accepting connections.
- The primary side of sync replication. With `replicas` greater than 0, Kubebird publishes every
  database (and, from the `security-database-init` init container, the security database) for
  replication, recording them in `status.replication.publishedDatabases`, and mounts a generated
  `replication.conf` from a `<name>-replication` Secret, listing every replica for the databases it
  holds, and restarting the pod whenever it changes. A SYSDBA password containing any of `@#"{}` (or
  leading/trailing spaces), which `replication.conf` can't hold, is refused. Scaling back to 0 removes the Secret and restarts the pod without it; the databases stay
  published, which is harmless. The manager's Role can now update and delete Secrets.
- Enabling `replicas` on an `Instance` created by Kubebird 0.5.0 moves it onto member names: the
  first replica member, `<name>-0`, is seeded with the old primary held, which never serves again,
  then promoted (its databases taken out of replica mode before it restarts as the primary); the
  `<name>` StatefulSet is removed, `<name>-primary` and `<name>-shadow` are deleted once `<name>-0`
  serves, and the replicas are seeded from it. Progress is in `status.replication.promotion`.
- The replica pods: with `replicas` greater than 0, each replica is a member of the `Instance`, a
  single-pod StatefulSet numbered after the primary's (`<name>-1`, pod `<name>-1-0`, ...), with its
  own `<name>-<n>-data` PVC (sized by `replication.storage`, else `storage.primary`, and deleted
  along with its replica and with the `Instance`), its own `<name>-<n>-shadow` PVC with
  `storage.shadow`, holding a shadow of every `shadow: true` database that the seed creates on the
  replica (a stale shadow file left by an earlier seed is removed first, since Firebird would take
  it for the new copy's shadow), `spec.affinity`, a headless `<name>-members`
  Service the primary reaches them through, and a `<name>-ro` Service for clients
  (`replication.service`). A change to the replicas' pod template restarts them one at a time. They don't set `FIREBIRD_ROOT_PASSWORD`, since SYSDBA's password will reach
  them through the replicated security database. Each becomes ready, and joins `<name>-ro`, once
  seeded; `status.replication.replicas` lists every replica with its state (`Pending`, `Seeding`,
  `Streaming` or `Failed`), the databases it holds and a message. Scaling back to 0 deletes them and
  their PVCs.
- Seeding the replicas from the primary. Once the primary is ready with every database published,
  the replicas waiting for a seed whose pod is up are copied the primary's database files, the
  security database included (so users and passwords replicate too), which keeps each database's
  identity: the primary restarts into a `replica-seed` init container, serving nothing (reads
  included) until the copy is done, each target replica restarts into its own, and the operator
  copies every file to it through the API server's exec, checking each copy's sha256. Once every
  target has installed its copies as a read-only replica and is ready, the primary's server starts,
  already streaming to them, and they're reported `Streaming` once it's ready. `status.phase` is
  `Seeding` from the primary's restart until then. A replica added by scaling up gets every database, and a database added
  while there are replicas is copied to each (only that one), restarting the primary and those
  replicas. A seed survives a restart of the operator, reusing the copies it already verified;
  scaling a replica away drops it from the seed. Copying is bound by the API server's exec streams
  (about 75 MB/s on a single-node Kind cluster).
- A database removed from `spec.databases` is dropped from every replica too, through the replica's
  server (`gfix -shut single -force 0` first, disconnecting clients and the primary's replication),
  once the replica is ready.
- Detecting a replica that missed the primary's changes. The primary's `replication.log` is kept on
  its PVC (`.kubebird-replication.log`, mounted at `/opt/firebird/replication.log`) and read every 30
  seconds while there are replicas (the manager's new `--replication-log-poll-interval` flag, at
  least `1s`), recording how far in `status.replication.logOffset`. A replica
  it reports unreachable is set `Failed` (recording when in `status.replication.replicas[].failedAt`),
  taken out of `<name>-ro`, and seeded again with every database once its pod is back. The primary's
  `replication.conf` keeps listing it until then, so the seed restarts the primary only once; only
  a replica whose server isn't back within 3 minutes is taken out of it (restarting the primary). Adding the log's mount restarts the primary of an Instance that already has replicas.
- Major upgrades with replicas: the replicas keep the old version and serve reads while the primary
  is backed up, then, once the new version restores onto fresh storage, are set `Failed` (their
  copies can't follow the restored databases), restart on the new version and are seeded again in
  full once the upgrade is done. A `3.x` Instance can be upgraded to `4.x` with `replicas` added at
  once: the old server's detected version no longer refuses them.
- Async replication (`replication.mode: async`): the primary journals its changes and ships the
  segments to the replicas through a `<name>-replication` PVC, which needs a `ReadWriteMany` storage
  class (`replication.async.storage`) that doesn't squash root, and is deleted at `replicas: 0` and
  with the `Instance`. Commits never wait for the replicas, and a replica that was unreachable
  catches up once back, with no seed; changes reach the replicas within about
  `replication.async.archiveTimeoutSeconds`. Seeding works as in sync mode, holding the primary for
  the copy. Replication stopped on the primary (once `replication.async.maxPendingSegments` segments
  wait, e.g. while the volume is unavailable) and errors in a replica's own `replication.log` set the
  replicas concerned `Failed` and seed them again; Kubebird trims either log past 16 MiB. A volume
  that hangs rather than fails (e.g. an NFS server unreachable from a hard mount) doesn't stop the
  primary: every access to it gives up after a few seconds (2s, 30s for copying a segment), the
  segments waiting on the primary's volume and shipped once it's back, while sessions are attached;
  meanwhile each commit takes up to that timeout longer per waiting segment. Async mode doesn't
  restrict the SYSDBA password.
- With async replicas, a version change within a major version moves the two sides in turn, so a
  replica is never older than the primary: on an upgrade the replicas restart on the new image one
  at a time, the primary keeping its writes, then the primary follows; on a downgrade the primary
  goes first. Neither side moves while replicas are being seeded.
- With sync replicas, a version change within a major version (either direction) no longer leaves the
  replicas to be seeded again: the primary restarts on the new image held before its server starts
  (`status.replication.rollout`, phase `Upgrading`), the replicas restart on it one at a time while
  `<name>-ro` keeps serving reads, and the primary's server only starts once every streaming replica
  is ready again. The primary serves nothing until then, and no replica misses a change. Without a
  streaming replica, both sides still move at once.
- A full reseed of a replica now removes the database files the primary no longer replicates from
  its volume (e.g. a database dropped while the replica was `Failed`), rather than leaving them
  there.
- Each replica pod gets the `kubebird.github.io/firebird-version` label too, with the version its
  own server reports (detected once the replica serves reads, and again when its pod is recreated,
  e.g. rolled onto another release), so a rollout's progress shows in `kubectl get pods -L
  kubebird.github.io/firebird-version`.

### Changed

- A new `Instance` runs its Firebird server as its first member: the `<name>-0` StatefulSet (pod
  `<name>-0-0`) on the `<name>-0-data` PVC (and `<name>-0-shadow`), instead of the `<name>`
  StatefulSet (pod `<name>-0`) on `<name>-primary` (and `<name>-shadow`), so that, with read-only
  replicas, the primary role can later move between members: a member's StatefulSet selects its pod
  by the instance and member labels alone, and is governed by the headless `<name>-members` Service,
  whatever its role. An `Instance` created by 0.5.0 keeps
  its names, and nothing about it is moved or restarted by the upgrade. `status.names` (`Members` or
  `Legacy`, decided once) and `status.primaryMember` (the StatefulSet holding the primary role)
  record which. Scripts that address the pod or the PVCs by name need the new names for new
  instances.
- The manager now watches the Firebird pods of every `Instance`, with or without replicas, and the
  replica pods, reconciling an `Instance` as soon as one of its pods changes (e.g. the primary
  becoming ready, or a replica reaching its seed init container) instead of waiting for its
  StatefulSet's status to change.
- The manager's Role now also needs the `update` and `delete` verbs on `secrets` (for the
  `<name>-replication` Secret). The Helm chart and `dist/install.yaml` include them; if you manage
  the operator's RBAC yourself, apply the new Role along with the new image.

### Fixed

- Restoring a `shadow: true` database from its backup no longer fails once with "Shadow 1 already
  exists" (recorded in `status.error` until the next reconcile): `gbak` restores the shadow itself, so
  Kubebird only creates it when the backup had none. A database without `shadow: true` is restored
  without the backup's shadows, which previously came back with it (or failed the restore without a
  shadow volume).

## 0.5.0

### Added

- A Helm chart, published with every release to `oci://quay.io/kubebird/charts` and attached
  to the GitHub Release. Its `watchNamespaces` value lists the namespaces whose `Instance` resources
  the operator manages (the release namespace by default), giving each the manager's `Role`, which
  `install.yaml` only grants in `kubebird-system`. The CRD is kept on `helm uninstall`, so
  uninstalling never deletes `Instance` resources or their data.
- An `s3` backup destination, next to `local`, copying the local backup volume's backups to an
  S3-compatible bucket (AWS S3, MinIO, Silo, Ceph, R2, ...) as plain objects with the
  [AWS CLI](https://aws.amazon.com/cli/) (`amazon/aws-cli:2.42.6` by default), under `prefix` (`<namespace>/<name>` by
  default), with the same relative paths as on the backup volume (e.g.
  `hour/<database>-<timestamp>.fbk`, `base/<database>.fbk`). Scheduled backups sync their
  frequency's directory after every run and delete the frequency's objects older than its retention,
  judged by the timestamp in their names, as locally; the delete-time and major upgrade backups sync
  `base/`, and wait until the upload succeeds. When an `Instance` starts with an empty backup volume, a
  new `backup-restore` init container downloads `base/` from the bucket first, so a lost backup PVC
  (or cluster) can be recovered from S3 alone. The S3 credentials come from a Secret's
  `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` keys, or the AWS CLI's default credential chain (IRSA,
  EKS Pod Identity, instance profiles, ...). Objects aren't encrypted by Kubebird (use the bucket's
  default encryption); each records the Firebird version its backup was taken with in its
  `firebird-version` metadata.
  `insecureSkipTLSVerify: true` skips verifying the endpoint's TLS certificate, e.g. for a self-signed
  one. Adding an `s3` entry restarts the Firebird pod once.
- An `s3` destination no longer needs a `local` one. On its own, no backup PVC is created: `gbak`
  streams every backup straight into the bucket with `aws s3 cp -`, under a temporary `.partial` name until
  the whole backup made it, gzip-compressed on the fly when `backup.compress` is true. Runs of the same
  frequency starting in the same second each claim their own timestamp with a conditional
  (`If-None-Match: *`) upload. The delete-time and major upgrade backups are then the only copy, so
  they wait until the upload succeeds. A new or recreated `Instance` (or a major upgrade) restores from
  the bucket through a temporary `emptyDir`, deleted once every database is restored.
  `mode.type: physical` still needs a `local` destination, since `nbackup` can't stream. The AWS CLI's
  self-contained distribution (about 280 MB) is copied into the Firebird image's container for this,
  and brings its own CA bundle, so `https://` endpoints (AWS S3 included) are verified although the
  Firebird images ship no CA certificates.
- Regular Firebird users. `spec.authentication` now maps each user name to its credentials: `sysdba`
  configures SYSDBA as before, and any other key declares a regular user, whose password comes from
  `secretRef`, or from a generated `<name>-user-<user>` Secret (lowercased, underscores turned
  into dashes) when it's empty. Kubebird creates each user in the security database once the pod is
  ready, applies a changed Secret's password on the running server without restarting the pod, and
  deletes a user removed from `spec.authentication` (only users it created itself). The users it
  manages are listed in the new `status.users`. Existing manifests with only `authentication.sysdba`
  keep working unchanged.
- `spec.databases[].owner` creates a database, and restores it from its backup, as `sysdba` (the
  default) or one of the regular users, which then owns it. Firebird can't change a database's
  owner, so the CRD rejects changing `owner` on a database already declared.

### Changed

- The generated SYSDBA Secret is now named `<name>-user-sysdba` instead of `<name>-sysdba`, like
  every other user's. For an existing `Instance`, the new Secret is created with the old one's
  password, so SYSDBA's password doesn't change; the old `<name>-sysdba` Secret is left in place and
  can be deleted once the upgraded operator has created the new one. Clients reading the password
  from the old Secret should switch to the new one.
- In the Go API (`api/v1`), `AuthenticationSpec` is now a `map[string]UserAuthSpec` keyed by user
  name (`SysdbaUserName`, `"sysdba"`, for SYSDBA), replacing the `Sysdba SysdbaAuthSpec` field. The
  YAML shape of `authentication.sysdba` is unchanged.

## 0.4.0

### Added

- Changing `spec.version` on a live `Instance` now follows the Firebird upgrade path. Within the same
  major version (e.g. `4.0.3` to `4.0.5`, or back), the pod just restarts on the new image, as before.
  To a newer major version (e.g. `3.0.14` to `4.0.3`, or `4.0.3` to `5.0.4`), Kubebird stops the pod,
  backs up every database and the security database with the old version's `gbak` into the backup
  volume's `base/` directory, releases the primary and shadow PVCs and starts the new version on
  fresh ones, restoring everything; it needs a local backup volume. Progress shows as
  `status.phase: Upgrading` and in the new `status.upgrade` field (`fromVersion`, `toVersion`,
  `stage`). Previously, a major version change restarted the new version on the old version's files,
  which it can't open. Moving to an older major version is refused, in `status.error`, leaving the
  running server alone.
- When the security database comes from a Firebird 3 backup into a newer version, whether by an
  in-place upgrade or by recreating the `Instance` with a bumped `spec.version`, its users are now
  migrated into the new version's default security database following the Firebird 4.0 migration
  guide, passwords included, instead of being lost to a stock security database. The
  `security-database-init` init container now restores the most recent `securityM.fbk` backup of a
  major version no newer than its own, rather than only its own version's.

- `spec.backup.mode` picks how scheduled backups (`spec.backup.retention`) are taken: `type: logical`
  (the default, `gbak` as before) or `type: physical`, an `nbackup` backup taken by the live server
  through the Services API (`fbsvcmgr -action_nbak`), written as `<frequency>/<database>-<timestamp>.nbk`
  and pruned under the same retention. Physical runs, across every frequency, wait for each other on
  the shared `.scheduled-backup.lock` `flock` again, since Firebird refuses two `nbackup` runs of one
  database at the same time. With `incremental: true` (physical only), each run instead adds to a pool,
  `<frequency>/pool-<timestamp>`: the first run takes a level 0 backup of every database, later runs
  level 1 backups relative to it. Once the pool's level 0 is older than the retention, the next run
  starts a new pool and, once it succeeds, deletes the old one. Since a level 1 backup is always
  relative to the database's latest level 0, `incremental` allows only one enabled retention
  frequency. On Firebird 4.0 and later, every level 0 backup also prunes the database's backup
  history (`RDB$BACKUP_HISTORY`) down to itself (`-nbk_clean_history -nbk_keep_rows 1`); Firebird 3.0
  can't prune it, so there it keeps one row per run. The delete-time `backupOnDelete` backup is
  always a `gbak` one.

- Kubebird now labels the objects it generates for an `Instance` with
  `kubebird.github.io/firebird-version: <version>`: the Firebird server pod, the StatefulSet, the
  Service, the aliases ConfigMap, the scheduled backup CronJobs (and their Jobs' pods) and the
  delete-time backup Pod. The version comes from the running server itself (e.g. `3.0.14`), not from
  `spec.version`, and is also recorded in the new `status.firebirdVersion` field. It is detected
  once per server pod through the Services API (`fbsvcmgr -info_server_version`), so it works even
  for an `Instance` with no databases, and is detected again after the pod is recreated, e.g.
  following a `spec.version` change. The label never goes into the StatefulSet's selector or pod
  template, so detecting it doesn't restart the pod. The PVCs (primary, shadow and backup) and the
  SYSDBA Secret, including one supplied via `spec.authentication.sysdba.secretRef`, get it too:
  since they are created before the server runs and outlive the `Instance`, Kubebird patches just
  that label onto them once the version is known, and updates it when it changes. After deleting
  and recreating an `Instance` with a new `spec.version`, the surviving backup PVC and Secret keep
  the old version's label until the new server's version is detected, then switch to it. This
  needs the new `patch` verb on `persistentvolumeclaims` and `secrets` in the manager's Role, so
  apply the new RBAC along with the new image.

### Changed

- The generated SYSDBA Secret is now named `<name>-user-sysdba` instead of `<name>-sysdba`, like
  every other user's. For an existing `Instance`, the new Secret is created with the old one's
  password, so SYSDBA's password doesn't change; the old `<name>-sysdba` Secret is left in place and
  can be deleted once the upgraded operator has created the new one. Clients reading the password
  from the old Secret should switch to the new one.
- The e2e suite runs against Firebird `3.0.14`, `4.0.3` and `5.0.4`: the version most specs deploy
  now comes from `FIREBIRD_VERSION` (default `3.0.14`, e.g. `FIREBIRD_VERSION=5.0.4 make test-e2e`),
  and the CI `test-e2e` workflow runs one job per version, all of which must pass before an image is
  published or a release is cut. The delete/recreate upgrade spec also covers `4.0.3` to `5.0.4` now.

- Scheduled backups (`spec.backup.retention`) are now `gbak` backups instead of `nbackup` ones, still
  taken by the instance's own live server through the Services API (`fbsvcmgr -action_backup`
  instead of `-action_nbak`). They're written as `<frequency>/<database>-<timestamp>.fbk` (`.fbk.gz`
  when `spec.backup.compress` is `true`) and restored with `gbak -create` instead of `nbackup -R`.
  A `gbak` backup never puts the database into physical backup mode: writes and schema changes
  carry on while it runs, and backups of the same database no longer conflict with each other, so
  the hangs and "Database is already in the physical backup mode" failures they could hit are gone.
  `.nbk` backups left by earlier versions stay where they are and are pruned under the same
  retention as the new ones. The security database is still not covered by scheduled backups, since
  the Services API refuses it while the server has it open.
- Scheduled backup Jobs no longer take the shared `.scheduled-backup.lock` `flock`, since concurrent
  `gbak` backups don't need it: overlapping runs (e.g. the hourly and daily ones at 00:00 UTC) now
  run side by side instead of waiting for each other. The lock file left on the backup volume by
  0.3.1 is no longer used and can be deleted. Two runs of the same frequency starting within the
  same second still never share a file name: each run claims its timestamp with a
  `.claim-<timestamp>` file, created exclusively (`set -C`), before using it. The 6-hour
  `activeDeadlineSeconds` stays, so a hung backup still can't stop its frequency's backups for good.

## 0.3.1

### Added

- Scheduled backup Jobs (`spec.backup.retention`) now have an `activeDeadlineSeconds` of 6 hours,
  counted from the Job's start, time spent waiting for another scheduled backup included. A hung
  backup used to run forever, holding up every other frequency's backups and, since each CronJob
  forbids concurrent runs, silently stopping its own frequency's backups for good; it's now stopped
  and reported as a failed Job, and the next scheduled run tries again. The deadline doesn't make a
  wedged Firebird server recover by itself — once two backups of a database have collided, Firebird
  can keep hanging every later backup of it until the pod is restarted — but it makes the failure
  visible instead of silent.

### Fixed

- Scheduled backups of different frequencies that came due at the same moment (e.g. the hourly and
  daily backups at 00:00 UTC) raced each other on the same database, and all but one failed with
  "unsuccessful metadata update / ALTER DATABASE failed / Database is already in the physical backup
  mode" — or, sometimes, all of them hung. Each CronJob's `Forbid` concurrency policy only kept it
  from overlapping with itself. Every scheduled backup Job now takes an exclusive `flock` on a lock
  file at the root of the backup volume (`.scheduled-backup.lock`), shared by all frequencies, and
  waits for it, so overlapping runs take turns instead. The lock is released by the kernel whenever
  a Job's pod stops, so a killed run never leaves a stale one behind.
- Two runs of the same frequency starting within the same second — a Job created by hand with
  `kubectl create job --from=cronjob/...` while that CronJob's own run was in flight, which `Forbid`
  doesn't prevent — computed the same timestamped file name, and the second failed with "Error
  creating backup file: ... File exists". The timestamp is now taken once the lock is held, and a
  run waits for the next second if a backup in its frequency's directory already carries the current
  one.

## 0.3.0

### Added

- `spec.backup`: configures backing up the instance's databases. `spec.backup.enabled` turns on the
  ability to back up, but by itself creates nothing — a dedicated PVC (`<instance-name>-backup`),
  mounted into the pod at `/var/lib/firebird/backup` and sized via
  `spec.backup.destinations[].local.storage`, is only actually created when
  `spec.backup.destinations` also has a `local` entry (the only backup destination currently
  implemented; `destinations` is a list so others can be added later without a breaking change).
  The CRD rejects `spec.backup.enabled: true` with an empty `spec.backup.destinations`.
  Like the primary/shadow PVCs, the backup PVC is never owner-referenced to the `Instance`.
- Deleting an `Instance` now always deletes its primary PVC, and its shadow PVC if `storage.shadow`
  was set, regardless of `spec.backup` — a behavior change from always leaving all storage in
  place. Without a local backup volume configured, this permanently destroys the `Instance`'s data.
- `spec.backup.backupOnDelete` (defaults to `true`) controls whether deletion runs that final backup
  at all: set to `false`, deletion skips straight to releasing the primary/shadow storage, leaving
  an already-existing backup PVC as-is (whatever an earlier backup left in it) rather than adding a
  fresh one. Has no effect without a local backup volume configured, since there's nothing to back
  up into either way.
- Whenever a local backup volume exists and `spec.backup.backupOnDelete` is `true`, deletion backs up every database in `status.databases`
  into a fixed `base` subdirectory of the backup volume (`<mount>/base/<database>.fbk`, via
  `gbak -backup -verify`) before releasing the primary/shadow PVCs, and always leaves the backup
  PVC in place afterward — there's no way to opt out of retaining it once it exists. `base` doesn't
  need to be named after the `Instance`: the backup volume is already a PVC dedicated to that
  `Instance` (named `<instance-name>-backup`), so a fixed subdirectory name avoids stuttering the
  name into the path a second time. `gbak` can't back up a database that a live server still has
  open, so this first stops the pod (scaling the StatefulSet to 0 replicas) and runs every backup —
  including the security database's, see below — from a short-lived helper Pod that mounts the same
  primary, backup, and (when configured) shadow PVCs instead, deleting the Pod again once it
  succeeds. Without a local backup volume, there's no backup PVC to consider, and the primary/shadow
  PVCs are released immediately with no pod restart.
- Recreating an `Instance` closes that loop, but only when a local backup volume was configured
  before deletion: for a database not already on the (now fresh) primary PVC, the backup volume is
  checked for a matching `base/<database>.fbk` backup, and if one is there it's restored via
  `gbak -create -verify` (recreating the shadow file too, for a `shadow: true` database) instead of
  creating an empty database — so an `Instance` deleted with a backup volume can be fully recreated
  from its own backup PVC. This also covers upgrading between Firebird major versions: recreating
  with a different `spec.version` restores the backup taken by the old version's `gbak` using the
  new version's own `gbak` and server, verified end-to-end (backup, delete, recreate with a bumped
  `spec.version`, then confirm a table created before deletion is still there). Without a backup
  volume, a recreated `Instance` starts fresh instead.
- `status.message` now tracks deletion progress instead of showing a stale pre-deletion value:
  `"Deleting Instance"`, then (when backing up) `"Stopping the Firebird pod to back up its
  databases"` while it does that, `"Backing up databases into the backup volume"` while the helper
  Pod runs, `"Releasing primary and shadow storage"`, then `"Removing finalizer"`.
- `status.warning`: a non-fatal notice, surfaced through `status.message`/the `MESSAGE` printer
  column, that the backup volume holds a `.fbk` for a database no longer in `spec.databases` — e.g.
  because the `Instance` was recreated with a different database list, or a database was dropped
  after its backup was taken — so it was left unrestored instead of silently ignored. Cleared once
  no orphaned backup remains.
- The security database (`securityN.fdb`) now lives on the primary PVC (`/var/lib/firebird/data`)
  instead of the image's own ephemeral install directory, so it survives a pod restart. A new
  `security-database-init` init container seeds it there — on every fresh primary PVC, since
  deleting an `Instance` always deletes the previous one — from the image's own default the first
  time, before the `firebird` container starts; the `security.db` alias in `databases.conf` and a
  new `FIREBIRD_CONF_SecurityDatabase` environment variable both point the live engine at this same
  relocated path.
- Whenever a local backup volume exists, deleting an `Instance` now also backs up the security
  database itself (into `<mount>/base/securityN.fbk`, via the same offline `gbak -backup -verify`
  described above) before releasing the primary PVC that carries it, and `security-database-init`
  restores that backup — via its own local `gbak -create -verify` — in preference to the image's
  stock default when the `Instance` is recreated under the same name — so users/roles created
  directly in the security database now survive a delete/recreate cycle the same way application
  data in `spec.databases` already did (both only with a backup volume configured — see above).
  This backup runs unconditionally whenever it runs at all, even when `status.databases` is empty,
  since the security database always exists regardless of `spec.databases`.
- `spec.backup.image`: optionally overrides the image (including tag) used to run the short-lived
  helper Pod that backs up an `Instance`'s databases on deletion. Defaults to
  `<spec.image>:<spec.version>` — the same image the `firebird` container and the
  `security-database-init` init container run — when left unset.
- Rotating the SYSDBA Secret's password now restarts the pod to apply it: the `StatefulSet`'s pod
  template carries a `kubebird.github.io/sysdba-password-hash` annotation hashing the Secret's
  current password, so a rotation changes the template and the `StatefulSet` controller's own
  rolling update recreates the pod, letting the image's entrypoint apply the new password the same
  way it already does for a brand-new `Instance` — rather than Kubebird pushing the change to the
  live server itself.
- `spec.backup.retention`: recurring scheduled backups, independent of `backupOnDelete` and running
  for as long as the `Instance` exists rather than only at deletion. Its five fields (`hour`,
  `day`, `week`, `month`, `year`) are each both the switch for that frequency (empty, the default,
  or a zero duration disables it) and how long its backups are kept, as a time-based
  `<n><unit>` duration — `h` (hours), `d` (days), `w` (weeks), `m` (months), `y` (years); e.g.
  `day: 3d` takes a daily backup and deletes that frequency's backups older than three days. The
  CRD rejects any other format. Has no effect without a local backup volume
  configured, same as `backupOnDelete`.
- Each enabled frequency gets its own native `batch/v1` `CronJob` (`<name>-backup-<frequency>`), on
  a fixed schedule matching its name (hourly on the hour, daily at 00:00 UTC, weekly at 00:00 UTC
  on Sunday, monthly at 00:00 UTC on the 1st, yearly at 00:00 UTC on January 1st) — removed again if
  that frequency's retention is later unset (or set to a zero duration). Kubernetes' own CronJob controller drives each
  one's actual run schedule; Kubebird doesn't track or poll individual runs itself.
  `ConcurrencyPolicy: Forbid` skips a run outright rather than queueing or overlapping it with one
  still in flight, and `BackoffLimit: 0` means a failed run isn't retried either — both cases just
  wait for the next scheduled tick instead. Keeps the last successful Job and the last 3 failed ones
  (`SuccessfulJobsHistoryLimit`/`FailedJobsHistoryLimit`) for troubleshooting.
- Each run backs up every database in `status.databases`, using the same physically-consistent,
  guarded-lock backup `nbackup` performs — but reached through the Services API
  (`fbsvcmgr ... -action_nbak`) against the instance's own already-running server, since `nbackup`
  itself only operates on a database local to wherever it runs. Per the Services API's own
  conventions, both the source database and the backup file are resolved on the server, so the
  backup lands directly in the backup volume already mounted into the live `firebird` container —
  the CronJob's Job reaches the server over the network, through the instance's `Service` with the
  SYSDBA credentials from the Secret, and mounts only the backup PVC, to prune expired backups (see
  below). Since that PVC is `ReadWriteOnce`, the Job has a required pod affinity to the Firebird
  pod's own node. The `Service`'s selector (and the
  `StatefulSet`'s own `Selector`/pod template) requires an `app.kubernetes.io/component: firebird`
  label that only the actual Firebird pod carries, so the Job's own pod is never routed to as a
  broken Endpoint despite sharing the rest of the `Instance`'s labels. Unlike `backupOnDelete`'s
  `gbak` backup, this never stops the pod. The security database is deliberately excluded: unlike `spec.databases`,
  it can't be `nbackup`'d while the server has it open, neither locally nor remotely through the
  Services API, so it stays covered only by the `backupOnDelete` backup taken on deletion. Each
  backup is written as `<frequency>/<database>-<timestamp>.nbk`, where `<timestamp>` is the run's
  own UTC start time (`YYYYMMDDTHHMMSSZ`), so every run writes a new file and never collides with an
  earlier one. Once all of a run's backups have succeeded, the same Job deletes every backup in that
  frequency's directory whose file name timestamp is older than the retention (via GNU `date -d
  "<n> <unit> ago"`, so months and years follow the calendar); a failed run exits before pruning, so
  it never deletes older backups.
- `spec.backup.compress` (defaults to `false`): when `true`, each scheduled backup's own Job
  gzips every backup it takes right after `fbsvcmgr` writes it (neither `nbackup` nor `fbsvcmgr`
  can compress their own output), to `<frequency>/<database>-<timestamp>.nbk.gz`, before pruning.
  gzip is the only compressor the `firebirdsql/firebird` image ships. When `false`, scheduled
  backups stay as plain `.nbk` files; the delete-time `gbak` backups are never compressed either way.
- New RBAC marker (`get;list;watch;create;update;patch;delete` on `batch`'s `cronjobs`) for the
  scheduled-backup CronJobs above.

### Changed

- The generated SYSDBA Secret is now named `<name>-user-sysdba` instead of `<name>-sysdba`, like
  every other user's. For an existing `Instance`, the new Secret is created with the old one's
  password, so SYSDBA's password doesn't change; the old `<name>-sysdba` Secret is left in place and
  can be deleted once the upgraded operator has created the new one. Clients reading the password
  from the old Secret should switch to the new one.
- The SYSDBA Secret is no longer owner-referenced to the `Instance`, so it now survives deleting
  the `Instance` — like the backup PVC, but unlike the primary/shadow PVCs, which are never
  owner-referenced either but are explicitly deleted by the controller itself on every deletion —
  instead of being garbage-collected along with it; recreating an `Instance` under the same name
  reuses that same Secret and its password rather than generating a new one. When
  `spec.authentication.sysdba.secretRef` is set, that Secret must already exist — reconciliation now
  fails with an error if it's missing instead of auto-creating it; the default
  `<instance-name>-sysdba` Secret is still created automatically when it doesn't already exist.

### Fixed

- `reconcileDatabases` now checks whether a pending database's file already exists on the primary
  PVC before running `CREATE DATABASE`, and just registers it into `status.databases` — alongside
  its already-unconditional `databases.conf` alias — instead of re-creating (and risking
  clobbering) it. This guards a crash-recovery window: a previous reconcile may have already run
  `CREATE DATABASE` and then failed before recording it in `status.databases`.
- The generated SYSDBA password could occasionally start with `-`, which broke any tool invoked
  with it as a bare `-password <value>` CLI argument (e.g. `isql`, misparsing the leading `-` as a
  flag of its own rather than part of the password). `generateRandomPassword` now rejects that
  case and generates another password instead.

## 0.2.0

Rewrite of the operator from Python/`kopf` to Go, scaffolded with Kubebuilder v4
(`go.kubebuilder.io/v4`, single-group layout). The `Instance` CRD (`kubebird.github.io/v1`) and
its spec shape are unchanged; this section tracks where the implementation differs from the
`0.1.0` Python operator below.

### Added

- `Instance` lifecycle driven by a `controller-runtime` `Reconcile` loop instead of separate
  `create_fn`/`update_fn`/`delete_fn` handlers, guarded by a `kubebird.github.io/finalizer`
  finalizer so deletion is observed before owner-referenced resources are garbage-collected.
- Databases are created/dropped by `exec`-ing `isql` inside the `firebird` container (via
  `client-go`'s `remotecommand`) rather than through a Go database driver, so `pageSize`,
  `charset`, and `collation` are always applied faithfully instead of being silently overridden.
- SYSDBA password rotation execs `isql` against the security database file directly (an
  embedded, OS-trusted connection) instead of shelling out to `gsec`, and is triggered by a
  `Watches(&corev1.Secret{}, ...)` mapped through a field indexer on `secretRef`, so it fires as
  soon as the Secret changes rather than on a polling interval.
- `status.databases` tracks which databases have been created, making both creation and
  drop idempotent across reconciles; `status.databaseCount` (`len(status.databases)`) is
  exposed as its own printer column since CRD `JSONPath`s can't apply a length function.
- `status.phase` (`Provisioning`/`Ready`/`Deleting`), `status.error`, and `status.message` are
  exposed as `Status`/`Message` printer columns alongside `Version` and `Databases`.
- Primary/shadow PVCs are deliberately **not** owner-referenced to the `Instance` (unlike every
  other resource Kubebird creates), so an `Instance`'s data now survives deleting the `Instance`
  unless the PVCs are removed directly — a behavior change from the Python operator's blanket
  `kopf.adopt()`.
- Database aliases are registered via a ConfigMap mounted with `SubPath` directly at
  `/opt/firebird/databases.conf`, rather than a writable `emptyDir`; because a `SubPath` mount
  replaces that file wholesale, a `security.db` alias is also appended so the image's own
  default alias for the security database isn't dropped.
- RBAC, CRD, and Deployment manifests are generated via `make manifests` (Kubebuilder markers in
  `internal/controller/instance_controller.go`) instead of a hand-maintained
  `deploy/operator.yaml`; `make build-installer` emits a consolidated `dist/install.yaml`.
- GitHub Actions workflows split into `lint.yml`, `test.yml` (envtest/Ginkgo), `test-e2e.yml`
  (against a Kind cluster), and `release.yml` (triggered by pushing a semver tag, publishing to
  `quay.io/kubebird/operator` and attaching `install.yaml` to a GitHub Release).
- `dev-image.yml` builds and pushes `quay.io/kubebird/operator:dev` on every push to `main`,
  giving a rolling image that tracks `main` without cutting a versioned release or GitHub
  Release.
- `release.yml` and `dev-image.yml` both call `lint.yml`, `test.yml`, and `test-e2e.yml` as
  reusable workflows and gate their build/publish job on all three succeeding
  (`needs: [lint, test, test-e2e]`), so a tag or `main` push that fails lint, tests, or e2e
  tests never reaches `quay.io` or cuts a release.
- The `firebird` container sets `allowPrivilegeEscalation: false` and a `RuntimeDefault` seccomp
  profile, satisfying the `baseline` Pod Security Standard (it still runs as root, since the
  `firebirdsql/firebird` entrypoint needs full DAC override whenever `FIREBIRD_ROOT_PASSWORD` is
  set, which Kubebird always does — so it cannot satisfy `restricted`).
- Manager configuration moved from `NAMESPACE`/`LOG_LEVEL` environment variables to a required
  `WATCH_NAMESPACE` environment variable (single or comma-separated namespaces) plus standard
  `controller-runtime` flags (e.g. `--zap-log-level`) for logging.

## 0.1.0 (2026-08-13)

Initial release.

### Added

- `Instance` custom resource (`kubebird.github.io/v1`) and its full lifecycle: `create_fn`,
  `update_fn`, and `delete_fn` handlers built on `kopf`.
- Deploys a Firebird instance as a `StatefulSet` (1 replica), using the `image`/`version` given
  in `spec`.
- Creates a `Service` for the instance (`spec.service.type`, default `ClusterIP`), exposing
  `spec.service.port` (default `3050`).
- Provisions PVCs for primary storage (`storage.primary`, required) and shadow storage
  (`storage.shadow`, required only when a database uses `shadow: true`).
- Creates each database listed in `spec.databases` via `isql`, with configurable `pageSize`
  (`4096`/`8192`/`16384`, default `8192`), `charset`, and `collation` (both default `UTF8`), and
  optional shadow-file creation (`CREATE SHADOW`).
- Registers a Firebird alias per database in `/opt/firebird/databases.conf` (via a ConfigMap +
  writable `emptyDir`), so clients can connect by alias instead of the in-pod path.
- Manages SYSDBA authentication: auto-generates a `<instance-name>-sysdba` Secret
  (`username`/`password` keys) when `authentication.sysdba.secretRef` isn't set, or reads a
  user-provided secret otherwise.
- Labels every created object with `kubebird.github.io/instance: <name>` for easy discovery via
  `kubectl get all,pvc,secrets -l ...`.
- Adopts every created object (`kopf.adopt()`) so deleting the `Instance` garbage-collects them
  automatically.
- Reports reconciliation progress via `status.phase`/`status.message`, and any handler failure
  into `status.error`, surfaced through the CRD's `Error` printer column.
- `update_fn` reconciles `spec.service.type`/`spec.service.port`/`spec.version` changes and
  provisions newly-added entries in `spec.databases` without restarting the pod.
- `sysdba_secret_update_fn` watches the SYSDBA `Secret` and pushes a rotated password to the live
  server via `gsec`, keeping the secret and the running instance in sync.
- `delete_fn` supports clean deletion of an `Instance` and all its owned resources.
- RBAC manifest (`deploy/operator.yaml`) with namespace-scoped `Role`/`RoleBinding` and a thin
  cluster-scoped `ClusterRole`/`ClusterRoleBinding` for kopf's framework requirements.
- `Dockerfile` for building the operator into a container image, running as a non-root user.
- `kubebird-operator` console script entry point, running on `uvloop`, with `NAMESPACE` and
  `LOG_LEVEL` environment variable support.
- GitHub Actions CI workflow (lint, format, type-check, tests with coverage) and a release
  workflow publishing container images to `quay.io/kubebird/operator`.
- Test suite covering create/update/delete flows end-to-end against a real k3s cluster
  (via `testcontainers`), plus RBAC verification.
