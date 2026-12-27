# e2e and envtest coverage

Kubebird is tested at four levels, each catching what the cheaper ones can't. This document explains
how they fit together, the rules that keep the end-to-end suite reliable, and what each e2e spec
group and the envtest deletion contexts check, and why.

## How the test layers fit together

The bulk of the controller's logic is covered by plain Go tests in `internal/controller/*_test.go`,
which run without any API server. They build objects with the functions the reconciler uses, drive
reconcile steps against a `controller-runtime` fake client (`fake.NewClientBuilder`), and check what
was written. Steps that `exec` into pods use `fakeExecReconciler` (`instance_exec_test.go`), which
replaces the reconciler's SPDY executor so every exec runs on the test machine instead.
`instance_replica_seed_driver_test.go` takes this furthest: `podFS` gives each pod its own temporary
directory, with the Firebird data path moved there, so a whole replica seed runs end to end without
a cluster.

`fakePod` (`instance_provision_test.go`) does the same for the Firebird pod's own execs: each runs
its real command under `sh`, with the data, shadow and backup volumes moved into temporary
directories (in the command and its stdin) and stub `isql`, `gbak` and `fbsvcmgr` on `PATH` that
log their arguments and stdin and act on the files (a `CREATE DATABASE` creates one, `gbak` creates
the database it restores, `fbsvcmgr` keeps a list of users). A non-zero exit comes back as the
`CodeExitError` the API server's exec returns, so `databaseFileExists` tells a missing file from a
failed exec as in a cluster. Database provisioning (creating, registering an existing file,
dropping, restoring from a backup with or without a shadow, orphaned backup warnings, failures),
regular users (created, updated, deleted, a key only recased) and the S3 restore's exec paths are
tested this way, each test checking no password reached an exec's command. These were added on
2026-12-18, raising `internal/controller`'s coverage from 82% to 88.5%; every one was first seen
failing against a deliberate break of what it checks (20 in all), since the code already existed.
`findInstancesForSecret` is tested on a fake client registering the same field index as the
manager (`instanceSecretRefs`).

Much of Kubebird's behaviour lives in shell scripts the controller renders into init containers,
Jobs and execs, which run under `dash` in the Firebird images. These are tested by running the
rendered script under `sh` with stub binaries (`gbak`, `isql`, `gfix`, `fbsvcmgr`, `aws`) on `PATH`
and the volumes moved into temporary directories, then checking the files left behind. The S3 tests
in `instance_backup_s3_script_test.go` are the fullest example, with `awsStub` acting as a bucket on
disk, `gbakStub` producing (or failing to produce) a backup, and `s3ScriptRun` setting up the run.

The envtest suite (`suite_test.go`, `instance_controller_test.go`, written with Ginkgo and Gomega)
runs the controller against a real API server without kubelets, so nothing ever runs in a pod. It
covers what needs real API semantics: the CRD's CEL validation rules and defaults, finalizers and
deletion, status updates, and the multi-step flows whose stages are recorded in status. It loads the
CRD from `config/crd/bases/` with `ErrorIfCRDPathMissing: true`, so `make manifests` must have run
first. Where a step would exec into a pod, the reconciler is built with a real `ClientSet` and
`RestConfig` against the envtest API server (`kubernetes.NewForConfig`), so the attempt fails with a
proper 404 instead of a nil-pointer panic.

Everything that depends on Firebird itself, kubelets, storage or the network is left to the e2e
suite in `test/e2e`, which deploys the operator onto a Kind cluster and drives real `Instance`s. Its
files are build-tagged `e2e` and excluded from `make test`. They're still linted: `.golangci.yml`
sets `run.build-tags: [e2e]`, so `make lint` (and the `lint.yml` workflow) covers them. Without the
tag golangci-lint skipped the whole package, and when it was added on 2026-12-18 it found 45 issues
(mostly long lines and repeated strings), since fixed. The pods the S3 specs start with `kubectl run
--overrides` are now built from `corev1` types rather than nested maps.

## Running the e2e suite

`make test-e2e` creates a Kind cluster, and `BeforeSuite` (`e2e_suite_test.go`) builds and loads the
manager image, then deploys the two services some specs need, both removed again in `AfterSuite`.

Silo, an S3-compatible fork of MinIO, is deployed into the cluster's `silo` namespace (`setupSilo`,
`test/e2e/silo_test.go`) and reached at `http://silo.silo.svc.cluster.local:9000`. It backs every S3
spec, so no real AWS account is involved.

An NFS server (`setupNFS`, `test/e2e/nfs_test.go`) provides the `ReadWriteMany` storage class
async replication needs (`nfsStorageClass`, `kubebird-e2e-nfs`). It is NFS Ganesha, run through
`registry.k8s.io/sig-storage/nfs-provisioner:v4.0.8`, which provisions one directory of its export
per claim. Several of its settings come from failures found while setting it up. The export lives in
memory, because Ganesha's VFS backend misbehaved on a btrfs host; since Ganesha checks each claim
against the export's free space, the in-memory volume's `sizeLimit` must exceed what the specs
request. It runs with `-grace-period=0`, because clients' requests fail during the default 90s grace
period after a start, and the in-memory export wouldn't survive a restart anyway. Clients mount with
`vers=4.0`: with 4.1, getattr, readdir and chown failed intermittently with "Remote I/O error" in
every one of six fresh pods, while 4.0 and 3 never did. Kind's nodes already ship `mount.nfs`, and
the export has `no_root_squash`, since Firebird runs as root.

Every spec group is a function wired into the `Describe("Manager", Ordered, ...)` block of
`test/e2e/e2e_test.go`, after the CRDs and the manager are deployed and before they are torn down.
They run in this order:

| Spec function | File |
| --- | --- |
| `instanceLifecycleSpecs()` | `instance_lifecycle_test.go` |
| `instanceLegacyNamesSpecs()` | `instance_legacy_names_test.go` |
| `instanceBackupOrphanSpecs()` | `instance_backup_orphan_test.go` |
| `instanceTableRestoreSpecs()` | `instance_table_restore_test.go` |
| `instanceVersionUpgradeSpecs("3.0.14", "4.0.3")`, `("4.0.3", "5.0.4")` | `instance_version_upgrade_test.go` |
| `instanceInPlaceUpgradeSpecs()` | `instance_inplace_upgrade_test.go` |
| `instanceSecurityDatabaseSpecs()` | `instance_security_database_test.go` |
| `instanceUserSpecs()` | `instance_users_test.go` |
| `instanceReplicationSpecs()` | `instance_replication_test.go` |
| `instanceLegacyMigrationSpecs()` | `instance_legacy_migration_test.go` |
| `instanceAsyncReplicationSpecs()` | `instance_replication_async_test.go` |
| `instanceScheduledBackupSpecs()` | `instance_scheduled_backup_test.go` |
| `instanceScheduledBackupConcurrencySpecs()` | `instance_scheduled_backup_concurrency_test.go` |
| `instanceScheduledBackupIncrementalSpecs("4.0.3")`, `("5.0.4")` | `instance_scheduled_backup_incremental_test.go` |
| `instanceS3BackupSpecs()`, `instanceS3StreamingBackupSpecs()` | `instance_s3_backup_test.go` |
| `instanceS3StreamingLoadSpecs()` | `instance_s3_streaming_load_test.go` |

Most specs deploy the Firebird version in `FIREBIRD_VERSION` (`firebirdVersion` in
`instance_helpers_test.go`, `3.0.14` when unset, with `securityDatabaseFile` deriving the matching
`securityN.fdb` or `.fbk`). CI's `test-e2e.yml` runs the whole suite once per version, `3.0.14`,
`4.0.3` and `5.0.4`, in two halves, each leg on its own Kind cluster and without failing fast, so one version's
failure doesn't hide whether the others pass. Specs about version changes and incremental backups
pin their own versions and so run identically on every leg. The replication specs run on
`replicationFirebirdVersion` (`replication_helpers_test.go`), which is `FIREBIRD_VERSION` unless
that is a 3.x release, in which case they use `4.0.3`, since Firebird 3 has no replication.

### Two halves in CI (2026-12-27)

The specs run one after another, in one `Ordered` block sharing an operator and a namespace, and by
2026-12-26 a CI leg took 31 to 33 minutes: about 6 to set up (cluster, images, cert-manager, Silo,
NFS), 13.5 for the replication specs and 13 for all the others (measured on Firebird 4.0.3). So
`test-e2e.yml` runs each version as two jobs, by Ginkgo label, each on its own runner and cluster:

| Job | Label filter | Specs |
| --- | --- | --- |
| `replication` | `replication \|\| manager` | `instanceReplicationSpecs`, `instanceLegacyMigrationSpecs`, `instanceAsyncReplicationSpecs` |
| `other specs` | `!replication` | everything else |

The `manager` label is on "should run successfully", which both halves run: it waits for the manager
and records its pod's name, which the failure logs need. A new replication spec group needs
`Label(replicationLabel)` on its `Context`; a group without it runs in the other half, so none can
be left out. Spec groups must not rely on one from the other half having run before them.

`make test-e2e` still runs everything; `E2E_LABEL_FILTER='!replication' make test-e2e` runs one half.
A filter matching no spec fails (`-ginkgo.fail-on-empty`) instead of passing without testing anything.

Measured on the split's first CI run (2026-12-27), against the last run before it, the same day:

| Firebird | One job | `replication` | `other specs` |
| --- | --- | --- | --- |
| 3.0.14 | 29m28s | 17m49s | 17m36s |
| 4.0.3 | 29m48s | 17m36s | 19m51s |
| 5.0.4 | 27m47s | 15m34s | 17m19s |

A three-way split was left out: setup would be over a third of each job.

There is no dedicated e2e spec for deleting an `Instance` without `spec.backup`: every scenario worth
running on a real cluster needs a backup volume to have anything left to assert after deletion, and
the envtest suite covers that path (see "Deletion paths under envtest" below).

## Writing e2e specs

Three pitfalls have each failed CI more than once.

Never assert `status.error` or `status.message` with a single read right after waiting for something
else, such as `status.databases`. Later steps of the same reconcile, and later reconciles, can
record a transient error there, an optimistic-concurrency conflict or a step that fails once and
then recovers, and CI failed that way in three different specs. Use `expectNoReconcileError(<instance>)`
(`instance_helpers_test.go`), which retries for up to 2 minutes, or check the field inside an
`Eventually`.

The hourly CronJob of an `Instance` a spec creates can fire for real in the middle of the spec: one
created at 23:59:43 ran at 00:00:00 and failed a check for exactly one backup. Specs that count a
frequency's backups therefore wait for the CronJob to have no active Job (`expectNoActiveJobs`,
`instance_helpers_test.go`) and accept the extra backup a real tick may add.
`instanceScheduledBackupIncrementalSpecs`, whose pools depend on every run being its own, instead
waits until the hour has passed when it is less than 5 minutes away (`waitPastHourlyTick`).

A state the operator passes through in a few seconds, such as a sync rollout's `Restarting` stage,
can't be checked from an `Eventually` that runs many `kubectl` calls per poll: it may be sampled once
or not at all. Watch it from a separate, cheap loop running in the background, bound every command
that talks to a pod that may be going away, and log each failure with its time, as
`startRestartReader` does (see "Sync replication" below).

Several specs check the `kubebird.github.io/firebird-version` label through
`expectFirebirdVersionLabel` (`instance_helpers_test.go`). It waits for `status.firebirdVersion` and
for the label on the server pod, its StatefulSet, Service, aliases ConfigMap, primary and backup
PVCs and SYSDBA Secret, plus any extra objects the caller names, so every `Instance` it's called on
needs a local backup volume.

## Lifecycle

`instanceLifecycleSpecs` exercises the `Instance` CRD end to end in one Ordered context. It starts
with the CRD's cross-field validation, checking that `shadow: true` without `storage.shadow` is
rejected. It then deploys an `Instance` with a local backup volume and checks the full set of
resources: the Secret, ConfigMap, Service and StatefulSet, and the primary, backup and shadow PVCs,
including the backup volume's mount in the pod. The database and shadow files are checked inside the
pod over `exec`, not just through status, and the version label is checked with
`expectFirebirdVersionLabel`, the shadow PVC included.

Adding a database to the running `Instance` must provision it without disturbing the existing ones or
restarting the pod. Removing it again must drop it from `status.databases`, remove its alias from the
aliases ConfigMap and delete its file inside the pod, leave the other files in place, and again not
restart the pod. Rotating the SYSDBA password, by contrast, must restart the pod (its start time
changes), and SYSDBA must authenticate with the new password once it's back.

Deleting the `Instance` must garbage collect the owned objects (ConfigMap, Service, StatefulSet), keep
the backup PVC and the SYSDBA Secret, neither of which is owner-referenced, and release the primary
and shadow PVCs. `releasePrimaryAndShadowStorage` runs on every deletion, but since this `Instance`
has a local backup volume, `backupDatabases` backs everything up first (see
[Backup-and-release on deletion](reconcile-flow.md#8-backup-and-release-on-deletion)). A throwaway
verification Pod confirms that `gbak` wrote a `.fbk` file per database, plus `securityN.fbk` for the
security database, into the backup volume's fixed `base/` subdirectory before the PVCs were released.

The last step re-applies the identical manifest under the same name. Both databases (and the shadow
file) must be restored from those `.fbk` backups, and the security database from its own through the
`security-database-init` init container, with no reconcile error and the files actually present in
the pod. Since the surviving Secret is reused as is rather than regenerated, the password read
afterwards must equal the one captured just before deletion, and SYSDBA must authenticate with it
against the restored database.

## Legacy names

`instanceLegacyNamesSpecs` stands in for an `Instance` created by Kubebird 0.5.0: it creates the
`<name>-primary` PVC (0.5.0 creates it on the first reconcile) before applying an `Instance` with a
shadowed database. The `Instance` must become `Ready` with both databases, `status.names` must be
`Legacy` with `status.primaryMember` the `Instance`'s own name, and the `<name>` StatefulSet's pod
`<name>-0` must mount `<name>-primary` and `<name>-shadow`, with no member `<name>-0` StatefulSet or
`<name>-0-data`/`<name>-0-shadow` PVC. Deleting it must release both PVCs. Every other spec runs a
new `Instance`, on member names (`<name>-0`, pod `<name>-0-0`, `<name>-0-data`).

`instanceLegacyMigrationSpecs` enables replicas on such an `Instance`, on `replicationFirebirdVersion`,
with a shadowed database. Standalone, it must be `Ready` and `Legacy`, and a `MARKER` row is written
on its `<name>-0` pod. Applied with `replicas: 2`, `status.names` must become `Members` with
`<name>-0` the primary, both replicas must stream every database (`<name>-1` and `<name>-2`, seeded
from the new primary), the phase must be `Ready` with no promotion left, the `<name>` StatefulSet
and `<name>-primary`/`<name>-shadow` must be gone, and the new primary's pod must mount
`<name>-0-data`. On it, the database must be out of replica mode, hold the row, carry its own shadow,
take a new row and a new user (its security database promoted too), both reaching each replica, where
the user must log in and the shadowed database have its own shadow. Deleting it must release every
member's PVCs.

## Delete and recreate

Three spec groups delete and recreate an `Instance` under the same name to check what the backup
volume carries across.

`instanceBackupOrphanSpecs` recreates it with a different `spec.databases`. A database dropped from
the new generation is never restored, and its backup file is left behind and reported through
`status.warning`. A database kept in both generations is restored from its backup, and a database
added in the new one, having no backup to restore from, is created fresh.

`instanceTableRestoreSpecs` checks that user data survives, not just the database file. A table
created after the first provisioning must still be there after one backup and restore round, and a
second table created after that restore must join the first after a second round.

`instanceSecurityDatabaseSpecs` checks the security database's own content rather than just the
SYSDBA password. The image's entrypoint re-applies SYSDBA's row from the Secret on every start
anyway, so that row alone (all the lifecycle spec checks) can't tell whether the security database
was restored. Instead, with a local backup volume, a Firebird user is created directly in the
security database, and it must survive the delete and recreate, restored with `gbak` from the backup
`backupDatabases` took before the primary PVC was released. SYSDBA must still authenticate with the
Secret's password, which is unowned and so unchanged, and `status.error` must stay empty across the
recreate.

## Version changes

`instanceVersionUpgradeSpecs(from, to)` deletes an `Instance` and recreates it with `spec.version`
bumped to a newer major version. It runs once per major upgrade path, `3.0.14` to `4.0.3` and `4.0.3`
to `5.0.4`, each in its own `Instance` named after both majors (`e2e-version-upgrade-3-4`,
`e2e-version-upgrade-4-5`). A marker table created before deletion must be present after the
recreated `Instance` restores its backup, the recreated StatefulSet's pod must run the new image tag,
`status.error` must stay empty, and SYSDBA must authenticate against the upgraded server with the
Secret's password, which survives the delete and recreate unchanged. The version label is checked on
both sides with `expectFirebirdVersionLabel`, and on the new side cross-checked against the
`ENGINE_VERSION` the server reports over SQL; the second check also proves the retained backup PVC
and Secret move from the old label to the new one. Together this shows the backup and restore path,
and the security database relocation feeding into it, tolerates a major version bump. Since the init
container picks the older version's security database backup, the 3 to 4 path also goes through the
Firebird 3 user migration; a regular user's login surviving it is asserted by
`instanceInPlaceUpgradeSpecs` instead.

`instanceInPlaceUpgradeSpecs` changes `spec.version` on a live `Instance` (`e2e-inplace-upgrade`)
without deleting it (see [version-upgrades.md](version-upgrades.md)). It provisions `3.0.14` with a
marker table and a regular user, then upgrades to `4.0.3`, which must go through the `Upgrading`
phase with `status.upgrade` recording both versions. It then moves to `4.0.5` and back to `4.0.3`,
which must only recreate the pod, without a `status.upgrade`. A downgrade to `3.0.14` must be refused
in `status.error` while the running `4.0.3` server stays untouched, and the error must clear once
`spec.version` is set back. The last step upgrades to `5.0.4`. After every step the `Instance` must be
`Ready` on the new image with its database in place, the server must report the expected
`ENGINE_VERSION`, the marker table must hold its row, and both SYSDBA and the regular user must log
in with their passwords, the user's migrated from Firebird 3 and then restored with the security
database.

## Regular users

`instanceUserSpecs` exercises `spec.authentication` users and `spec.databases[].owner`. Each user's
generated Secret must carry the key as `username`, and each user must log in through the server
(`localhost:`, since an embedded connection doesn't check passwords). `RDB$OWNER_NAME` must name the
owner of an owned database and SYSDBA for one without an owner. A rotated user password must work,
and the old one must not, with the pod's start time unchanged. A marker table created by the owner
must survive a delete and recreate with the database still owned by that user. Finally, a user
removed from `spec.authentication` must no longer log in, while its Secret is kept.

## Sync replication

`instanceReplicationSpecs` exercises sync replication in one Ordered context, sharing its helpers with
the async spec (`replication_helpers_test.go`, methods of `replicationInstance`, the `Instance`'s
name). After every seed it waits for the primary to answer before writing (`waitForPrimaryServing`).

An `Instance` with `replicas: 1`, a regular user and a `shadow: true` database (with
`storage.shadow`) must get both its database and its security database published, then the replica
seeded: `Streaming`, ready, holding both databases, and named for both in the primary's
`replication.conf`. The replica must carry its own shadow of the database (`expectReplicaShadow`):
listed in `RDB$FILES` through the replica's server, a non-empty file at the shadow path in its pod,
on its own `<member>-shadow` PVC; the second replica too, once scaled to 2. The replica's pod must not set
`FIREBIRD_ROOT_PASSWORD`, must be labelled `firebird-replica`, must have `RemoteAccess = true` in its
`databases.conf` and a bound PVC, and the headless Service must exist with a ready endpoint behind
`<name>-ro`. A table and a row created on the primary must be readable through `<name>-ro`, an insert
there must be refused as read-only, and the regular user must log in there.

With `spec.backup.source: replica` and a yearly retention patched in (a frequency whose real
schedule can't tick during a run), the yearly CronJob's script must name `<name>-ro`, and a Job
created from it (`createDetachedJob`) must succeed, logging that it backed up from a replica. Its
backup, restored with plain `gbak -create` in the primary's pod, must be a read-only replica
(`MON$REPLICA_MODE = 1`), which proves it came from the replica; restored with `-replica none`, it
must be writable and hold the marker row. Removing `source` and `retention` again must delete the
CronJob, so the later specs see no scheduled backups.

`kubectl scale --replicas=2` must seed the second replica. While it does, the phase must be
`Seeding`; once both replicas stream, the primary's pod must be ready and the phase back to `Ready`,
and both replicas, each read through its headless DNS name, must hold the copied rows and a new one.
A database added to `spec.databases` must be seeded to both replicas and its rows replicated, and
once removed again it must be dropped from both replicas' volumes.

The reseed step first plants a `stale.fdb` file on a replica's volume, then deletes that replica's
pod while the primary commits a row every half second. Every commit must succeed, within
`silentReplicaCommitLimit` (30s), until the replica is `Failed`, with "Missed the primary's changes
to" in its message. The replica must be seeded again, every member holding the same rows
(`expectSameMarkers`), and the full reseed must have removed `stale.fdb`. What else must hold depends
on what the primary logged meanwhile (`replicationLogErrors`):

- Only errors naming the replica: the other one must have stayed `Streaming`, and the primary's
  StatefulSet must have gained exactly one ControllerRevision (`primaryRevision`), proving the reseed
  restarted the primary once rather than twice.
- One naming no replica: a session was connected to it as its pod went, so both are seeded again, and
  the primary may restart twice, when the deleted pod isn't back as the other's seed starts. Whether a
  run takes this branch is a matter of timing; it was checked by hand on 2026-12-27.

The step first failed on `main` on 2026-12-27, when it expected the former only, because a commit was
held for over two minutes: see [replication-research.md](replication-research.md), "A silent sync
replica". Two more steps cover that, with every packet from other pods to a replica dropped on the
Kind node (`silencePod`; the kubelet's probes still pass, so only the primary notices):

- Silenced before a session connects, the commit must take under 30s, only that replica must be
  failed, named in the log, and the primary must restart once.
- Silenced under an `isql` session whose first row had reached both replicas, the next commit must
  take under 30s, and both replicas must be failed.

Each also checks a minimum time, so a rule that silenced nothing fails the spec, and ends with the
same rows on every member.

The reseed step failed CI once (on 2026-12-15, in the 4.0.3 leg) with a `Failed` replica whose
message was "Seeding from the primary". It read the replica's state and then its message in two
`kubectl` calls, and the controller started the reseed between them. It now reads both in one
jsonpath, so a `Failed` state is always checked against its own message.

The next step moves to another release of the same major version and back (`otherPatchRelease`:
`4.0.3` and `4.0.5`, or `5.0.4` and `5.0.3`; skipped when there's none). Both replicas must report
`Streaming` on every poll, a read through `<name>-ro` must succeed during the `Restarting` stage
(`startRestartReader`, below), the primary's hold must show as a new `seedID`, both replica pods must have been created before the
primary's `firebird` container started, each replica pod's version label must follow
(`podVersionLabel`), and a new row must reach both replicas.

The read during `Restarting` failed CI three times before 2026-12-18 (on 8ed84d3 in the 4.0.3 and
5.0.4 legs, and on 1fa8e13 in the 3.0.14 leg, which replicates on 4.0.3) with "no read served
through e2e-replication-ro while the replicas restarted". The spec used to check for the stage
inside its main `Eventually`, whose every poll runs about a dozen `kubectl` calls, and then tried
one read from inside each replica's own pod. On Kind the stage lasts about 7 seconds (two replicas
restarted in 3 to 4 seconds each, 23:52:05 to 23:52:12 in the 1fa8e13 run), so a poll saw it at most
once or twice, and its reads ran inside the very pods being restarted, with no time limit: in the
1fa8e13 run they hung for about two minutes, long after the rollout had finished, and why they
failed wasn't logged. The read now runs in the background (`startRestartReader`,
`replication_helpers_test.go`), started before the version change: it checks the stage every 200ms,
outside the main poll, and while the stage is `Restarting` it keeps reading through `<name>-ro`
until one read succeeds, each read bounded by `timeout 5` inside the pod and 20 seconds around
`kubectl exec`.

It failed again on 2026-12-18, on a42ec54, in the 3.0.14 and 5.0.4 legs, with a single read
attempted, killed with exit code 137. The reads then ran `isql` in the primary's `replica-seed`
init container, chosen because it stays up for the whole stage, but it exits as soon as the primary
is released, killing a read still running in it. In the 3.0.14 leg the stage lasted from 21:20:26
to 21:20:37, yet the one read started at 21:20:38.198, after the release: the reader hadn't seen
the stage during the 11 seconds it lasted, and why couldn't be told, since stage checks weren't
logged. So the reads now run from a client pod of their own (`startReaderPod`, a pod of the
Firebird image running `sleep infinity`, started once before the first version change), where the
stage ending can't kill them. A read only counts when the stage was `Restarting` both just before
it started and just after it ended. Every stage check and read is recorded with its time, how long
it took and its result, and the timeline is written to the spec's output when the reader stops:
consecutive checks returning the same stage are merged into one line, while a failed or slow
(over a second) check and every read get their own.

The next run (dfb3b06) failed in all three legs, and the timelines showed why: the first read,
started right as `Restarting` began, hung for about 10 seconds, until the spec stopped the reader,
and with one read at a time no other was tried. `timeout 5` never bounded it: `isql` ignores
SIGTERM while connecting, which, against an address that never answers, took 135 seconds to give
up under `timeout 3` on the 4.0.3 and 5.0.4 images, but 3 under `timeout -s KILL 3`. So a read is
now killed after 2 seconds (`timeout -s KILL 2`; one normally takes about 200ms, `kubectl exec`
included), and the `kubectl exec` around it after 8, leaving time to read again during the stage.
A local Kind run on 4.0.3 showed it working: in the rollout back, the read started as `Restarting`
began was killed after 2.09 seconds, and the next one, 2.3 seconds later, was served in 187ms.
That the hung read reached the replica being restarted, still behind `<name>-ro` when the stage
starts, is likely but wasn't confirmed; the client pod, ready before the version change, now reads
at the very start of the stage, which the reader in `replica-seed` used to miss.

On a 4.x `Instance` only (the manifest has a local backup volume for it), the spec then upgrades to
`5.0.4`. A replica must serve reads while the primary is stopped for the upgrade, and afterwards both
replicas must be `Streaming` on `5.0.4` with every row and a new one. Finally `kubectl scale
--replicas=0` must delete the `<name>-replication` Secret and `status.replication`, restart the
primary's pod without the replication mount or its `replica-seed` init container, and delete both
replica members' StatefulSets and PVCs (data and shadow), the `<name>-members` and `<name>-ro` Services and the
ConfigMap.

## Async replication

`instanceAsyncReplicationSpecs` exercises async replication with a 5s archive timeout, its
`<name>-replication` PVC on the suite's NFS storage class. The replica must be seeded with both its
archive directories marked `.kubebird-receive`, and the primary's `replication.conf` must journal
both databases with no `sync_replica`. Rows and DDL must be readable through `<name>-ro`, where a
write must be refused.

Deleting a replica's pod while the primary commits a row every half second must, unlike sync mode,
cost nothing: every commit succeeds, the replica stays `Streaming` throughout and then catches up on
every row, with the same `seedID` (no reseed) and the primary's start time unchanged.

The replication volume hanging must not stop the primary. The spec cuts the Kind node off from the
NFS server (`cutNodeFromNFS`, `test/e2e/nfs_test.go`: an iptables rule in the node container's
`OUTPUT` chain dropping TCP to port 2049, which only the node's kernel NFS client sends, so pods
reach the server as before and the mounts hang as with an unreachable server), and waits until
`stat -f` of the archive root times out in the primary's pod. Five rows are then committed, each in
a session of its own (its detach archives a segment). Each must succeed, all but the first within 6
seconds, and leave its segment in the spill directory. Once reconnected, through a `defer`, so it runs
on a failed spec too, before the failure dump, which also bounds its reads of the volume, the replica
must get every row with nothing attached to the primary's database, with the same `seedID` and the
primary's start time unchanged. The
unit test `TestAsyncArchiveScriptHungVolume` covers the same in seconds: it replaces each command the
script runs on the volume by a stub that hangs, in turn, and a stub `timeout` shortens the bound,
and the script must spill the segment within the bound rather than hang.

While the volume's epoch file names another primary, a committed row must not reach the replica for 30
seconds; once it's this primary's again, it must, with no gap.

Scaling to 2
must leave both replicas holding every row. A database added must be seeded to both and its rows
shipped, and once removed it must be dropped from both, its receive marker gone.

The spec then moves to another release of the same major version and back (`otherPatchRelease`) while
the primary commits a row on every poll. No replica pod may ever run an older release than the
primary's (`compareVersions` on `podVersion`), each replica pod's version label must follow
(`podVersionLabel`), and afterwards both replicas must be streaming with the same `seedID` and every
row. Scaling to 1 must delete the scaled-away replica's archive directory; the spec commits a row on
every poll while waiting, since the archive command, which does the deleting, only runs when a
segment is archived, and the kubelet refreshes the mounted replica list on its own schedule; the
member scaled away must be deleted with its PVC. Scaling to 0 must delete the replication PVC, the
Secret, the remaining replica member's StatefulSet and its PVC.

The operator deliberately doesn't report failed archive commands, so when an async spec fails, it
dumps everything a segment passes through (`dumpAsyncReplicationState`): the `Instance`'s status, the
primary's `replication.conf`, `replication.log`, journal directories and the replication volume, each
replica's `replication.conf`, `replication.log` and archive directory, and the NFS server's log.

## Scheduled backups

`instanceScheduledBackupSpecs` exercises `spec.backup.retention` end to end with a `2h` hourly
retention and `spec.backup.compress: true`. Once the `Instance` is ready, the hourly CronJob must
exist with `ConcurrencyPolicy: Forbid`, its backup directory must have been created on the pod, and
the version label must be on every generated object, the CronJob included. Even the hourly schedule is
far too slow for an e2e run, so the spec never waits for a real tick: it runs
`kubectl create job --from=cronjob/<name>`, the same way an operator would force an out-of-band
backup, and waits for that Job to succeed. The result must be exactly one `.fbk.gz` file, for the
database, taken through `fbsvcmgr`'s remote `-action_backup` and gzipped by the Job itself, and never
one for the security database, which the server refuses to back up while it has it open
(`"no permission for remote access to database"` remotely, `"Database already opened with engine
instance, incompatible with current"` locally, both confirmed against the image). A second manual
run must succeed alongside the first, since timestamped names never collide, while the Job prunes a
planted backup older than the retention window. Unsetting `spec.backup.retention.hour` must remove
the CronJob.

`instanceScheduledBackupConcurrencySpecs` checks backups started at the same moment, as hourly and
daily ones are at 00:00 UTC, with all five frequencies enabled. While a writer in the Firebird pod
commits a row every half second, exiting on its first failed commit, one Job is created from every
frequency's CronJob plus two extra from the hourly one (same-frequency runs, which `Forbid` can't keep
apart), all at once. The Jobs are built from each CronJob's template by `createDetachedJob`, without
the owner reference `kubectl create job --from` adds, since the CronJob's
`SuccessfulJobsHistoryLimit: 1` would otherwise delete all but the latest finished Job mid-test.
Every Job must succeed with one distinct `.fbk.gz` per run, the writer must still be committing
afterwards (the backups never locked the database), the database must never have entered physical
backup mode (`MON$BACKUP_STATE = 0`), and every backup must restore with `gbak -create` to a marker
row.

`instanceScheduledBackupIncrementalSpecs(version)` exercises `spec.backup.mode: {type: physical,
incremental: true}` with hourly retention. It runs once per Firebird version that can prune the
backup history, `4.0.3` and `5.0.4`, each in its own `Instance` (`e2e-incremental-backup-<major>`).
The first manual run must start a pool with `incremental-level0.nbk`, and the second must add a level
1 to the same pool; restored together with `nbackup -R`, the two must hold the marker table's second
row. Renaming the pool to a year-2000 timestamp (`pool-20000101T000000Z`) then makes the third run
start a new pool with only a level 0, delete the old one, and prune `RDB$BACKUP_HISTORY` down to the
new level 0 (two rows before, one after).

## S3 destination

The S3 specs check the bucket with throwaway AWS CLI Pods (`s3CLI`, with `s3CLIEnv` pointing at Silo
with the `Instance`'s `<instance>-s3-credentials` Secret). `s3ObjectsFor` lists a directory's objects
with their size and `firebird-version` metadata, and `s3PlantFor` uploads an object. These helpers,
and `s3LoginTo` and `waitForS3InstanceNamed`, take the `Instance`'s name, so both S3 spec groups in
`instance_s3_backup_test.go` share them.

`instanceS3BackupSpecs` uses an `s3` entry next to a `local` one. A manual run of the hourly CronJob
must upload its backup (`hour/s3-<TS>.fbk`, with the version) and prune a planted
`hour/s3-20000101T000000Z.fbk`. Deleting the `Instance` must upload `base/`, the database and
`securityN.fbk`. Then, with the backup PVC deleted too, the recreated `Instance`'s `backup-restore`
init container must restore `base/` from the bucket alone, and a marker table created by the
database's owner, a regular user, must come back.

`instanceS3StreamingBackupSpecs` uses an `s3` entry without a `local` one. There must be no backup
PVC, and the first start must find nothing to restore and leave the restored marker. A manual run of
the hourly CronJob must stream one `hour/s3-<TS>.fbk` object, over 500 bytes and with the version,
and prune a planted expired one. Since Silo is plain `http://` and nothing else in the suite verifies
a certificate, a Job built from that CronJob with its command swapped checks that
`/kubebird/aws/aws --version` runs and that the copied distribution's `awscli/botocore/cacert.pem`
holds certificates. Deleting the `Instance` must leave exactly `base/s3.fbk` and `base/securityN.fbk`
in the bucket, no `.partial` object, both with the version. Recreated with another database
(`other.fdb`), the `Instance` must restore the users, report `s3.fdb`'s backup as orphaned, delete
`base/` and leave the marker. Adding `s3.fdb` back must restart the pod (a new UID) and restore its
marker table, owned by a regular user, and deleting the pod afterwards must not restore anything
again.

`instanceS3StreamingLoadSpecs` streams under write load. An S3-only `Instance` with all five
frequencies, and `backupOnDelete: false` to keep teardown short, gets 100,000 rows of padding so each
backup takes a while. Then, while a writer in the Firebird pod commits a row every half second
(exiting on its first failed commit), one detached Job per frequency plus two extra hourly ones
(`createDetachedJob`) start at once. Every Job must succeed, the writer must keep committing,
`MON$BACKUP_STATE` must stay 0, and every frequency must hold at least one `<freq>/load-<TS>.fbk`
object per run (three hourly ones, since same-second runs get their own timestamps through the S3
claim), each with the version metadata and none `.partial`. Every object is then restored by
`s3LoadVerify`, a throwaway Pod of the Firebird image with the AWS CLI copied in, running
`aws s3 cp <uri> - | gbak -create stdin` and an embedded `isql`. Each restore must hold the marker
row, all the padding, and a gap-free prefix of the writer's rows (`COUNT = MAX(ID)`), since each gbak
reads one snapshot transaction.

## Deletion paths under envtest

`internal/controller/instance_controller_test.go` covers the four ways an `Instance` can be deleted
directly against the controller, without a Kind cluster.

`Context("When deleting an Instance with a local backup volume configured", ...)` steps through the
whole sequence: stopping the pod, backing up, and releasing storage, and checks the backup PVC is
always kept while the primary PVC is released.

`Context("When deleting an Instance with a local backup volume configured but backupOnDelete disabled", ...)`
checks deletion completes in a single reconcile, with no pod stop and no database backup Pod, while
the primary PVC (released) and the existing backup PVC (left untouched) behave as they do with
`backupOnDelete` at its default. It guards against `reconcileDeletion` gating on `backupVolumeSpec`
alone again and ignoring `spec.backup.backupOnDelete`.

`Context("When deleting an Instance without backup enabled", ...)` checks the primary PVC is still
released in a single reconcile, with no pod stop and no backup PVC to consider at all.

`Context("When backup is enabled but spec.backup.destinations has no local entry", ...)` checks no
backup PVC is ever created and deletion still completes in a single reconcile. It guards against
`reconcileDeletion` gating on the raw, and here misleading, `spec.backup.enabled` field instead of
`backupVolumeSpec`.
