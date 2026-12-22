# spec.version changes

## 6b. spec.version changes (in-place upgrades)

Changing `spec.version` on a live `Instance` moves it to another Firebird release without deleting
it. What that takes depends on how far the version moves and on whether the `Instance` has replicas.
A release of the same major version runs the same on-disk structure (ODS), so the pods only have to
restart on the new image. A newer major version can't open the old files at all, so the databases
go through a backup and a restore. An older major version is never possible. This document explains
how a change is classified, the three ways a same-major change is carried out (alone, with async
replicas, with sync replicas), the staged major upgrade, how the security database's users survive
an upgrade from Firebird 3, and how all of it is tested. The code lives in
`internal/controller/instance_upgrade.go` (classification and the major upgrade) and
`internal/controller/instance_rollout.go` (same-major changes with replicas).

### Classifying a version change

`reconcileMajorUpgrade` runs early in `reconcileInstance`: right after the user Secrets and the S3
credentials check, and before anything else, so a refused change never reaches the StatefulSet. It
compares `spec.version` with the version the primary's StatefulSet actually runs,
`statefulSetFirebirdVersion`, which is the image tag of its `firebird` container (`mutateStatefulSet`
sets that image to `<spec.image>:<spec.version>`). The comparison is by major version,
`firebirdMajorVersion`, which reads the number before the first dot, ignoring a suffix such as
`-bookworm`.

When both versions have the same major version, or when either has no major version to tell (a tag
such as `latest`), `reconcileMajorUpgrade` does nothing and the change is a plain image move,
described in the next three sections. Downgrades within a major version, such as 4.0.5 back to
4.0.3, are allowed. A move to an older major version is refused: the databases' on-disk structure,
and their backups, are only readable by the same or a newer major version. The refusal is reported
in `status.error` and returns before the StatefulSet is touched, so the running server is left
alone until `spec.version` is set back. A move to a newer major version starts the staged upgrade
described below, provided the `Instance` has a backup destination; without one it's refused as
well, since there would be nothing to restore the databases from.

### Same major version, without replicas

Without replicas there is nothing to coordinate. `mutateStatefulSet` sets the new image on the
StatefulSet, and the StatefulSet controller restarts the single pod on it. The databases and the
security database stay on the primary PVC and are opened by the new release as they are.

### Same major version with async replicas

With async replicas (user decision), the rule is that a replica is never older than the primary
while changes flow between them, so the side moving to the newer release goes first. On an upgrade
(e.g. 4.0.3 to 4.0.5) the replicas roll onto it one at a time while the primary keeps taking writes,
and the primary follows once they are all on it. On a downgrade the primary goes first and the
replicas follow. This works because an async replica that was down catches up from its archive
directory with no gap, and because a replica on another patch release of the same major version
applies the primary's journal segments: both were confirmed against 4.0.3/4.0.5 and 5.0.3/5.0.4, in
both directions.

`orderedVersionChange` decides whether a change is ordered this way: the `Instance` uses async
replication, the StatefulSet runs a version, both versions have the same major version, and
`compareFirebirdVersions` can tell which is newer (it compares dot-separated numbers, ignoring
anything from the first `-`) and finds them different. Two functions then pick the version each
StatefulSet's template runs next. `primaryFirebirdVersion` keeps the primary on the version it runs
during an upgrade until every replica pod has been recreated on `spec.version`; `replicasRunVersion`
checks that through each replica member's StatefulSet's template, its `observedGeneration` and its
`updatedReplicas`. The last replica may still be starting at that point, which is fine since it
catches up once it's back. `mutateStatefulSet` gets this version through `primaryFirebirdVersionFor`,
which reads the replica members' StatefulSets from the cache only when the change is an ordered one.
`replicaFirebirdVersion`, which `mutateReplicaStatefulSet` calls with the primary's StatefulSet as
its `primary` argument, keeps the replicas on their version during a downgrade until the primary's
ready pod runs the new one (`primaryRunsVersion`). `rollOutdatedReplicas` restarts the replicas one
at a time (their StatefulSets are `OnDelete`, see [replication.md](replication.md), "The replica
pods"). Neither StatefulSet moves while a seed runs (`replicaSeedInProgress`), so a seed's copy
is never interrupted by a rollout.

Whatever version is chosen, every container of the primary's pod takes the same image,
`firebirdImage(instance, version)`, including the `replica-seed` init container, which is why
`addReplicaSeedToPodTemplate` takes the image as an argument.

### Same major version with sync replicas

Sync replicas can't be rolled the same way (user decision). A sync replica that restarts while the
primary takes writes misses those changes, and Firebird skips them once it's back (confirmed), so it
would have to be seeded again; and no change may be written while the primary and a replica run
different releases. So a change within a major version, in either direction, holds the primary
instead. The primary restarts on the new release but stays held before its server starts, the
replicas restart on it one at a time while `<name>-ro` keeps serving reads, and the primary is
released once every streaming replica is ready again. That costs a longer write outage, but only one
primary restart and no reseed, and the order of the two sides doesn't matter, since nothing is
written meanwhile.

`heldVersionChange` recognises such a change: replication enabled in sync mode, both versions with
the same major version, and different. `versionHoldNeeded` adds that the hold is only needed while a
seed runs or some replica is `Streaming`. Without a streaming replica (they are all `Pending` or
`Failed`, holding nothing to keep in step), or with a tag that has no major version, both
StatefulSets simply move at once, as without replicas.

The hold reuses the seed's mechanism. `reconcileVersionRollout`, called from `reconcileReplicas`
before `reconcileReplicaSeed` (and doing nothing in async mode or while a major upgrade runs),
records `status.replication.rollout` with the target `version` and a `stage`, under a new
`status.replication.seedID`. The primary's pod template carries that ID, so the primary restarts on
the new image and is held in its `replica-seed` init container exactly as for a seed;
`releaseStaleSeedHold` and the done marker work unchanged. The hold script still logs that it's
waiting for the operator to "copy the databases", even during a rollout: changing its text would
change the pod template and restart every primary with replicas. The rollout then goes through three
stages, during which `readyPhase` reports the phase `Upgrading`:

| Stage | What happens |
| --- | --- |
| `Holding` | The primary's template takes `rollout.version` (`primaryFirebirdVersion`). Each replica member's template keeps its own version until the primary's pod is held for this rollout's ID, then the stage moves on. |
| `Restarting` | The replicas' templates take `rollout.version`, and `restartOutdatedReplicas` restarts the outdated replica pods itself. Once every pod runs its StatefulSet's update revision and the primary is still held, the done marker is written. |
| `Releasing` | The primary's server starts; the rollout is cleared once its pod is ready. |

`restartOutdatedReplicas` deletes the replica pods whose revision label differs from their member's
StatefulSet's `status.updateRevision`, the last member first, one at a time, waiting between them
only for the `Streaming` replicas to be ready again. A single StatefulSet's rolling update would
stall behind an updated pod that never becomes ready, such as a `Failed` replica fenced out of
`<name>-ro`; and the replica members' StatefulSets are `OnDelete` anyway, so a deleted pod comes back
on the update revision, and nothing else restarts one. Outside a rollout, `rollOutdatedReplicas`
uses the same function for any other change to the replicas' template.

A rollout whose version is no longer `spec.version`, because it changed meanwhile, starts over under
a new hold. No rollout starts while a seed runs, and no seed starts during a rollout
(`startReplicaSeed`). A major upgrade's move to `Restoring` drops any rollout in progress, along
with the seed ID (`forgetReplicaSeed`).

### Newer major version: the staged upgrade

A newer major version can't open the old databases (for example, 4.0 refuses a 3.0 database), so
the upgrade follows the same steps as deleting the `Instance` and recreating it on the new version,
without deleting it: back everything up with the old version, release the old storage, and restore
onto fresh storage with the new one. It needs a backup destination (`hasBackupDestination`: a local
backup volume, or an `s3` destination the backups are streamed into and restored from).
`startMajorUpgrade` records the upgrade in `status.upgrade` (`fromVersion`, `toVersion` and
`stage`) and sets the phase `Upgrading`. From then on `reconcileInstance` stops at
`reconcileMajorUpgrade` on every reconcile until the stage reaches `Restoring`.

In `BackingUp`, `backupDatabases(ctx, instance, fromVersion)` runs the delete-time backup flow (see
[Backup-and-release on deletion](reconcile-flow.md#8-backup-and-release-on-deletion)): it scales the
StatefulSet to 0, waits for the pod to stop, and runs a backup Pod. It does this regardless of
`spec.backup.backupOnDelete`, and with the old version's image and security database file name
(`databaseBackupImage`, `securityDatabaseFileNameForVersion`), since the new engine can't open the
old ODS. Then `status.databases` is cleared, so that `reconcileDatabases` will restore every
database, and the stage moves to `Releasing`.

In `Releasing`, `releaseStorageForUpgrade` calls `releasePrimaryAndShadowStorage` and waits until
the primary and shadow PVCs are actually gone: `reconcilePVC` would otherwise find one still
terminating and leave it for the new version's pod to start on. This step is skipped when the
StatefulSet already runs `toVersion`, a second guard against releasing the fresh storage being
restored onto. The move to `Restoring` happens in a single status write that also prepares the
replicas, described below.

In `Restoring`, `reconcileMajorUpgrade` returns `false` and `reconcileInstance` carries on as for a
new `Instance` on `spec.version`: fresh PVCs, the StatefulSet on the new image, the
`security-database-init` init container restoring the security database, and `reconcileDatabases`
restoring each database from `base/`. Once the `Instance` is Ready, `finishMajorUpgrade` clears
`status.upgrade`.

Every stage is persisted in `status.upgrade.stage` before the next one starts. That is what keeps a
later reconcile from backing up again once the old storage may be gone, or from releasing the fresh
storage. It also brings a pitfall: `Status().Update` decodes the server's response into `instance`,
replacing `instance.Status.Upgrade`, so the upgrade must be read again from `instance` after every
status write rather than kept in a local variable. A stale pointer once skipped `Releasing` and
moved the StatefulSet onto the old storage, which the envtest caught. While an upgrade runs,
`spec.version` must stay at `toVersion`; any other value is refused with an error asking to set it
back.

The waiting steps (the pod stopping, the backup Pod running, the PVCs going away) return a
`waitingError` through `waiting(...)`, which `Reconcile` records in `status.message` rather than
`status.error`, requeueing after `waitRequeueInterval` (see
[Status fields](reconcile-flow.md#6-status-fields)). `reconcileDeletion` still returns it as a plain
error.

Deleting the `Instance` during an upgrade is handled by `reconcileDeletion`. While the stage is
still `BackingUp`, its delete-time backup (when a backup destination exists and `backupOnDelete` is
true) is taken with `fromVersion`, since the databases are still the old version's. From
`Releasing` on, the delete-time backup is skipped altogether: the upgrade's own backup is already in
place, and the primary storage holds at most a partly restored copy, nothing worth backing up over
it.

### Replicas during a major upgrade

The replicas' copies can't follow a major upgrade: gbak's restore gives every database a new
identity, and the new version's on-disk structure. The status write that moves the upgrade to
`Restoring` therefore also clears `status.replication.seedID` (`forgetReplicaSeed`, which also
resets the log offset and drops any rollout), since the fresh primary PVC holds no seed done marker
for the primary's `replica-seed` init container to find. In the same write,
`failReplicasForUpgrade` sets every replica `Failed` with no databases and a message naming both
versions, clears `publishedDatabases` and sets `status.replicas` to 0, and the seed goroutine is
stopped.

Until `Restoring`, `reconcileInstance` stops at the upgrade, so the replica members' StatefulSets keep
the old image and the replicas keep serving reads of what the primary held when it stopped. From
`Restoring` on, `reconcileReplicas` moves them to the new image, `rollOutdatedReplicas` restarts them
on it, and `fenceFailedReplicas` takes them out of `<name>-ro`. A replica pod still on its member's
old template is never a seed target (`replicaPodOutdated`): it would receive the new major's files on
the old image. The fence also runs before each replica member's StatefulSet's update while it still
runs another major version than `spec.version` (`fenceBeforeMajorChange`), so a pod restarted in
between doesn't come back on the new version with its seeded marker, and
serve its old copy (a 5.0.4 server serves a 4.0.3 read-only replica copy as it is). A replica whose
pod isn't ready then, or is missing, can't be fenced, so its data PVC and its pod are deleted instead
(`discardReplicaData`), PVC first: once it's being deleted no new pod can be scheduled with it, and
the StatefulSet controller recreates the pod on a new, empty PVC (confirmed on Kind), with no seeded
marker. Its copy was of the old major and is seeded again in full anyway. `startReplicaSeed` waits for `status.upgrade` to be cleared, then seeds every
replica again in full. `checkReplicationSupported` ignores a detected version of another major
version than `spec.version` (`detectedVersionStale`), so a 3.x to 4.x upgrade that adds replicas at
the same time isn't refused on the old server's version.

### Carrying the users over from Firebird 3

The security database is restored by `security-database-init`, through `securityDatabaseInitScript`
(see [Core resources](reconcile-flow.md#2-core-resources)). With a backup destination, it picks the
most recently written `base/security<M>.fbk` whose major version `M` is no newer than the one
starting, `N`. When `M` is 3 and `N` is newer, it migrates the users following the Firebird 4.0
migration guide (`securityMigrationScript`): the 3.0 backup is restored as a separate database, the
image's default security database is seeded, and embedded `isql -b` copies `PLG$SRP` and
`PLG$USERS`, except SYSDBA, through `EXECUTE STATEMENT ON EXTERNAL`. The result is built under a
temporary name and only then moved into place, so a failure partway leaves nothing a later start
could mistake for a finished security database. Otherwise the backup is restored with
`gbak -create`. All these paths (3 to 4, 3 to 5, a 4 to 5 restore, and a newer major version's
backup being skipped) were confirmed against the real images, including a user created on 3.0
logging in with its old password on 4.0 and 5.0.

The script depends only on the spec (version and backup destination), never on `status.upgrade`, so
finishing an upgrade doesn't change the pod template and restart the pod once more. An older
version's `security<N>.fbk` stays in `base/` after an upgrade, so `orphanedBackups` skips every file
matching `securityDatabaseBackupPattern` rather than reporting it as orphaned.

### Testing

The plain unit tests in `instance_upgrade_test.go` cover `firebirdMajorVersion`
(`TestFirebirdMajorVersion`), `statefulSetFirebirdVersion` (`TestStatefulSetFirebirdVersion`) and
`securityDatabaseBackupPattern` (`TestSecurityDatabaseBackupPattern`), and run the security
database init script under `sh`, with stub `gbak` and `isql` and its paths moved into a temporary
directory (`TestSecurityDatabaseInitScript`, `TestSecurityDatabaseInitScriptFailedMigration`): which
backup is chosen, the migration, idempotence, and a failed migration leaving nothing behind. The
rollouts with replicas are covered by `instance_rollout_test.go` (`TestCompareFirebirdVersions`,
`TestOrderedVersionChange`, and `TestMutateStatefulSetsOrderVersionChange` for the async ordering)
and `instance_rollout_sync_test.go` (`TestSyncVersionChange`, the whole `TestSyncVersionRolloutFlow`,
`TestSyncVersionRolloutStartsOver`, `TestMajorUpgradeForgetsRollout`, `TestFenceBeforeMajorChange`,
`TestFenceBeforeMajorChangeDiscardsUnreadyReplicas`),
while `TestMajorUpgradeForgetsReplicaSeed` (`instance_replica_seed_test.go`) checks the seed ID is
cleared on the move to `Restoring`.

The envtest suite's `Context("When spec.version changes", ...)` in `instance_controller_test.go`
covers a same-major move in either direction, the refusals of an older major version and of an
upgrade without a backup destination, and the whole staged upgrade. Since envtest runs no
garbage collector nor `pvc-protection` controller, it removes the PVC's `pvc-protection` finalizer
by hand, and it uses a stand-in pod already labelled with its version for the final step.

On a real cluster, `instanceInPlaceUpgradeSpecs` takes one live `Instance` through 3.0.14, 4.0.3,
4.0.5, back to 4.0.3, a refused 3.0.14, then 5.0.4, checking a marker table and a regular user's
login each time. With replicas, `instanceReplicationSpecs` (on 4.x legs only) upgrades a 4.x
`Instance` with two replicas to 5.0.4, reading from a replica while the primary is stopped, then
checking both replicas `Streaming` on 5.0.4 with every row. Both replication specs (sync and async)
also move to another patch release of the same major version and back (`otherPatchRelease`): the
sync one checks both replicas stay `Streaming`, a read through `<name>-ro` during `Restarting`, the
hold's new `seedID`, and both replica pods recreated before the primary's `firebird` container
starts; the async one commits a row on every poll and checks no replica pod ever runs an older
release than the primary's.
