# Reconcile flow

This document follows the controller through one reconcile of an `Instance`: what each step creates or
changes, why it works the way it does, which Firebird behaviour it relies on (and which images that
behaviour was confirmed against), and which tests cover it. The numbered sections are cited from code
comments and other documents, so their numbers stay fixed. Steps covered elsewhere are major version
upgrades (6b, [version-upgrades.md](version-upgrades.md)), scheduled backups (9,
[scheduled-backups.md](scheduled-backups.md)), the S3 destination (10, [s3-backups.md](s3-backups.md))
and read-only replicas (11, [replication.md](replication.md)).

## Overview

The reconciler lives in `internal/controller/instance_controller.go`, with the resources it builds in
`instance_resources.go` and database provisioning and backups in `instance_provision.go`; later
features each have their own file, named in their section. `Reconcile` first records how the
`Instance`'s StatefulSets and PVCs are named (`reconcileNames`, section 2a), then hands a deleted
`Instance` to `reconcileDeletion` (sections 7 and 8) and every other one to `reconcileInstance`, which
runs these steps in order:

| Order | Call | Section |
| --- | --- | --- |
| 1 | `reconcileSysdbaSecret`, `reconcileRegularUserSecrets`, `reconcileS3Secrets` | 1, [10](s3-backups.md) |
| 2 | `reconcileMajorUpgrade`, which takes over until a major upgrade reaches `Restoring` | [6b](version-upgrades.md) |
| 3 | `checkReplicationSupported`, `reconcileReplicationSecret` | [11](replication.md) |
| 4 | the aliases ConfigMap, the Service, `reconcilePVCs`, the StatefulSet | 2, 3 |
| 5 | `releaseStaleSeedHold` | [11](replication.md) |
| 6 | once the pod is ready: `reconcileUsers` | 4a |
| 7 | `reconcileDatabases` (which also checks for orphaned backups), `reconcilePublications` | 4, 5, [11](replication.md) |
| 8 | `reconcileReplicasWithPhase` | [11](replication.md) |
| 9 | once the pod is ready: `reconcileScheduledBackups`, then `reconcileFirebirdVersion` | [9](scheduled-backups.md), 6a |
| 10 | `finishMajorUpgrade`, the phase and the `Available` condition | 6, [6b](version-upgrades.md) |

Every object Kubebird creates is labelled `kubebird.github.io/instance: <name>`, as part of the
`labelsForInstance` set. That label alone doesn't identify the Firebird server, though: the scheduled
backup Jobs' pods (see [scheduled-backups.md](scheduled-backups.md)) and the delete-time backup Pod
(`createDatabaseBackupPod`, section 8) carry the same set. So the StatefulSet's own `Selector` and
pod template also require `app.kubernetes.io/component: firebird` (`firebirdPodSelector`), a label
only the StatefulSet's pod carries. Neither backup pod listens on `firebirdPort`, and a selector of
`labelsForInstance` alone would add them to the Service as broken endpoints.

The Service selects on the pod's role instead: `kubebird.github.io/role: primary`
(`primaryServiceSelector`), which the primary's pod template carries and the backup pods don't
(since 2026-12-19; the replicas' pod template carries `role: replica`, which `<name>-ro` selects on,
see [replication.md](replication.md)). The role is what a promotion will move, so clients follow
the primary to another pod. It's in the pod templates rather than patched onto the pods like the version
label: a recreated pod gets it from its StatefulSet, so the Service reaches it even with the
operator down. It never goes into a StatefulSet's `Selector`, which is immutable. Upgrading from
0.5.0 restarts the primary once, for the new template label.

Backups are gated on two different conditions, and the difference matters throughout this document.
`hasBackupDestination(instance)` is true when `spec.backup.enabled` is true and
`spec.backup.destinations` has a `local` entry (`backupVolumeSpec(instance) != nil`) or an `s3` one
(`s3Destination(instance) != nil`). It decides whether databases are restored from backups, whether
deletion backs them up, whether orphaned backups are reported, whether scheduled backups run and
whether the security database is restored from a backup. Only the backup PVC itself (`reconcilePVCs`)
and the `mkdir` of a scheduled backup directory are gated on `backupVolumeSpec` alone: with an `s3`
entry and no `local` one (`s3Streaming`), the StatefulSet's backup volume is an `emptyDir`
(`backupVolume`) and every backup is streamed into the bucket. `spec.backup.enabled` on its own only
turns on the ability to back up; it never creates or implies a backup PVC. Below, "a backup
destination" means `hasBackupDestination`, and "a local backup volume" means `backupVolumeSpec`.

A step that is only waiting on the cluster, such as a pod stopping or a backup Pod finishing, returns
a `waitingError` (built with `waiting(...)`) rather than failing; see section 6 for how it's reported.

## 1. User Secrets

`spec.authentication` is a map (`AuthenticationSpec map[string]UserAuthSpec`) from a Firebird user
name to a `{secretRef}`. The `sysdba` key (`kubebirdv1.SysdbaUserName`) stands for SYSDBA and every
other key is a regular user (`regularUsers`). CEL rules on the map require keys to match
`^[A-Za-z][A-Za-z0-9_]{0,30}$`, allow SYSDBA only under the lowercase `sysdba` key, refuse two keys
that differ only in case (Firebird user names are case-insensitive), and cap the map at
`maxProperties: 32`, which keeps the CEL cost within budget.

Every user's Secret is handled the same way, by `reconcileUserSecret`, which `reconcileSysdbaSecret`
and `reconcileRegularUserSecrets` both call. When a user's `secretRef` is set, that Secret is the
user's own, created ahead of time: it must already exist, and reconciliation fails with an error if
it's missing rather than creating it. When `secretRef` is empty, `userSecretName` defaults the name to
`<name>-user-<user lowercased, with _ turned into ->` (so `<name>-user-sysdba` for SYSDBA), and that
Secret is created if it doesn't exist yet, with a generated random password and a `username` key
holding `SYSDBA` or the key as written. Either way, an existing Secret is never otherwise touched: only
its `kubebird.github.io/firebird-version` label is kept up to date (section 6a).

Kubebird 0.4.0 and earlier named the generated SYSDBA Secret `<name>-sysdba`
(`legacySysdbaSecretName`). When SYSDBA has no `secretRef`, the new default Secret doesn't exist yet
and the legacy one does (with a password), `reconcileUserSecret` creates the new one with the legacy
password (`legacySysdbaSecret`) instead of generating one, so upgrading the operator doesn't rotate
SYSDBA's password. The legacy Secret is left alone. `TestReconcileSysdbaSecretFromLegacy` covers this.

The user Secrets are deliberately never owner-referenced to the `Instance`: `reconcileUserSecret`
skips `controllerutil.SetControllerReference`, the same way `reconcilePVC` does for the storage PVCs
(section 7). They therefore survive deleting the `Instance` instead of being garbage collected with
it, and an `Instance` recreated under the same name, whether through the default name or an explicit
`secretRef` pointing at the same Secret, reuses each Secret and its password as is. The manager
watches Secrets through an index (`secretRefIndexField`) that maps every user's Secret back to its
`Instance` (`userSecretNames`), so a changed password triggers a reconcile.

## 2. Core resources

The core of an `Instance` is a ConfigMap, a Service, up to three PVCs and a single-replica StatefulSet.

The ConfigMap holds a `databases.conf` registering one Firebird alias per `spec.databases[]` entry
(its `alias` if set, else the database name). It's mounted into the Firebird container with `SubPath`
at `/opt/firebird/databases.conf`, which replaces the image's own file wholesale rather than merging
with it. So `mutateAliasesConfigMap` also appends a `security.db` alias for the security database
(`RemoteAccess = false`), which the image's default file would otherwise have provided. It points at
the relocated `securityDatabasePath` (below), not at the image's built-in `$(dir_secDb)` macro, since
that macro is fixed to the image's install root and doesn't follow the `FIREBIRD_CONF_SecurityDatabase`
override. The image's entrypoint applies `FIREBIRD_ROOT_PASSWORD` by connecting to this same alias
(`isql -user SYSDBA security.db`), so it follows the relocation too. The file is rebuilt from
`spec.databases` on every reconcile, so removing a database also removes its alias.

The PVCs are the primary's data and shadow PVCs, named after its member (section 2a:
`<name>-0-data` and `<name>-0-shadow`, or `<name>-primary` and `<name>-shadow` for an `Instance`
created by 0.5.0), and `<name>-backup`; `reconcilePVC`, called by `reconcilePVCs`, creates each one if
it's missing. The primary PVC is sized by
`spec.storage.primary`. The backup PVC is sized by `spec.backup.destinations[].local.storage` and only
exists with a local backup volume. The shadow PVC is sized by `spec.storage.shadow`, which is optional
and only created and mounted when set. Once created, a PVC's size and class are effectively immutable,
as they were with the `volumeClaimTemplates` this approach replaced. The `persistentvolumeclaims` RBAC
marker grants `get;list;watch;create;patch;delete`: `patch` is used only for the version label
(section 6a) and `delete` only on deletion (section 8).

The StatefulSet runs one replica of the `firebirdsql/firebird` image and mounts those PVCs directly by
claim name rather than through `spec.volumeClaimTemplates`. The primary PVC is mounted at
`/var/lib/firebird/data` and the shadow PVC at `/var/lib/firebird/shadow`. With a backup destination,
a `backup` volume is mounted at `/var/lib/firebird/backup`: the backup PVC with a local backup volume,
an `emptyDir` with S3 only. The delete-time backup (section 8) writes into it, and so do scheduled
backups, through the live server (see [scheduled-backups.md](scheduled-backups.md)).

### 2a. Member names

Each member of an `Instance`, primary or replica, is meant to be a single-pod StatefulSet named by
position, so that a promotion moves the primary role rather than data (`replication-research.md`,
section 6, "Promotion: design"; decided 2026-12-19). The primary is the first: a new `Instance` runs
the `<name>-0` StatefulSet, pod `<name>-0-0`, on `<name>-0-data` (and `<name>-0-shadow`). An `Instance`
created by Kubebird 0.5.0 keeps 0.5.0's names, the `<name>` StatefulSet, pod `<name>-0`, on
`<name>-primary` (and `<name>-shadow`), while it stays standalone: StatefulSet names are immutable,
and renaming a PVC means copying its data. The replicas are members too, `<name>-1`, `<name>-2`, ...
(section 11, in [replication.md](replication.md)).

`reconcileNames` (`instance_members.go`) decides which, once, before anything else, deletion
included: `Legacy` when the `<name>-primary` PVC 0.5.0 created exists, else `Members`, recorded in
`status.names`, with the StatefulSet holding the primary role in `status.primaryMember`. Recording it
means the choice never flips, e.g. when a legacy instance's major upgrade deletes and recreates
`<name>-primary`; deciding it before `reconcileDeletion` means a legacy instance whose first reconcile
under this operator is its deletion still backs up and releases its own PVCs. The one deliberate
flip is enabling replicas on a legacy instance, which moves it onto member names, `<name>-0` promoted
to primary and `<name>-primary`/`<name>-shadow` released (built on 2026-12-22, see "Moving a legacy
Instance onto member names" in [replication.md](replication.md)). Every name comes from
the helpers there (`primaryMemberName`, `firebirdPodName`, `primaryPVCName`, `shadowPVCName`,
`memberName`), so no caller hardcodes either form; a member is legacy when its name is the `Instance`'s
own. A member's StatefulSet selects its own pod alone, through a `kubebird.github.io/member` label in
its selector and pod template, so several members' StatefulSets never select each other's pods; a
legacy StatefulSet keeps the selector it was created with, since selectors are immutable. The selector
is the instance and member labels only (`memberSelector`), and the `serviceName` the headless
`<name>-members` Service, set only on creation: both are immutable, and a promotion moves the role
between members, so neither may depend on it (2026-12-22; the first `<name>-0` StatefulSets, made by
the unreleased `:dev` image of 2026-12-21, keep the component label in their selector and `<name>` as
their `serviceName`). The role's labels, `app.kubernetes.io/component` and `kubebird.github.io/role`,
are in the pod template only (`memberPodLabels`), with `kubebird.github.io/server: firebird`, which
the `<name>-members` Service selects on, but not in a legacy StatefulSet's, which stays as 0.5.0 made
it. Member PVCs carry the member label too (`reconcileMemberPVC`), so replica members' PVCs can be
found and deleted (`removeStaleMembers`).

The `<name>` Service keeps its name whatever the layout, selecting on the role label (section 2).

Covered by `TestMemberNames`, `TestReconcileNames` (both layouts, and the choice surviving the legacy
PVC coming or going), `TestMutateStatefulSetMemberSelector` and `TestReconcileLegacyFirstSeenDeleting`,
each seen failing against the behaviour broken on purpose, and by the e2e spec
`instanceLegacyNamesSpecs`, which creates the `<name>-primary` PVC before applying the `Instance`, the
way an operator upgrade finds one, and checks it runs and provisions under the legacy names, recorded
as `Legacy`, with no member StatefulSet or PVC, and releases both PVCs once deleted.

### The Firebird container's security context

The `firebird` container's `SecurityContext` sets `allowPrivilegeEscalation: false` and a
`RuntimeDefault` seccomp profile, which satisfies the `baseline` Pod Security Standard. It leaves
`RunAsNonRoot` and the capabilities alone, because the image's entrypoint needs root's full DAC
override whenever `FIREBIRD_ROOT_PASSWORD` is set, and Kubebird always sets it. `Instance` pods
therefore can't satisfy `restricted`, and their namespace must enforce `baseline` or looser.

### The security database

The security database (`securityN.fdb`, N being the major version) is kept on the primary PVC, at
`/var/lib/firebird/data/securityN.fdb` (`securityDatabasePath`), rather than in the image's own
ephemeral `/opt/firebird`. The `firebird` container gets a `FIREBIRD_CONF_SecurityDatabase` environment
variable, a documented image override, pointing the engine at that path.

A `security-database-init` init container (same image, mounting the primary PVC, plus the backup
volume when there's a backup destination) runs `securityDatabaseInitScript` before the `firebird`
container and seeds the security database there if it isn't present yet. Since
`releasePrimaryAndShadowStorage` deletes the primary PVC on every deletion (section 8), and a major
upgrade releases it too (see [version-upgrades.md](version-upgrades.md)), the normal case is a
brand-new PVC on every create or recreate. The check only finds a security database already there
across a plain pod restart within the same `Instance`'s lifetime.

With a backup destination, the security database is seeded from the most recently written `gbak`
backup that `backupDatabases` left at `<backup mount>/base/security<M>.fbk` whose major version `M`
isn't newer than the starting one `N`. `base` is `instanceBackupDir`'s fixed subdirectory, not named
after the `Instance` since the backup volume is already dedicated to it (section 8). With S3 only,
the `backup-restore` init container has fetched `base/` from the bucket just before (see
[s3-backups.md](s3-backups.md)). The backup is restored with a local `gbak -create -verify`: no host is
given, so it runs on the image's own engine, the only option anyway since no Firebird server is
listening yet at this point of the pod's startup. Confirmed against the actual image, this needs no
`-user` or `-password`, since there's no security database yet to authenticate against. The exception
is a Firebird 3 backup restored into a newer version: its users are migrated into the image's default
security database, following the Firebird 4.0 migration guide (`securityMigrationScript`, see
[version-upgrades.md](version-upgrades.md)).

Without a backup destination, or without such a backup, the image's own security database
(`securityDatabaseImageDefaultPath`) is copied in with a plain `cp`, since that source is a raw
database file, not a `gbak` archive.

## 3. SYSDBA password sync

On every reconcile, `mutateStatefulSet` stamps the pod template with a
`kubebird.github.io/sysdba-password-hash` annotation, the SHA-256 of the SYSDBA Secret's current
password. Rotating the Secret changes the hash and so the template, and the StatefulSet controller's
own rolling update deletes and recreates the single pod. The new pod then goes through the same path
as a brand-new `Instance`: the image's entrypoint applies `FIREBIRD_ROOT_PASSWORD` at container start.

Kubebird doesn't push the new password to the live server itself. It would need either the outgoing
password, which is gone from Kubernetes the moment the Secret is overwritten, or an OS-trusted local
connection to the security database, which conflicts with the live server's own engine instance on
that file ("Database already opened with engine instance, incompatible with current"). A restart
sidesteps the problem instead of working around it. The cost is a full restart, during which every
connection is briefly refused, but it needs no exec into the container and no special handling of
the security database. Regular users' passwords, by contrast, change without a restart (section 4a).

## 4. Database provisioning

Once the pod is ready, `reconcileDatabases` brings the databases on the primary PVC in line with
`spec.databases`, using `status.databases` as its record of what exists. It creates (or restores)
each entry of `spec.databases` not yet in `status.databases`, and drops each entry of
`status.databases` no longer in `spec.databases`. Both directions are idempotent because of that
record: a database already listed is never created again, and one no longer listed is never dropped
again. Every change runs `isql` or `gbak` inside the `firebird` container over exec (`client-go`'s
`remotecommand`, which needs the `pods/exec` RBAC verb), and the new list is written back, with
`status.databaseCount`, in one `Status().Update`.

Databases are provisioned this way, rather than by a mounted init script, because the
`nakagami/firebirdsql` Go driver's database creation hardcodes `page_size=4096` and always sets
`isc_dpb_overwrite`. It would silently ignore `spec.databases[].pageSize` and risk overwriting an
existing database file. `isql` over exec applies every CRD field as given.

### Creating a database

Before creating a database, `databaseFileExists` (an exec'ed `test -f`) checks whether its file is
already on the primary PVC. If it is, the database is only added to `status.databases`. This guards a
crash-recovery window, not PVC reuse: since `releasePrimaryAndShadowStorage` deletes the primary PVC
on every deletion (section 8), the only legitimate way to find the file is a previous reconcile that
ran `CREATE DATABASE` and then failed before recording it. Otherwise, with a backup destination, the
database is restored from its backup if there is one (below); failing that, `databaseCreateScript` runs
`CREATE DATABASE` with the entry's page size, character set and collation, followed by `CREATE SHADOW`
for a `shadow: true` database, as the database's owner (section 4a).

### Restoring a database from its backup

`restoreDatabaseIfBackedUp` looks for `<backup mount>/base/<database>.fbk`, the layout `backupDatabases`
writes (section 8), and, if it's there, execs `gbak -create -verify` to restore it, as the database's
owner (section 4a), instead of creating the database. This works across a Firebird major version bump
too: `gbak` restores are forward-compatible, so a `.fbk` written by an older `spec.version`'s `gbak`
restores cleanly under a recreated `Instance`'s newer version.

Shadows need care here. `gbak -create` restores the shadows the backup records and creates their
files (confirmed against 3.0.14, 4.0.3 and 5.0.4; it fails with "File exists" if the shadow file is
already there, which the released shadow PVC rules out). A plain `CREATE SHADOW` after it used to fail
every restore of a shadowed database once, with "Shadow 1 already exists", until the next reconcile
found the database file. So for a `shadow: true` database, a follow-up `isql` session connected
directly to the restored file runs `restoredShadowScript`, an `EXECUTE BLOCK` that only runs
`CREATE SHADOW 1 '<path>'` when `RDB$FILES` has no shadow 1. A database without `shadow: true` is
restored with `gbak -kill` (`gbakRestoreArgs`), which skips the backup's shadows: they would otherwise
come back, or fail the restore when no shadow volume is mounted. `TestGbakRestoreArgs` and
`TestRestoredShadowScript` cover both.

### Dropping a database

A database removed from `spec.databases` is dropped with the `databaseDropScript` constant, `isql`
connecting by passing the database's path as its positional argument. Firebird removes any attached
shadow file along with it. Its alias disappears from the next `databases.conf`, since
`mutateAliasesConfigMap` rebuilds the file from `spec.databases` alone.

### Passwords and exec

A password never goes into an exec's command, because the command travels in the exec request's URL,
which API server audit logs record. Every exec that needs one goes through `execInPodWithSecrets`,
whose `secretCommand` takes its arguments as plain strings or as values of the `secret` type. It
writes the secrets to stdin, one per line, ahead of the program's own stdin, and wraps the program in
an `sh -c` that `read`s them back. dash reads a pipe one byte at a time, so the program still gets
the rest of stdin untouched (confirmed against the 3.0.14 image). A password containing a line break
is refused. `instance_exec_test.go` covers this by running the rendered command under `sh` with a
stub program.

### The exec helpers

The exec helpers live in `internal/controller/instance_exec.go`. `execStream` is the core: it runs a
command in any container, a still running init container included, streams stdin and stdout without
buffering them, and keeps the first `execStderrLimit` bytes of stderr for the error message.
`execInPod` and `execInPodOutput` wrap it for the `firebird` container, the first discarding stdout,
the second returning it. `execRelay` pipes one exec's stdout into another's stdin through an
`io.Pipe`, for seeding replicas (see [replication-research.md](replication-research.md), section 4),
and stops the source when the destination fails or exits early. A source that fails mid-stream still
reaches the destination as a clean end of file (confirmed on Kind: `cat > file` exits 0 with the
truncated data), so the destination must never act on end of file alone, for example by renaming the
file into place: only `execRelay`'s error, or a checksum, tells a complete copy from a truncated one.
Tests replace the SPDY executor through the reconciler's unexported `newExecutor` field
(`fakeExecReconciler` in `instance_exec_test.go`). Their fake `cat` destination reads its stdin
through `eofOnError`, so a source failing mid-stream reaches it as a clean end of file as on Kind;
until 2026-12-19 it failed on the pipe's error instead, and `TestExecRelay`'s "source failing
mid-stream" subtest went through the both-failed branch rather than the source-only one it
describes, which had no coverage.

## 4a. Regular users and database owners

Regular users are handled by `internal/controller/instance_users.go`. Once the pod is ready,
`reconcileUsers` runs, before `reconcileDatabases`, and applies them through the live server's
Services API (`fbsvcmgr localhost:service_mgr -user SYSDBA ...`), which needs no database and leaves
the security database at `RemoteAccess = false`. For each user it first runs `-action_display_user`:
`displayedUserExists` reads its output, a header and an uppercased row for an existing user, nothing at
all (still with exit code 0) for a missing one. It then runs `-action_add_user` or
`-action_modify_user` accordingly, since adding fails on a user that already exists, such as one
restored with the security database.

`status.users` (`[]UserStatus{name, secretVersion}`) records each applied user with its Secret's
`resourceVersion`. A user is applied again only when that version changes, so a password rotation
takes effect on the live server with no pod restart (unlike SYSDBA's, section 3), and a steady-state
reconcile doesn't exec at all. A user listed in `status.users` but no longer in the spec is deleted
(`-action_delete_user`), unless its key was only re-cased (`authenticationKey`). Users created by other
means are never touched. Status deliberately holds no password hash: it would expose a weak
user-supplied password's hash to anyone allowed to read the `Instance`.

Users live in the security database, so they follow it. With a backup destination, a recreated
`Instance` gets them back from the security database's backup, and a major upgrade does too (through
`securityMigrationScript` when upgrading from Firebird 3); without one, they're gone with the primary
PVC. Either way, a recreated `Instance` starts with an empty `status.users`, so every user is applied
again, modified or re-created, from its retained Secret. A major upgrade keeps `status.users`, and the
backup it restores was taken with the users' current passwords.

### Database owners

`spec.databases[].owner` names the database's owner, SYSDBA when empty. A CEL rule on `InstanceSpec`
accepts `sysdba`, `SYSDBA` or exactly an `authentication` key, checked with `in`: a case-insensitive
`exists(lowerAscii())` exceeded the CEL cost budget, since `spec.databases` has no `maxItems`. A CEL
rule on `DatabaseSpec` makes the field immutable through `oldSelf`, plain equality for the same budget
reason.

`databaseOwnerCredentials` returns the owner's name and password, and both `CREATE DATABASE` (`isql`)
and `restoreDatabaseIfBackedUp` (`gbak -create`) run as that user. Both run without a host, embedded,
which trusts the given user name: the file is owned by that user with no `GRANT CREATE DATABASE`
needed. That grant would have to run against the security database, which the server holds open: both
an embedded `isql security.db` and `EXECUTE STATEMENT ... ON EXTERNAL 'security.db'` fail with
"Database already opened with engine instance, incompatible with current". `gbak`'s restore makes the
user it runs as the owner, whoever owned the backup, so an `Instance` recreated with a different
`owner` works. All of this was confirmed against the 3.0.14, 4.0.3 and 5.0.4 images. `DROP DATABASE`
and the post-restore `CREATE SHADOW` still run as SYSDBA.

### Testing

`instance_users_test.go` (plain Go tests with a fake client) covers `userSecretName` and
`userSecretNames`, `regularUsers`, `displayedUserExists` against real `fbsvcmgr` output,
`databaseOwnerCredentials`, and `reconcileUsers` not exec'ing when every Secret version matches. The
envtest `Context("When spec.authentication declares regular users", ...)` in
`instance_controller_test.go` covers every CEL rule and the generated and required user Secrets. The
e2e spec `instanceUserSpecs` (`test/e2e/instance_users_test.go`) runs the whole flow on Kind (see
[testing.md](testing.md)).

## 5. Orphaned backup warnings

When `reconcileDatabases` has at least one pending database to create and there's a backup
destination, it first calls `orphanedBackups`, through `orphanedBackupsWarning`. `orphanedBackups`
lists `instanceBackupDir` over exec (`execInPodOutput`), reverses `backupFileName` on every `.fbk` it
finds, and reports each database whose backup is there but which isn't in the current
`spec.databases`. That happens when the `Instance` was recreated with a different database list, or a
database was removed from `spec.databases` after a backup of it was taken. The security database's
own backups share the directory and the `.fbk` naming but never have a matching `spec.databases`
entry, so every file matching `securityDatabaseBackupPattern` is skipped: the current major version's
`securityN.fbk`, and an older version's left behind by a major upgrade.

The names found are joined into `status.warning`, written in the same `Status().Update` as
`status.databases` and `status.databaseCount`, and cleared when there are none. The check is skipped
entirely when nothing is pending, so a steady-state reconcile never pays for the extra exec. The cost
is that `status.warning` only refreshes when `spec.databases` next changes: a reconcile that only drops
databases clears it, and one that creates a database checks again.

## 6. Status fields

`status.phase` tracks the `Instance`'s lifecycle, set through `setPhase`, which skips the write when
the phase hasn't changed. An `Instance` is `Provisioning` until the StatefulSet's pod is ready and
every entry of `spec.databases` exists, and `Ready` after that. Three other phases override `Ready`
(`readyPhase`). `Upgrading` is reported while `status.upgrade` records a major upgrade in progress
(see [version-upgrades.md](version-upgrades.md)), and also while a rollout with sync replicas runs.
`Seeding` is reported while `status.replication.seed` is set (`replicaSeedInProgress`, see
[replication.md](replication.md)); the `Available` condition stays as it was meanwhile, a user
decision. `reconcileReplicas` returns a `waitingError` throughout a seed or a sync rollout, so
`reconcileReplicasWithPhase` sets the phase right after it rather than at the end of
`reconcileInstance`, which it doesn't reach. `Deleting` is set once deletion starts (section 7).

Three fields report how the last reconcile went. `status.error` holds the last reconcile failure and is
cleared by the next successful reconcile, which keeps it a clean success/failure signal for
automation. `status.message` is a human-readable summary: the error when there is one, otherwise
`status.warning` when `orphanedBackups` has set one (section 5), otherwise the `Available` condition's
message. `setError`, which runs at the end of every `Reconcile`, maintains both together. A step only
waiting on the cluster returns a `waitingError` instead: `Reconcile` records its message in
`status.message` through `setProgress`, clears `status.error`, and requeues after
`waitRequeueInterval` (5 seconds), rather than reporting a failure.

`status.databaseCount` is set to `len(status.databases)` in the same `Status().Update` at the end of
`reconcileDatabases`. It's its own field, rather than computed, because a CRD printer column's
`JSONPath` can't take an array's length. `kubectl get instances` shows `spec.version`,
`status.phase`, `status.databaseCount`, `status.replicas` and `status.message` as printer columns,
declared by the `+kubebuilder:printcolumn` markers in `api/v1/instance_types.go`; run `make
manifests` after changing them to regenerate `config/crd/bases/*.yaml`.

## 6a. Firebird version label

Kubebird labels what it creates with the Firebird version actually running, detected from the server
rather than taken from `spec.version`; the code is in `internal/controller/instance_version.go`. Once
the StatefulSet's pod is ready, `reconcileFirebirdVersion`, called after `reconcileScheduledBackups` so
a failure here never blocks scheduled backups, execs `fbsvcmgr localhost:service_mgr
-info_server_version` into the Firebird pod. `parseServerVersion` turns its answer, such as
`LI-V3.0.14.33856`, into `3.0.14`. The pod itself is then labelled `kubebird.github.io/firebird-version`
(`firebirdVersionLabelKey`) with a `MergeFrom` patch, hence `patch` on the `pods` RBAC marker, and the
version is recorded in `status.firebirdVersion`.

Once `status.firebirdVersion` is known, `withFirebirdVersionLabel` adds the label to the metadata of
the ConfigMap, the Service, the StatefulSet object, the CronJobs and their Job and pod templates, the
delete-time backup Pod, and to the PVCs and user Secrets (SYSDBA's and every regular user's) when
they're first created. Existing PVCs and user Secrets, user-supplied `secretRef`s included, are
otherwise never updated, so `reconcilePVC` and `reconcileUserSecret` call `syncFirebirdVersionLabel` on
them instead, a `MergeFrom` patch of that one label whenever it differs from `status.firebirdVersion`,
hence `patch` on the `persistentvolumeclaims` and `secrets` RBAC markers. Since the backup PVC and the
Secrets outlive the `Instance`, after a recreate with a new `spec.version` they keep the old label
until the new server's version is detected, then follow it. The label is never removed while the
version is still unknown.

The label never goes into a selector or into the StatefulSet's pod template, since a template change
would restart the pod as soon as the version is first detected; that's why the pod is patched
directly. The pod's own label doubles as the "already detected" marker: a recreated pod, for example
after a `spec.version` change, comes back without it, so detection runs exactly once per server pod.

Replica pods are labelled too, by `labelReplicaVersions`, which `reconcileReplicas` runs before its
rollout and seed steps. Each ready replica pod not labelled yet is asked the same way
(`detectPodFirebirdVersion`, shared with the primary) and labelled, once per pod. Only ready replicas
are asked, since only they hold the primary's security database and so SYSDBA's password. It's best
effort: a failure is logged and retried on the next reconcile, and never holds up seeding or a
rollout. `TestLabelReplicaVersions` and both replication e2e specs' rollout steps (`podVersionLabel`)
cover it.

### Why the Services API and not SQL

The SQL equivalent, `SELECT rdb$get_context('SYSTEM', 'ENGINE_VERSION') FROM rdb$database`, needs a
database connection. (It's `ENGINE_VERSION`, not `VERSION`: confirmed against the actual image,
`'VERSION'` fails with "Context variable 'VERSION' is not found in namespace 'SYSTEM'".) The security
database can't serve that query while the server holds it, the same restriction that applies to its
backups (section 8), and `spec.databases` may be empty. The Services API needs no database, and
returns the same value as the query on both the `3.0.14` and `4.0.3` images.

### Testing

`instance_version_test.go` (plain Go tests with a fake client) covers `parseServerVersion` and
`withFirebirdVersionLabel`, that `mutateStatefulSet` keeps the label out of the selector and the pod
template, that an already labelled pod is copied into status without asking the server again, and
that a stale label on a PVC and on the SYSDBA Secret is kept while the version is unknown, then
updated to the detected one. In e2e, `expectFirebirdVersionLabel` (`instance_helpers_test.go`) checks
the pod, the StatefulSet, the Service, the aliases ConfigMap, the primary and backup PVCs and the
SYSDBA Secret, so every `Instance` it's used on needs a local backup volume. It's asserted in
`instanceLifecycleSpecs`, in `instanceScheduledBackupSpecs`, and on both sides of
`instanceVersionUpgradeSpecs`, which runs for `3.0.14` → `4.0.3` and for `4.0.3` → `5.0.4`. There the
version is cross-checked against the `ENGINE_VERSION` query, and the second check proves the retained
backup PVC and SYSDBA Secret move from the old label to the new one.

## 7. Finalizer and deletion

The `kubebird.github.io/finalizer` finalizer lets `Reconcile` see an `Instance`'s deletion before it
happens. `reconcileDeletion` logs it, reports `status.phase: Deleting` (through `setPhase`), does what
section 8 describes, and only then removes the finalizer, letting Kubernetes garbage collect the
objects owner-referenced to the `Instance`: the ConfigMap, the Service, the StatefulSet, the scheduled
backup CronJobs, the delete-time backup Pod, and the replication Secret and replica resources (see
[replication.md](replication.md)).

Throughout, `setDeletionMessage` records what `reconcileDeletion` is doing in `status.message`, so
`kubectl get instances` shows live progress rather than a stale message from before the deletion. Like
`setPhase`, it skips the write when nothing changed, and unlike `setError`, it never touches
`status.error`, since deletion isn't a reconcile failure. It reports "Deleting Instance" first, then the
backup's stages and the storage release (section 8), and "Removing finalizer" right before the final
step.

The storage PVCs (primary, backup and shadow) and the user Secrets are deliberately not
owner-referenced: `reconcilePVC` and `reconcileUserSecret` skip `controllerutil.SetControllerReference`,
unlike every other resource Kubebird creates, so garbage collection never deletes them. That only
matters for the backup PVC and the Secrets, though: `reconcileDeletion` deletes the primary and shadow
PVCs itself, unconditionally (section 8), and the async replication PVC likewise
(`releaseReplicationStorage`, see [replication.md](replication.md)). So after an `Instance` is
deleted, only its user Secrets and, when it had one, its backup PVC remain, until someone removes them;
its primary and shadow data are gone, unless a backup preserved them first.

## 8. Backup-and-release on deletion

Before removing the finalizer, `reconcileDeletion` always calls `releasePrimaryAndShadowStorage`, which
deletes the primary PVC and, when `spec.storage.shadow` is set, the shadow PVC (`delete` on the
`persistentvolumeclaims` RBAC marker). It never touches the backup PVC.

Before that release, when there's a backup destination (`hasBackupDestination`) and
`spec.backup.backupOnDelete` is true (`backupOnDelete(instance)`), `reconcileDeletion` calls
`backupDatabases` for a final `gbak` backup of every database and of the security database.
`backupOnDelete` defaults to true when unset: the field is a `*bool`, so an explicit `false` survives
CRD defaulting instead of being indistinguishable from an omitted field. Setting it to `false` skips
only that final backup. The backup PVC, when there is one, is always left alone, and there's no way to
opt out of keeping it, so an `Instance` recreated under the same name restores from whatever backups it
holds: the final one, or an earlier one when `backupOnDelete` was false, or none, in which case it
starts fresh. Without a backup destination, nothing is backed up, whatever `backupOnDelete` says: the
primary and shadow data, the security database included, are simply gone, and a recreated `Instance`
starts completely fresh.

Two cases change the version backed up. If the `Instance` is deleted while a major upgrade is still
`BackingUp`, the backup is taken with the version being upgraded from. Once the upgrade is past that
stage, the deletion skips the backup altogether, since the backup volume already holds the upgrade's
own backup and the primary storage holds at most a partial restore (see
[version-upgrades.md](version-upgrades.md)).

### Why the pod is stopped first

`gbak` can't back up a database, the security database included, while a live server has it open.
Confirmed against the actual image, a local connection fails outright with "Database already opened
with engine instance, incompatible with current", and going through the Services API (`-se`) fails
with "no permission for remote access to database", at least for the security database. So
`backupDatabases` first scales the StatefulSet to 0 replicas, which stops the pod and releases every
database's engine instance, not only the security database's, and waits for the pod to be gone. Backing
up every database this way, rather than only the security database, also means every backup of the
run comes from the same stopped, quiescent state.

Every stage of `backupDatabases` is driven by observable cluster state rather than a status field, so
it's idempotent across the repeated reconciles that the scale-down and the pod's termination need.
`spec.replicas` still non-zero means the pod hasn't been asked to stop yet; `spec.replicas` zero but
`status.replicas` non-zero means it hasn't fully stopped yet; both zero means it's safe to back up. If
the StatefulSet no longer exists, the backup is skipped.

### The backup Pod

With the pod stopped, `backupDatabasesOffline` creates a short-lived `<name>-database-backup` Pod
(`createDatabaseBackupPod`). It runs `spec.backup.image` if set, else the same `<spec.image>:<spec.version>`
the `firebird` container runs (`backupImage`); during a major upgrade, it runs the version being
upgraded from instead (`databaseBackupImage`). Only this Pod reads `spec.backup.image`: the
`security-database-init` init container and the `firebird` container ignore it. The Pod mounts the
primary PVC and, with a local backup volume, the backup PVC, plus the shadow PVC when
`spec.storage.shadow` is set: `gbak -backup` of a `shadow: true` database needs the shadow file to
exist even though it doesn't back it up separately (confirmed against the actual image, which fails
with "No such file or directory" without that mount).

It runs `databaseBackupScript`: a local `gbak -backup -verify` (no host, so no server is involved) of
every database in `status.databases`, written as `<database without .fdb>.fbk` into `instanceBackupDir`
(`<backup mount>/base`), then the same for the security database as `securityN.fbk`. None of it needs
`-user` or `-password`: confirmed against the actual image, a local `gbak` backup of an existing
database, the security database included, run as root, doesn't check them against anything. With an
`s3` destination, the Pod changes shape (see [s3-backups.md](s3-backups.md)): next to a local backup
volume, `gbak` runs as an init container and an AWS CLI container then uploads `base/`; with S3 only,
`streamingBaseBackupScript` streams each backup straight into the bucket and no backup PVC is mounted.

`backupDatabasesOffline` polls the Pod with `Get`. Once it reaches `Succeeded`, the Pod is deleted and
the deletion moves on. If it reaches `Failed`, it's deleted and created again on the next reconcile,
rather than leaving the deletion stuck on the same failure forever; `podFailureReason` reports why it
failed, looking at init containers first.

### An Instance deleted before its pod ever started

The security database normally exists by this point even when `spec.databases` is empty, since
`security-database-init` seeds one for every `Instance`, so this flow backs it up whenever it runs,
not only when `status.databases` has entries. The exception is an `Instance` deleted before its
Firebird pod ever started, for example right after being applied, as a failed e2e spec's cleanup once
did: there's no security database yet. `databaseBackupScript` and `streamingBaseBackupScript` therefore
wrap its backup in `ifSecurityDatabaseExists` (`[ -f ... ]`), which skips it with a message and leaves
any older `securityN.fbk` as it is. Before that, `gbak` failed on the missing file in every retried
backup Pod and the deletion never finished. `TestDatabaseBackupScript` (`instance_backup_script_test.go`)
and `TestStreamingBaseBackupScript` cover it, and it was reproduced and confirmed fixed on Kind by
applying and deleting an `Instance` 0.4 seconds apart.

### Progress messages

Each stage calls `setDeletionMessage`. "Stopping the Firebird pod to back up its databases" is shown
while the StatefulSet scales down and the pod stops, and "Backing up databases into the backup volume"
while the backup Pod runs (the same text when the backups are streamed to S3). Whether or not the
backup ran, "Releasing primary and shadow storage" is shown right before
`releasePrimaryAndShadowStorage` deletes the PVCs.

### Why the pods RBAC marker grants list and watch

`createDatabaseBackupPod` and `backupDatabasesOffline` only ever `Get`, `Create` and `Delete` Pods, yet
the `pods` RBAC marker in `instance_controller.go` grants `list` and `watch` too. The manager's default
client is backed by an informer cache, and the first `Get` or `Create` of a kind it hasn't seen before
starts a `List` and `Watch` of that whole kind to fill the cache. This was found the hard way: the
manager logged "pods is forbidden" on `List` even with `get;create;delete` granted. (The marker now
also grants `patch`, for the version label of section 6a, and the manager watches pods itself for
seeding, see [replication.md](replication.md).)

### Restoring on a later recreate

When an `Instance` with a backup destination is deleted and recreated under the same name, these
backups are what it starts from. `security-database-init` restores the security database (section 2)
instead of copying the image's default, and `restoreDatabaseIfBackedUp` restores each database
(section 4). With a bumped `spec.version`, the security database comes from the most recent backup of
a major version no newer than the new one, with its users migrated per the Firebird 4.0 migration guide
when it's a Firebird 3 backup. The security database is restored by the init container's own local
`gbak -create`, rather than by an exec'ed one as the databases are, since no Firebird server is
listening yet at that point for an exec to reach. Without a backup destination there's nothing to
restore from, so the recreated `Instance` gets a fresh security database and fresh databases, like a
brand-new one.

## 10a. Pod affinity (`spec.affinity`)

`spec.affinity` is a standard `corev1.Affinity`, a full passthrough rather than a simplified
anti-affinity field (a user decision). `mutateStatefulSet` copies it as is into the StatefulSet's pod
template (a `DeepCopy`; nil clears it), so changing it restarts the pod, and each replica member's
StatefulSet takes it too (its pods restarted one at a time, see [replication.md](replication.md)). Kubebird adds no terms of its own.

It isn't applied to the scheduled backup Jobs, which keep their required pod affinity to the Firebird
pod's node, or to the delete-time backup Pod. That has a consequence for anti-affinity: the scheduler
applies a running pod's required anti-affinity terms to incoming pods too, so a required term selecting
only `kubebird.github.io/instance` would also match the backup Jobs' pods and, with a local backup
volume, leave them `Pending`. The field's comment and the README therefore say to select on
`app.kubernetes.io/component: firebird` as well.

`TestMutateStatefulSetAffinity` (`instance_affinity_test.go`) and the envtest round-trip
`It("keeps spec.affinity as given", ...)` cover it.
