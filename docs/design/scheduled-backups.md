# Scheduled backups

## 9. Scheduled backups (`spec.backup.retention`)

Scheduled backups copy every database of a running `Instance` at fixed intervals, without stopping
it, and delete the copies once they're older than the configured retention. They're implemented in
`internal/controller/instance_backup_schedule.go`. They have nothing to do with `backupOnDelete` and
the backup taken on deletion (see [Backup-and-release on deletion](reconcile-flow.md)): the two flows
share the backup volume, in separate directories, and nothing else.

### Retention values

`spec.backup.retention` has five fields, `hour`, `day`, `week`, `month` and `year`, each empty, and so
disabled, by default. A field is both the switch for its frequency and that frequency's retention
window, written `<n><unit>` with the unit `h`, `d`, `w`, `m` or `y` (hours, days, weeks, months,
years). The CRD enforces the shape with the pattern `^([0-9]+[hdwmy])?$`. An empty value, or a zero
one such as `0d`, disables the frequency.

`parseRetention` turns a value into a `retentionDuration` (an amount and a unit), whose `enabled()`
is true for any amount above zero. `frequencyRetention` treats a value it can't parse as disabled;
the CRD's pattern already rejects such values, so that only guards against one that bypassed it.
`dateAgo()` renders the duration as a GNU `date -d` expression such as `"3 days ago"`, which the
backup scripts use to compute their cutoff. Because `date` does the arithmetic, months and years
follow the calendar rather than a fixed length.

### One CronJob per frequency

Kubebird doesn't compute due times or poll individual runs itself, as it does for the backup taken on
deletion. Each enabled frequency gets a native `batch/v1` `CronJob`, `<name>-backup-<frequency>`
(e.g. `test-backup-hour`, `scheduledBackupCronJobName`), and Kubernetes' own CronJob controller runs
it. The `backupFrequencies` table pairs each `spec.backup.retention` field (through the
`backupFrequencyHour` to `backupFrequencyYear` constants) with a fixed cron schedule:

| Field | Schedule | Runs |
| --- | --- | --- |
| `hour` | `0 * * * *` | every hour, on the hour |
| `day` | `0 0 * * *` | every day at 00:00 |
| `week` | `0 0 * * 0` | every Sunday at 00:00 |
| `month` | `0 0 1 * *` | on the 1st of every month at 00:00 |
| `year` | `0 0 1 1 *` | on January 1st at 00:00 |

Kubernetes interprets a CronJob's schedule in UTC unless a `CRON_TZ` prefix or `spec.timeZone` says
otherwise, so every time above is UTC and the schedules need no time zone handling.

`reconcileInstance` calls `reconcileScheduledBackups` on every reconcile in which the StatefulSet has
a ready pod (`sts.Status.ReadyReplicas > 0`), after the database, publication and replica steps and
before the version detection. It walks the whole table each time, so both directions are reconciled.
For a frequency that isn't enabled, or for every frequency when the `Instance` has no backup
destination at all (`hasBackupDestination`: `spec.backup.enabled` with a `local` or an `s3` entry),
it deletes the frequency's CronJob if there is one, so turning retention off removes its schedule
instead of leaving it to keep firing. For an enabled frequency, `reconcileScheduledBackupCronJob`
creates or updates the CronJob through `controllerutil.CreateOrUpdate`.

The first time a frequency's CronJob is created, and only with a `local` destination
(`backupVolumeSpec`), it first execs `mkdir -p` of that frequency's backup directory into the
Firebird pod (`firebirdPodName`, e.g. `test-0`). The server writes the backups there and expects the
directory to exist, and retention can be turned on for an `Instance` that has been ready for a long
time, well after `security-database-init` last ran, so nothing else guarantees the directory is
there. If the exec fails (e.g. the pod is gone), the reconcile fails before any CronJob is created.

`mutateScheduledBackupCronJob` builds the CronJob. Its Job pod runs `spec.backup.image` if set, else
the `firebird` container's own image (`backupImage`), with the script described below, the SYSDBA
password from the SYSDBA Secret as `SYSDBA_PASSWORD`, and the backup PVC mounted at
`backupDataMountPath`. The CronJob, its Job template and its pod template carry the instance's labels
and, once known, the `kubebird.github.io/firebird-version` label (see
[Firebird version label](reconcile-flow.md)), and the CronJob is owner-referenced to the `Instance`.
Several of its settings follow from how runs relate to each other:

`ConcurrencyPolicy: Forbid` skips a run outright rather than queueing it or overlapping it with one
still in flight. A skipped run only means that period's backup waits for the next one, since each
run names its files after its own start time and doesn't depend on the previous run's state.
`BackoffLimit: 0` means the Job controller doesn't retry a failed run either, instead of the default
six retries: a failure should wait for the next scheduled run, not be re-run at once (and, most of
the time, fail the same way again).

`ActiveDeadlineSeconds` (`scheduledBackupActiveDeadline`, 6 hours, counted from the Job's start)
makes the Job controller kill a hung run and mark it `Failed`. Without it, a hung Job would, through
`Forbid`, stop its own CronJob for good, with nothing visibly failing. The deadline is deliberately
generous, since killing a slow but healthy backup of a large database loses that period's backup, and
a backup of a large database, gzip included, can take hours.

`SuccessfulJobsHistoryLimit` is 1 and `FailedJobsHistoryLimit` is 3: a single successful Job is
enough to inspect a normal run, while troubleshooting a real failure benefits from seeing more than
the latest one.

### How the live server takes the backup

The backup taken on deletion runs `gbak` locally against the database files, which can't touch a
database a live server has open, so it stops the pod first. Scheduled backups can't stop anything,
so they have the running server take the backup itself. For each database in `status.databases`,
the Job's script (`scheduledBackupScript`) runs

```sh
fbsvcmgr <name>/<port>:service_mgr -user SYSDBA -password "$SYSDBA_PASSWORD" \
  -action_backup -dbname <path> -bkp_file <path>
```

which asks the server, through its Services API, to run a gbak backup. The connection string comes
from `backupServiceConnection`: the instance's own Service by short name (the Job runs in the same
namespace) and `spec.service.port`, defaulting to 3050. The server resolves both `-dbname` and
`-bkp_file` against its own filesystem, not the Job's, so the backup lands directly in the backup
volume as the `firebird` container mounts it. Taking the backup therefore needs only the SYSDBA
password and network access to the Service.

The Job still mounts the backup PVC, but only to compress and prune the backups after the server has
written them. Since that PVC is `ReadWriteOnce`, only pods on the Firebird pod's node can mount it, so
the Job's pod has a required `PodAffinity` on `firebirdPodSelector` with the topology key
`kubernetes.io/hostname` (`firebirdNodeTopologyKey`).

gbak reads the whole database inside one snapshot transaction. Confirmed against the `3.0.14` and
`4.0.3` images, with a database of about 550 MB under a constant stream of commits plus an open
read/write transaction, it never puts the database into physical backup mode (`MON$BACKUP_STATE`
stays 0), commit latency doesn't change, DDL isn't blocked during the backup, the restored copy holds
the database as it was when the backup started, and three concurrent `-action_backup` calls on the
same database all succeed and restore.

That is why scheduled backups switched from nbackup (`-action_nbak`), which Kubebird 0.3.1 and
earlier used. Concurrent `-action_nbak` calls on one database failed with "Database is already in the
physical backup mode", or hung until the server restarted, so every frequency's Jobs had to be
serialized with a shared `flock`. With gbak, no lock is taken any more (physical mode, below, still
takes one).

The script never backs up the security database, unlike the backup taken on deletion. Confirmed
against the image, the server refuses to let it be backed up while it has it open, both locally
("Database already opened with engine instance, incompatible with current") and through the Services
API ("no permission for remote access to database", for `-action_backup` and `-action_nbak` alike).
`backupDatabasesOffline` only gets around this by stopping the pod first, which a live, zero-downtime
backup can't do. Since the script runs under `set -e`, attempting it anyway would fail every
scheduled run, so the security database is only ever covered by the backup taken on deletion, never
by `spec.backup.retention`.

### File names and the timestamp claim

Each frequency writes into its own directory, `scheduledBackupDir`: `<backup mount>/<frequency>`
(e.g. `/var/lib/firebird/backup/hour`), a sibling of the `base` directory the backup taken on
deletion uses, so the two never collide. Each database's backup is `<dir>/<database>-$TS.fbk`, where
`$TS` is the UTC time the run claimed, rendered by `date -u +%Y%m%dT%H%M%SZ`
(`scheduledBackupTimestampDate`). The format must stay in step with
`scheduledBackupTimestampSedPattern`, which reads it back, and with the `"20060102T150405Z"` Go
layout the unit tests use to build and parse such names. Being fixed width and most significant
first, two such timestamps compare correctly as plain strings, which pruning relies on.

The paths are computed without any state of Kubebird's own, and a timestamp per run makes every file
name unique, so no cleanup is needed before a run. This replaced a count-based `-<n>` rotation, whose
script computed its slot with `ls` and cleared it with `rm -f` from a Job that mounted no volumes:
both ran against the Job's own empty filesystem, so the slot was always `1` and the server-side file
was never removed, which made every second run fail.

Runs need no serializing, but two of them must never share a `$TS`. `Forbid` only keeps one CronJob
from overlapping with itself: different frequencies routinely fire at the same instant (hourly and
daily at 00:00 UTC, for instance) and simply run side by side. Two runs of the same frequency can
also start within the same second, when a Job is created from the CronJob by hand
(`kubectl create job --from`) next to a scheduled one, which `Forbid` doesn't cover.

So `scheduledBackupUniqueTimestampScript` claims the timestamp before using it. It creates the empty
file `<dir>/.claim-$TS` (`scheduledBackupClaimPrefix`) under `set -C` (noclobber), which makes the
shell open it with `O_EXCL`, so of several runs starting within the same second only one gets it. It
deliberately doesn't use `mkdir`: the uutils coreutils `mkdir` on Ubuntu 26.04, the CI runner,
reports success to every process racing to create the same directory, which let two runs share a
claim (and one's exit remove the other's) and broke `TestScheduledBackupRunsConcurrently`. Having the
claim, the run also checks that no backup file in the directory already carries the timestamp, nor a
`pool-$TS` directory or a level 1 backup inside a pool (see "Physical and incremental mode"): a run
that started and finished within the same second has already dropped its claim. If either check
fails, the script waits a second and tries the next timestamp. An `EXIT` trap removes the claim when
the script ends.

### Pruning

Once every backup of the run has succeeded, `scheduledBackupScript` appends
`pruneScheduledBackupsScript`, which runs through the Job's mount of the backup PVC. It computes
`CUTOFF=$(date -u -d "<n> <unit> ago" +%Y%m%dT%H%M%SZ)`, then goes through every `*.fbk`, `*.fbk.gz`,
`*.nbk` and `*.nbk.gz` file in the frequency's directory. It extracts each file name's timestamp with
`sed` (`scheduledBackupTimestampSedPattern`) and deletes the file with `rm -f` when
`expr "$FTS" \< "$CUTOFF"`. A name that doesn't match the pattern yields no timestamp and is skipped,
so nothing but scheduled backups is ever deleted. The pattern's `\.[fn]bk` also matches the `.nbk`
files left by Kubebird 0.3.1 and earlier, so they expire under the same retention as the `.fbk` files
that replaced them. `expr` is used rather than `[ \< ]` because it's POSIX, and the image's `sh` is
`dash`.

The same pass removes, with `rm -rf`, `.claim-<timestamp>` entries older than the cutoff: claims left
behind by a run killed before its `EXIT` trap could run (e.g. by the active deadline's SIGKILL),
whether files or the directories `:dev` builds before 0.4.0 created. Finally,
`pruneExpiredPoolsScript` deletes incremental pools older than the cutoff (see below).

Because the script runs under `set -e`, a failed backup exits before pruning, so a frequency whose
runs keep failing never loses its older backups.

### Compression

`fbsvcmgr` has no compression option, so when `spec.backup.compress` is true (it defaults to false),
`scheduledBackupScript` follows each `fbsvcmgr` call with `gzip -f <dst>` (`writeGzip`), run by the
Job through its mount of the backup PVC, before pruning. gzip is the only compressor the
`firebirdsql/firebird` image ships. Kubebird's own reconcile never execs into the pod or polls to
compress anything. With `compress` false, scheduled backups stay plain `.fbk` files; pruning handles
both suffixes either way. The backups taken on deletion, in `base/`, are never compressed.

### Physical and incremental mode

`spec.backup.mode.type: physical` replaces each `-action_backup` with a level 0 `-action_nbak`
(`nbackupCommand`) into `<dir>/<database>-$TS.nbk`, gzipped too when `compress` is set. Since
concurrent nbackup runs on one database still fail, physical mode brings back the shared lock: the
script holds a `flock` on `scheduledBackupLockPath` (`<backup mount>/.scheduled-backup.lock`) for its
whole run, taken before the timestamp claim. The lock works across the Jobs of every frequency
because they all run on the Firebird pod's node and so share one kernel mount of the backup PVC, and
the kernel releases it when a Job's shell exits, however it exits.

`incremental: true` keeps a pool of backups per frequency, a level 0 plus level 1 backups taken
against it, rendered by `incrementalBackupScript`. Two CEL rules guard it: it's only allowed with
`type: physical`, and with at most one enabled retention frequency. Firebird always bases a level 1
backup on the database's latest level 0, whichever frequency took it, so two frequencies would base
their level 1 backups on each other's level 0. The user chose this restriction over nbackup's
`-nbk_guid`, which only Firebird 4 and later have.

A pool is a directory `<dir>/pool-<timestamp>` (`scheduledBackupPoolPrefix`), named after the run
that started it, and the current pool is the newest one by name. The script starts a new pool,
`pool-$TS`, when there is none, when the current one's timestamp is older than the retention
(`POOL_CUTOFF`, computed once at the start of the run so a pool on the edge can't expire mid-run), or
when any database's latest level 0 in `RDB$BACKUP_HISTORY` (queried with a remote `isql`) isn't the
pool's own `<database>-level0.nbk`. The last case covers, for instance, a database restored with
gbak, which leaves no backup history: confirmed against the image, a level 1 backup then fails
outright with "Cannot find record for database ... backup level 0". A database that has a level 0 in
the pool then gets a level 1 backup, `<database>-level1-$TS.nbk`, and one without gets its level 0.
Only once every backup of the run has succeeded are the other pools deleted with `rm -rf`; under
`set -e` a failed run leaves them alone, and the next run carries on with whatever the new pool holds.
Expired single files in the directory are pruned as in the other modes.

The backup history would otherwise grow by a row per run for as long as the database lives. On
Firebird 4.0 and later (`canCleanBackupHistory`: the major version of `status.firebirdVersion` is at
least 4), every level 0 backup also carries `nbackupCleanHistoryArgs`,
`-nbk_clean_history -nbk_keep_rows 1`, which prunes `RDB$BACKUP_HISTORY` down to the level 0 just
taken, the only one later level 1 backups are based on. Confirmed against the 4.0.3 image, a level 1
backup works right after. While the version isn't detected yet, the history is left alone; detecting
it updates the status, and the reconcile that triggers re-renders the CronJob. Firebird 3.0 can't
prune the history: it has no Services API option for it, and, confirmed against the 3.0.14 image,
even SYSDBA gets "DELETE operation is not allowed for system table RDB$BACKUP_HISTORY".

In the non-incremental modes, `pruneExpiredPoolsScript` deletes pools older than the cutoff, so the
pools left behind after switching away from incremental mode expire under the same retention as any
other backup.

### From a replica

With read-only replicas, `spec.backup.source: replica` has a run take its backups from a replica
through `<name>-ro`, streamed with `gbak ... stdout` into the same files rather than written by the
server, falling back to the primary when no replica answers as the run starts. Only logical backups
can: the CRD refuses `source: replica` with `mode.type: physical`. Described in
[replication.md](replication.md), "Scheduled backups from a replica".

### With an S3 destination

The flow above is the one for a `local` destination. With an `s3` destination next to it, the backup
container moves to the Job's init containers and an AWS CLI container uploads the frequency's
directory once the backup has succeeded. With an `s3` destination and no `local` one, there is no
backup PVC: the Job streams each backup straight into the bucket, with no volume and no pod affinity,
and claims its timestamp with a conditional upload instead of a file. Physical mode needs a `local`
destination. All of this is described in [S3 backup destination](s3-backups.md).

### RBAC and ownership

The CronJobs need the marker
`+kubebuilder:rbac:groups=batch,namespace=kubebird-system,resources=cronjobs,verbs=get;list;watch;create;update;patch;delete`,
and the controller watches them with `Owns(&batchv1.CronJob{})`. Kubebird never touches the Jobs
the CronJobs spawn, so there is no separate `jobs` marker.

### Testing

`internal/controller/instance_backup_schedule_test.go` is a plain Go test file (no Ginkgo, no
envtest) covering the logic that needs no cluster. `TestParseRetention` checks every unit, empty and
zero values as disabled, and malformed values rejected; `TestRetentionDateAgo` checks `dateAgo` per
unit; `TestBackupFrequencySchedules` checks the schedule strings. `TestPruneScheduledBackupsScript`
runs the rendered pruning snippet under `set -e` with `sh -c` against a real temporary directory
holding a mix of expired and kept backups, compressed ones, legacy `.nbk` ones, names that don't
follow the naming, and expired and kept claims (one of them a directory), with timestamps relative to
the real clock since the script's own cutoff is; `TestPruneScheduledBackupsScriptEmptyDir` runs it
on an empty directory, where every glob stays literal.

`TestScheduledBackupUniqueTimestampScript` runs the claim against a directory already holding backups
for the current second and the next two, another run's claim on the third, an incremental pool
started on the fourth and a level 1 backup in it on the fifth: the `$TS` it settles on must be none of
them, and its own claim must be gone once it exits. `TestScheduledBackupRunsConcurrently` starts
three claim-plus-backup runs at once, each of which must succeed with its own file and leave no claim
behind. `TestReconcileScheduledBackupsRemovesADisabledFrequencysCronJob` checks, against a fake
client, that an existing CronJob is deleted once its retention is disabled. `TestScheduledBackupScript`
and `TestScheduledBackupScriptCompress` check the rendered script without and with `compress` (gzip
after each `fbsvcmgr` call, before pruning), including the claim coming before any `fbsvcmgr` call
and no `flock` or `-action_nbak` left.

For physical and incremental mode, `TestScheduledBackupScriptPhysical` checks the nbackup commands
and the lock, `TestIncrementalBackupScript` runs the incremental snippet under `sh` with stub
`fbsvcmgr` and `isql` on `PATH`, `TestIncrementalBackupScriptCleansHistory` checks that every level 0
backup, and only those, prunes the history on Firebird 4.0 and later, and none does on 3.0 or before
the version is known, and `TestPruneExpiredPoolsScript` covers pool expiry.

`instance_controller_test.go`'s envtest `Context("When spec.backup.retention has a frequency enabled",
...)` covers what needs an API server but no real pod: the `CronJob` `mutateScheduledBackupCronJob`
builds, called directly to bypass the `mkdir` exec (its prune command, its only volume being the
backup PVC, and its node pod affinity), and that a missing pod fails the reconcile cleanly instead of
leaving an orphaned CronJob. For that, its `InstanceReconciler` gets a real `ClientSet` and
`RestConfig` for the envtest API server (`kubernetes.NewForConfig(cfg)`), so the exec attempt gets a
proper 404 instead of a nil-pointer panic. `Context("When validating spec.backup.mode", ...)` covers
both CEL rules of incremental mode.

The full round trip runs on Kind (see [e2e and envtest coverage](testing.md)). Since even the
hourly schedule is far too slow for an e2e run, no spec waits for a real tick; they trigger runs with
`kubectl create job --from=cronjob/<name>`, the way an operator forces an out-of-band backup.
`instanceScheduledBackupSpecs` (`test/e2e/instance_scheduled_backup_test.go`) enables hourly
retention with `compress: true` and checks the CronJob and its directory are created once the
`Instance` is ready. It then triggers a run, waits for the Job to succeed and checks exactly one
`.fbk.gz` file was written, for the database and never the security database. It plants a backup
with a year-2000 timestamp and triggers a second run, which must succeed alongside the first and
prune the planted file while both recent backups stay. Finally, unsetting `spec.backup.retention.hour`
must remove the CronJob. `instanceScheduledBackupConcurrencySpecs`
(`test/e2e/instance_scheduled_backup_concurrency_test.go`, run right after it) covers runs started at
the same moment: side by side, without locking the database, with same-second timestamps claimed,
and the backups' content afterwards. `instanceScheduledBackupIncrementalSpecs`, run for `4.0.3` and
`5.0.4`, covers incremental mode.
