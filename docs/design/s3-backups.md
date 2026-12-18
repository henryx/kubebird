# S3 backup destination

## 10. S3 backup destination (`spec.backup.destinations[].s3`)

An `Instance` can back up into an S3-compatible bucket (AWS S3, MinIO, Silo, Ceph, R2, ...) through
an `s3` entry in `spec.backup.destinations`, alone or next to a `local` one. This section describes
how the backups reach the bucket in both cases, how they're pruned and restored, and how all of it is
tested. The code lives in `internal/controller/instance_backup_s3.go`, and, for the case without a
`local` entry, `internal/controller/instance_backup_s3_stream.go`. Everything here is gated on
`s3Destination(instance) != nil`, which holds when `spec.backup.enabled` is true and
`spec.backup.destinations` has an `s3` entry.

### Choices behind the design

Backups are uploaded with the AWS CLI v2, as plain objects. The image is
`spec.backup.destinations[].s3.image`, or `defaultAWSCLIImage` (`amazon/aws-cli:2.42.6`) when unset
(`awsCLIImage`). This was the last of three attempts, each a user decision: the first implementation
used restic, which was dropped for `mc`, which was in turn dropped for the AWS CLI once it was
confirmed that the AWS CLI needs no CA bundle copied into the Firebird image (see "Getting the AWS CLI
next to gbak" below). Kubebird doesn't encrypt the objects: a bucket that needs encryption at rest
should use its own default encryption, also a user decision.

There are two ways backups reach the bucket, depending on whether there's also a `local` entry. With
one, the local backup PVC stays the staging area for every backup, because the Firebird server and
`gbak` can only write to a filesystem and the `firebirdsql/firebird` image ships no S3 client: each
backup is written there as before, and an AWS CLI container then syncs it into the bucket. Without
one (`s3Streaming`), there's no backup PVC at all, and `gbak` streams each backup straight into the
bucket. The user chose this split, streaming for S3-only Instances and the staging flow unchanged next
to a `local` entry, over adding a staging PVC to S3-only Instances or streaming in every case.

### Object layout and version metadata

The bucket mirrors the backup volume. Every object's key, relative to the destination's prefix
(`s3Prefix`: `prefix` when set, otherwise `<namespace>/<name>` of the Instance), is the path its file
has, or would have, relative to the backup volume. Scheduled backups are
`<frequency>/<db>-<TS>.fbk`, `.fbk.gz` when compressed, and, for incremental physical backups, every
file of a pool under `<frequency>/pool-<TS>/`. Delete-time and major upgrade backups are
`base/<db>.fbk` and `base/securityN.fbk`. Two helpers build these names: `s3URI` returns
`s3://<bucket>/<prefix>/<dir>` for the `aws s3` commands, and `s3KeyPrefix` returns
`<prefix>/<dir>/` for the `aws s3api` ones. Because the layout is the same, the scripts that prune and
restore objects reuse the naming rules of the local flows in [scheduled-backups.md](scheduled-backups.md)
and [reconcile-flow.md](reconcile-flow.md).

Every backup object records the Firebird version its backup was taken with, through
`--metadata Firebird-Version=<v>` (`firebirdVersionMetadata`). S3 lowercases the key, so it reads
back as `x-amz-meta-firebird-version`, and `s3 mv` keeps it; both were confirmed. The version comes
from `backupFirebirdVersion`: for a backup of `spec.version`, it's `status.firebirdVersion` once the
running server has reported it, since `spec.version` is only an image tag (it could be `latest`);
otherwise it's the version given, which is `spec.version` before detection, or a major upgrade's
`fromVersion` while the upgrade backs up the old databases.

### Validation

The CRD keeps the configuration within what the code supports. The `destinations` list holds at most
one `s3` entry (a CEL rule), and has `MaxItems=8` so that rule stays within the CEL cost budget. A
CEL rule on `BackupSpec` refuses `mode.type: physical` with an `s3` entry unless there's also a
`local` one, because physical backups can't be streamed (see "Why physical backups need a local
destination" below). `bucket` must be a valid S3 bucket name (3 to 63 characters, lowercase letters,
digits, dots and hyphens, starting and ending with a letter or digit), and `endpoint`, `prefix` and
`region` have patterns of their own.

### Running the AWS CLI

Every container that runs the AWS CLI gets the same environment from `awsEnv`. `AWS_CONFIG_FILE`
points at `/tmp/.kubebird-aws-config` (`awsConfigFile`), a writable path in every image involved.
`AWS_DEFAULT_REGION` is `region`, or `us-east-1` (`awsDefaultRegion`) when it's empty: AWS S3
redirects a request to the bucket's own region, and S3-compatible stores mostly ignore the region
anyway. Until 2026-12-18 the field's description (and so the CRD and the README sample) said the
region was "detected automatically when empty", which it never was. `AWS_PAGER` is empty, so no command waits on a pager. `AWS_ENDPOINT_URL` is set unless the
destination is AWS S3 itself, from `s3EndpointURL`, which adds `https://` to a bare `host[:port]`.

With `credentials.secretRef`, the access key ID and secret access key come from that Secret as
`secretKeyRef` environment variables named `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. They are
never `Optional`, so a missing Secret keeps the container from starting rather than letting it run
without credentials. Without a `secretRef`, the AWS CLI falls back on its default credential chain:
IAM roles for service accounts (IRSA), EKS Pod Identity, EC2 instance profiles, and so on. Kubebird
never generates this Secret, since only the user can provide the credentials:
`reconcileS3Secrets`, which runs in `reconcileInstance` right after the user Secrets, only checks it
exists and fails the reconcile otherwise. `s3SecretNames`, which returns just that Secret, is added
to `userSecretNames` in the Secret watch's index, so creating or changing it reconciles the
Instance.

Every script starts with `s3SetupScript`. It writes the configuration file: `addressing_style = path`
when `forcePathStyle` is set, otherwise the AWS CLI's own choice, which is virtual-hosted for AWS S3
and path style for a custom endpoint (confirmed against Silo); and `multipart_chunksize = 128MB` and
`max_concurrent_requests = 2` (`s3MultipartChunkSize`, `s3MaxConcurrentRequests`). Those two bound
uploads from stdin, whose size isn't known in advance: the AWS CLI buffers each part in memory, so
they cap the memory a stream takes, and since an object can have at most 10000 parts, they also cap a
streamed backup at 1.25 TiB. The script then creates the bucket with `s3 mb` only when
`s3api head-bucket` can't see it, so credentials that aren't allowed to create buckets work with an
existing one. `awsCommand` adds `--no-verify-ssl` to every AWS CLI call when `insecureSkipTLSVerify`
is set, since the AWS CLI has no configuration setting for it.

### Listing and pruning objects

Objects are listed by `s3ListScript`, which runs
`s3api list-objects-v2 --bucket <B> --prefix <P> --query 'Contents[].Key' --output text`, adding
`--delimiter /` when only the keys right under the prefix are wanted. The AWS CLI paginates the
listing itself, and prints the full keys separated by tabs, or `None` when there's none (confirmed).
A missing bucket fails the command.

Pruning follows the same approach as pruning the backup volume, by the timestamp in each name (a user
decision). `s3PruneScript` computes `CUTOFF` from `date -d "<n> <unit> ago"`, captures the listing
first, so that a failed AWS CLI call fails the script under `set -e` instead of pruning nothing, and
then, with globbing off (`set -f`), strips each key of its key prefix and parses it with shell
parameter expansion alone, so it runs in any image. A key's timestamp is taken from
`<db>-<TS>.fbk` or `.nbk`, compressed or not, with or without a `.partial` suffix; from `pool-<TS>/`
for every object of a pool; or from `.claim-<TS>`. Anything else, including a nested key that isn't
in a pool, is never deleted. An object is removed with `s3 rm` when `expr "$OTS" \< "$CUTOFF"`. The
variable is `OTS`, not `TS`, because the streaming scripts' `EXIT` trap still needs the run's own
`$TS` after pruning: reusing it once deleted the wrong claim, which was caught by running the
rendered script and is covered by `TestStreamingScheduledBackupScript`, whose expired object sorts
last.

### With a local destination: staged uploads

With a `local` entry too, the scheduled backup Jobs keep their backup container unchanged, but
`mutateScheduledBackupCronJob` moves it to `initContainers` and adds an `upload` container
(`awsCLIContainer`, running `s3UploadScript`), so the upload only starts once the backup succeeded,
and a failed backup fails the Job without uploading anything. The upload container syncs the
frequency's directory with `s3 sync --only-show-errors --exclude '.claim-*'`, then prunes with
`s3PruneScript`. A run of the same frequency may still be in flight next to it, e.g. a Job created by
hand next to a scheduled one, and its half-written files mustn't be uploaded. Its timestamp claim
(see [scheduled-backups.md](scheduled-backups.md)) is still in the directory, while the Job's own
claim has already been removed by its backup container's `EXIT` trap, so for every `.claim-$T` left
the script adds `--exclude "*-$T.*" --exclude "pool-$T/*"`; the next run picks those files up. The
AWS CLI's `*` matches `/` too (confirmed), so the pool pattern covers the pool's files. `s3 sync`
uploads what's new or changed and never deletes anything, since there's no `--delete`: a backup PVC
that was wiped or lost doesn't take the bucket's copies with it.

The delete-time and major upgrade backup Pod is split the same way by `createDatabaseBackupPod`:
`gbak` runs as an initContainer, then an `upload` container runs `s3BaseUploadScript`, which syncs
`base/` into `<prefix>/base`, replacing the objects whose backup changed and never deleting any, so
the security database backups of older Firebird versions stay in the bucket too. The user decided
this upload isn't best effort: a failed upload fails the Pod, which `backupDatabasesOffline` deletes
and recreates (see [reconcile-flow.md](reconcile-flow.md), "Backup-and-release on deletion"), so the
deletion, or a major upgrade's `BackingUp` stage (see [version-upgrades.md](version-upgrades.md)),
waits until the upload succeeds, even though the backup is already safe on the backup PVC. Each
retry runs `gbak` again too, since the same Pod does both. There are two ways past a bucket that
stays unreachable: `backupOnDelete: false`, for deletion only, or removing the `s3` entry. Since `gbak`
now runs as an initContainer, `podFailureReason` looks at `InitContainerStatuses` as well as
`ContainerStatuses` when reporting why the Pod failed.

### Restoring from the bucket when the pod starts

The bucket is only useful if a new or rebuilt Instance can restore from it. `mutateStatefulSet`
therefore prepends (`addS3RestoreToPodTemplate`) a `backup-restore` initContainer to the Firebird pod, ahead of
`security-database-init`, running `s3BootstrapScript` in the AWS CLI image with the backup volume
mounted writable. It restores `<prefix>/base` into the backup volume's `base/` directory, so that
`security-database-init` and `restoreDatabaseIfBackedUp` find the backups as if they had been there
all along. With a `local` entry, it only does so when `base/` is empty or missing (a new Instance, or
a backup PVC that was lost), and never touches one that holds something, since that is always at least
as recent as the bucket's copy. Without a `local` entry, it decides by the restored marker on the
primary volume instead (see "Restoring through an emptyDir" below).

The script captures the `base/` listing first, so that a failed AWS CLI call fails the init container
instead of being mistaken for an empty bucket and starting fresh databases where a restore was due.
When the listing is empty or `None`, it prints `S3 holds no backup to restore` and lets the pod start.
Otherwise it downloads with `s3 sync --exclude '*.partial'` into `<backup mount>/.base-restore`
(`s3RestoreDirName`, created first), and only then runs `rm -rf base && mv .base-restore base`. A
failed download, retried along with the init container, therefore never leaves a partial `base/`
behind, which a `local` destination would then never restore again. The script doesn't filter
objects by host or Instance, so `prefix` can point at another Instance's backups, e.g. to restore
them into a new Instance in another cluster. Enabling S3 changes the pod template, so the pod
restarts once.

### Without a local destination: streaming

#### Getting the AWS CLI next to gbak

Without a `local` entry, `gbak` writes each backup to its standard output (the file name `stdout`,
`streamingGbakStdout`), piped into `aws s3 cp - <uri>` by the `s3_stream` shell function in
`streamingFunctionsScript`. A pipe can't cross containers, and `gbak` lives in the Firebird image
while the AWS CLI lives in its own, so they have to run in the same container. `addStreamingAWS`
adds an `aws-install` initContainer, running the AWS CLI image, whose `awsInstallScript` copies with
`cp -a` the whole directory the `aws` command resolves to, i.e.
`/usr/local/aws-cli/v2/<version>/dist`: a self-contained PyInstaller distribution of about 280 MB,
binary, libraries and CA bundle alike. It lands in an `emptyDir` mounted at `streamingAWSDir`
(`/kubebird/aws`), and the container running the Firebird image gets `awsEnv` and runs the copy,
`streamingAWSBin`.

This was confirmed against the 3.0.14, 4.0.3 and 5.0.4 images, which are Debian based and have no CA
certificates at all: the copied AWS CLI runs, and verifies AWS S3's certificate (`aws s3 ls` of a
public bucket over HTTPS) with its own `awscli/botocore/cacert.pem`. Unlike `mc` or restic, which are
Go binaries, it needs no CA bundle copied in and no `SSL_CERT_FILE`, which is what made the AWS CLI
the final choice. The copy only goes into the scheduled backup Jobs and the delete-time and upgrade
backup Pod: the StatefulSet's `backup-restore` init container runs in the AWS CLI image itself.

It was also confirmed against the same three images that `gbak` streams valid backups in both forms
Kubebird uses: `gbak -backup -se <host>/<port>:service_mgr <db> stdout` through the live server, and
a local `gbak -backup <file> stdout` with the server stopped, the security database included. A wrong
password, a missing database, or the server killed mid-stream all make `gbak` exit 1. `-verify` must
never be combined with `stdout`, since its verbose output would go into the backup.

#### Partial objects

`aws s3 cp -` uploads whatever it received and exits 0 even when the program feeding it failed
(confirmed against the AWS CLI 2.42.6, as `mc pipe` did before it), and `dash` has no `pipefail`, so
a truncated backup would otherwise look like a good one. `s3_stream <uri> <command...>` therefore
runs
`{ cmd || touch $FAILED; } | [ { gzip -c || touch $FAILED; } | ] aws s3 cp --metadata ... - "<uri>.partial" || touch $FAILED`,
with `$FAILED` being `streamingFailedFile` and the `gzip` stage only present when compressing. Every
stage that fails leaves that file behind. If any did, the function deletes the partial object (best
effort) and fails, which fails the script under `set -e`; otherwise it renames the object to its final
name with `s3 mv`, a server-side copy that keeps its metadata. A `.partial` object
(`s3PartialSuffix`) is never restored, and expires like a backup if one is left behind.

#### Scheduled backups and timestamp claims

The scheduled Jobs of an S3-only Instance run `streamingScheduledBackupScript` in place of both the
backup and upload scripts. Two runs of the same frequency must not share a timestamp, and there's no
shared filesystem to claim one on, so `s3ClaimTimestampScript` claims it in the bucket. It puts the
empty object `<prefix>/<freq>/.claim-$TS` with `s3api put-object --if-none-match '*'`, which the
server only accepts when no such object exists yet. This was confirmed atomic on Silo: of two runs,
the second gets `PreconditionFailed`, which the script matches as `*PreconditionFailed*` and retries a
second later; any other error fails the Job. A server that ignored the header would let two runs
share a timestamp, and the later run's backups would replace the earlier one's. After a successful
claim, the script also lists the objects right under the frequency's directory (`--delimiter /`), and
if one already carries `-$TS.`, from a run that finished within the same second and has dropped its
claim since, or one still uploading, it drops its claim and retries a second later too. An `EXIT`
trap removes the claim when the script ends, and a claim left behind by a killed run is pruned with
the expired backups.

The script then streams the live server's backup of every database in `status.databases` into
`<freq>/<db>-$TS.fbk`, or `.fbk.gz` when `spec.backup.compress` is true, compressed on the fly, and
finally prunes the frequency's objects with `s3PruneScript`. Under `set -e`, a failed backup fails the
Job before anything is pruned. The Job mounts no backup PVC and has no pod affinity to the Firebird
pod's node, and no `mkdir` is exec'd into the Firebird pod for it; its only volume is the `emptyDir`
holding the AWS CLI copy. Confirmed against Silo with the 5.0.4 server: three runs started at once
got three distinct timestamps and left nothing behind, a wrong password left no object, and a
`.fbk.gz` object restored with `aws s3 cp <uri> - | gunzip | gbak -create stdin`.

#### Delete-time and upgrade backups

The delete-time and major upgrade backup Pod of an S3-only Instance runs `streamingBaseBackupScript`:
the same local `gbak` backups as `databaseBackupScript`, of every database in `status.databases` and
then the security database, with the server stopped, each streamed into `base/<db>.fbk` and
`base/securityN.fbk` and replacing the previous object. It mounts only the primary PVC, plus the
shadow PVC when there is one. As with a `local` entry, the user decided this isn't best effort, all
the more so here: the primary PVC is released right after, so these objects are the only copy left.
A failure fails the Pod, `backupDatabasesOffline` retries it, and deletion or `BackingUp` waits;
`backupOnDelete: false` is the way past it on deletion. The security database's backup is skipped,
with a message, when its file doesn't exist (an Instance deleted before its Firebird pod ever
started, see `ifSecurityDatabaseExists` in [reconcile-flow.md](reconcile-flow.md)).

#### Restoring through an emptyDir

Restoring could have streamed the backups into the Firebird container, but the user chose an
`emptyDir` instead, which keeps the S3 credentials out of the Firebird container. The StatefulSet's
`backup` volume is an `emptyDir` (`backupVolume`), so `security-database-init`,
`restoreDatabaseIfBackedUp` and `orphanedBackups` work unchanged, reading the restored `base/` as they
would a backup PVC. The `backup-restore` init container also mounts the primary PVC read-only, and
runs whenever `s3RestoredMarker` (`/var/lib/firebird/data/.kubebird-s3-restored`) is missing from it,
which is the case on every fresh primary PVC: a new or recreated Instance, or a major upgrade.

The marker is left by `finishS3Restore`, which execs `rm -rf base && touch <marker>` into the
Firebird pod and annotates the pod `kubebird.github.io/s3-restored` (`s3RestoredAnnotationKey`). The
restored backups no longer serve a purpose and would only hold the node's disk, and a later restart of
the pod no longer needs the bucket. Until then, a restarted pod restores again, so a database whose
restore failed is still restored rather than created empty. `reconcileDatabases` calls
`finishS3Restore` (through `finishS3RestoreOf`) once it has handled every pending database.

`reconcileS3Restore` runs at the start of `reconcileDatabases`, and first waits for the Firebird pod
to be ready and not terminating. With nothing pending, it calls `finishS3Restore` once per pod, using
the annotation as the "done" marker so that a steady-state reconcile doesn't exec (an Instance without
databases is marked this way). With a pending database, it checks the marker with `test -f`. If it's
missing, the pod's start restored `base/` and `reconcileDatabases` can restore from it. If it's
there, the database was added after the first restore and `base/` is gone, so it removes the marker
and deletes the pod, returning a `waitingError`: `backup-restore` fetches `base/` again on the next
start, and the database is restored as on a fresh start, while `security-database-init` leaves the
existing security database alone. The user chose this restart over a restore Job mounting the primary
PVC; its cost is a restart for every database added later, even one the bucket has no backup of.

#### Why physical backups need a local destination

`nbackup`, which `mode.type: physical` uses, can't stream a backup the way Kubebird would need, which
is why the CRD requires a `local` entry for it. Confirmed against 3.0.14, 4.0.3 and 5.0.4:
`fbsvcmgr -action_nbak -nbk_file stdout` exits 0 and records a level 0 in `RDB$BACKUP_HISTORY`, but
the data goes to the server process's own standard output and is lost; a remote
`nbackup -B 0 host:<db> stdout` fails with "nbackup needs local access to database file"; only a local
`nbackup` run inside the Firebird container writes the backup to its standard output, which wasn't
restore-tested.

### Where "has a backup destination" changed

Before the `s3` destination, every backup-related step was gated on a backup PVC
(`backupVolumeSpec != nil`). An S3-only Instance has none but still backs up, so those steps now use
`hasBackupDestination` (a `local` or `s3` entry): deletion's backup, `startMajorUpgrade`'s refusal
without a destination, `reconcileScheduledBackups`, database restores, orphaned backup warnings, the
security database init (its script and its backup volume mount), and the StatefulSet's backup volume
and mount.

### Run against a real store

Besides the tests below, every script was rendered and run for real against Silo, with the AWS CLI
2.42.6 and Firebird 5.0.4 images: the staged upload, pruning planted expired objects, partial objects,
claims and pools; the base upload; both bootstraps; and both streaming scripts, with three concurrent
runs and a wrong password, and their restores. What couldn't be tested here is the AWS CLI's ambient
credential chain and real regions, since Silo ignores them; the user decided Silo is enough for S3
testing.

### Research and decisions (2026-11-27 to 2026-11-29)

This section is the dated record of how the S3 destination got its current shape, kept from the
working notes it was developed in. The rest of this document describes what the code does today.

The destination was first built on restic (7491ec5, 2026-11-27), which kept backups in an encrypted
restic repository with a generated `<name>-restic` Secret, and the e2e suite started deploying Silo
into the Kind cluster instead of using testcontainers (31b4cff). On 2026-11-28 the maintainer decided
that Silo is enough to test the destination: real AWS S3 isn't used. That leaves the AWS CLI's ambient
credential chain (IRSA, EKS Pod Identity, instance profiles) and real regions (the `region` field,
bucket creation in it, and the redirect to a bucket's region when it's empty) untested, which was
accepted rather than tracked as work. Streaming without a `local` entry came the same day (1983aaf).

Restic was then replaced, first on a branch with MinIO's `mc`, by the maintainer's decision: plain
objects instead of a repository, retention by the timestamp in each object's name the same way as
local backups, and `mc` run from its own image wherever possible. `mc` was in turn replaced by the AWS
CLI once it was confirmed that the CLI needs no CA bundle copied into the Firebird image: its
self-contained distribution, copied into the Firebird container by `aws-install`, runs in the 3.0.14,
4.0.3 and 5.0.4 images and verifies AWS S3's certificate with its own `awscli/botocore/cacert.pem`,
although those images ship no CA certificates. Unlike `mc`, its default credential chain also covers
IRSA, EKS Pod Identity and instance profiles. The cost is about 280 MB copied into an `emptyDir` by
every S3-only backup Job and backup Pod. Only the AWS CLI version reached `main`, in e9c6171
(2026-11-29), which also dropped `spec.backup.destinations[].s3.repository`, the restic Secret and
Kubebird's own encryption.

Several decisions from the restic implementation carried over unchanged. Every stream goes to a
`.partial` object first, because `aws s3 cp -`, like `mc pipe` before it, uploads a truncated stream
with exit status 0 when `gbak` fails. Same-second streaming runs of one frequency claim their
timestamp with a conditional `put-object --if-none-match '*'`, confirmed atomic on Silo; a server
that ignored the condition would let the later run's backups replace the earlier run's. Since
nothing else compresses streamed backups any more, `backup.compress` gzips them on the fly. Every
backup object records its Firebird version in its `firebird-version` metadata, which replaced
restic's `firebird:<version>` tag. Streaming under write load was covered by
`instanceS3StreamingLoadSpecs` (ff1cf83). The delete-time and major-upgrade uploads block, the backup
Pod failing and being retried, rather than being best effort, with a `local` destination too
(929424b); the escape hatches are `backupOnDelete: false` and removing the `s3` entry. A database
added after the first S3-only restore removes the restored marker and restarts the pod, so it's
restored like on a fresh start (ea04de6); the maintainer chose the restart over a restore Job.
Finally, the maintainer decided against a `status.lastUpload` field or condition: a failed Job
already shows a failed upload.

The streaming design rests on these findings, confirmed against the 3.0.14, 4.0.3 and 5.0.4 images
and independent of the uploader. `gbak -b -se <host>/<port>:service_mgr <db> stdout -user SYSDBA
-password ...` streams a valid backup to the client: a 220 to 240 MB database restored with matching
row counts, sums and hash. Errors are reliable: a wrong password or a missing database makes `gbak`
exit 1 with empty stdout, and the server killed mid-stream makes it exit 1 with "Error reading data
from the connection". With the server stopped, as at deletion, an embedded `gbak -b <file> stdout`
streams fine, the security database included. Restoring needs no staging either: `aws s3 cp <uri> - |
gbak -c stdin <file>` works, and so would `gbak -c -se <host>/<port>:service_mgr stdin <server path>`,
writing straight onto the server's primary PVC. That second option wasn't used: the maintainer chose
to have `backup-restore` restore into an `emptyDir`, keeping S3 credentials out of the Firebird
container. Physical backups can't stream at all (61578b5, see "Why physical backups need a local
destination" above); of the three ways tried, only a local `nbackup` inside the Firebird container
writes to stdout, and that path was never restore-tested.

### Tests

`instance_backup_s3_script_test.go` runs every rendered script under `sh` with a stub `aws` on
`PATH`. The stub, `awsStub`, keeps objects as files under `$STUB_S3`, makes
`put-object --if-none-match` atomic through `noclobber`, prints `list-objects-v2` keys tab-separated
or `None`, honours `sync --exclude` with `*` matching `/`, and fails one operation when
`STUB_FAIL_<OPERATION>` is set (HEAD, PUT, LIST, MB, CP, MV, RM or SYNC). A stub `gbak` (`gbakStub`)
prints part of a backup and fails when `STUB_GBAK_FAIL` is set. The volumes and `/tmp` are moved into
temporary directories (`s3ScriptRun`), and each test asserts the resulting objects.
`TestS3UploadScript` covers the staged upload: the sync, an in-flight run excluded, pruning of expired
objects, pools, partial objects and claims, foreign names kept, and no pruning after a failed sync or
listing. `TestS3BaseUploadScript` checks that the base upload replaces objects and keeps others, and
fails on a failed sync or bucket creation. `TestS3BootstrapScript` covers both modes: restoring
without `.partial` objects, nothing to restore, no partial `base/` after a failed download, failing on
a failed listing, and skipping a non-empty `base/` or a primary volume with the marker.
`TestS3ClaimTimestampScript` checks that taken or claimed timestamps are skipped, the claim is
dropped, other errors fail, and three concurrent runs get distinct timestamps.
`TestStreamingScheduledBackupScript` and `TestStreamingBaseBackupScript` cover the content, gzip, the
version metadata, no object and no pruning after a failed `gbak`, a failed rename or upload, a major
upgrade's backup with the old version, and a missing security database.

`instance_backup_s3_stream_test.go` (plain unit tests) covers `s3Streaming` and
`hasBackupDestination`; `reconcileS3Restore`'s paths that don't exec
(`TestReconcileS3RestoreWithoutExec`), and a steady-state `reconcileDatabases` that doesn't exec
(`TestReconcileDatabasesS3StreamingSteadyState`); `awsInstallScript` following the symlink and copying
the distribution with its CA bundle; and the builders for the StatefulSet (the `emptyDir`, the
primary PVC mounted read-only into `backup-restore`), the CronJob (no affinity, no PVC) and the backup
Pod (`checkStreamingPod`: `aws-install`, and the copied AWS CLI used). `instance_backup_s3_test.go`
(plain, with a fake client) covers `s3Destination`, `s3EndpointURL`, `s3URI` and `s3KeyPrefix`,
`s3SetupScript` and `awsCommand`, `backupFirebirdVersion`, `awsEnv`, the container splits of the
StatefulSet, CronJob and backup Pod with a `local` entry, `podFailureReason` on an initContainer, and
`reconcileS3Secrets`. The envtest `Context("When validating an s3 backup destination", ...)` covers
the CEL rules (an `s3` entry alone or next to a `local` one accepted, two `s3` entries refused,
physical mode without a `local` entry refused) and the bucket name pattern.

End to end, on Kind against Silo, `instanceS3BackupSpecs` covers the staged flow,
`instanceS3StreamingBackupSpecs` the streaming one, and `instanceS3StreamingLoadSpecs` streaming under
write load; [testing.md](testing.md) describes what each checks.
