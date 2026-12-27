# Read-only replicas: research and design log

This is the working log of how Kubebird's replication was researched, designed and built, between
2026-11-30 and 2026-12-19. It records the Firebird behaviour the design relies on, each point
confirmed against the 4.0.3 and 5.0.4 images before it was used (the "Phase 0" experiments run
before each part was built), the designs that were considered and dropped, and the maintainer's
decisions, with their dates and the commits that implemented them. It is a historical record, kept
in the order things happened: a later entry can supersede an earlier one, and when it does the text
says so and links to it, rather than the earlier entry being rewritten. What the code does today is
described in [replication.md](replication.md).

Code comments cite this log by its numbered sections ("section 4", "section 5") and by its "Phase 0"
and "Async mode" subsections, so those numbers and names stay fixed. The items still open are stated
as open where they arise, and gathered in [Still open](#still-open) at the end.

The experiments were run with throwaway scripts in the session's scratchpad (`seed.sh`,
`relay/main.go`, `async/lib.sh`, `async/phase0.sh`, `async/phase0b.sh`, `async/phase0c.sh`,
`async/archive.sh`, `patch/run.sh`, `shadow/phase0.sh`), named below where they were used. They were
never committed and weren't kept; the findings below are what remains of them.

## Timeline

| Date | What happened |
| --- | --- |
| 2026-11-30 | Goal and first decisions; sync replication checked against both images; the API agreed and added (9e0b08c), with `spec.affinity` (2c2c1a9, d6c85e0) |
| 2026-12-01 | Decisions on unreachable replicas and a separate replica StatefulSet; the primary side (5ae48f3) and the replica pods (ae1afd2) |
| 2026-12-05 | Seeding redesigned around init containers, Phase 0, and built in seven commits; missed changes detected (a7f1638, 0fda15e); major upgrades with replicas (56a525e) |
| 2026-12-12 | The `Seeding` phase (6094b25, 26e109a); everything so far pushed; async mode started with its own Phase 0 |
| 2026-12-13 | Async mode designed, signed off and built (57cd0f1, b6d9362, 999a176, 4ab797b, 3bda082, ea1361b) |
| 2026-12-14 | Same-major version changes with async replicas (6a1c90b) |
| 2026-12-15 | Same-major version changes with sync replicas (c5f572b); replicas fenced before a major change (c1f0487) |
| 2026-12-16 | Replica pods labelled with their version (8ed84d3); one primary restart per reseed (dd6d702); stale files removed on a full reseed (d5ac35b) |
| 2026-12-19 | A 5.0.4 server confirmed to serve a 4.0.3 replica copy; the data of replicas not ready at a major change discarded; async segments staged outside the replica's source directory; scheduled backups from a replica, after their own Phase 0; role labels, in the pod templates; promotion designed, triggered by the primary failing, and its Phase 0; shadows on every member, after their own Phase 0; fencing decided; five more open questions answered |
| 2026-12-20 | Fencing's details decided (CoreDNS failures, the sidecar's identity and authentication, the old primary's return); its Phase 0 on Kind, which found a hanging replication volume stopping an async primary |
| 2026-12-21 | That defect fixed: every access of the archive script to the replication volume bounded by `timeout`, e2e-tested on Kind against 4.0.3 and 5.0.4; failover's step 1 started: explicit member PVCs, member names for new instances, a legacy instance moved by seeding then promoting; member names built |
| 2026-12-22 | One StatefulSet per replica member built; each member's own shadow built, after finding that a seed over a stale shadow file keeps it; a legacy instance moved onto member names, promoting offline after finding that an online `gfix -replica none` needs no other attachment, and never works on the security database |
| 2026-12-27 | A silent sync replica found to hold the primary's commits for minutes; sync replication proxied through the fencing sidecar |

## Starting point (2026-11-30)

The goal was to add read-only replicas of an `Instance` using Firebird's built-in replication, which
exists from Firebird 4.0. Scaling the existing StatefulSet can't do it: Firebird has no
shared-storage clustering, so each replica needs its own copy of every database, kept up to date by
the primary.

The maintainer's first decisions set the frame. Replicas live in the same `Instance`, through a
`spec.replicas` field, rather than in a separate `Instance` pointing at its primary with
`spec.replicaOf`. Replication stays local to the cluster: there is no S3 transport. This replaced an
earlier plan for a `transport: s3` option built on `mc`; instead, journal segments and seeds move
over the network (sync mode), through a shared ReadWriteMany volume (async mode) or through the
operator's exec relay (seeding without RWX), never through a bucket. In sync mode, an unreachable
replica is to be removed from the primary's `replication.conf` and recreated (reseeded) once it can
be. And the security database is to be replicated too, if Firebird allows publishing it.

The Firebird 4.0 documentation gave the background, each point to be confirmed against the 4.0.3 and
5.0.4 images before relying on it, as the rest of the repository does. Replication is configured per
database in `replication.conf`, which lives in the Firebird root like `databases.conf`. On the
primary it takes `journal_directory`, `journal_archive_directory`, `journal_archive_timeout` and
optionally `journal_archive_command` for async replication, or `sync_replica =
user:password@host:db` for sync replication; on a replica, `journal_source_directory` (async). What
`disable_on_error` does to the primary when a replica fails needed checking. On the primary, each
database must be published with `ALTER DATABASE ENABLE PUBLICATION; ALTER DATABASE INCLUDE ALL TO
PUBLICATION;`. A replica must start from a physical copy of the primary, an `nbackup` level 0, which
keeps the database GUID where a `gbak` restore does not, restored and then switched with `gfix
-replica read_only`; whether `nbackup -r -seq` is needed to keep the replication sequence was open.
DDL was documented as replicated along with data, to be confirmed. Firebird 3.0 has no replication,
so it should be refused in `status.error` when the major version is below 4, like the downgrade
refusal in `reconcileMajorUpgrade`.

Two things were already confirmed at this point. First, `nbackup` to stdout: only a local `nbackup -B
0 <db> stdout`, run inside the primary's Firebird container (for instance over exec), streams. `fbsvcmgr
-action_nbak -nbk_file stdout` exits 0 and records a level 0 in `RDB$BACKUP_HISTORY` but silently
loses the data, and a remote `nbackup` is refused ("nbackup needs local access to database file"),
as found for the S3 destination (see [s3-backups.md](s3-backups.md)). The exec relay for seeding
without RWX was going to rely on this.

Second, sync replication itself, checked against 4.0.3 and 5.0.4 with two containers on 2026-11-30.
A `/opt/firebird/replication.conf` with one `database = <path> { sync_replica =
SYSDBA:<pw>@<host>:<path> }` block per database works. Firebird reads it when the database is
attached, so with no attachment left a change applies without a restart, while any attachment
holding the database keeps the old settings. `ALTER DATABASE ENABLE PUBLICATION; ALTER DATABASE
INCLUDE ALL TO PUBLICATION`, run over the server (`isql localhost:<path>`), publishes a database.
Rows and DDL (`CREATE TABLE`) replicate, and writes on a replica switched with `gfix -replica
read_only` fail with "attempted update during read-only transaction". Seeding with `nbackup -B 0 <db>
stdout` from the running primary, then `nbackup -R` and `gfix -replica read_only` on the replica,
works (superseded on 2026-12-05 by a raw copy with the primary stopped, see
[Phase 0](#phase-0-confirmed-against-403-and-504-2026-12-05)).

The most consequential finding was what happens with an unreachable replica under Firebird's
defaults (`disable_on_error = true`, `report_errors = false`). The commit succeeds, after about 5s
on a DNS failure; the error goes to the primary's `/opt/firebird/replication.log`; and replication
of that database is disabled until the database is next attached afresh. Changes made meanwhile
never reach the replica: once replication resumes, the replica silently lacks them (an `UPDATE` of a
missing row logs nothing). So any sync error means that replica must be reseeded. It also follows,
though it wasn't tested on its own, that a replica seeded while the primary stays attached isn't
replicated to until the primary is attached again (for instance restarted), losing whatever changed
in between unless writes are paused.

The security database behaves differently. Publishing it over the server fails ("no permission for
remote access to database security.db", by alias or by path, since its alias has `RemoteAccess =
false`), while embedded `isql` with no server running publishes it, so `security-database-init`
would have to do it. Its sync replication works (a user created on the primary logs in on the
replica), but needs `RemoteAccess = true` on the replica's `security.db` alias, since `sync_replica`
connects remotely. Finally, the image's entrypoint exits 1 on a read-only replica security database
when `FIREBIRD_ROOT_PASSWORD` is set ("attempted update during read-only transaction" while changing
SYSDBA's password), so replica pods must not set it: SYSDBA's password reaches them through the
replicated security database.

Two questions remained. The first was what sync replication does to the primary when a replica is
unreachable (block commits, fail them, or disable that replica and carry on, per
`disable_on_error`) and how Kubebird can detect it (`replication.log`, a monitoring table, a failed
commit), so it can apply the remove-and-recreate decision. The maintainer's first answer was a
liveness and a readiness probe telling whether the primary or a replica is unreachable. That was
superseded on 2026-12-05: detection reads the primary's `replication.log` (section 5, a7f1638),
since the probes only route clients to `<name>-ro` and can't tell that a replica missed changes. The
second question, whether the security database can be published, was settled by the finding above,
and the maintainer decided to publish it (otherwise replicas would have had to get their users
another way, section 3).

## Transport: local only

Firebird moves replication data as files: async journal segments are written into an archive
directory on the primary and read from a local `journal_source_directory` on each replica, and a
replica's seed was at this point planned as an `nbackup` level 0. The primary and the replicas
normally run on different nodes, and a ReadWriteOnce volume can only be mounted on one node at a
time, which would force every replica onto the primary's node, so that one node failure takes out
all of them. Without S3 (the maintainer's decision above), the only way to share files across nodes
is a ReadWriteMany volume. Async mode therefore requires an RWX StorageClass, which many clusters
don't have (Kind's default included) and which, with NFS, adds latency and a single point of
failure. Sync mode needs nothing extra:

| Mode | Journal segments | Seeding | Requires |
|---|---|---|---|
| `sync` (default) | None: the primary pushes each change to replicas over the network (`sync_replica`) | The exec relay | Nothing extra; every commit waits on the replicas |
| `async` | Shared archive directory on the `<name>-replication` RWX PVC | The same PVC | An RWX StorageClass |

In sync mode, the plan was for the operator to relay the seed over exec, `nbackup -B 0 <db> stdout`
on the primary piped into an exec on the replica. That needs no new infrastructure, but every byte
goes through the operator, so a size limit was to be documented. A Kubebird agent sidecar, a small
read-only HTTP server in the primary pod built from the operator image and serving the archive and
seed directories, was kept as a later option: it would remove the RWX requirement from async mode
and the relay's size limit, at the cost of a new component to build, secure and version. Both the
`nbackup` relay and the async seed through the PVC were later replaced by the same raw copy over
exec with the primary held (section 4 and its [Async mode](#async-mode) subsection); the sidecar was
never needed.

## 1. API (agreed and added on 2026-11-30)

The API diverged from the README sample, so its shape needed the maintainer's sign-off before the
sample was updated. The maintainer decided that `replication.storage` defaults to `storage.primary`,
that async mode takes an `archiveTimeoutSeconds`, that `mode` is immutable while `replicas > 0`, and
that there are at most 8 replicas. The agreed sample was:

```yaml
replicas: 1 # read-only replicas, not counting the primary; 0 or omitted disables replication. needs Firebird 4.0+, up to 8 (not reconciled yet)
replication: # optional; only used when replicas > 0
  mode: sync # sync (primary pushes every change to each replica, default) or async (journal shipping over an RWX volume). can't change while replicas > 0
  storage: # each replica's data PVC; defaults to storage.primary
    class: ""
    size: 3Gi
  service: # the "<name>-ro" Service, load-balancing across the replicas
    type: ClusterIP
    port: 3050
  async: # required with mode: async, refused otherwise
    archiveTimeoutSeconds: 60 # seconds before a partial journal segment is archived; defaults to 60
    storage: # the "<name>-replication" PVC; its storage class must support ReadWriteMany
      class: ""
      size: 5Gi
```

`spec.replicas` and `ReplicationSpec` were then added to `api/v1/instance_types.go` (9e0b08c), with
CEL rules: `async` only with `mode: async`, and required (with its `storage`) when `mode: async`;
`replicas > 0` refused on Firebird 3 by CEL when `version` starts with `3.`, and at reconcile time
from `status.firebirdVersion`, since CEL can't know what a tag like `latest` runs. `make manifests
generate` regenerated the CRD. The status gained `status.replicas`, the number of streaming
replicas, and the per-replica list `status.replication.replicas[]` (`name`, `state` among
`Pending`/`Seeding`/`Streaming`/`Failed`, `databases`, `message`, optionally the lag), next to
`status.replication.publishedDatabases`. The maintainer decided `status.replicas` must be an integer,
so the scale subresource
(`+kubebuilder:subresource:scale:specpath=.spec.replicas,statuspath=.status.replicas`) makes
`kubectl scale instance` work, plus a `Replicas` printer column. The sample later gained
`async.maxPendingSegments` (57cd0f1, see [Async mode](#async-mode)).

## 2. Primary side

The primary side was implemented for sync mode on 2026-12-01 (5ae48f3), in
`internal/controller/instance_replication.go`, with the e2e spec `instanceReplicationSpecs`.
`replication.conf` lives in the `<name>-replication` Secret, with a pod template hash, and lists per
database the replicas holding it or being seeded with it (`replicaTargets`). Databases are published
over exec and recorded in `status.replication.publishedDatabases`; the security database is published
by `security-database-init`; and async mode, a detected Firebird 3, and SYSDBA passwords that
`replication.conf` can't hold are refused. At that point async mode wasn't done (it needed its own
checks: `journal_directory`, `journal_archive_directory`, the RWX PVC; it came on 2026-12-13, see
[Async mode](#async-mode), using `journal_archive_command` rather than `journal_archive_directory`),
and neither were the role labels.

After the sync checks, the maintainer made two decisions on 2026-12-01. An unreachable sync replica
keeps Firebird's defaults (`disable_on_error = true`, `report_errors = false`), so commits never fail,
and Kubebird reseeds any replica the primary's `replication.log` reports an error for. And seeding
in sync mode accepts a write outage on the primary for every seed: shut the database, copy it,
restore it on the replica, and bring it back online. That second decision was superseded on
2026-12-05 by the init container approach of section 4, which costs a full primary outage per seed
(see [Why not the agreed gfix shutdown](#why-not-the-agreed-gfix-shutdown)).

The plan for the primary, all of it done in 5ae48f3, was as follows. `replication.conf` is rendered
with one `database = <path> { ... }` block per `status.databases` entry, plus the security database
since it can be published, and mounted via `SubPath` like the aliases ConfigMap. In sync mode each
block holds one `sync_replica = SYSDBA:<password>@<replica pod DNS>/3050:<alias>` per replica, which
puts the password in the file, so the file has to come from a Secret rather than a ConfigMap. For
async mode the plan then was `journal_directory` on the primary PVC and `journal_archive_directory =
/var/lib/firebird/replication/archive/<database>` on the `<name>-replication` RWX PVC, which isn't
owner-referenced and is released on deletion like the primary PVC. The rendered file is hashed into
a pod template annotation, like `sysdba-password-hash`: Firebird reads `replication.conf` when a
database is attached, so a restart is the safe way to apply it. Since in sync mode the file lists the
replicas, scaling them, or removing and re-adding an unreachable one, restarts the primary; whether
that was acceptable, or whether a Service DNS name for the replicas could stand in for the per-pod
entries, was left to check (later, dd6d702 on 2026-12-16 reduced a reseed to one primary restart, see
section 5). Each database is published once (`ENABLE PUBLICATION` plus `INCLUDE ALL TO PUBLICATION`)
through the existing `isql`-over-exec path, and recorded in status so it only runs once.

Role labels were deferred until failover (section 6), and done first of it on 2026-12-19. The
replicas' own `app.kubernetes.io/component: firebird-replica` label already kept them out of the
primary's Service and out of `firebirdPodSelector`. The plan then was to label the primary pod
`kubebird.github.io/role: primary` and the replica pods `kubebird.github.io/role: replica`, and to
select on that label in the `<name>` and `<name>-ro` Services. The label had to stay out of the
StatefulSets' selectors, which are immutable, and was to stay out of the pod templates, where a
change restarts the pod: it would be patched onto the pods directly, like the version label, and
applied again whenever a pod is recreated (until then the Service has no endpoint for it). Failover
then becomes a relabel. `firebirdPodSelector`, which the scheduled-backup pod affinity uses, must
keep matching the primary only.

On 2026-12-19, planning manual promotion, the maintainer decided to put the label in the pod
templates instead (`role: primary` in the primary's, `role: replica` in the replicas'; still out of
the selectors). Patched onto the pods, a primary pod recreated while the operator is down would have
no endpoint in `<name>` until the operator came back, an outage the component selector never had.
In the template it costs one primary restart when upgrading from 0.5.0, and nothing at promotion:
with one StatefulSet per member (section 6), promotion changes the old and the new primary's
templates anyway. `<name>` selects on `labelsForInstance` plus `role: primary`
(`primaryServiceSelector`), `<name>-ro` on `role: replica` (`replicaServiceSelector`); the headless
`<name>-replica` Service, which gives replica pods their DNS names, keeps `replicaPodSelector`.

## 3. Replica side

On 2026-12-01 the maintainer decided to keep the replicas in their own StatefulSet rather than
scaling the primary's. One StatefulSet would need per-pod PVCs (migrating every existing
`<name>-primary`), would have to branch the pod setup on the ordinal, and would restart every replica
on any primary-only change, making the primary's sync replication fail and the replicas need
reseeding.

The replica side was implemented for sync mode the same day (ae1afd2), in
`internal/controller/instance_replica.go`, with the e2e spec `instanceReplicationSpecs`. The
`<name>-replica` StatefulSet has `replicas: spec.replicas`, the same image and version, `Parallel`
pod management, and its own data PVC per pod through a `data` volumeClaimTemplate: claim-by-name, as
the primary uses, can't give each pod a different claim. The template has
`persistentVolumeClaimRetentionPolicy: {whenDeleted: Delete, whenScaled: Delete}`. The pods have no
`FIREBIRD_ROOT_PASSWORD` and no SYSDBA Secret (see the entrypoint finding above), and in sync mode
no `replication.conf`, which a sync replica doesn't need. A `replica-seed` init container installs
the seed. There's a TCP liveness probe, and a readiness probe on
`/var/lib/firebird/data/.kubebird-replica-seeded`, which seeding writes. The replicas have their own
aliases ConfigMap, with `security.db` at `RemoteAccess = true`. Replica pods carry
`app.kubernetes.io/component: firebird-replica`, so `firebirdPodSelector` never matches them, and
the headless `<name>-replica` Service (for their DNS names) and the `<name>-ro` Service select them
by that component label rather than by the deferred role label (section 2). `spec.affinity` is copied
into the replica pod template as for the primary: the maintainer decided on a full `corev1.Affinity`
passthrough, with no anti-affinity generated by Kubebird. `status.replication.replicas` has one
entry per pod.

Users needed nothing replica-side: the security database can be published (confirmed), and seeding
(section 4) replaces it before the replica's server starts. Async mode wasn't done at this point
(`journal_source_directory`, the replication PVC). The plan recorded then for async replicas was
superseded by the design signed off on 2026-12-13 (see [Async mode](#async-mode)): each replica
mounts its own `archive/<pod>/` of the replication volume read-write, since it deletes what it
applied, and the archive script copies through a temporary file renamed into place (staged outside
the replica's source directory since 2026-12-19, see [Temporary copies in the source
directory](#temporary-copies-in-the-source-directory-2026-12-19)).

## 4. Seeding a replica

On 2026-12-05 the maintainer decided to seed sync replicas with the init container approach
described below, replacing the `gfix` shutdown decided in section 2. It was done the same day for
sync mode, in the seven commits listed below, and pushed on 2026-12-12; [replication.md](replication.md)
describes how it works today, and what was left went into section 5. Async seeding is at the end of
this section.

### Why not the agreed gfix shutdown

Section 2 recorded the decision to seed by shutting the database (`gfix -shut`), copying it,
restoring it on the replica and bringing it back online. It had three problems. The security
database can't be shut over the server: it's published and replicated, but the primary refuses
remote attachments to it ("no permission for remote access"), so `gfix -shut` can't reach it, and
`nbackup` can't attach to it over loopback either. The primary restarts anyway: any
`replication.conf` change restarts the primary pod (`replicationConfigAnnotationKey`), and Firebird
only reads the file when a database is attached afresh, so adding a replica always means a restart,
and writes between the copy and that restart would never reach the replica. And `nbackup -B 0`
records a level 0 in `RDB$BACKUP_HISTORY`, so with `spec.backup.mode.incremental` the next scheduled
run would start a new pool: a full backup per seed.

### The design: both pods held in init containers while the operator copies

The design uses the restart the primary needs anyway as the copy window:

```
primary pod (restarting)                operator                        replica pod
─────────────────────────               ────────                        ───────────
security-database-init
replica-seed (init) ── waits ──┐
                               ├─ exec: cat <db> ──► pipe ──► exec: cat > .kubebird-seed/<db>.partial
                               │                                         (replica-seed init, waiting)
                               │  sha256 both sides, mv .partial → final only if equal
                               │  touch .kubebird-seed/complete ───────► installs files (chown firebird),
                               │                                         gfix -kill (ignored),
                               │                                         gfix -replica read_only,
                               │                                         writes the seeded marker, exits
                               │  waits for the replica pod to be Ready
                               └◄ touch .kubebird-seed-done-<seedID> ──
server starts with replication.conf
already listing the replica
```

The copies are consistent without `gfix`: the primary's server isn't running yet, so a raw `cat` of
every database file, the security database included, is consistent and keeps the database GUID, and
`RDB$BACKUP_HISTORY` doesn't change, which settles the third problem above. No write is lost: the
primary's server only starts once every target replica holds its copy, with `replication.conf`
already listing them, so every later write replicates. The replica's security database is replaced
too, since its server never had the new files open: they're installed by its init container. And it
survives an operator crash, because the state lives in the pods (both init containers keep waiting),
so the copy restarts on the next reconcile, skipping files already there with a matching checksum.
The cost is that while it copies, the primary serves nothing, reads included, for every database:
wider than the write outage accepted in section 2. The escape hatch for a stuck seed is scaling the
replicas to 0, which removes the primary's `replica-seed` init container.

### Phase 0: confirmed against 4.0.3 and 5.0.4 (2026-12-05)

The Firebird checks ran in Docker containers laid out like Kubebird's pods: a relocated security
database, a `databases.conf` with `RemoteAccess = false` on the primary and `true` on the replica,
and `replication.conf` mounted read-only. The exec check ran on a throwaway Kind cluster. The
sequence was: the primary up with `test.fdb`, a shadowed `sh.fdb` and a user `u1`, both databases
published over the server; the primary stopped (the init container window) and its security database
published embedded; every file copied raw (`cat`) into the replica's volume, checksums compared;
`gfix -replica read_only` run embedded on each copy; then the replica started, followed by the
primary with a `replication.conf` listing the replica for all three databases. The script and relay
program (`seed.sh <version>` and `relay/main.go`) lived in the session scratchpad and weren't kept.

A raw copy plus an embedded `gfix -replica read_only` works: rows and DDL (`CREATE TABLE`)
replicate, and writes on the replica fail ("attempted update during read-only transaction"). This
replaces the `nbackup -R` path, and writes no `RDB$BACKUP_HISTORY` row. The security database,
copied the same way, works too: SYSDBA logs in on the replica with the primary's password, `u1`
(created before seeding) logs in, and `u2` (created on the primary after seeding) logs in on the
replica. The entrypoint writes `FIREBIRD_ROOT_PASSWORD` on every primary start, and that does no
harm: nothing appears in the primary's `replication.log`, and after a second primary restart a new
row and a new user `u3` still reach the replica.

A shadowed database (`CREATE SHADOW 1`, in the default AUTO mode, as Kubebird creates it) copied
without its shadow file needs care. The first attach to the copy, whatever the tool (`gfix`,
embedded `isql`), fails with "I/O error during open ... sh.shd", but drops the shadow, so an
explicit `DROP SHADOW` can't run (it needs that attach). The answer is `gfix -kill`, Firebird's
documented "drop unavailable shadows", ignoring its exit status 1, then `gfix -replica read_only`,
which then succeeds (`RDB$FILES` empty, `MON$REPLICA_MODE` 1) and must not fail; rows replicate into
the copy. Without that step, the replica's server drops the shadow itself on first open, but the
copy stays writable, since `gfix -replica read_only` failed. Copied files must also be chowned to
`firebird` (uid 84), since `cat >` writes them as root with mode 0644.

The exec relay test exercised the operator's own path: client-go's `remotecommand.NewSPDYExecutor`,
as `execInPodOutput` uses it, with two execs joined by an `io.Pipe`. `cat <file>` in pod A's
still-running init container streamed into `cat > <file>.partial && mv` in pod B's still-running
init container, through the API server; exec into a running init container works, with
`PodExecOptions.Container` set to its name. 1 GiB of random data arrived intact (sha256 matching) at
74-76 MB/s, about 14s per GiB, with the relay's maximum RSS at 37 MB (nothing buffered). That was a
single-node Kind cluster with both pods on the node, so it's a lower bound on the overhead, not a
measure of a real network. The important finding: when the source fails after 100 MiB, the relay
returns an error, but the destination's `cat` sees a clean EOF and the `mv` still runs, replacing a
good file with a truncated one. So the replica side must never rename on EOF: the operator compares
the sha256 of the `.partial` file with the primary's and only then renames it.

One finding belonged to section 5 rather than to seeding: a replica stopped while the primary keeps
writing. The primary's commit takes about 5s and succeeds, `replication.log` gets `ERROR: Unable to
complete network request to host "<replica>"` with the database path, and the row is never applied
on the replica. A row committed after the replica is back, in a new attachment, does replicate, so
the replica silently has a gap: it must be reseeded, and the error lines in `replication.log` are the
signal.

### Changes made for the design

`replicationConfig` now lists, per database, the replicas whose `ReplicaStatus.Databases` holds it
and whose state is `Seeding` or `Streaming` (`replicaTargets`, `TestReplicationConfigSeeding`,
b22c6a8). A seeding replica is already in the restarted primary's file, so moving it to `Streaming`
causes no second restart, and a database added later gets no block until it's seeded, so creating it
doesn't break replicas lacking it. The same commit added the seed status:
`status.replication.seedID`, the latest seed's ID, in progress or finished, and
`status.replication.seed.replicas[]{name, databases}`, which files go to which replica in the current
window. The planned `epoch` counter became a random ID, because a counter would restart at 1 once
`status.replication` is cleared at `replicas: 0`, and match a done marker an earlier seed left on the
primary PVC.

A seed starts (`startReplicaSeed`, commit 5) when there are `Pending` or `Failed` replicas, or
databases missing on some replica, and no seed is running: it picks a new `seedID`, fills `seed`, and
sets the target replicas to `Seeding`. Only replicas whose pod is up, held or serving, become
targets, so the primary is never held for a pod that may never start.

On the primary, a `replica-seed` init container, after `security-database-init`, waits for
`.kubebird-seed-done-<seedID>` (`primaryReplicaSeedScript`, commit 4). The `seedID` goes into the pod
template, so a new seed restarts the pod. The container stays in the template while `replicas > 0`,
and the `seedID` stays in status after the seed finishes, so a later restart finds the done marker
and goes straight on, with no second restart when the seed ends. The script removes the done markers
of other seed IDs. That left one case: a fresh primary PVC (a recreate, a major upgrade) with a
`seedID` still in status has no done marker, and would wait forever. The maintainer decided on
2026-12-05 to clear `seedID` on a new primary PVC; that's `forgetReplicaSeed` (commit 4), run at the
major upgrade's move to `Restoring` in the same status write, while a recreated Instance starts with
an empty status anyway. The wiring (`addReplicaSeedToPodTemplate`, commit 5) adds the primary's
`replica-seed` init container while `replicas > 0` and a `seedID` is set, carrying it in a
`kubebird.github.io/replica-seed-id` annotation; the replicas' init container, after their own
`security-database-init`, is always there, and both mount the data PVC read-write.

On a replica (`replicaSeedScript`, commit 4; the pod deletion is commit 5), each target replica pod is
deleted, and its `replica-seed` init container waits for `.kubebird-seed/complete`, then moves the
files into place, chowns them to `firebird`, runs `gfix -kill` on each (its failure ignored: it drops
a shadow whose file isn't there) and `gfix -replica read_only` (which must succeed), and writes
`replicaSeededMarker`. A seeded replica with no pending seed skips the wait. The relay writes
`<file>.partial`, and only the operator renames it, after comparing sha256 sums, since Phase 0
showed that a failed source still ends in a clean EOF on the replica side. As written, the manifest
is `.kubebird-seed/complete`, one file name per line, with names containing `/` or starting with `.`
refused, and every step can run again, so a container stopped midway resumes. To reseed a seeded
replica, the operator removes its `.kubebird-replica-seeded` marker (exec into the running replica)
before deleting the pod. Both scripts were also run in the 4.0.3 and 5.0.4 images, under dash with
the real `gfix`. Before each copy, `replicaSeedPrepareScript` (commit 5) clears whatever a previous,
abandoned copy left in the replica's `.kubebird-seed`, so a stale manifest is never installed;
verified copies are kept and reused when their checksum still matches.

The exec relay helpers came first (23dc08f): `execStream` (any container, init containers included,
unbuffered, stderr capped) and `execRelay` (one exec's stdout into another's stdin through an
`io.Pipe`, the source stopped when the destination fails or exits early), in `instance_exec.go`. The
relay driver (commit 5, `seedRun` and `copySeed` in `instance_replica_seed.go`) runs `execRelay` in a
goroutine per Instance, so a multi-gigabyte copy doesn't block the controller's worker, and triggers
a reconcile when done through `source.Channel`. Progress (files, bytes) goes into the replica's
`message`, through a live byte counter `execRelay` takes, and a failed copy is retried after 30s.
Nothing is buffered, so there's no memory limit; what's documented instead is that throughput is
bound by the API server's exec streams (about 75 MB/s on single-node Kind in Phase 0).

Finishing a seed (commit 5, `finishReplicaSeed`): once every target replica is ready, the operator
touches the done file in the primary, sets the replicas to `Streaming` with their `Databases`,
updates `status.replicas` and clears `seed`. The seeded marker holds the seed ID, written by
`replicaSeedScript` from `.kubebird-seed/.seed-id`, so the operator tells a replica seeded by this
seed from one seeded by an older one; a seed whose done marker was written but not yet recorded
finishes from the markers, with any replica lacking this seed's marker set `Failed`.

Dropped databases were handled next. The maintainer decided on 2026-12-05 that a database removed
from `spec.databases` is dropped from the replicas too (`dropReplicaDatabases`, `replicaDropScript`,
9b941cb). Confirmed against 4.0.3 and 5.0.4: `DROP DATABASE` over the server works on a `read_only`
replica, with no `gfix -replica none` needed, but fails with "object ... is in use" while anything is
attached, so `gfix -shut single -force 0` goes first. Repeating that shutdown fails ("Target shutdown
mode is invalid") but the drop then works, so its status is ignored. The name stays in the replica's
`databases` until it's dropped (a replica that isn't ready keeps it), and a database created or
restored on the primary leaves every replica's list (`forgetReplicaCopies`), so it's seeded again
over any old copy. Detecting a failed sync replica and setting it `Failed` moved to section 5
(a7f1638).

### Commits

Each was made on its own branch and fast-forwarded into `main`.

| # | Commit | Date | What it did |
| --- | --- | --- | --- |
| 1 | (none) | 2026-12-05 | Phase 0 findings recorded in this log, which was kept in an untracked `TODO.md` until 2026-12-18 and then moved here |
| 2 | 23dc08f | 2026-12-05 | The streaming exec helper with a container parameter (`execStream`/`execRelay` in `instance_exec.go`), with a unit test over a fake executor |
| 3 | b22c6a8 | 2026-12-05 | Per-database `replicationConfig` (`replicaTargets`) and the seed status API (`status.replication.seedID`, `seed.replicas[]{name, databases}`) |
| 4 | 97ca7c9 | 2026-12-05 | The primary and replica `replica-seed` init scripts, run under `sh` with stubs, plus clearing `seedID` on the upgrade's fresh primary PVC |
| 5 | 7b12060 | 2026-12-05 | The seed state machine and relay goroutine, wiring the init containers in, with fake-client tests per transition and for resuming after an operator restart; also `releaseStaleSeedHold`, restarting a primary held for an abandoned seed, since `OrderedReady` never rolls an unready pod |
| 5b | 9b941cb | 2026-12-05 | Dropping a database removed from `spec.databases` from the replicas too (the maintainer's request) |
| 6 | e022691 | 2026-12-05 | e2e in `instanceReplicationSpecs`, passing on Kind with 4.0.3 and 5.0.4 |
| 7 | 468fcf0 | 2026-12-05 | CLAUDE.md, README, CHANGELOG, the CRD docs (`replicas` says seeding restarts the primary) and the regenerated chart |

The e2e commit found that a replica pod reaching its `replica-seed` init container triggered no
reconcile, since nothing watched pods, so the second replica was never seeded: the controller now
watches the Firebird and replica pods (`findInstanceForPod`). It also found that replicas were
reported `Streaming` a moment before the primary's server started (the done marker releases it), so
the spec waits for the primary to answer before writing; and it covers dropping a database from the
replicas. Only the replication specs ran locally: the full suite with the pod watch was first run by
CI.

### Decisions on seeding (2026-12-05)

The maintainer settled three questions on 2026-12-05. Seeding holds the primary in an init container
during the copy, a full primary outage per seed, reads included. Every target replica is restarted in
each seed window, which is part of the init container approach, since a replica's security database
can only be replaced before its server starts. And replicas carry no shadow: `gfix -kill` drops it
from each copy, rather than copying the shadow file too, since an explicit `DROP SHADOW` can't run
(see [Phase 0](#phase-0-confirmed-against-403-and-504-2026-12-05)).

### Async mode

Async mode was started on 2026-12-12: a Phase 0 first, then a proposed design for sign-off, with its
open points.

#### Phase 0: confirmed against 4.0.3 and 5.0.4 (2026-12-12)

The checks ran in Docker containers laid out like Kubebird's pods (relocated security database,
raw-copy seed with the primary stopped, `gfix -replica read_only`), with a shared Docker volume
standing in for the RWX PVC. The scripts (`async/lib.sh`, `async/phase0.sh`, `async/archive.sh`)
lived in the session scratchpad and weren't kept.

On the primary, each database takes `journal_directory`, `journal_archive_command` (or
`journal_archive_directory`) and `journal_archive_timeout`. Firebird creates neither directory: a
missing one logs `ERROR: Incorrect entry in replication.conf ... specifies missing or inaccessible
directory`, and commits made meanwhile are never journaled. Segments are named `<db
file>.journal-<9 digits>`, and the current one is archived after `journal_archive_timeout` even when
it isn't full. The header's `Replication sequence` (`gstat -h`) is the current segment's number.

The finding that shaped the design: a replica deletes every segment once it has applied it
("Segment 2 ... is replicated, deleting"), and keeps its progress in a `{<database GUID>}` control
file inside its source directory. So replicas can't share one archive directory; each needs its own.
Fanning segments out works through `journal_archive_command = <script> $(pathname) $(filename) <db
archive dir>`, which Firebird runs without a shell wrapper (the command line works as is): the script
copies the segment into every `<db archive dir>/*/` as `.<name>.tmp`, then renames it. Both replicas
applied every change, and a leftover hidden `.tmp` file was skipped by the replica, with nothing
logged. That was wrong as a basis for the design: the replica does read hidden files (see [Temporary
copies in the source directory](#temporary-copies-in-the-source-directory-2026-12-19)).

Seeding works with a raw copy taken while the primary is stopped: the copy keeps the header's
sequence, and the replica deletes segments up to it ("Deleting segment 1 due to fast forward") and
applies the next ones. Online seeding doesn't work as is. A copy taken under `ALTER DATABASE BEGIN
BACKUP` has the right sequence until `nbackup -F`, needed to clear the backup lock, resets it to 0,
and a level 0 `nbackup -B 0` restored with `nbackup -R` has 0 too. A replica at 0 waits forever,
logging `ERROR: Required segment 1 is missing` in its own `replication.log`. So async seeds hold the
primary like sync ones (the security database couldn't be locked online anyway).

Async replicas are more forgiving than sync ones in one way: a replica that's down catches up.
Segments wait in its directory, and rows and DDL are applied once it's back, with no gap, so a
replica restart needs no reseed. The security database replicates asynchronously too (published
embedded, as for sync): a user created on the primary logs in on the replicas. The replica's
`security.db` alias needs no `RemoteAccess = true`, since segments are applied locally, and the
replica configuration holds no password, so async mode has no SYSDBA password character restriction.

Archive failures, for instance with the RWX volume unavailable, are transient: the primary keeps the
segments in `journal_directory`, logs `ERROR: Unexpected result (256) while executing journal archive
command`, and retries on activity only (5.0.4 also retries in a tight loop: 137k attempts in about
10 minutes). Archiving resumes, and the replicas catch up, once the command succeeds. The limit is
`journal_segment_count`. With the default of 8, once 8 segments wait, the primary logs `WARNING: Out
of available space in journal segments, waiting for archiving...`, then after a minute `ERROR: Out of
available space in journal segments` and `ERROR: Replication is stopped due to critical error(s)`:
replication of that database stops until it's next attached, and the replicas silently miss what
changed meanwhile (a gap: rows 23-30 of 31). On 4.0.3 commits never wait, but on 5.0.4 every commit
then blocks for 120-160s. `journal_segment_count = 0`, "unlimited" per the documentation, behaves like
8 on 5.0.4. With `journal_segment_count = 64`, 12 segments waited, every commit took 0.2s on both
versions, and no row was lost once archiving came back.

#### Design (signed off 2026-12-13)

The `<name>-replication` RWX PVC is mounted at `/var/lib/firebird/replication` in the primary, and
each replica's own subdirectory, `archive/<replica pod>/`, is mounted with `subPathExpr` on a
downward API `POD_NAME`, so one ConfigMap serves every replica, with a `journal_source_directory =
<mount>/<db file>` per replicated database. The primary's `replication.conf` (a ConfigMap in this
design, since async needs no password; changed to the existing Secret when built, see below) has, per
replicated database, `journal_directory = /var/lib/firebird/data/.kubebird-journal/<db>` (created by
`security-database-init`), `journal_archive_command = <fan-out script> $(pathname) $(filename)
<db>`, `journal_archive_timeout = archiveTimeoutSeconds`, and `journal_segment_count` (see the
decisions below). It lists the same databases as sync mode (`replicaTargets`), so it only changes
when a seed restarts the primary anyway.

The fan-out target is `archive/*/<db>/`, but only a directory holding a `.kubebird-receive` marker
(see "Confirmed after the design" below): a replica receives a database's segments only once the
operator has marked it, while the primary is held for the seed giving it that database. The marker
goes when the database is dropped from that replica, and the whole `archive/<replica>/` when the
replica is scaled away. Replicas delete what they applied, so nothing else needs cleaning (see the
journal archive cleanup in section 5). Seeding is unchanged: hold, relay, checksums, install, as in
Phase 0.

Missed changes are read from two logs. On the primary's, `Replication is stopped due to critical
error(s)` names no host, so it makes every replica holding that database `Failed`, while
`Unexpected result ... journal archive command` and the `waiting for archiving` warning are ignored.
New in async mode, each replica's own log is read the same way, and any `ERROR` there (for instance
`Required segment N is missing`) makes that replica `Failed`. On deletion, the RWX PVC is released,
since it isn't owner-referenced, like the primary's.

#### Confirmed after the design (2026-12-13)

These checks ran against 4.0.3 and 5.0.4 with `async/phase0b.sh` and `phase0c.sh`, also scratchpad
scripts that weren't kept. A replica configuration block whose source directory is missing logs an
`ERROR` every ~30s (5.0.4: `Incorrect entry in replication.conf ... journal_source_directory
specifies missing or inaccessible directory`; 4.0.3: `operating system directive opendir failed`),
though the other databases still replicate. With the directory present and empty, and no database
file, nothing is logged on either version. So each replica's init creates an empty `<db>/` for every
replicated database in its own `archive/<pod>/`, and the fan-out script only delivers into
`archive/<replica>/<db>/` when it holds a `.kubebird-receive` marker. The operator writes the marker,
after emptying the directory, while the primary is held for a seed giving that replica the database,
and removes it when the database is dropped from it. Hidden files seemed to be ignored by the
replica; they aren't (corrected on 2026-12-19, see below). A
reseed over an existing control file (same GUID, older sequence) works without emptying the
directory: the new copy's sequence wins, and later segments are applied.

Permissions were checked on a real RWX volume on 2026-12-13: NFS on Kind with NFS Ganesha and
`no_root_squash`. Firebird and the init containers run as root, the init script `chown`s the
directories to `firebird`, and every step worked. Root squashing would break it, since root couldn't
create or chown anything there, so the README requires `no_root_squash`; it wasn't tried with
squashing on. Found on the way: with `vers=4.1` mounts, this Ganesha failed getattr, readdir and
chown intermittently ("Remote I/O error", in every one of six fresh pods), while `vers=4.0` and 3 had
none, so the e2e storage class mounts with `vers=4.0`.

#### Commits

Each was made on its own branch and fast-forwarded into `main`, all on 2026-12-13.

| # | Commit | What it did |
| --- | --- | --- |
| 1 | 57cd0f1 | The API: `replication.async.maxPendingSegments` (default 64, minimum 1), the README sample, the CRD and the chart; async mode still refused at reconcile time |
| 2 | b6d9362 | The primary side: the `<name>-replication` RWX PVC (created while `replicas > 0` in async mode, released on deletion and at `replicas: 0`), the fan-out script, the primary's async `replication.conf`, journal directories created by `security-database-init`, the mounts; unit tests running the fan-out script under `sh` |
| 3 | 999a176 | The replica side: the replica configuration, the `subPathExpr` mount, empty source directories created at start, the `.kubebird-receive` markers written during a seed and removed on drop and scale-down |
| 4 | 4ab797b | Missed changes in async mode, from the primary's log and the replicas' own logs |
| 5 | 3bda082 | The refusal lifted, e2e on Kind with an in-cluster NFS server, and the docs |
| 6 | ea1361b | A fix: async replicas missing a database's segments |

Several details changed from the design as they were built. In the primary side (b6d9362), the
configuration and the archive script live in the existing `<name>-replication` Secret, sharing one
mount and hash path with sync mode, rather than in a ConfigMap, and the archive root is a script
argument, so the test runs it against a temporary directory.

In the replica side (999a176), the source directories are created by `replica-seed`, the last init
container, from the mounted replica `replication.conf`, rather than listed in the pod template, so
adding a database restarts no replica. The markers are written by the replica's seed script as it
installs each file (directory emptied first, the primary still held). A drop removes the marker and
the segments but keeps the directory, since the running replica still lists it. For scale-down, the
archive script deletes the directories of replicas missing from a `replicas` list in the replication
Secret, mounted as a directory so it follows scaling without restarting the primary, rather than
the operator exec'ing into the primary. Shortly after, ea1361b moved the replica's
`replication.conf` out of the replica ConfigMap: a ConfigMap mounted with `subPath` is never updated,
and replica pods are created before the Instance's database, so a replica could start without a
database's block and silently never apply its segments. The seed script now writes the file onto
the replica's data PVC; [replication.md](replication.md) describes the result.

For missed changes (4ab797b), every error in the primary's log counts except archive command
failures. On 4.0.3 and 5.0.4, replication stopping logs "Out of available space in journal segments"
then "Replication is stopped due to critical error(s)", both with the database. Replica logs are kept
on their data PVC and read from every serving replica, with a `logOffset` per replica. The seed
script logs a line per installed database, and errors about that database logged before the line are
ignored. Found on the way: 5.0.4 retries a failed archive command in a tight loop, logging each
failure (80 MB in 15 minutes on the primary's PVC). Retrying or pausing in the archive script blocks
commits: measured on the images re-pulled on 2026-12-13 (built 2026-12-08), a 1s pause made commits
take up to ~20s with 20 segments waiting, on both versions, and 20s of retries about 90s on 4.0.3.
So the script fails at once, and the operator trims the log past 16 MiB, keeping only the unread
part minus archive failures; the maintainer chose this over a spool or simply documenting the
growth. With replication stopped, a 5.0.4 commit blocked for over 8 minutes. Firebird runs as root
in the image, so for NFS what matters is root squashing.

For the e2e tests (3bda082), the question was whether NFS on Kind would fit in CI's time budget,
else envtest only, for the maintainer to decide. The maintainer chose an in-cluster NFS server: NFS
Ganesha with `vers=4.0` mounts and an in-memory export (`test/e2e/nfs_test.go`). The async spec takes
about 3.5 minutes per 4.x and 5.x leg. Its first run on real pods found `asyncReplicationInitScript`
chowning a journal root it never created before the first seed.

#### Decisions on async mode (2026-12-13)

The maintainer made three decisions on 2026-12-13. `journal_segment_count` became a spec field,
`replication.async.maxPendingSegments`, defaulting to 64. Each waiting segment holds up to
`journal_segment_size`, 16 MiB by default, on the primary's PVC, so up to about 1 GiB during a long
RWX outage; past the limit, 5.0.4 blocks commits and both versions stop replicating, which means a
full reseed. It's never 0, which behaves like 8 on 5.0.4: the minimum is 1, the PVC sizing is
documented, and the README sample includes it. Seeding holds the primary, as in sync mode, since
online copies lose the replication sequence. And each replica gets its own directory through
`subPathExpr` (`archive/<pod>/`), with one replica ConfigMap (the replica's `replication.conf` later
moved out of it, ea1361b, see above).

#### Temporary copies in the source directory (2026-12-19)

CI run 50409011121 (commit b770108, 2026-12-18) failed the 5.0.4 leg's async same-major rollout
spec: a replica logged `ERROR: Journal file
/var/lib/firebird/replication/security5.fdb/.security5.fdb.journal-000000005.tmp open failed
(error: 2)`, was marked `Failed` and reseeded, and the reseed's primary restart broke the spec's
ordering check. The archive script had renamed its temporary copy between the replica's listing of
the directory and its open of the file.

So the replica doesn't ignore hidden files. Confirmed on 2026-12-19 against 4.0.3 and 5.0.4, with a
read-only replica whose `journal_source_directory` held a hidden regular file and `verbose_logging`
on: both log `VERBOSE: Skipping file (.../.r.fdb.journal-000000005.tmp) due to unknown format` on
every scan. A file of unknown format is skipped, which only shows with `verbose_logging`, so the Phase
0 check above saw nothing; a file that vanishes between the listing and the open fails the replica.
Broken symbolic links, hidden or not, were skipped silently on 5.0.4.

Since then `asyncArchiveScript` stages the copy in `archive/<replica>/`, as `.<db>.<segment>.tmp`,
one level above the replica's source directory `archive/<replica>/<db>/`, and renames it into place
from there. The rename stays on the same volume, so it's still atomic, and the replica never sees a
partial or temporary file. `archive/<replica>/` is the replica's `replicationDataMountPath`, which
holds only its `<db>/` directories and isn't a source directory itself; the replica's reset loop
only walks `*/`, so a temporary file left by a failed copy is overwritten by the retry and never
touched otherwise. The script is hashed into the primary's pod template (`replicationConfigHash`),
so the change restarts each async primary once on the operator upgrade, without a reseed.
`TestAsyncArchiveScriptStagesOutsideSource` lists the source directory from a stub `mv`, just before
the rename, and fails against the old script.

## 5. Interaction with existing flows

After seeding, this section tracked how replication meets everything else Kubebird does. Detecting a
replica that missed changes was done on 2026-12-05 (a7f1638), with its poll interval made
configurable (0fda15e), both pushed on 2026-12-12; major upgrades with replicas were done on
2026-12-05 (56a525e); async mode on 2026-12-13 (3bda082, ea1361b, see [Async mode](#async-mode)). At
that point the next priority was version changes with replicas: async mode was done first
(2026-12-14), then sync mode's hold of the primary (2026-12-15, e2e passing on 4.0.3 and 5.0.4),
while major upgrades kept their behaviour by the maintainer's decision (see below).

### Status during a seed

Seeding raised two questions about status. While the primary is held in a seed window,
`status.phase` stayed `Ready` and `Available` stayed true, though the primary serves nothing; only
`status.message` said a seed runs. The question was whether to add a dedicated phase, or set
`Available: false` while held. The maintainer decided a dedicated `Seeding` phase is enough. Done in
6094b25 (docs in 26e109a, pushed 2026-12-12): the phase is `Seeding` while `status.replication.seed`
is set, and `Available` is unchanged.

The second question: replicas were set `Streaming` when the done marker was written, a second or two
before the primary's server started. Should they wait for the primary to be ready before being
reported? The maintainer decided yes. Done in 6094b25: the done marker sets `seed.released`, and the
targets stay `Seeding` until the primary's pod is ready. A `replication.log` error meanwhile makes a
target `Failed`, since its copy is already installed and widening the seed would be wrong.

### Smaller gaps from seeding

A full reseed installed the manifest's files but left any other file on the replica's volume, for
instance a database dropped while the replica was `Failed` and never ready. That was harmless but
took space. Fixed on 2026-12-16 (d5ac35b): `copySeed` runs `replicaSeedCleanScript` in the held
replica for a full seed, as an operator-side exec, so the replica pod template doesn't change.

The pod watch (`findInstanceForPod`) reconciles on every Firebird pod change of every Instance, so
the full e2e matrix's run time was to be checked once CI had run it. Checked on 2026-12-13: legs
take about 17-22 minutes, the async spec adding about 3.5, and nothing points at the watch.

Journal archive cleanup in async mode, deleting archived segments from the RWX PVC once every
replica has applied them so storage doesn't fill up, turned out to need almost nothing: Phase 0
showed the replicas delete what they applied, so only a removed replica's directory needs deleting,
which the archive script does from the replica list in the replication Secret. The async e2e spec's
scale-down checks it.

### Missed changes in sync mode (2026-12-05)

Confirmed against 4.0.3 and 5.0.4 (with scratchpad scripts that weren't kept): the primary logs an
`ERROR: Unable to complete network request to host "<replica>"` entry, with `Database: <path>`, to
`/opt/firebird/replication.log` for a name that doesn't resolve, a refused connection, or a replica
gone while attached. The commit succeeds, and the next attachment replicates again, skipping what
changed: a gap, seen as rows 1, 2 and 4 after row 3 was committed while the replica was down. Apply
conflicts are only warnings in the replica's own log.

The implementation (a7f1638, e2e passing on 4.0.3 and 5.0.4) keeps the log on the primary PVC as
`.kubebird-replication.log`, subPath-mounted and created by `security-database-init`, and reads it
every 30s (`Reconcile` requeues while `replicas > 0`) from `status.replication.logOffset`, through
the ready primary or its held `replica-seed` container. A named `Streaming` replica becomes `Failed`:
it leaves `replication.conf`, the primary restarts, and it gets a full reseed when its pod is back. A
named `Seeding` one gets every database in its seed. A ready `Failed` replica's seeded marker is
removed, taking it out of `<name>-ro`, and a `Failed` replica keeps its reason while waiting for its
pod. On Kind, deleting a replica pod got it `Failed` within a second, since the pod watch triggers
the read. The maintainer decided on 2026-12-05 that the detection exec, every 30s per Instance with
replicas, should be configurable, through the manager's `--replication-log-poll-interval` flag (at
least 1s; with the chart, through `manager.args`) rather than a CRD field (0fda15e).

That left every reseed after a missed change restarting the primary twice: once for the
`replication.conf` change dropping the replica, and again for the seed window. It could be once, by
not dropping a replica whose pod is already back when the seed starts. Done on 2026-12-16 (dd6d702):
a replica set `Failed` by a missed change keeps its place in `replication.conf` (`failedAt`) until
its seed, or until `replicaRejoinTimeout` (3 minutes) passes with its server not back
(`detachUnreachableReplicas`).

### A silent sync replica (2026-12-27)

The e2e spec deleting a replica's pod under writes failed twice in a row on 4.0.3 in CI, a commit
held for 136s, then 133s. The replica's address no longer answered, instead of refusing: Linux retries
a connection for over two minutes. The 2026-12-05 checks had only covered a replica that refuses or
whose name doesn't resolve. Firebird's `ConnectionTimeout` doesn't change it (4.0.3 and 5.0.4).

Decided: proxy the primary's replication through the fencing sidecar, which gives up after 3s
connecting or 10s of silence. Measured on Kind, dropping the replica's traffic ("before" on 4.0.3,
"after" on both versions):

| The replica goes silent | Before | After | Seeded again |
| --- | --- | --- | --- |
| before the session connects | 136s | 3.2 to 3.4s | that replica |
| while the session is connected | 956s | 10.5s | every replica |

In the second case Firebird's error names no replica, and seeding all of them is right: Firebird stops
sending the session's changes to every one, and a healthy replica was seen missing a row. Closing a
new connection the proxy can't forward gave the same nameless error, though the other replicas miss
nothing, so the proxy answers with the network error Firebird would have raised itself, naming its
address for that replica. Commits were as fast through the proxy as without it.

Checked the same day with the e2e specs, on 4.0.3 and 5.0.4: 3.3s and 10.5 to 10.6s, session start
included. And by hand on 4.0.3, deleting a replica's pod under a connected session, twice: the entries
were "Error reading data from the connection." and "Replication is stopped due to critical error(s)",
naming no host; both replicas were seeded again, once in two seeds (the primary restarting twice, as
the deleted pod wasn't back when the first started) and once in one, every member ending with the same
rows.

### Major upgrades with replicas (2026-12-05)

Rather than tearing the replicas down before `BackingUp`, `reconcileMajorUpgrade` lets them keep the
old image and serve reads during `BackingUp` and `Releasing`: `reconcileInstance` stops at the
upgrade, so their StatefulSet isn't touched, and the primary, stopped, writes nothing they'd miss.
The move to `Restoring` sets them all `Failed` with no databases and clears `publishedDatabases`
(`failReplicasForUpgrade`, in the same write as `forgetReplicaSeed`); they then restart on the new
image, are fenced out of `<name>-ro`, and are reseeded in full once `status.upgrade` is cleared.
`checkReplicationSupported` ignores a detected version of another major than `spec.version`
(`detectedVersionStale`), so a 3.x → 4.x upgrade with replicas added at once isn't refused on the
stale version. The e2e test runs 4.0.3 → 5.0.4 on Kind with two replicas, reads from a replica during
`BackingUp`, and ends with both `Streaming` on 5.0.4 with every row (56a525e).

### Version changes within a major

The maintainer set the rule on 2026-12-05, revised on 2026-12-13: a replica is never older than the
primary while changes flow between them, so the side moving to the newer version goes first. It was
done for async mode on 2026-12-14 and for sync mode on 2026-12-15.

For async mode (6a1c90b, `instance_rollout.go`), the replicas go first on an upgrade, one at a time,
while the primary keeps taking writes, since an async replica that was down catches up with no gap;
then the primary follows. A downgrade moves the primary first, and neither side moves during a seed.
The e2e tests pass on 4.0.3 (to 4.0.5 and back) and 5.0.4 (to 5.0.3 and back), checking the pods'
recreation order. Beforehand, on 2026-12-13, `patch/run.sh` (a scratchpad script, not kept) ran two
containers sharing the archive directory, with a row before the copy, then two rows and a new table
with a row after it: 4.0.3 → 4.0.5 and 5.0.3 → 5.0.4 replicated everything within 8s with nothing in
either `replication.log`, and so did the reverse directions (4.0.5 → 4.0.3, 5.0.4 → 5.0.3) and a
4.0.3 → 4.0.3 baseline. Shipping through the NFS volume wasn't covered by that check.

Sync mode can't restart a replica while the primary takes writes. A sync replica restarted under
writes leaves a real gap (confirmed: rows 1, 2 and 4) and Firebird stops replicating that database
until it's attached again, so tolerating the logged errors would leave replicas silently diverged,
and at the time every restart ended `Failed` with a full reseed (the primary held for a copy, and
restarted twice). Instead, implemented on 2026-12-15 (c5f572b, `reconcileVersionRollout` in
`instance_rollout.go`, `status.replication.rollout`), a hold like seeding's: the primary restarts on
the new image held in an init container before its server starts, the replicas restart on the new
image one at a time, and the primary is released once every replica is ready. The maintainer chose
this order so that `<name>-ro` keeps serving reads, at the cost of a longer write outage. It means
one primary restart, no reseed, and no writes while versions differ. The operator restarts the
replica pods itself, since the StatefulSet controller's rolling update stalls behind an updated pod
that's never ready, such as a fenced `Failed` one. Downgrades within a major follow the same rule:
primary first in async mode, and the same hold in sync mode, where the order doesn't matter; e2e
moves 4.0.5 → 4.0.3 and 5.0.4 → 5.0.3 in each mode (2026-12-14 async, 2026-12-15 sync).

Major upgrades keep their behaviour above: the maintainer decided on 2026-12-13 not to apply the
replicas-first rule there. Nothing replicates across the two versions anyway, since gbak's restore
gives the databases new identities and the replicas are reseeded regardless, so moving them first
would buy no safety and lose the reads they serve during `BackingUp` and `Releasing`. What was left
there is the old copies served during `Restoring`, below.

### Old copies served during Restoring

Replicas restarting on the new version during `Restoring` briefly served their old copies through
`<name>-ro`, ready through the seeded marker, until `fenceFailedReplicas` removed it. Checked on
2026-12-15: `reconcileReplicas` runs early in `Restoring` (the primary is still starting, so
`reconcileDatabases` returns at once), so the fence usually reaches the old pods before the
StatefulSet controller restarts them. The window was a pod restarted between the replica
StatefulSet's update and the fence, back on the new version with its marker until the next reconcile
(seconds, before the primary takes writes). Fixed the same day (c1f0487): `fenceBeforeMajorChange`
fences before the update while the StatefulSet runs another major.

One case stayed open until 2026-12-19: a replica pod that isn't ready when `Restoring` starts can't
be fenced (there's nothing to exec into), keeps its marker, and serves its pre-upgrade copy for a few
seconds after restarting on the new version, until the next reconcile fences it. Confirmed against
the images that day: a 4.0.3 read-only replica copy (ODS 13.0) opened on 5.0.4, embedded or through
a running server, returns its rows and stays at ODS 13.0, while writes fail ("attempted update during
read-only transaction"), so the window did serve stale reads.

Two ways to close it were weighed. Recording the major in the seeded marker, and having the replica's
`replica-seed` script discard one from another major, changes the replica pod template, so every
replica restarts on the operator upgrade (a full reseed in sync mode), and markers written before the
change hold no major, so the first major upgrade after it wouldn't be covered. Instead (user decision,
2026-12-19), `fenceBeforeMajorChange` now deletes the data PVC and then the pod of every `Failed`
replica whose pod isn't ready or is missing (`discardReplicaData`), with no pod template change. Its
copy was of the old major and is seeded again in full anyway. Confirmed on Kind the same day with a
plain StatefulSet: once the PVC is being deleted, the recreated pod can't be scheduled with it, and
the StatefulSet controller gives it a new, empty PVC once the old one is gone (about 10 seconds).

### Deletion, version labels and backups

The replica StatefulSet is owner-referenced, so it goes with the Instance, and its data PVCs with it
(`whenDeleted: Delete`); the delete-time backup still only comes from the primary. In async mode,
deletion also releases the replication PVC (`releaseReplicationStorage`, checked on Kind). The
replica StatefulSet, Services and aliases ConfigMap carry the Firebird version label, and since
2026-12-16 (8ed84d3, `labelReplicaVersions`) so do the replica pods: `fbsvcmgr -info_server_version`
runs in each ready replica, once per pod, best effort, and the label is patched onto the pod like the
primary's.

Still open: running scheduled backups against a replica, optionally, to offload the primary. That
first needs checking whether `gbak` works on a `read_only` replica.

Settled on 2026-12-19: see [Scheduled backups from a replica](#scheduled-backups-from-a-replica-2026-12-19).

### Scheduled backups from a replica (2026-12-19)

Phase 0 was run against the 4.0.3 and 5.0.4 images with throwaway scripts (`p0/sync.sh`,
`p0/async.sh`, `p0/real.sh`, not kept): a primary and a replica in two containers on one Docker
network, the replica seeded with a copy of the database taken while it was shut down, then set
`gfix -replica read_only`; in sync mode the primary's `replication.conf` named it in a
`sync_replica`, in async mode both mounted a shared volume, the primary archiving its journal into it
(`journal_archive_timeout = 2`) and the replica reading it as its `journal_source_directory`. The
database held a 2,000,000-row table (about 145 MB, a backup of about 4 seconds).

- `gbak -backup -se <replica>/3050:service_mgr <db> stdout`, run from another container, streams a
  backup of the read-only replica, exit 0, sync and async alike, and `fbsvcmgr -action_backup` writes
  one into the replica's own filesystem. `gbak -g` works too.
- Under writes, three backups in a row from the replica while the primary committed a row per `isql`
  call for 40 seconds: every backup succeeded, the primary committed at its baseline rate (7.8 commits
  a second against 8 with no backup running, on both images), and the replica ended with exactly the
  primary's row count, in both modes. Each backup held a contiguous run of the rows committed under
  load, as of its start: a snapshot. In async mode it held about 100 commits fewer than the primary
  had made by then, the lag of the archive timeout and the replica's apply.
- Restored with `gbak -create`, a replica's backup is a read-only replica (`MON$REPLICA_MODE = 1`,
  "read-only replica" in `gstat -h`) refusing writes with "attempted update during read-only
  transaction". `gbak -create -replica none` restores it writable (`MON$REPLICA_MODE = 0`), alone and
  with `-verify -kill` as `gbakRestoreArgs` passes them. On a published backup of the primary, it
  changes nothing: `RDB$PUBLICATIONS`, `RDB$PUBLICATION_TABLES`, the replica mode and writability come
  out as without it. Both restores drop the `RDB$DEFAULT` publication's active flag on 4.0.3 (5.0.4
  keeps it), which `forgetPublications` already covers, a restored database being published again.
  Firebird 3.0.14's `gbak` refuses the switch ("found unknown switch").
- `fbsvcmgr -action_nbak` on the replica exits 0 and writes a row into the replica's own
  `RDB$BACKUP_HISTORY` (the primary has none), replication carrying on afterwards. The history is the
  replica's, discarded by its next reseed, so an incremental pool built on it would break.
- The script Kubebird renders, run as is in a third container with the backup volume mounted and the
  primary and replica reachable as `test` and `test-ro`: from the replica; from the primary when the
  replica's container was stopped (5 to 8 seconds, the name no longer resolving) or paused (the probe
  killed by `timeout -s KILL 10`, 11 seconds); and failing (`gbak` exit 1, "Error reading data from
  the connection") with no file left when the replica was killed two seconds into the backup.

The maintainer's decisions (2026-12-19): the field is `spec.backup.source: primary | replica`
(primary by default), next to `mode` and `retention`, rather than `spec.backup.mode.source` or
`spec.replication.backups`; a run with no replica to back up from falls back to the primary (with
`replicas: 0` the CronJob is rendered against the primary; with replicas, the script probes `<name>-ro`
first) rather than failing; the CRD refuses `source: replica` with `mode.type: physical` rather than
silently backing up physical runs from the primary; and Kubebird's own restores add `-replica none`
on Firebird 4.0 and later rather than only documenting it. What was built is described in
[replication.md](replication.md), "Scheduled backups from a replica".

## 6. Failover (in progress)

Step 1 (one StatefulSet per member) was built by 2026-12-22, and step 2's API, probes and failure
detection on 2026-12-26 ([replication.md](replication.md), "Failover"); fencing and the promotion are
still open. The plan until 2026-12-19 had two steps: manual promotion first
(`gfix -replica none` on a replica, moving the `kubebird.github.io/role: primary` label of section 2
to it, reseeding the old primary as a replica, driven by `spec.replication.promote: <pod>`), then
automatic failover with fencing of the old primary. On 2026-12-19, designing the first, the
maintainer decided that a promotion is started by the primary failing, not by a request: the two
steps became one, automatic failover, with fencing still needed. The role labels came first, on
2026-12-19 (section 2).

### Promotion: design (decided 2026-12-19, nothing built yet)

What blocks a promotion that is only a relabel is that the primary and the replicas aren't
interchangeable pods. The primary is the single-pod `<name>` StatefulSet on the `<name>-primary`
PVC, with a pod template of its own (`FIREBIRD_ROOT_PASSWORD`, the SYSDBA Secret, the mounted
`replication.conf`), and every primary-side step targets it: provisioning, users, scheduled and
deletion-time backups, version upgrades, the `replication.log` reseeds, `firebirdPodSelector`. A
promoted replica would stay a pod of `<name>-replica`, with none of that, and the controller would
go on treating `<name>` as the primary.

**Roles follow pods, one StatefulSet per member.** Each member, primary or replica, is a single-pod
StatefulSet with its own PVC and pod template, named by position rather than role. Which member is
the primary is its role label, recorded in status too. A promotion changes two templates, the old
primary's and the new one's, restarting only those two pods, and every primary-side step targets
the member holding the role rather than `<name>`. Two layouts were rejected:

- Copying back: promote, then copy the promoted data onto `<name>-primary` and return to the usual
  layout. Little controller change, but a second outage per promotion, and no use to automatic
  failover, which needs roles that follow pods anyway.
- One StatefulSet of `replicas + 1` pods: one template, so a change meant for the primary restarts,
  and in sync mode reseeds, every replica; the reason replicas got their own StatefulSet on
  2026-12-01 (section 3). Every pod would also carry what the primary needs, used only by the one
  holding the role.

**Naming.** New instances get role-neutral member names, `<name>-<n>`, each with its own PVC. An
instance created by 0.5.0, which released `<name>` and `<name>-primary` (with `<name>-shadow`) but
not replication, keeps them for as long as it stays standalone, never moved: StatefulSet names are
immutable, and renaming a PVC means copying its data. Rejected: copying them onto a new member on
upgrade (an outage per instance), or dropping 0.5.0 instances for a manual backup and restore.
Member names come from one helper that returns the legacy names for a legacy instance, so no caller
hardcodes either form. A legacy instance is told by its `<name>-primary` PVC, which outlives the
StatefulSet (that may be recreated), recorded once in status so the choice never flips.
`<name>-replica` and its PVCs need no migration, since replication was never released: the
per-member layout replaces them. The `<name>` and `<name>-ro` Services keep their names, selecting
on the role label.

Legacy names only last while the instance is standalone (decided 2026-12-19). When `spec.replicas`
first goes above 0 on a legacy instance, a new-named member is added and seeded from the legacy
primary, the primary switches over to it, the legacy `<name>` StatefulSet is removed and
`<name>-primary` (and `<name>-shadow`) released, and the replicas are new-named members seeded from
the new primary, on fresh PVCs. So no legacy name survives once an instance has replicas, and
failover only ever deals with new-named members. Enabling replicas on a legacy instance costs a seed
(a primary hold, section 4) and a switchover. The shadow, which only the primary has today, goes to
every member (see [Shadows on every member](#shadows-on-every-member-decided-2026-12-19)).

Three details were decided on 2026-12-21, starting step 1. **Each member's PVCs are explicit**,
`<name>-<n>-data` and `<name>-<n>-shadow`, created by the operator and never owner-referenced, like
`<name>-primary` today, and deleted explicitly when a member is removed or the `Instance` deleted;
rejected, `volumeClaimTemplates` as `<name>-replica` has them, which tie a promoted member's PVC to
its StatefulSet's lifecycle and would need a retention-policy change before an old primary's PVC
could be kept for manual recovery. **A new standalone `Instance` gets member names at once** (the
`<name>-0` StatefulSet, pod `<name>-0-0`), as decided above, rather than 0.5.0's names until
replicas are enabled, which would make every instance pay the move. **Enabling replicas on a legacy
instance seeds, then promotes**: the new-named member is seeded as a read-only replica, then
promoted online (`gfix -replica none`) and the role moved to it, exercising the promotion that
failover will use; rejected, copying onto it during the seed's hold and starting it as the primary
directly (no replica mode, but a path of its own that failover never uses). That makes the core of a
switchover part of step 1. Built on 2026-12-21: the member names, `status.names` and
`status.primaryMember` (see [reconcile-flow.md](reconcile-flow.md), section 2a). Built on
2026-12-22: one StatefulSet per replica member, `<name>-<n>` on `<name>-<n>-data`, replacing the
`<name>-replica` StatefulSet, with a role-neutral selector and the `<name>-members` headless Service
(see [replication.md](replication.md), "The replica pods"); each member's own shadow (see
[Shadows on every member](#shadows-on-every-member-decided-2026-12-19)); and the move of a legacy
instance (see [replication.md](replication.md), "Moving a legacy Instance onto member names"). The
legacy primary stays held after the seed's copy, rather than serving until the promotion, so nothing
is lost and nothing needs fencing; and the member is promoted offline, by an embedded `gfix -replica
none` in its first start as the primary, since the online promotion confirmed below fails in two
cases Phase 0 hadn't tried (see "Promotion works online" below).

**Trigger** (decided 2026-12-19). The operator promotes when the primary fails, with no request
from the user; `spec.replication.promote: <pod>`, planned for a manual promotion, isn't part of it.
The new primary is the lowest-numbered replica member that is seeded and ready (decided 2026-12-19):
one still seeding, or failed, holds no usable copy. Progress is recorded in a
`status.replication.promotion` stage, like `status.upgrade`.

**Flow.** Make sure the old primary takes no more writes ([fencing](#fencing-decided-2026-12-19));
in async mode, apply the segments still pending to the replica, in order, so as little as possible
is lost; any that can't be applied (a missing or unreadable one, and every one after it, since
segments only apply in sequence) are discarded, and the promotion goes on without them (decided
2026-12-19); segments the old primary never archived, on its own volume, are lost; run `gfix
-replica none` on each of the replica's databases; swap the two members' templates (the primary side
and `role: primary` to the new one). The other replicas then follow the new primary: as they are in
sync mode, and in async mode only once their apply state is reset (Phase 0 below), else reseeded.

The old primary is never reseeded (decided 2026-12-19). Its member is kept until the writes it holds
are completed, the segments it still has to hand over applied to the promoted replica, and then
removed; `spec.replicas` is restored with a new-named member seeded from the new primary. How long
to wait for those writes when the old primary is unreachable, and what becomes of its PVC, were
answered later the same day ([Open questions answered](#open-questions-answered-2026-12-19)).

**Failure detection** (decided 2026-12-19). The primary has failed when it has been unreachable for
a configurable duration: its pod not ready, through a readiness probe, for
`spec.replication.failover.after`, 5 minutes by default. A node lost counts too, since the node
controller marks its pods not ready. The primary gets a liveness and a readiness probe, which it has
none of today (only the replicas have probes), both TCP on `firebirdPort` like the replicas'
liveness probe; the liveness probe restarts a hung server, and a restart that comes back within the
duration promotes nothing. Adding them changes the primary's pod template, so it restarts once on
upgrade. Failover is on by default with `replicas > 0`, and `spec.replication.failover.enabled:
false` turns it off, for an instance whose replicas only scale reads.

A primary the operator holds on purpose is not a failed one, however long the hold lasts: the hold
during a seed (section 4), which serves nothing until the copy is done and can outlast
`failover.after` for a large database, and the holds of a version change (see
[version-upgrades.md](version-upgrades.md)). Failure detection skips the primary while one of them
is recorded in status, and starts counting again when it ends; otherwise a long seed would start a
failover in the middle of it.

**Planned switchover** (2026-12-19). A switchover, a promotion the operator starts itself with a
healthy primary, is needed next to failover. The maintainer's draft of a major upgrade with
replicas, from 4.x to 5.x (in TODO.md, "Replication upgrade: new approach"), keeps a writable
primary throughout: add a temporary member on the new version and seed it, promote it, upgrade the
old replica, then the old primary, promote the old primary back, and remove the temporary member.
Its two promotions aren't failures, so failure detection never starts them. Users don't get to ask
for one ([Open questions answered](#open-questions-answered-2026-12-19)); the flow above, without
the failure detection, serves the operator's own.

A failure during the draft upgrade (decided 2026-12-19): once the temporary member is the primary,
on the new version, it stays the primary as long as it's ready, whatever else fails (the old replica
or the old primary being upgraded); a failover never moves the primary back to a member on the old
version, which would lose what clients wrote to the new one.

What happens when the primary fails during an upgrade, a seed or a backup, whether users can ask for
a switchover, and whether the probes' timing is configurable, open until then, were answered later
the same day ([Open questions answered](#open-questions-answered-2026-12-19)).

**Phase 0: confirmed against 4.0.3 and 5.0.4 (2026-12-19)**, on Kind, with a sync and an async
`Instance` of two replicas per version, set up by the operator, which was then stopped, and the
steps run by hand. Both versions behaved the same, except where noted.

- **Promotion works online.** `gfix -replica none` succeeds on a sync replica while the primary is
  attached to it, and on an async replica while its replication server is; `MON$REPLICA_MODE` goes
  from 1 to 0 and the database takes writes at once. No shutdown is needed. **But not with other
  attachments** (2026-12-22, 4.0.3 in Docker): with a client attached, as one reading through
  `<name>-ro` is, it fails with "lock time-out on wait transaction, object ... is in use"; and the
  security database always fails so, attached by the server itself. Offline, embedded, it succeeds
  on both, on 4.0.3 and 5.0.4. Failover must take this into account: the role's labels are in the
  pod template, so a promoted member restarts anyway, and can be promoted then.
- **A promoted database is already published.** `RDB$DEFAULT` stays active with every table, carried
  over with the copy, so it needs no `ENABLE PUBLICATION`.
- **Sync: the other replicas follow the promoted one without a reseed.** With a `replication.conf`
  on the promoted pod naming the other replica as `sync_replica`, the next commit reached it; the
  replica took the new primary's changes as it took the old one's. A new attachment read the
  rewritten `replication.conf` without restarting the server.
- **An unfenced old primary keeps committing.** Its writes succeed locally; its next replicated
  change fails on the promoted database ("Database is not in the replica mode"), and with
  `disable_on_error` replication stops for every replica, so the others got none of them here, only
  because the promoted one failed first. The two primaries then diverge: fencing is required, not
  optional. The operator as it stands reads that error in `replication.log` and reseeds every
  replica from the old primary, which wiped a promotion during the checks: failover must keep the
  missed-changes reseed (section 5) from acting on the old primary.
- **Async: segments pending at promotion are never applied.** A segment still in the source
  directory when `gfix -replica none` runs stays there, the replica logging "Database is not in the
  replica mode". `gfix -replica read_only` on a promoted database that took no writes yet puts it
  back, and it applies them. So every pending segment must be applied before promoting; that's the
  case once the source directory holds no `*.journal-*` file, only the `{GUID}` state file (a
  56-byte `FBREPLCTL` file in 4.0.3, 40 bytes in 5.0.4, recording the last applied sequence).
- **Async: the other replicas silently skip the promoted database's segments.** The promoted
  database journals from sequence 1 (its header's "Replication sequence"; a replica's own counter
  stays 0), with the old primary's GUID, while the other replicas have recorded the old primary's
  last sequence. A segment shipped to one of them wasn't applied and nothing was logged: 4.0.3
  deleted it (sequence 1, below its 3), 5.0.4 left it in place (sequence 1, equal to its 1).
  Removing the replica's `{GUID}` state file made it apply the segment on both versions. That's only
  correct when the replica had applied exactly what the promoted database had, which applying every
  pending segment to every replica before promoting guarantees; otherwise it must be reseeded.

Not checked: a crash that loses unarchived segments (force-deleting the pod still let the primary
archive on shutdown), and replication across major versions (the rolling upgrade's Phase 0).

### Shadows on every member (decided 2026-12-19)

**Decision** (2026-12-19). When a database has `shadow: true` (and `spec.storage.shadow` is set),
every member carries its shadow, replicas included, in sync and async mode alike: the members stay
interchangeable, and a promoted replica already has the shadow the primary had. Each member gets its
own shadow PVC, sized by `spec.storage.shadow`, so shadow storage grows with `replicas + 1`. This
supersedes, for the per-member layout, the 2026-12-05 decision that replicas carry no shadow
([Decisions on seeding](#decisions-on-seeding-2026-12-05)). Two alternatives were weighed and
dropped: a shadow on the primary only, standalone or async, and none with sync replicas (the
replicas being the redundancy); and the shadow kept for standalone instances only.

**Phase 0: confirmed against 4.0.3 and 5.0.4 (2026-12-19)**, in Docker containers laid out like
Kubebird's pods (data at `/var/lib/firebird/data`, shadows at `/var/lib/firebird/shadow`, a shared
volume for async mode's archive), in sync and in async mode, with a throwaway `shadow/phase0.sh`. On
the primary, three databases, each with `CREATE SHADOW 1` and published; the primary stopped and the
databases copied raw onto the replica's volume, each installed a different way, with embedded tools
as the seed script runs them; then rows written on the primary (1000 rows of 1500 bytes each, to
touch many pages). All four runs behaved the same.

- **A: the shadow file copied too**, from the stopped primary to the replica's shadow volume at the
  same path, then `gfix -replica read_only`: succeeds, `RDB$FILES` keeps the shadow.
- **B: the shadow created on the replica**, by `gfix -kill` (failing with status 1 as before), an
  embedded `CREATE SHADOW 1 '<path>'`, then `gfix -replica read_only`: succeeds, the shadow is
  created locally from the copy.
- **C: `CREATE SHADOW` after `gfix -replica read_only` is refused** ("attempted update during
  read-only transaction", SQLSTATE 42000 on 4.0.3, 25006 on 5.0.4), even embedded as SYSDBA. So a
  replica's shadow must exist before the copy becomes a replica.
- **Replicated changes reach the replica's shadow**, in both modes and with either A or B: after
  the writes, a copy of each replica's shadow file, activated with `gfix -activate`, held every row
  (1003 of 1003), and was itself in replica mode (`MON$REPLICA_MODE` 1). A shadow mirrors page
  writes, whoever makes them, the replication apply included.
- **A promotion keeps the shadow.** After `gfix -replica none`, `RDB$FILES` still lists it, and a row
  written on the promoted database was in its activated shadow.

**The seed creates the replica's shadow (B), rather than copying the file (A)** (decided
2026-12-19). B writes the shadow on the replica's own disks, while A would send the shadow file
through the exec relay too, doubling the transfer and the primary's hold (section 4). It adds the
`CREATE SHADOW` to `replicaSeedScript` between `gfix -kill` and `gfix -replica read_only`, made
rerunnable the way `restoredShadowScript` is (`CREATE SHADOW` only when `RDB$FILES` has no
shadow 1), since a container stopped after it would otherwise fail with "Shadow 1 already exists"
on its next start. It belongs to step 1 of the failover work.

**Built on 2026-12-22** (`replicaShadowFunction`, see [replication.md](replication.md), "Seeding").
Building it found one more thing, confirmed against 4.0.3: **a seed over a stale shadow file keeps
it.** A replica seeded again (a reseed, or a member's ordinal reused while its old shadow PVC
survived) has the previous copy's shadow file at the path the new copy still names in `RDB$FILES`,
and that copy's first attach takes the file for its shadow, with no error. The guarded `CREATE
SHADOW` then finds shadow 1 and does nothing, so the replica runs on a shadow as old as the earlier
copy: an activated copy of it held 500 rows of 1001. The seed script removes that file before moving
a fresh copy into place; with it removed, the shadow was created anew and held every row on 4.0.3
and 5.0.4.

Not checked: a replica whose shadow PVC is lost after seeding (the server drops a shadow whose file
is missing on first open, section 4's Phase 0, so it would run without one until reseeded), and
enabling or disabling `shadow: true` on a database that already has replicas.

### Fencing (decided 2026-12-19)

**The problem.** A primary that isn't ready isn't necessarily stopped. On a node cut off from the
cluster, the control plane marks its pods not ready, but Firebird keeps running and committing for
any client that still reaches it: connections opened before the promotion, and clients using the
pod's IP rather than the `<name>` Service, which moving the role label doesn't redirect. Phase 0
(above) showed the consequences: in sync mode the two primaries diverge, and the old one's
replication to the other replicas only stops because the promoted database refuses it first, which
depends on the order Firebird pushes in; in async mode the old primary keeps archiving segments into
every replica's source directory, and the replicas apply them (same GUID, sequences continuing),
then skip the new primary's, which restart at 1: a silent mix of both histories. And the
missed-changes reseed (section 5) would act on the old primary's `replication.log` errors and undo
the promotion.

**Decision** (2026-12-19): the primary fences itself, with an epoch check on the archive path as an
extra lock in async mode.

- **Self-fencing, both modes.** The primary pod gets a sidecar that renews a
  `coordination.k8s.io` Lease every few seconds. When it can't renew for a time T, safely shorter
  than `failover.after` (half of it, for instance), it stops the server (below). The operator promotes
  only once the Lease has gone unrenewed for longer than T plus a margin, judged by the Lease no
  longer changing over that time, not by comparing its timestamps, so clocks that differ between
  nodes don't matter. By the time a new primary exists, the old one has already stopped itself:
  the guarantee comes from timing, as in Patroni's leader key. The stop must be clean, not a kill:
  in async mode a stopping primary archives its current segment (failover's Phase 0, where
  force-deleting the pod still let it archive), so the writes it committed before fencing reach
  the replicas, and the promotion applies them like any pending segment.
- **Fencing stops the pod's server, and keeps it stopped** (decided 2026-12-19): when the sidecar
  can't reach the API server, the primary stops serving altogether, dropping every open connection,
  rather than only its databases being shut down. The pod can't be deleted from a node cut off from
  the API server, and a container that exits is restarted by the kubelet within seconds
  (`restartPolicy: Always`), so the Firebird container's command becomes a wrapper: it starts the
  server only once the sidecar has renewed the Lease, and on the sidecar's signal (a file in a
  shared `emptyDir`) stops it cleanly and waits, serving nothing, until the sidecar renews the Lease
  again. The operator moves the Lease's holder to the promoted member, so after a promotion the old
  primary's sidecar finds itself no longer the holder and stays fenced; after a partition shorter
  than `failover.after`, with no promotion, it renews and the server starts again. A primary that
  restarts, or wakes from a freeze, never serves without a fresh Lease.
- **Failsafe for an API server outage** (decided 2026-12-19, after Patroni's failsafe mode): a
  sidecar that can't reach the API server doesn't fence at once. It calls every replica's sidecar
  directly, over the pod network, every few seconds, and the primary keeps serving only while every
  replica confirms within T; one that doesn't answer (a replica down counts) and the primary
  fences. Confirming is a promise: a replica that confirmed refuses to be promoted for a window W,
  longer than T, after its last confirmation, and a promotion starts at the candidate's sidecar,
  which turns it down within that window. Without that promise a partial partition would break it:
  a primary cut off from the API server but not from a replica keeps serving on that replica's
  confirmation, while the operator, which still reaches the replica, promotes it. With it, no
  replica can be promoted while the primary serves, and once the primary fences, the confirmations
  stop and promotion is possible again after W. Each side measures its own elapsed time, so clocks
  don't matter. A standalone instance, or one with `failover.enabled: false`, has no failover, and
  so no sidecar and no fencing: an API server outage never stops it.
- **T and W come from the probes** (decided 2026-12-19): T is the readiness probe's failure window
  (period times failure threshold), W the liveness probe's. The primary counts T from when it sent
  each confirmation request, never later than the replica's confirmation, and fences at most T
  after the oldest confirmation of its last complete round, then takes the server's stop time to
  stop; so W must exceed T by at least that stop time, and the liveness window must be the longer
  one by that much (3 x 10s readiness and 6 x 10s liveness would do). If the probes' timing becomes
  configurable, a validation rule enforces it. T is well below `failover.after`, as fencing needs.
- **The primary's sidecar finds the replicas through CoreDNS** (decided 2026-12-19): it resolves
  each replica's name in the headless Service from the replica list it already mounts. CoreDNS
  keeps answering from what it last loaded while the API server is down, and no pod is rescheduled
  meanwhile, so the addresses don't go stale. Any DNS failure counts as that replica not answering,
  so the primary fences (decided 2026-12-20): CoreDNS unreachable, a lookup timing out, or a name
  not resolving, as when a CoreDNS pod restarted during the outage can't load anything. It only
  matters during an API server outage; while the API server answers, the Lease is enough. Considered and dropped: the replicas' pod
  IPs in the primary's `hostAliases` (part of the pod template, so every new replica IP would
  restart the primary), and the sidecar's own cache of them, from a watch on the replica pods kept
  in an `emptyDir` (no CoreDNS dependency, but more code and RBAC on pods); CoreDNS was kept.
- **The operator stops the old primary too**, when it can reach it (deleting the pod, or `gfix
  -shut`): a best effort on top of self-fencing, since in a partition it can't.
- **Epoch check, async mode.** At each promotion the operator writes a new epoch to the replication
  volume, and the primary's archive script refuses to ship a segment when its own epoch is older.
  It covers what timing can't: a primary frozen rather than cut off (a paused VM, a stalled node),
  which can wake after the promotion and commit before its sidecar notices the lost Lease. In
  async mode the archive script runs once per segment and is the only way into the replicas, so a
  late segment never reaches them. Sync mode has no such hook in Firebird; it relies on
  self-fencing alone.
- **The missed-changes reseed ignores a member that doesn't hold the role**, as step 2 already says.

**Archiving with the replication volume unreachable** (decided 2026-12-19). Segments, the open one
included at a fencing stop, are archived to the replication volume; when it can't be reached, the
archive command puts them in a spill directory on the primary's data PV instead, and they are moved
to the replication volume once it's back. The archive command then always succeeds at once, which
also removes what an unavailable replication volume costs today (section 4, "Async mode"): commits
paying the archiver's retries once per waiting segment, 5.0 logging each retry, and replication
stopping past `journal_segment_count`. Its consequences:

- The spill directory sits on the data PV outside Firebird's `journal_directory`, and keeps the
  order: while anything waits in it, new segments go there too, and they are moved oldest first,
  since replicas apply segments only in sequence.
- The copy to the replication volume runs under a timeout: an unreachable NFS volume tends to hang
  (a hard mount) rather than fail, and a hung archive command holds every commit. Done ahead of
  failover on 2026-12-21, for every access to the volume (see "The hung replication volume,
  fixed").
- (Built on 2026-12-26 in the firebird container instead: see "The spill directory, in async mode" in
  [replication.md](replication.md).)
  The fencing sidecar moves the spilled segments, on a timer: the archive command only runs when a
  segment is archived, so an idle database would never drain them.
- `async.maxPendingSegments` caps the spill directory, keeping its documented meaning (segments
  waiting on the primary's volume; past it, the replicas are reseeded), so a long outage can't fill
  the data PV.
- The epoch check covers the move too: segments still spilled at a promotion are never delivered,
  since applying them after the new primary's would mix the two histories. They are the writes the
  old primary still holds, and a reason to keep its PVC (still open, see "Promotion: design").

Rejected: the operator stopping the old primary as the only fencing (it can't reach a partitioned
node; force-deleting a pod only removes it from the API server); fencing through storage (with one
StatefulSet per member the new primary runs on its own PVC, so the old one's ReadWriteOnce volume
stops nothing); and a NetworkPolicy isolating the old primary (enforced on the old pod's node,
which a partition may keep from getting it, and only with network plugins that support it).

**Phase 0: confirmed against 4.0.3 and 5.0.4 on Kind (2026-12-20)**, on a cluster of a control
plane and three workers, with the NFS server of the e2e suite for the replication volume (a hard
NFS 4.0 mount, `timeo=600,retrans=2`) and an async `Instance` of two replicas per version, the
primary and each replica on its own worker, set up by the operator, which was then stopped, and the
steps run by hand. The scripts (`fence/lib.sh`, `fence/fbchecks.sh`) lived in the session
scratchpad. Both versions behaved the same, except where noted. The checks cover what Firebird and
Kubernetes do; the sidecar's own logic (the epoch check, the spill directory's order, the failsafe
protocol) has no behaviour of theirs to confirm, and is left to step 3's unit tests.

- **Firebird archives the current segment when the last attachment detaches**, whatever
  `journal_archive_timeout` says (600 seconds here): each short `isql` session, alone on the
  database, had its rows archived and applied at once. A segment only stays open while an
  attachment is held, as in production.
- **A clean stop archives the open segment.** With an attachment held, rows committed stayed in
  the open segment (the replicas still lacked them 30 seconds later); `SIGTERM` to `fbguard` (the
  image runs `tini`, `entrypoint.sh`, `fbguard`, then `firebird`) archived it, and both replicas
  applied every row. So the wrapper stops the server by signalling `fbguard`, and the writes made
  before fencing reach the replicas. The container then exits, and the kubelet restarts it with a
  growing backoff: the wrapper must keep the container running while fenced, as decided.
- **A replication volume that hangs stops the primary, as the archive script stands today.** With
  the primary's node cut off from the NFS server (iptables), the archive script hung in its first
  listing of the replication volume (state `D`, with no timeout of its own), and Firebird waited on
  it: the detach that started the archiving didn't return within 90 or 200 seconds, and new logins
  failed (4.0.3: "I/O error during lock operation" on `security4.fdb`, after a second) or hung
  (5.0.4: still waiting at 60 seconds). The database was unavailable for as long as the volume
  hung. The 2026-12-12 Phase 0 ("Async mode") only saw a volume that failed at once, which Firebird
  retries harmlessly; a hanging one is the case its findings missed. This is a defect of the async
  mode already built (still unreleased: 0.5.0 has no replication), not only of failover. Fixed on
  2026-12-21, ahead of failover: see "The hung replication volume, fixed" below.
- **NFS waits are killable.** `timeout 5 cp` to the hung volume returned after 5 seconds (status
  124), `SIGTERM` being enough: the kernel waits on NFS in a killable state. Killing the hung
  archive script made Firebird log `Unexpected result (36608)` and run it again at once, which hung
  again. So an archive command that bounds every access to the replication volume with `timeout`,
  and spills to the data PV past it, keeps the database available; the spill directory decided
  above needs exactly that, its first listing included.
- **Recovery is clean.** Once the NFS server was reachable again, the pending archive went
  through, commits took a second, and the replicas held every row, with no gap.
- **A node cut off from the API server.** In Kind the kubelet reaches the API server over IPv6,
  through the control plane's name, so both paths had to be dropped. About 60 seconds after, the
  node went `Unknown`, the primary pod not ready, and its endpoint in the `<name>` Service not
  ready; about 5 minutes after that, taint-based eviction set the pod's `deletionTimestamp`, which
  the kubelet never learned of: the container kept running throughout, and a replica on another
  node could still connect to the primary's pod IP. That is the split fencing guards against:
  clients through the Service are moved away, direct connections aren't. The pods on the cut-off
  node lost the API server too, by timing out rather than failing, so the sidecar needs short
  timeouts. Once the node was reconnected, the kubelet stopped the evicted pod within seconds and
  the StatefulSet recreated it on the same node (Kind's storage is bound to its node), so a
  returning old primary restarts, and its wrapper must not serve without the Lease.
- **CoreDNS during an API server outage** (the `kube-apiserver` manifest moved out of the control
  plane node): for the 60 seconds checked, CoreDNS kept resolving the replicas' names in the
  headless Service, the pod network kept working between nodes (TCP to port 3050 from the primary
  to both replicas), and the kubelets left every pod running. CoreDNS containers restarted during
  the outage served nothing ("Plugins not ready: kubernetes"): lookups failed at once, not by
  timing out, so the primary fences, as decided. Kind runs both CoreDNS pods on the control plane
  node; on any cluster, losing the node(s) running CoreDNS during an API server outage fences every
  primary.

Not checked: the sidecar itself (there is none yet), a cluster with CoreDNS spread over several
nodes, and an outage longer than a few minutes.

**The hung replication volume, fixed (2026-12-21).** `asyncArchiveScript` now runs every access to
the replication volume as a command of its own under `timeout -k 1`: the listing of the archive root
(`find`, where the glob was), the marker and existing copy checks (`test`, where the builtin was),
the deletion of a scaled-away replica's directory, and the rename, 2s each; the copy of a segment,
30s. A timed out access exits the script with status 1 (Firebird's `Unexpected result (256)`, which
`transientAsyncLogError` already drops) rather than reading as a missing file, since a marker check
read as false would skip the replica and report the segment archived. The timeout is short because,
as section 4 found, every commit pays the archiver's time once per waiting segment. It only bounds
the hang: the spill directory, still part of failover's step 2, is what makes the command succeed
while the volume is away. Confirmed on Kind against 4.0.3 and 5.0.4 with the e2e spec (the node cut
off from the NFS server by an iptables rule on port 2049):

- With the old script, the first commit in a new session hung past 2 minutes (4.0.3), as Phase 0
  found.
- With the new one, five commits, each in a session of its own, took 2.2s, then 6.2, 8.2, 10.2 and
  12.2s, on both versions: one 2s timeout per waiting segment, as predicted. Firebird (4.0.3) retried the
  command every 2s meanwhile, logging each failure.
- **Firebird retries a failed archive command only while the database is attached** (seen on
  4.0.3): the retries stopped with the last session's detach, and the five waiting segments stayed
  in the primary's journal directory for the 8 minutes the spec then waited, the replica missing
  their rows while still `Streaming`. They were shipped, in order and with no gap, once sessions
  attached again (a commit on every poll), on both versions. This holds for any failed archive
  command, not only a hung one, and is what the fencing sidecar's timer is for: an idle database
  would never drain them.
- After reconnecting, the replica held every row after about 3.5 to 4 minutes, the hard mount's
  `timeo=600` included, with no reseed and no primary restart.

Async mode has never been released (0.5.0 has no replication), so the change reached no user; on a
cluster running a build from `main`, the new script, hashed into the primary's pod template through
the `<name>-replication` Secret, restarts each async primary once, without a reseed.

**The sidecar has an image of its own, versioned apart from the operator** (decided 2026-12-19):
the Firebird image has no client for the API server, so the sidecar is a Go program, built from
this repository (`cmd/fence`, for instance) into its own image (`quay.io/kubebird/fence`, for
instance), which the release workflow publishes only when the sidecar's code changes. The sidecar's
image is part of the pod template, and the replicas carry a sidecar too (for the failsafe's
confirmations), so a new sidecar version restarts the primary and every replica once ("pod template
changes restart pods"; in sync mode, the replicas are reseeded too); an operator upgrade that ships
none restarts nothing. The cost is a second image in the release pipeline, and a compatibility
contract: an operator must work with the sidecar version already running (the Lease, the epoch file
and the confirmation protocol). Considered and dropped: the operator's own image with a subcommand
(every operator upgrade would restart every Firebird pod, and in sync mode reseed the replicas, each
seed holding the primary for the whole copy); the operator's image switched only when the pod
restarts anyway (no second image, but older operator images kept pullable and a wider compatibility
window); and the logic in the Firebird container (an init container copying it in changes the
template just the same, and the image has no HTTP client).

**The sidecar is a native sidecar** (decided 2026-12-20): the first of the pod's init containers,
with `restartPolicy: Always` (beta and on by default since Kubernetes 1.29, GA since 1.33). The
kubelet starts it before the other init containers and keeps it running for the pod's life, so it
renews the Lease through the init containers' holds (the seed's, section 4), which a regular
container, started only once every init container is done, would miss; a startup probe passing once
the Lease is renewed holds the Firebird container back until then, though the wrapper still checks,
since it alone stops and holds the server while fenced. On deletion it stops after Firebird. This
makes Kubernetes 1.29 the minimum, a first for the project: documented in the README, and declared
as the Helm chart's `kubeVersion`.

**The sidecar's image is built and published on its own** (decided 2026-12-20): a dedicated
Makefile target builds it, and CI publishes it only when its code changes, under a tag of its own.
Decided and built on 2026-12-26, after the operator's release workflows
([release.md](release.md)): a tag such as `fence-1.0.0` runs a release workflow of its own,
publishing `quay.io/kubebird/fence:1.0.0` (the operator's `release.yml` only matches plain
`X.Y.Z` tags, so neither starts the other); a push to `main` touching the sidecar's paths publishes
its `:dev`; the operator names the sidecar version it runs in a constant, so a sidecar release is
cut before the operator release that starts using it. `release.md` is updated with the change.

**The sidecar's identity is a ServiceAccount per instance** (decided 2026-12-20). A ServiceAccount
is set per pod, so the sidecar has its pod's; the Firebird pods, which run as the namespace's
`default` today, get `<name>-firebird` instead, created by the operator with a Role allowing only
that instance's Lease (`resourceNames`) and a RoleBinding. Granting the Role to `default` was
dropped: every other pod running as `default` in the namespace could renew or take the Lease and
hold off fencing. The pods set `automountServiceAccountToken: false`, and a projected token volume
is mounted into the sidecar alone, keeping the token out of the Firebird container. To create the
Role, the operator must hold the same Lease permissions in each watched namespace (RBAC's
escalation rules), and create ServiceAccounts, Roles and RoleBindings there: new RBAC markers and a
regenerated Helm chart.

**The confirmation calls are authenticated with a key per instance** (decided 2026-12-20). Both
directions need it: a forged request to a replica holds off a failover (it keeps refusing
promotion), and a forged answer to the primary keeps a cut-off primary serving while the operator
promotes the real replica, which never confirmed: two primaries. And it must work without the API
server, since the calls only happen while it's unreachable. The operator generates a random key
into a Secret, `<name>-fence`, owned by the `Instance` (it holds no user data), mounted into the
members' sidecars only. Each request carries the sender, the target, the sidecar's boot ID (random,
drawn at start) and a counter, signed with an HMAC of the key; a replica remembers the last counter
per boot ID, so a captured request can't be replayed. Each answer signs the request's values with
the replica's pod name and UID, so it can't be replayed or given by another pod. No clock,
certificate or API call is involved, and a Secret mounted as a volume can be rotated without
changing the pod template. A NetworkPolicy allowing the sidecar's port only from the instance's own
Firebird pods was planned on top of it, and left out on 2026-12-26: it would have to allow 3050 from
everywhere, undoing a user's own policy ("The failsafe in the pods" in
[replication.md](replication.md)). Dropped: mutual TLS with a per-instance CA (certificates can't be
renewed during an API server outage, and one expiring in it would fence every primary), and the
pods' ServiceAccount tokens (a TokenReview needs the API server; verifying them offline means
caching the cluster's signing keys).

**Still open:** the probes' timing, which sets T and W, fixed by Kubebird ([Open questions
answered](#open-questions-answered-2026-12-19)), its values chosen in step 2.

### Open questions answered (2026-12-19)

The maintainer answered five of failover's open questions on 2026-12-19.

- **Async replicas after a promotion**: every replica applies every pending segment first, then its
  `{GUID}` apply state is reset, so it follows the promoted database's segments from sequence 1
  (Phase 0 above showed the reset correct only in that case). A replica that can't apply them all
  (a segment missing) no longer holds what the promoted database holds, and is reseeded.
- **An unreachable old primary**: the probes decide whether it's unreachable. Its member and its PVC
  are kept for as long as it is; its segments still spilled at the promotion are never delivered
  (the epoch check, see [Fencing](#fencing-decided-2026-12-19)), so when it's back the member is
  removed and its PVC kept, with those writes, for manual recovery. A fenced old primary's server
  is held stopped, so its readiness probe never passes again: it is back once its sidecar reaches
  the API server again (decided 2026-12-20). The operator doesn't learn it through a readiness
  probe on the sidecar (decided 2026-12-20): a pod is ready only when every container is, native
  sidecars included, so a probe tied to the API server would take a primary the failsafe keeps
  serving out of the `<name>` Service. Instead each member's sidecar renews a Lease of its own
  (decided 2026-12-20), and the operator sees an old primary back when its Lease is renewed again.
  It needs only the kind of permission the sidecar already has, the instance's Role listing every
  member's Lease by name (updated as members come and go); annotating its own pod was dropped, since
  it needs RBAC on pods and would let a compromised sidecar set the role label the Services select
  on. The new-named replica that restores `spec.replicas` waits for the old member to go
  (decided 2026-12-20), so the instance runs one replica short meanwhile. An old primary that never
  comes back (a node lost for good) keeps it short until an administrator acts: deleting the lost
  node's `Node` object lets the pod be recreated elsewhere, where storage allows it, and its sidecar
  then reaches the API server; with storage bound to the lost node, the old member must be removed
  by hand. Both are documented for users, with no field or annotation of their own (decided
  2026-12-20), in step 3's write-up.
- **A failure during an operation** (an upgrade, a seed, a backup): the operation is rolled back and
  a failed state recorded; the next reconcile tries again, up to five attempts in all, after which
  it stays failed until the spec it follows changes again (`spec.version` for an upgrade). In the
  rolling upgrade a rollback is only possible before the switchover: once the temporary member on
  the new version is the primary, it keeps the role (as decided in "Promotion: design"), and a
  failure of that member waits for it to be ready again rather than going back to the old version.
  This also answers the rolling upgrade's open `UpgradeFailed` retry question (TODO.md).
- **Switchover on request**: none. Users get no `promote: <pod>` field; a promotion follows the
  primary becoming unreachable (a node lost, the pod gone for longer than `failover.after`). The
  operator still runs switchovers itself, for the rolling upgrade and for enabling replicas on a
  legacy instance. A pod deleted, or evicted by a drain, is usually recreated within
  `failover.after`: a restart, with its downtime, not a switchover.
- **The probes' timing** is fixed by Kubebird, with no spec field: T and W (fencing's readiness and
  liveness failure windows) always come from it, so no validation rule is needed. Its values, the
  liveness window longer than the readiness one by at least the server's stop time (3 x 10s and
  6 x 10s, for instance), are chosen in step 2.

## 7. Tests

The unit tests cover `replication.conf` rendering for the primary in sync mode, the Firebird 3
refusal, and the replica pod labels kept out of `firebirdPodSelector` (`instance_replication_test.go`,
`instance_replica_test.go`); the exec relay (`TestExecRelay`) and seeding
(`instance_replica_seed_test.go`, `instance_replica_seed_driver_test.go`); and `replication.conf`
rendering in async mode, for the primary and the replica (`TestAsyncReplicationConfig`,
`TestReplicaReplicationConfig`). envtest covers the CEL rules; the replica StatefulSet, the `-ro`
Service and the PVC retention policy are covered by fake-client unit tests and the e2e spec instead.
The replication PVC's mounts and lifecycle in async mode are covered by fake-client unit tests
(`TestMutateStatefulSetAsyncReplication`, `TestReconcileReplicationPVC`) and the async e2e spec,
rather than envtest.

The e2e plan started with `instanceReplicationSpecs` for sync mode only, on 4.0.3 and 5.0.4, since it
needs no extra infrastructure, while async mode needs an RWX StorageClass that Kind doesn't have: the
choice was envtest only, or an NFS provisioner deployed in Kind if async needed e2e coverage. The
maintainer chose NFS in Kind, and `instanceAsyncReplicationSpecs` was added on 2026-12-13. The sync
spec covers everything planned: an Instance created with one replica, with the primary and the
replica waiting to be ready; two replicas ready with the primary, by scaling from 1 to 2 rather than
creating with 2; rows inserted on the primary and read through `<name>-ro`; DDL (a new table)
replicated; writes on the replica refused; a regular user from `authentication` logging in on a
replica; a database added and seeded, then removed and dropped from every replica; scaling 1 → 2 → 0
with the PVCs cleaned up. In sync mode only, a replica's pod is deleted under writes, removed from
the primary while commits carry on, and reseeded once it's back (passing on 4.0.3 and 5.0.4 on
2026-12-05). Finally, an in-place major upgrade from 4.0.3 to 5.0.4 checks that the replicas are
reseeded (on the 4.x legs only; passing on Kind on 2026-12-05).

## Still open

One item remains open: failover (section 6), designed on 2026-12-19 (one StatefulSet per member,
roles following pods, promotion once the primary has been unreachable for
`spec.replication.failover.after`), its Phase 0 done the same day; fencing decided the same day, its
Phase 0 run on 2026-12-20, which found that a replication volume that hangs stops an async primary
in the async mode already built, still unreleased (fixed on 2026-12-21); five more questions answered the same day ([Open questions
answered](#open-questions-answered-2026-12-19)). Shadows go to every member, decided and confirmed
the same day ([Shadows on every member](#shadows-on-every-member-decided-2026-12-19)). The role
labels (section 2) were done on 2026-12-19, in the pod templates. Scheduled backups taken from a
replica, open until 2026-12-19, are done (section 5, [Scheduled backups from a
replica](#scheduled-backups-from-a-replica-2026-12-19)).
