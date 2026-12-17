# Read-only replicas: research and design log

How Kubebird's replication came to be: the Firebird behaviour it relies on, each point confirmed
against the 4.0.3 and 5.0.4 images (with dates, and the "Phase 0" experiments run before each part
was built), the designs considered and rejected, and the maintainer's decisions ("user decision").
It's a dated working log, kept as written: a later entry can supersede an earlier one (e.g. seeding
first planned with `nbackup` and a `gfix` shutdown, then built with both pods held in init
containers). What the code does today is in [replication.md](replication.md); unchecked items are
still open. Code comments refer to its numbered sections ("section 4") and to "Phase 0" and
"Async mode".


Add read-only replicas of an `Instance` using Firebird's built-in replication (Firebird 4.0+). Scaling
the current StatefulSet won't work: Firebird has no shared-storage clustering, so each replica needs
its own copy of every database, kept up to date by the primary.

Decisions so far (user):
- Replicas live in the same `Instance` (`spec.replicas`), not in a separate `Instance` with
  `spec.replicaOf`.
- Replication stays local to the cluster: no S3 transport (user decision, replacing the earlier
  `transport: s3` plan with `mc`). Journal segments and seeds move over the network (sync), a shared
  RWX volume (async) or the operator's exec relay (seeding without RWX), never through a bucket.
- In sync mode, an unreachable replica is removed from the primary's `replication.conf` and
  recreated (reseeded) once it can be.
- The security database is replicated too, if Firebird supports publishing it.

Background, per the Firebird 4.0 docs. Confirm every point against the 4.0.3 and 5.0.4 images before
relying on it, as the rest of the repo does:
- Replication is configured per database in `replication.conf` (in the Firebird root, like
  `databases.conf`). On the primary: `journal_directory`, `journal_archive_directory`,
  `journal_archive_timeout`, optionally `journal_archive_command` (async), or
  `sync_replica = user:password@host:db` (sync). On a replica: `journal_source_directory` (async).
  Check `disable_on_error` and what it does to the primary when a replica fails.
- On the primary, each database must be published:
  `ALTER DATABASE ENABLE PUBLICATION; ALTER DATABASE INCLUDE ALL TO PUBLICATION;`.
- A replica must start from a physical copy of the primary (`nbackup` level 0, which keeps the
  database GUID; a `gbak` restore does not), restored and then switched with `gfix -replica read_only`.
  Check whether `nbackup -r -seq` is needed to keep the replication sequence.
- DDL is replicated as well as data (confirm).
- Firebird 3.0 has no replication: refuse it in `status.error` when the major version is < 4,
  like the downgrade refusal in `reconcileMajorUpgrade`.

Already confirmed:
- [x] `nbackup` to stdout: only a local `nbackup -B 0 <db> stdout`, run inside the primary's Firebird
      container (e.g. over exec), streams. `fbsvcmgr -action_nbak -nbk_file stdout` exits 0 and
      records a level 0 in `RDB$BACKUP_HISTORY` but silently loses the data, and remote `nbackup` is
      refused ("nbackup needs local access to database file"). See the S3 section. The exec relay
      (seeding without RWX) relies on this.
- [x] Sync replication, confirmed against 4.0.3 and 5.0.4 with two containers (2026-11-30):
  - `/opt/firebird/replication.conf`, one `database = <path> { sync_replica = SYSDBA:<pw>@<host>:<path> }`
    block per database, works. It's read when the database is attached, so with no attachment left a
    change applies without a restart; while any attachment holds the database it doesn't.
  - `ALTER DATABASE ENABLE PUBLICATION; ALTER DATABASE INCLUDE ALL TO PUBLICATION` over the server
    (`isql localhost:<path>`) publishes a database. Rows and DDL (`CREATE TABLE`) replicate; writes
    on a `gfix -replica read_only` replica fail ("attempted update during read-only transaction").
  - Seeding with `nbackup -B 0 <db> stdout` from the running primary, `nbackup -R` + `gfix -replica
    read_only` on the replica, works.
  - **Unreachable replica** (defaults `disable_on_error = true`, `report_errors = false`): the commit
    succeeds (after ~5s on a DNS failure), the error goes to the primary's
    `/opt/firebird/replication.log`, and replication of that database is disabled until the database
    is next attached afresh. Changes made meanwhile never reach the replica: once replication resumes,
    the replica silently lacks them (an `UPDATE` of a missing row logs nothing). So any sync error
    means that replica must be reseeded, and a replica seeded while the primary stays attached isn't
    replicated to until the primary is re-attached (e.g. restarted), losing what changed in between
    unless writes are paused (inferred from the above, not tested on its own).
  - Security database: publishing it over the server fails ("no permission for remote access to
    database security.db", by alias or path, `RemoteAccess = false`); embedded `isql` with no server
    running publishes it, so `security-database-init` would have to. Its sync replication works
    (a user created on the primary logs in on the replica), but needs `RemoteAccess = true` on the
    replica's `security.db` alias, since `sync_replica` connects remotely.
  - The image's entrypoint exits 1 on a read-only replica security database when
    `FIREBIRD_ROOT_PASSWORD` is set ("attempted update during read-only transaction" while changing
    SYSDBA's password), so replica pods must not set it: SYSDBA's password reaches them through the
    replicated security database.

Still to confirm against the 4.0.3 and 5.0.4 images:
- [x] What sync replication does to the primary when a replica is unreachable (block commits, fail
      them, or disable that replica and carry on, see `disable_on_error`), and how Kubebird can
      detect it (`replication.log`, a monitoring table, a failed commit), so it can apply the
      remove-and-recreate decision above. Decision: use a liveness and a readiness probe to check if primary or replica is not reachable. 
      Done on 2026-12-05 through the primary's `replication.log` (section 5, a7f1638); the probes
      only route clients (`<name>-ro`), they can't tell a replica missed changes.
- [x] Whether the security database can be published. If not, replicas get users another way (see
      section 3). Decision: publish security database

## Transport: local only

Firebird moves replication data as files: async journal segments are written into an archive
directory on the primary and read from a local `journal_source_directory` on each replica, and a
replica's seed is an `nbackup` level 0. The primary and replicas normally run on different nodes, and
a ReadWriteOnce volume can only be mounted on one node at a time (that would force every replica onto
the primary's node, so one node failure takes out all of them). Without S3 (user decision), the only
way to share files across nodes is a ReadWriteMany volume, so async mode requires an RWX StorageClass
(many clusters, Kind's default included, have none, and NFS adds latency and a single point of
failure); sync mode needs nothing extra:

| Mode | Journal segments | Seeding | Requires |
|---|---|---|---|
| `sync` (default) | None: the primary pushes each change to replicas over the network (`sync_replica`) | The exec relay | Nothing extra; every commit waits on the replicas |
| `async` | Shared archive directory on the `<name>-replication` RWX PVC | The same PVC | An RWX StorageClass |

Seeding in sync mode: the operator relays the seed over exec (`nbackup -B 0 <db> stdout` on the
primary piped into an exec on the replica). No new infrastructure, but every byte goes through the
operator, so document a size limit. A Kubebird agent sidecar (a small read-only HTTP server in the
primary pod, built from the operator image, serving the archive and seed directories) is a later
option that would remove the RWX requirement from async mode and the relay's size limit, at the cost
of a new component to build, secure and version.

## 1. API (needs sign-off: diverges from the README sample)

- [x] Agree on the spec shape, then update the README sample (user decisions: `replication.storage`
      defaulting to `storage.primary`, `archiveTimeoutSeconds`, `mode` immutable while `replicas > 0`,
      at most 8 replicas):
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
- [x] Add `spec.replicas` and `ReplicationSpec` to `api/v1/instance_types.go`, with CEL rules: `async`
      only with `mode: async`, and required (with `storage`) when `mode: async`; `replicas > 0`
      refused on Firebird 3 by CEL when `version` starts with `3.`, and at reconcile time from
      `status.firebirdVersion` (a tag like `latest` isn't known to CEL). Then run `make manifests generate`.
- [x] Add `status.replicas` as the number of streaming replicas, and the per-replica list as
      `status.replication.replicas[]` (`name`, `state`: Pending/Seeding/Streaming/Failed,
      `databases`, `message`, optionally lag), next to `status.replication.publishedDatabases`
      (user decision: `status.replicas` must be an integer for the scale subresource,
      `+kubebuilder:subresource:scale:specpath=.spec.replicas,statuspath=.status.replicas`,
      so `kubectl scale instance` works; plus a `Replicas` printer column).

## 2. Primary side

Implemented for sync mode (`internal/controller/instance_replication.go`, e2e
`instanceReplicationSpecs`): `replication.conf` in the `<name>-replication` Secret with a pod template
hash, listing per database the replicas holding it or being seeded with it (`replicaTargets`),
database publication over exec recorded in `status.replication.publishedDatabases`, the
security database published by `security-database-init`, and refusals for async mode, a detected
Firebird 3 and SYSDBA passwords `replication.conf` can't hold. Not done: async (needs its own checks:
`journal_directory`, `journal_archive_directory`, the RWX PVC) and the role labels (below).

User decisions (2026-12-01), after the sync checks below:
- An unreachable sync replica: keep Firebird's defaults (`disable_on_error = true`, `report_errors =
  false`), so commits never fail, and have Kubebird reseed any replica the primary's
  `replication.log` reports an error for.
- Seeding in sync mode: accept a write outage on the primary for every seed (shut the database,
  copy it, restore it on the replica, bring it back online). Superseded on 2026-12-05 by the init
  container approach in section 4: a full primary outage per seed.

- [x] Render `replication.conf` for the primary: one `database = <path> { ... }` block per
      `status.databases` entry (plus the security database, if it can be published). Mount it via
      `SubPath`, like the aliases ConfigMap.
  - sync: one `sync_replica = SYSDBA:<password>@<replica pod DNS>/3050:<alias>` per replica. This
    puts the password in the file, so it has to come from a Secret, not a ConfigMap.
  - async: `journal_directory` on the primary PVC and
    `journal_archive_directory = /var/lib/firebird/replication/archive/<database>` on the
    `<name>-replication` RWX PVC (not owner-referenced, released on deletion like the primary PVC).
- [x] Hash the rendered file into a pod template annotation, like `sysdba-password-hash`. Firebird
      reads `replication.conf` when a database is attached, so a restart is the safe way to apply it.
      In sync mode the file lists the replicas, so scaling them, or removing and re-adding an
      unreachable one, restarts the primary: check whether that's acceptable, or whether a replica
      Service DNS name can stand in for per-pod entries.
- [x] Publish each database once (`ENABLE PUBLICATION` + `INCLUDE ALL TO PUBLICATION`) through the
      existing `isql`-over-exec path, and record it in status so it only runs once.
- [ ] Roles: deferred until failover (section 6): the replicas' own `app.kubernetes.io/component:
      firebird-replica` already keeps them out of the primary's Service and `firebirdPodSelector`.
      Label the primary pod `kubebird.github.io/role: primary` and replica pods
      `kubebird.github.io/role: replica`, and select on it in the `<name>` and `<name>-ro` Services.
      Keep it out of the StatefulSets' selectors (immutable) and pod templates (a change restarts the
      pod): patch it onto the pods directly, like the version label, and re-apply it whenever a pod
      is recreated (until then the Service has no endpoint for it). This makes failover a relabel.
      `firebirdPodSelector` (the scheduled-backup pod affinity) must keep matching the primary only.

## 3. Replica side

User decision (2026-12-01): keep the replicas in their own StatefulSet rather than scaling the
primary's. One StatefulSet would need per-pod PVCs (migrating every existing `<name>-primary`), branch
the pod setup on the ordinal, and restart every replica on any primary-only change, making the
primary's sync replication fail and the replicas need reseeding.

Implemented for sync mode (`internal/controller/instance_replica.go`, e2e `instanceReplicationSpecs`):
the `<name>-replica` StatefulSet (`Parallel`, a `data` volumeClaimTemplate with Delete/Delete
retention, no `FIREBIRD_ROOT_PASSWORD`, a `replica-seed` init container installing the seed, TCP
liveness and a readiness probe on `/var/lib/firebird/data/.kubebird-replica-seeded`, written by
seeding), the replica aliases
ConfigMap (`security.db` with `RemoteAccess = true`), the headless `<name>-replica` and `<name>-ro`
Services (selecting `app.kubernetes.io/component: firebird-replica`, not a role label), `spec.affinity`,
and one `status.replication.replicas` entry per pod. Users need nothing replica-side: the security
database is published, and replaced by seeding (section 4) before the replica's server starts. Not
done: async (`journal_source_directory`, the replication PVC).

- [x] Add a second StatefulSet, `<name>-replica`, with `replicas: spec.replicas`, the same image and
      version, and its own aliases ConfigMap (`security.db` with `RemoteAccess = true`). No SYSDBA
      Secret (no `FIREBIRD_ROOT_PASSWORD`, see above) and, in sync mode, no `replication.conf`: a sync
      replica needs none. Async's `replication.conf` (`journal_source_directory`) is in the async
      item below.
- [x] Copy `spec.affinity` into the replica StatefulSet's pod template too, as for the primary (user
      decision: a full `corev1.Affinity` passthrough, no anti-affinity generated by Kubebird).
- [x] Give each replica its own data PVC through `volumeClaimTemplates` (claim-by-name, as the
      primary uses, can't give each pod a different claim), with
      `persistentVolumeClaimRetentionPolicy: {whenDeleted: Delete, whenScaled: Delete}`.
- [x] async: superseded by the signed-off design ("Async mode" below): each replica mounts its own
      `archive/<pod>/` of the replication volume read-write (it deletes what it applied), and the
      archive script copies through a hidden `.tmp` file renamed into place, which replicas ignore.
- [x] Give replica pods `app.kubernetes.io/component: firebird-replica`, so `firebirdPodSelector`
      never matches them.
- [x] Add a `<name>-ro` Service selecting the replica pods, by their component label rather than the
      deferred role label (section 2), plus the headless `<name>-replica` Service for their DNS names.
- [x] Users: nothing to do replica-side, since the security database can be published (confirmed).

## 4. Seeding a replica

Plan for sync mode (user decision 2026-12-05: the init container approach below, replacing the
gfix shutdown decided in section 2). Async seeding is at the end of this section.

Done for sync mode (2026-12-05, all 7 commits below, pushed 2026-12-12): see CLAUDE.md,
section 11, for how it works. What's left is in section 5.

### Why not the agreed gfix shutdown

Section 2 records the decision to seed by shutting the database (`gfix -shut`), copying it,
restoring it on the replica and bringing it back online. Three problems:

1. The security database can't be shut over the server: it's published and replicated, but the
   primary refuses remote attachments to it ("no permission for remote access"), so `gfix -shut`
   can't reach it and nbackup can't attach to it over loopback either.
2. The primary restarts anyway: any `replication.conf` change restarts the primary pod
   (`replicationConfigAnnotationKey`), and Firebird only reads the file when a database is
   attached afresh. So adding a replica always means a restart, and writes between the copy and
   that restart would never reach the replica.
3. `nbackup -B 0` records a level 0 in `RDB$BACKUP_HISTORY`, so with
   `spec.backup.mode.incremental` the next scheduled run starts a new pool: a full backup per seed.

### Proposed design: both pods held in init containers while the operator copies

Use the restart the primary needs anyway as the copy window:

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

- Consistent copies without gfix: the primary's server isn't running yet, so a raw `cat` of every
  database file, the security database included, is consistent and keeps the database GUID. No
  `RDB$BACKUP_HISTORY` change either, which settles problem 3.
- No lost writes: the primary's server only starts once every target replica holds its copy, with
  `replication.conf` already listing them, so every later write replicates.
- The replica's security database is replaced too: its server never had the new files open, since
  they're installed by its init container.
- Survives an operator crash: the state lives in the pods (both init containers keep waiting), so
  the copy restarts on the next reconcile, skipping files already there with a matching checksum.
- Cost: while it copies, the primary serves nothing, reads included, for every database. That's
  wider than the write outage accepted in section 2. Escape hatch for a stuck seed: scaling
  replicas to 0 removes the primary's `replica-seed` init container.

### Phase 0: confirmed against 4.0.3 and 5.0.4 (2026-12-05)

Firebird checks run with Docker containers laid out like Kubebird's pods (relocated security
database, `databases.conf` with `RemoteAccess = false` on the primary and `true` on the replica,
`replication.conf` mounted read-only); the exec check on a throwaway Kind cluster. Sequence: primary
up with `test.fdb`, a shadowed `sh.fdb` and user `u1`, both databases published over the server;
primary stopped (the init container window), security database published embedded; every file
copied raw (`cat`) into the replica's volume, checksums compared; `gfix -replica read_only` embedded
on each copy; replica started, then the primary with a `replication.conf` listing the replica for
all three databases.

- [x] Raw copy plus embedded `gfix -replica read_only`: rows and DDL (`CREATE TABLE`) replicate, and
      writes on the replica fail ("attempted update during read-only transaction"). Replaces the
      `nbackup -R` path; no `RDB$BACKUP_HISTORY` row is written.
- [x] Security database, copied the same way: SYSDBA logs in on the replica with the primary's
      password, `u1` (created before seeding) logs in, and `u2` (created on the primary after
      seeding) logs in on the replica.
- [x] The entrypoint's `FIREBIRD_ROOT_PASSWORD` write on every primary start: nothing in the
      primary's `replication.log`, and after a second primary restart a new row and a new user `u3`
      still reach the replica.
- [x] Shadowed database (`CREATE SHADOW 1`, the default AUTO mode, as Kubebird creates it) copied
      without its shadow file: the first attach to the copy, whatever the tool (`gfix`, embedded
      `isql`), fails with "I/O error during open ... sh.shd" but drops the shadow, so an explicit
      `DROP SHADOW` can't run (it needs that attach). Use `gfix -kill` (Firebird's documented
      "drop unavailable shadows"), ignoring its exit status 1, then `gfix -replica read_only`, which
      then succeeds (`RDB$FILES` empty, `MON$REPLICA_MODE` 1) and must not fail. Rows replicate into
      it. Without that step the replica's server drops the shadow itself on first open, but the
      copy stays writable, since `gfix -replica read_only` failed.
- [x] Copied files must be chowned to `firebird` (uid 84): `cat >` writes them as root, 0644.
- [x] Exec relay: what was tested is the operator's own path, client-go's
      `remotecommand.NewSPDYExecutor` (as `execInPodOutput` uses), with two execs joined by an
      `io.Pipe`: `cat <file>` in pod A's still-running init container streamed into
      `cat > <file>.partial && mv` in pod B's still-running init container, through the API server.
      Exec into a running init container works (`PodExecOptions.Container` set to its name).
      1 GiB of random data arrived intact (sha256 matching) at 74-76 MB/s (single-node Kind, both pods on
      it, so a lower bound on overhead, not a real network), about 14s per GiB, with the relay's max
      RSS at 37 MB (nothing buffered). A source failing after 100 MiB makes the relay return an
      error, **but the destination's `cat` sees a clean EOF and the `mv` still runs**, replacing the
      good file with a truncated one: the replica side must never rename on EOF. The operator
      compares the sha256 of the `.partial` with the primary's and only then renames it.
- [x] Not part of seeding but relevant to section 5, a replica stopped while the primary keeps
      writing: the primary's commit takes ~5s and succeeds, `replication.log` gets
      `ERROR: Unable to complete network request to host "<replica>"` with the database path, and the
      row is never applied on the replica. A row committed after the replica is back (in a new
      attachment) does replicate, so the replica silently has a gap: it must be reseeded, and the
      error lines in `replication.log` are the signal.

Script and relay program (scratchpad, not in the repo): `seed.sh <version>` and `relay/main.go`.

### Changes

- [x] `replicationConfig`: per database, list the replicas whose `ReplicaStatus.Databases` holds it
      and whose state is `Seeding` or `Streaming`. A seeding replica is already in the restarted
      primary's file, so moving it to `Streaming` causes no second restart; a database added later
      gets no block until it's seeded, so creating it doesn't break replicas lacking it. Done in
      b22c6a8 (`replicaTargets`, `TestReplicationConfigSeeding`).
- [x] Seed status API (b22c6a8): `status.replication.seedID`, the latest seed's ID, in progress or
      finished, and `status.replication.seed.replicas[]{name, databases}`, which files go to which
      replica in the current window. The planned `epoch` counter became a random ID: a counter
      would restart at 1 once `status.replication` is cleared at `replicas: 0`, and match a done
      marker an earlier seed left on the primary PVC.
- [x] Starting a seed (commit 5, `startReplicaSeed`; only replicas whose pod is up, held or
      serving, so the primary is never held for a pod that may never start): when there are `Pending` or `Failed` replicas, or databases
      missing on some replica, and no seed is running, pick a new `seedID`, fill `seed`, and set
      the target replicas to `Seeding`.
- [x] Primary side script (commit 4, `primaryReplicaSeedScript`): a `replica-seed` init container (after `security-database-init`)
      waits for `.kubebird-seed-done-<seedID>`; `seedID` goes into the pod template (an env var or
      annotation), so a new seed restarts the pod. It stays in the template while `replicas > 0`
      and the `seedID` stays after the seed finishes, so a later restart finds the done marker
      and goes straight on, without a second restart when the seed ends. It removes done markers
      of other seed IDs. To settle: a fresh primary PVC (recreate, major upgrade) with a
      `seedID` still in status has no done marker and would wait forever: user decision
      (2026-12-05), clear `seedID` on a new primary PVC. Done (commit 4, `forgetReplicaSeed`) at
      the major upgrade's move to `Restoring`, in the same status write; a recreated Instance
      starts with an empty status.
- [x] Wiring (commit 5, `addReplicaSeedToPodTemplate`, `kubebird.github.io/replica-seed-id`
      annotation; the replicas' init container is always there): the primary's `replica-seed` init container while `replicas > 0` and
      `seedID` is set (`seedID` in the template, e.g. an env var), the replicas' after their own
      `security-database-init`, both mounting the data PVC read-write.
- [x] Replica side script (commit 4, `replicaSeedScript`; the pod deletion is commit 5): each target replica pod is deleted; its `replica-seed` init container waits for
      `.kubebird-seed/complete`, then moves the files into place, chowns them to `firebird`, runs
      `gfix -kill` (ignoring its failure: it drops a shadow whose file isn't there) and
      `gfix -replica read_only` (must succeed) on each, and writes `replicaSeededMarker`. A seeded
      replica with no pending seed skips the wait. The relay writes `<file>.partial`; only the
      operator renames it, after comparing sha256 sums (Phase 0: a failed source still ends in a
      clean EOF on the replica side). As written: the manifest is `.kubebird-seed/complete`, one
      file name per line (names with `/` or a leading `.` refused); every step can run again, so
      a container stopped midway resumes; to reseed a seeded replica, the operator removes its
      `.kubebird-replica-seeded` marker (exec into the running replica) before deleting the pod.
      Both scripts also run in the 4.0.3 and 5.0.4 images (dash, real `gfix`).
- [x] Before each copy (commit 5, `replicaSeedPrepareScript`; verified copies are kept and reused
      when their checksum still matches): clear the replica's `.kubebird-seed` of anything a previous,
      abandoned copy left, so a stale manifest is never installed.
- [x] Exec relay helpers (23dc08f): `execStream` (any container, init containers included,
      unbuffered, stderr capped) and `execRelay` (one exec's stdout into another's stdin through an
      `io.Pipe`, the source stopped when the destination fails or exits early) in
      `instance_exec.go`.
- [x] Relay driver (commit 5, `instance_replica_seed.go`, `seedRun`/`copySeed`; a failed copy is
      retried after 30s; `execRelay` takes a live byte counter): run `execRelay` in a goroutine per
      Instance so a multi-GB copy doesn't block the controller's worker, triggering a reconcile
      when done through `source.Channel`. Progress (files, bytes) in the replica's `message`.
      Nothing buffered, so no memory limit: document that throughput is bound by the API
      server's exec streams (Phase 0: ~75 MB/s on single-node Kind).
- [x] Finishing (commit 5, `finishReplicaSeed`; the seeded marker now holds the seed ID, written by
      `replicaSeedScript` from `.kubebird-seed/.seed-id`, so the operator tells a replica seeded by
      this seed from an older one; a seed whose done marker was written but not recorded finishes
      from the markers, Failed for any replica without this seed's): once every target replica is Ready, touch the done file in the primary, set the
      replicas to `Streaming` with their `Databases`, update `status.replicas`, clear `seed`.
- [x] Dropping a database (user decision 2026-12-05: dropped from the replicas too;
      `dropReplicaDatabases`, `replicaDropScript`). Confirmed against 4.0.3 and 5.0.4: `DROP DATABASE`
      over the server works on a `read_only` replica (no `gfix -replica none` needed), but fails
      with "object ... is in use" while anything is attached, so `gfix -shut single -force 0` goes
      first; repeating that shutdown fails ("Target shutdown mode is invalid") but the drop then
      works, so its status is ignored. The name stays in the replica's `databases` until dropped
      (a replica not ready keeps it); a database created or restored on the primary leaves every
      replica's list (`forgetReplicaCopies`), so it's seeded again over any old copy (9b941cb).
- [x] Moved to section 5: detecting a failed sync and setting `Failed` (a7f1638).

### Commits (one branch each, fast-forwarded into main)

1. [x] Phase 0 findings recorded here (2026-12-05; kept in an untracked TODO.md until 2026-12-18, then moved here).
2. [x] The streaming exec helper with a container parameter, with a unit test over a fake
   executor: 23dc08f, `execStream`/`execRelay` in `instance_exec.go` (2026-12-05).
3. [x] Per-database `replicationConfig` and the seed status API: b22c6a8, `replicaTargets`,
   `status.replication.seedID` and `seed.replicas[]{name, databases}` (2026-12-05).
4. [x] The primary and replica `replica-seed` init scripts, run under `sh` with stubs, plus
   clearing `seedID` on the upgrade's fresh primary PVC: 97ca7c9
   (2026-12-05).
5. [x] The seed state machine and relay goroutine, wiring the init containers in, with
   fake-client tests per transition and for resuming after an operator restart: 7b12060
   (2026-12-05; also `releaseStaleSeedHold`, restarting a primary held for an abandoned seed, since
   OrderedReady never rolls an unready pod). Followed by 9b941cb, dropping a database removed from
   `spec.databases` from the replicas too (user request).
6. [x] e2e in `instanceReplicationSpecs`, passing on Kind with 4.0.3 and 5.0.4: e022691 (2026-12-05). It
   found that a replica pod reaching its `replica-seed` init container triggered no reconcile
   (nothing watched pods), so the second replica was never seeded: the controller now watches the
   Firebird and replica pods (`findInstanceForPod`). Also: replicas are reported Streaming a moment
   before the primary's server starts (the done marker releases it), so the spec waits for the
   primary to answer before writing. Also covers dropping a database from the replicas. Only the
   replication specs ran locally: the full suite with the pod watch is first run by CI.
7. [x] CLAUDE.md, README, CHANGELOG, the CRD docs (`replicas` says seeding restarts the primary),
   and the regenerated chart: 468fcf0 (2026-12-05).

### Questions (user)

- [x] Seeding approach: hold the primary in an init container during the copy (a full primary
      outage per seed, reads included). User decision, 2026-12-05.
- [x] Replica restarts: every target replica is restarted in each seed window (part of the init
      container approach, since the replica's security database can only be replaced before its
      server starts). User decision, 2026-12-05.
- [x] Shadows: replicas carry no shadow, `gfix -kill` drops it from each copy (an explicit
      `DROP SHADOW` can't run, see Phase 0), rather than copying the shadow file too. User
      decision, 2026-12-05.

### Async mode

Started 2026-12-12. Phase 0 below, then the proposed design (needs sign-off) and its open points.

#### Phase 0: confirmed against 4.0.3 and 5.0.4 (2026-12-12)

Docker containers laid out like Kubebird's pods (relocated security database, raw-copy seed with
the primary stopped, `gfix -replica read_only`), a shared Docker volume standing in for the RWX PVC.
Scripts in the session scratchpad (`async/lib.sh`, `async/phase0.sh`, `async/archive.sh`).

- [x] Primary: `journal_directory`, `journal_archive_command` (or `journal_archive_directory`) and
      `journal_archive_timeout` per database. Neither directory is created by Firebird: a missing one
      logs `ERROR: Incorrect entry in replication.conf ... specifies missing or inaccessible
      directory`, and commits made meanwhile are never journaled.
- [x] Segments are `<db file>.journal-<9 digits>`; the current one is archived after
      `journal_archive_timeout` even when not full. The header's `Replication sequence` (gstat -h)
      is the current segment's number.
- [x] **A replica deletes every segment once applied** ("Segment 2 ... is replicated, deleting"),
      and keeps its progress in a `{<database GUID>}` control file inside its source directory. So
      replicas can't share one archive directory: each needs its own.
- [x] Fan-out through `journal_archive_command = <script> $(pathname) $(filename) <db archive dir>`
      (run without a shell wrapper; the command line works as is): the script copies the segment
      into every `<db archive dir>/*/` as `.<name>.tmp`, then renames it. Both replicas applied
      every change. A leftover hidden `.tmp` file is ignored by the replica (nothing logged).
- [x] Seeding: a raw copy with the primary stopped keeps the header's sequence; the replica deletes
      segments up to it ("Deleting segment 1 due to fast forward") and applies the next ones.
- [x] **Online seeding doesn't work as is**: a copy taken under `ALTER DATABASE BEGIN BACKUP` has
      the right sequence until `nbackup -F` (needed to clear the backup lock) resets it to 0, and a
      level 0 `nbackup -B 0` restored with `nbackup -R` has 0 too. A replica at 0 waits forever,
      logging `ERROR: Required segment 1 is missing` in its own `replication.log`. So async seeds
      hold the primary like sync ones (the security database couldn't be locked online anyway).
- [x] **A replica that's down catches up**: segments wait in its directory, rows and DDL are applied
      once it's back, no gap. No reseed needed for a replica restart (unlike sync).
- [x] The security database replicates asynchronously (published embedded, as for sync): a user
      created on the primary logs in on the replicas. The replica's `security.db` alias needs no
      `RemoteAccess = true` (segments are applied locally). The replica conf holds no password, so
      async has no SYSDBA password character restriction.
- [x] Archive failures (e.g. RWX unavailable): the primary keeps segments in `journal_directory`,
      logs `ERROR: Unexpected result (256) while executing journal archive command` (transient,
      nothing lost) and retries on activity only (5.0.4 also retries in a tight loop: 137k attempts
      in ~10 minutes). Archiving resumes, and the replicas catch up, once the command succeeds.
- [x] **With the default `journal_segment_count = 8`**, once 8 segments wait: `WARNING: Out of
      available space in journal segments, waiting for archiving...`, then after a minute `ERROR: Out
      of available space in journal segments` and `ERROR: Replication is stopped due to critical
      error(s)`: replication of that database stops until it's next attached, and the replicas
      silently miss what changed meanwhile (a gap, rows 23-30 of 31). On 4.0.3 commits never wait;
      **on 5.0.4 every commit then blocks 120-160s**. `journal_segment_count = 0` ("unlimited" per
      the docs) behaves like 8 on 5.0.4. **`journal_segment_count = 64`**: 12 segments waited, every
      commit took 0.2s on both versions, and no row was lost once archiving came back.

#### Design (signed off 2026-12-13, see the questions below)

- The `<name>-replication` RWX PVC mounted at `/var/lib/firebird/replication` in the primary, and
  each replica's own subdirectory `archive/<replica pod>/` mounted with `subPathExpr` (downward API
  `POD_NAME`), so one ConfigMap serves every replica: `journal_source_directory =
  <mount>/<db file>` per replicated database.
- Primary `replication.conf` (a ConfigMap: no password in async), per replicated database:
  `journal_directory = /var/lib/firebird/data/.kubebird-journal/<db>` (created by
  `security-database-init`), `journal_archive_command = <fan-out script> $(pathname) $(filename)
  <db>`, `journal_archive_timeout = archiveTimeoutSeconds`, `journal_segment_count` (see questions).
  Listing the same databases as sync (`replicaTargets`), so it only changes when a seed restarts the
  primary anyway.
- The fan-out target is `archive/*/<db>/`, but only a directory holding a `.kubebird-receive`
  marker (see "Confirmed after the design"): a replica receives a database's segments only once
  the operator has marked it, while the primary is held for the seed giving it that database. The
  marker goes when the database is dropped from that replica, the whole `archive/<replica>/` when
  the replica is scaled away. Replicas delete what they applied, so nothing else needs cleaning
  (the "journal archive cleanup" item below).
- Seeding: unchanged (hold, relay, checksums, install), see Phase 0.
- Missed changes: on the primary's log, `Replication is stopped due to critical error(s)` (no host)
  makes every replica holding that database `Failed`; `Unexpected result ... journal archive
  command` and the `waiting for archiving` warning are ignored. New: each replica's own log, read
  the same way, where any `ERROR` (e.g. `Required segment N is missing`) makes that replica `Failed`.
- Deletion: release the RWX PVC (not owner-referenced, like the primary's).

#### Confirmed after the design (2026-12-13, 4.0.3 and 5.0.4; `async/phase0b.sh`, `phase0c.sh`)

- [x] A replica conf block whose source directory is missing logs an `ERROR` every ~30s (5.0.4:
      `Incorrect entry in replication.conf ... journal_source_directory specifies missing or
      inaccessible directory`; 4.0.3: `operating system directive opendir failed`), though the
      other databases still replicate. With the directory present and empty, and no database file,
      nothing is logged on either version. So each replica's init creates an empty `<db>/` for every
      replicated database in its own `archive/<pod>/`, and the fan-out script only delivers into
      `archive/<replica>/<db>/` when it holds a `.kubebird-receive` marker, which the operator writes
      (directory emptied first) while the primary is held for a seed giving that replica the
      database, and removes when the database is dropped from it. Hidden files are ignored by the
      replica.
- [x] A reseed over an existing control file (same GUID, older sequence) works without emptying the
      directory: the new copy's sequence wins, and later segments are applied.
- [x] Permissions on a real RWX volume (NFS), on Kind with NFS Ganesha (`no_root_squash`,
      2026-12-13): Firebird and the init containers run as root, the init script `chown`s the
      directories to `firebird`, and every step worked. Root squashing would break it (root couldn't
      create or chown anything there), so the README requires `no_root_squash`; not tried with it.
      Found on the way: with `vers=4.1` mounts, this Ganesha failed getattr, readdir and chown
      intermittently ("Remote I/O error", every one of six fresh pods; `vers=4.0` and 3: none), so
      the e2e storage class mounts with `vers=4.0`.

#### Commits (one branch each, fast-forwarded into main)

1. [x] API: `replication.async.maxPendingSegments` (default 64, minimum 1), README sample, CRD,
       chart; still refused at reconcile time. 57cd0f1.
2. [x] The `<name>-replication` RWX PVC (created while `replicas > 0` in async mode, released on
       deletion and at `replicas: 0`), the fan-out script, the primary's async `replication.conf`
       (a ConfigMap), journal directories created by `security-database-init`, the mounts; unit
       tests running the fan-out script under `sh`. Done (b6d9362), with two
       changes: the config and the script live in the existing `<name>-replication` Secret (one
       mount and hash path with sync) rather than a ConfigMap, and the archive root is a script
       argument (so the test runs it against a temporary directory).
3. [x] Replica side: the replica ConfigMap, the `subPathExpr` mount, empty source directories
       created at start, the `.kubebird-receive` markers written during a seed and removed on drop
       and scale-down (directory removed). Done (999a176): the source directories
       are created by `replica-seed` (the last init container) from the mounted replica
       `replication.conf`, not listed in the pod template, so adding a database restarts no
       replica; the markers are written by the replica's seed script when installing each file
       (directory emptied first, the primary still held); a drop removes the marker and segments
       but keeps the directory (the running replica still lists it); scale-down: the archive
       script deletes the directories of replicas missing from a `replicas` list in the
       replication Secret (mounted as a directory, so it follows scaling without restarting the
       primary), rather than an exec into the primary.
4. [x] Missed changes in async mode: the primary's `Replication is stopped` errors (archive
       command errors and the waiting warning ignored), and the replicas' own logs. Done
       (4ab797b): every primary error but archive command failures counts (on 4.0.3 and
       5.0.4 replication stopping logs "Out of available space in journal segments" then
       "Replication is stopped due to critical error(s)", both with the database); replica logs
       on their data PVC, read from every serving replica (`logOffset` per replica); the seed
       script logs a line per installed database, and errors about it before that line are
       ignored. Found on the way: 5.0.4 retries a failed archive command in a tight loop,
       logging each failure (80 MB in 15 minutes on the primary's PVC). Retrying or pausing in
       the archive script blocks commits (measured on the images re-pulled 2026-12-13, built
       2026-12-08: a 1s pause, commits up to ~20s with 20 segments waiting, on both versions;
       20s of retries, ~90s on 4.0.3), so it fails at once and the operator trims the log past
       16 MiB, keeping only the unread part minus archive failures (user decision, over a spool
       or documenting it). With replication stopped, a 5.0.4 commit blocked over 8 minutes.
       Firebird runs as root in the image: for NFS, root squashing is what matters.
5. [x] Lift the refusal; e2e on Kind with an NFS provisioner (RWX), if it runs in CI's time budget,
       else envtest only (user to decide); docs. Done (2026-12-13): user chose in-cluster NFS
       (NFS Ganesha, `vers=4.0`, in-memory export, see `test/e2e/nfs_test.go`); the async spec
       takes about 3.5 minutes per 4.x/5.x leg. The first run on real pods found
       `asyncReplicationInitScript` chowning a journal root it never created before the first seed.

#### Questions (user)

- [x] `journal_segment_count`: a spec field (user decision, 2026-12-13), e.g.
      `replication.async.maxPendingSegments`, default 64 (each waiting segment holds up to
      `journal_segment_size`, 16 MiB by default, on the primary's PVC: up to ~1 GiB during a long
      RWX outage). Past it, 5.0.4 blocks commits and both versions stop replicating (a full
      reseed). Never 0 (behaves like 8 on 5.0.4): minimum 1, and document the PVC sizing. Update the
      README sample with it.
- [x] Seeding holds the primary, as in sync (online copies lose the replication sequence). User
      decision, 2026-12-13.
- [x] Per-replica directories through `subPathExpr` (`archive/<pod>/`), one replica ConfigMap.
      User decision, 2026-12-13.

## 5. Interaction with existing flows

Done: detecting a replica that missed changes (below, "Sync mode, unreachable replica"), a7f1638,
with its poll interval made configurable, 0fda15e (2026-12-05, pushed 2026-12-12).

Done: major upgrades with replicas (below, "Major upgrade"), 2026-12-05.

Done: async mode (section "Async mode" above), 3bda082 and ea1361b (2026-12-13).

Next, in order of priority:
1. Version changes with replicas: async done; sync's hold of the primary done (2026-12-15, e2e
   passing on 4.0.3 and 5.0.4); major upgrades unchanged (user decision, below).

Open questions from seeding (user):
- [x] `status.phase` stays `Ready` and `Available` stays true while the primary is held in a seed
      window, though it serves nothing; only `status.message` says a seed runs. A dedicated phase
      (e.g. `Seeding`) or `Available: false` while held? Decision: a dedicated phase `Seeding` is enough.
      Done (6094b25, docs 26e109a, pushed 2026-12-12): `Seeding` while `status.replication.seed`
      is set, `Available` unchanged.
- [x] Replicas are set `Streaming` when the done marker is written, a second or two before the
      primary's server starts. Wait for the primary to be ready before reporting them? Decision: yes.
      Done (6094b25): the done marker sets `seed.released`, the targets stay `Seeding`
      until the primary's pod is ready; a `replication.log` error meanwhile makes a target `Failed`
      (its copy is installed, so widening the seed would be wrong).

Smaller gaps from seeding:
- [x] A full reseed installs the manifest's files but leaves any other file on the replica's volume
      (e.g. a database dropped while the replica was `Failed` and never ready). Harmless, but it
      takes space. Done (2026-12-16): `copySeed` runs `replicaSeedCleanScript` in the held replica
      for a full seed (operator-side exec, so the replica pod template doesn't change).
- [x] The pod watch (`findInstanceForPod`) reconciles on every Firebird pod change of every Instance:
      check the full e2e matrix's run time once CI has run it. Checked (2026-12-13): legs take about
      17-22 minutes, the async spec adding about 3.5; nothing points at the watch.

- [x] Journal archive cleanup (async): delete archived segments from the RWX PVC once every replica
      has applied them (check how Firebird reports that), so storage doesn't fill up. Phase 0: the
      replicas delete what they applied; only a removed replica's directory needs deleting, which
      the archive script does (replica list in the replication Secret; checked by the async e2e
      spec's scale-down).
- [x] Sync mode, unreachable replica (2026-12-05). Confirmed against 4.0.3 and 5.0.4 (scripts in the
      session scratchpad): the primary logs an `ERROR: Unable to complete network request to host
      "<replica>"` entry (with `Database: <path>`) to `/opt/firebird/replication.log` for a name
      that doesn't resolve, a refused connection, or a replica gone while attached; the commit
      succeeds; the next attachment replicates again, skipping what changed (a gap, seen as
      rows 1,2,4 after row 3 was committed while the replica was down). Apply conflicts are only
      warnings in the replica's log. Implemented: the log is kept on the primary PVC
      (`.kubebird-replication.log`, subPath-mounted, created by `security-database-init`), read
      every 30s (`Reconcile` requeues while `replicas > 0`) from `status.replication.logOffset`, from
      the ready primary or its held `replica-seed` container; a named `Streaming` replica becomes
      `Failed` (leaves `replication.conf`, primary restarts, full reseed when its pod is back), a
      named `Seeding` one gets every database in its seed; a ready `Failed` replica's seeded marker
      is removed, taking it out of `<name>-ro`. A `Failed` replica keeps its reason while waiting
      for its pod. On Kind, deleting a replica pod got it `Failed` within a second (the pod watch
      triggers the read). a7f1638; e2e passing on 4.0.3 and 5.0.4.
- [x] The detection exec runs every 30s per Instance with replicas: configurable (user decision,
      2026-12-05) through the manager's `--replication-log-poll-interval` flag (at least 1s; the
      chart's `manager.args`), rather than a CRD field. 0fda15e.
- [x] Every reseed after a missed change restarts the primary twice (the `replication.conf` change
      dropping the replica, then the seed window). Could be one, by not dropping a replica whose
      pod is already back when the seed starts. Done (2026-12-16): a replica set `Failed` by a
      missed change keeps its place in `replication.conf` (`failedAt`) until its seed, or until
      `replicaRejoinTimeout` (3 minutes) passes with its server not back (`detachUnreachableReplicas`).
- [x] Major upgrade (`reconcileMajorUpgrade`), 2026-12-05: rather than tearing the replicas down
      before `BackingUp`, they keep the old image and serve reads during `BackingUp`/`Releasing`
      (`reconcileInstance` stops at the upgrade, so their StatefulSet isn't touched; the primary,
      stopped, writes nothing they'd miss). Moving on to `Restoring` sets them all `Failed` with no
      databases and clears `publishedDatabases` (`failReplicasForUpgrade`, same write as
      `forgetReplicaSeed`); they then restart on the new image, are fenced out of `<name>-ro`, and
      are reseeded in full once `status.upgrade` is cleared. `checkReplicationSupported` ignores a
      detected version of another major than `spec.version` (`detectedVersionStale`), so 3.x → 4.x
      with replicas added at once isn't refused on the stale version. e2e on Kind: 4.0.3 → 5.0.4
      with two replicas, a replica read during `BackingUp`, both `Streaming` on 5.0.4 with every row.
- [x] Version changes with replicas, ordering (user decision, 2026-12-05; revised 2026-12-13). Rule:
      a replica is never older than the primary while changes flow between them, so the side moving
      to the newer version goes first. Done (async 2026-12-14, sync 2026-12-15).
      - [x] Same major, async mode: replicas first, one at a time, while the primary keeps taking
        writes (an async replica that was down catches up with no gap, confirmed), then the
        primary. Done (2026-12-14, `instance_rollout.go`): downgrades primary first, neither side
        moving during a seed; e2e passing on 4.0.3 (4.0.5 and back) and 5.0.4 (5.0.3 and back),
        including the pods' recreation order. Confirmed (2026-12-13, `patch/run.sh` in the session scratchpad: two containers
        sharing the archive directory, a row before the copy, two rows and a new table with a row
        after it): 4.0.3 → 4.0.5 and 5.0.3 → 5.0.4 replicate everything within 8s with nothing in
        either `replication.log`, and so do the reverse directions (4.0.5 → 4.0.3, 5.0.4 → 5.0.3)
        and a 4.0.3 → 4.0.3 baseline. Not covered: shipping through the NFS volume.
      - [x] Same major, sync mode (implemented 2026-12-15, `reconcileVersionRollout` in
        `instance_rollout.go`, `status.replication.rollout`; the operator restarts the replica pods
        itself, since the StatefulSet controller's rolling update stalls behind an updated pod that's
        never ready, e.g. a fenced `Failed` one): never while the primary takes writes. A sync replica restarted under
        writes leaves a real gap (confirmed: rows 1,2,4) and Firebird stops replicating that
        database until it's attached again, so tolerating the logged errors would leave replicas
        silently diverged, and today every restart ends `Failed` with a full reseed (primary held
        for a copy, restarted twice). Instead, a hold like seeding's: the primary restarts on the
        new image held in an init container before its server starts, the replicas restart on the
        new image one at a time (user decision: `<name>-ro` keeps serving reads, at the cost of a
        longer write outage), and the primary is released once every replica is ready. One primary
        restart, no reseed, no writes while versions differ.
      - [x] Downgrade within a major: by the same rule, primary first (async); sync uses the same
        hold, where the order doesn't matter. Done with both: e2e moves 4.0.5 → 4.0.3 and
        5.0.4 → 5.0.3 in each mode (2026-12-14 async, 2026-12-15 sync).
      - Major upgrade: keep today's behaviour (user decision, 2026-12-13, dropping replicas first).
        Nothing replicates across the two versions (gbak's restore gives the databases new
        identities, so the replicas are reseeded anyway); moving them first buys no safety and
        loses the reads they serve during `BackingUp`/`Releasing`. The item below (old copies
        served during `Restoring`) is what's left there.
- [x] Replicas restarting on the new version during `Restoring` briefly serve their old copies
      through `<name>-ro` (ready through the seeded marker) until `fenceFailedReplicas` removes it.
      Checked (2026-12-15): `reconcileReplicas` runs early in `Restoring` (the primary still starting,
      `reconcileDatabases` returns at once), so the fence usually reaches the old pods before the
      StatefulSet controller restarts them; the window was a pod restarted between the replica
      StatefulSet's update and the fence, back on the new version with its marker until the next
      reconcile (seconds, before the primary takes writes). Fixed: `fenceBeforeMajorChange` fences
      before the update while the StatefulSet runs another major. Left open:
  - [ ] A replica pod not ready when `Restoring` starts can't be fenced (no exec), keeps its marker,
        and serves its pre-upgrade copy for a few seconds after restarting on the new version, until
        the next reconcile fences it. Closing it needs the replica `replica-seed` script to discard a
        marker from another major (e.g. the major written next to it), but changing that script
        restarts every replica pod on operator upgrade, which in sync mode reseeds them (missed
        changes). Unconfirmed: whether a Firebird 5 replica even opens a 4.0 (ODS 13.0) read-only
        copy, or fails its queries during those seconds.
- [x] Deletion: the replica StatefulSet is owner-referenced, so it goes with the Instance, and its
      data PVCs with it (`whenDeleted: Delete`). The delete-time backup still only comes from the
      primary.
- [x] Deletion (async): release the replication PVC (`releaseReplicationStorage`, checked on Kind).
- [ ] Scheduled backups: optionally run them against a replica to offload the primary (check
      whether `gbak` works on a `read_only` replica).
- [x] Version label: the replica StatefulSet, Services and aliases ConfigMap carry it.
- [x] Version label: label the replica pods too (patched onto them, like the primary's). Done
      (2026-12-15, `labelReplicaVersions`): `fbsvcmgr -info_server_version` in each ready replica,
      once per pod, best effort.

## 6. Failover (later)

- [ ] Manual promotion first: `gfix -replica none` on a replica, then move the
      `kubebird.github.io/role: primary` label to it and reseed the old primary as a replica.
      Possibly driven by a field such as `spec.replication.promote: <pod>`.
- [ ] Automatic failover only after manual promotion is solid. It needs fencing of the old primary.

## 7. Tests

- [x] Unit: `replication.conf` rendering for the primary in sync mode; the Firebird 3 refusal; replica
      pod labels kept out of `firebirdPodSelector` (`instance_replication_test.go`,
      `instance_replica_test.go`).
- [x] Unit: the exec relay (`TestExecRelay`), and seeding (`instance_replica_seed_test.go`,
      `instance_replica_seed_driver_test.go`).
- [x] Unit: `replication.conf` rendering in async mode (primary and replica): `TestAsyncReplicationConfig`,
      `TestReplicaReplicationConfig`.
- [x] envtest: the CEL rules. The replica StatefulSet, `-ro` Service and PVC retention policy are
      covered by fake-client unit tests and the e2e spec instead.
- [x] The replication PVC's mounts and lifecycle (async): fake-client unit tests
      (`TestMutateStatefulSetAsyncReplication`, `TestReconcileReplicationPVC`) and the async e2e spec,
      rather than envtest.
- [x] e2e (`instanceReplicationSpecs`, 4.0.3 and 5.0.4 only), run for `sync` (no extra
      infrastructure). `async` needs an RWX StorageClass Kind doesn't have: leave it to envtest, or
      deploy an NFS provisioner in Kind if it needs e2e coverage. Async: user chose NFS in Kind,
      `instanceAsyncReplicationSpecs` (2026-12-13). Sync:
  - [x] create an Instance with 1 replica and wait for the primary and the replica to be Ready;
  - [x] two replicas Ready with the primary (by scaling 1 → 2 rather than creating with 2);
  - [x] insert rows on the primary and read them on `<name>-ro`;
  - [x] check that DDL (a new table) replicates;
  - [x] check that writes on the replica are refused;
  - [x] check that a regular user from `authentication` can log in on a replica;
  - [x] add a database and check it gets seeded;
  - [x] remove that database and check it's dropped from every replica;
  - [x] scale replicas 1 → 2 → 0 and check PVC cleanup;
  - [x] sync only: stop a replica and check it's removed from the primary (commits carry on), then
        reseeded once it's back (a replica pod deleted under writes; passing on 4.0.3 and 5.0.4,
        2026-12-05);
  - [x] run an in-place major upgrade 4.0.3 → 5.0.4 and check the replicas are reseeded (4.x legs
        only; passing on Kind, 2026-12-05).
