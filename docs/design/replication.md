# Read-only replicas

## 11. Read-only replicas (`spec.replicas`, `spec.replication`)

Kubebird can run read-only replicas of an `Instance`, kept up to date by Firebird's own replication
(Firebird 4.0 and later), in either of Firebird's two modes: sync, where the primary pushes every
change to each replica over the network, and async, where it ships journal segments through a shared
volume. This section explains the API, what the primary and the replica pods are given, how a
replica is seeded with a copy of the primary's databases, how databases dropped on the primary leave
the replicas, how Kubebird notices a replica that missed changes and seeds it again, and how all of
it is tested. Version changes with replicas, both within a major version (the ordered rollouts) and
across one (the major upgrade), are described with the other version changes in
[version-upgrades.md](version-upgrades.md). Failover is still to come
([replication-research.md](replication-research.md), section 6).

Every Firebird behaviour this section relies on was confirmed against the 4.0.3 and 5.0.4 images
before the code relying on it was written, mostly with two containers standing in for the primary
and a replica. The experiments, the designs considered and rejected, and the decisions taken along
the way are recorded in [replication-research.md](replication-research.md), whose numbered sections
the code comments cite.

### The API

Two fields of `InstanceSpec`, agreed with the user, configure replication. `spec.replicas` is the
number of read-only replicas, not counting the primary, from 0 (the default, which disables
replication) to 8. The CRD declares the scale subresource on it
(`+kubebuilder:subresource:scale`, with `status.replicas` as its status path), so
`kubectl scale instance <name> --replicas=<n>` works. `spec.replication` configures how the replicas
are kept up to date, and only takes effect while `spec.replicas` is greater than 0. Its `mode` is
`sync` (the CRD default) or `async`. Its `storage` is each replica's own data volume, defaulting to
the class and size of `storage.primary`. Its `service` configures the `<name>-ro` Service clients
read from. Like `spec.service`, an omitted `replication.service` gets no CRD defaults (it's
`omitzero`), so the controller applies `spec.service`'s defaults itself (`ClusterIP`, port 3050).
Its `async` block is for async mode only: `archiveTimeoutSeconds` (default 60, minimum 1) is how long
a partly filled journal segment waits before it's archived, `maxPendingSegments` (Firebird's
`journal_segment_count`, default 64) is how many segments may wait on the primary's volume while the
replication volume is unavailable, and `storage` is the `<name>-replication` volume, which needs a
`ReadWriteMany` StorageClass. `maxPendingSegments` has a minimum of 1, a user decision taken after
the async Phase 0, since `0`, documented as unlimited, behaves like 8 on 5.0.4.

CEL rules guard the combinations Firebird can't run. `replicas` greater than 0 is refused when
`version` starts with `3.`, since Firebird 3 has no replication. `replication.async` must be set
exactly when `mode` is `async`. And the effective mode (an unset mode counting as `sync`) can't change
while the old object's `replicas` is greater than 0. That last rule is a transition rule on
`InstanceSpec` rather than on `ReplicationSpec`, because a rule on `ReplicationSpec` wouldn't run
when `replication` was omitted from the old object. All of them are covered by the envtest
`Context("When validating spec.replicas and spec.replication", ...)` in
`instance_controller_test.go`.

The CEL rule on `version` can't see through a tag such as `latest`, so `checkReplicationSupported`
(in `reconcileInstance`, right after the major-upgrade step and before anything else is touched,
like the downgrade refusal) refuses, while `spec.replicas` is greater than 0, a server whose detected
`status.firebirdVersion` is older than 4.0. It ignores a detected version of another major version
than `spec.version` (`detectedVersionStale`), which is the old server's during a version change, so a
3.x Instance can be upgraded to 4.x with `replicas` added at once. In sync mode, it also refuses a
SYSDBA password containing any of `@#"{}` (`replicationPasswordUnsupportedChars`) or leading or
trailing spaces, since the password goes into `replication.conf`, which can't hold it: `#` starts a
comment, `"{}` make the line illegal, Firebird 4.0 splits `sync_replica` at the first `@`, and quoting
doesn't help. The passwords Kubebird generates (base64url) are always fine. Async mode puts no
password in its configuration, so the check doesn't apply there.

`status.replicas` is the number of replicas currently streaming, and the `REPLICAS` printer column.
The details are in `status.replication`: `replicas[]` has one entry per replica pod with its state
(`Pending`, `Seeding`, `Streaming` or `Failed`), the databases it holds (by file name, the security
database included), a message, and, for the mechanisms described below, `logOffset` and `failedAt`.
`publishedDatabases` lists the databases published on the primary, `seedID` and `seed` describe
seeding, `logOffset` how far the primary's `replication.log` has been read, and `rollout` a version
change with sync replicas in progress (see [version-upgrades.md](version-upgrades.md)).

### Where replication fits in the reconcile

Replication touches the primary's pod template and adds steps after the databases are provisioned.
In `reconcileInstance`, `checkReplicationSupported` and `reconcileReplicationSecret` run before the
primary's own resources; `mutateStatefulSet` adds replication to the primary's pod template;
`releaseStaleSeedHold` runs right after the StatefulSet; then, after `reconcileDatabases`,
`reconcilePublications` and `reconcileReplicas` (through `reconcileReplicasWithPhase`, which sets the
`Seeding` or `Upgrading` phase as soon as it returns). `reconcileReplicas` itself runs these steps in
order, each described in the sections below:

| Step | What it does |
| --- | --- |
| `<name>-replica-aliases`, `<name>-members`, `<name>-ro` | the replicas' `databases.conf` and both Services |
| `syncReplicaStatuses` | one `status.replication.replicas` entry per replica member (`replicaMembers`) |
| `removeStaleMembers` | the StatefulSets and PVCs of replica members scaled away |
| `fenceBeforeMajorChange` | fences `Failed` replicas before their member's StatefulSet moves to another major version, discarding the data of those whose pod isn't ready (see [version-upgrades.md](version-upgrades.md)) |
| `reconcileReplicaMembers` | each replica member's data PVC and StatefulSet (`mutateReplicaStatefulSet`) |
| `reconcileReplicationLog`, `reconcileReplicaLogs` | missed changes, from the primary's log and (async) the replicas' own |
| `fenceFailedReplicas`, `detachUnreachableReplicas` | take `Failed` replicas out of `<name>-ro`, and out of `replication.conf` after a while |
| `dropReplicaDatabases` | databases dropped on the primary |
| `labelReplicaVersions`, `reconcileVersionRollout` | version label and rollouts (see [reconcile-flow.md](reconcile-flow.md), step 6a, and [version-upgrades.md](version-upgrades.md)) |
| `rollOutdatedReplicas` | restarts, one at a time, the replica pods left on an older pod template |
| `reconcileReplicaSeed` | start or drive a seed |

With `spec.replicas` at 0, `reconcileReplicas` instead stops any copy in progress and deletes the
replica side (`deleteReplicaResources`).

A promotion in progress (`status.replication.promotion`, see "Moving a legacy Instance onto member
names" below) takes over `reconcileInstance` right after the Secrets, before anything else touches
the old primary or the member being promoted.

### The primary: replication.conf

`internal/controller/instance_replication.go`. The primary's replication is configured by
`/opt/firebird/replication.conf`, which `replicationConfig` renders. In sync mode it has one
`database = <path> { ... }` block per replicated database some replica holds, with one
`sync_replica = SYSDBA:<password>@127.1.0.<member>/13050:<path>` line per replica
receiving it, an address of the sidecar's proxy (see "The proxy, in sync mode" below). The databases are those `replicatedDatabases` returns: the relocated security database's
file name, then every entry of `status.databases`, all in the primary's data directory; the replicas
keep the same paths. The proxy reaches each replica through the headless `<name>-members` Service
(`proxyArg`; [replication-research.md](replication-research.md), section 3).

Which replicas a database is sent to comes from `replicaTargets`. A `Streaming` replica receives the
databases it holds (`status.replication.replicas[].databases`); a `Seeding` one also those the seed in
progress copies to it (`status.replication.seed.replicas[].databases`); a `Failed` replica that
missed changes (with `failedAt` set) keeps receiving the databases it held until it's seeded again or
detached (see "Missed changes"); a `Pending` replica, or a `Failed` one without `failedAt`, receives
nothing. Listing a seeding replica before its copy is done is deliberate: the primary's server only
starts once the copy is ([replication-research.md](replication-research.md), section 4), so the
replica streams right away, and finishing the seed renders the same file, leaving the primary's pod
alone. A database no replica holds yet (just created, or with no replica at all) gets no block, so
creating one doesn't restart the pod either, and a database dropped from `status.databases` is left
out even while a replica still lists it. `TestReplicationConfigSeeding` checks these properties.

Firebird reads `replication.conf` only when a database is attached, which a running server may never
do again, so a change has to restart the pod. The file lives in the owner-referenced
`<name>-replication` Secret, since in sync mode it holds SYSDBA's password. `reconcileReplicationSecret`
creates or updates it while `spec.replicas` is greater than 0 and deletes it at 0, after looking it up
in the cache so an Instance that never had replicas costs no API call; hence `update` and `delete` on
the `secrets` RBAC marker. `addReplicationToPodTemplate` mounts it over
`/opt/firebird/replication.conf` with a `subPath`, and stamps the pod template with its hash
(`replicationConfigHash`, in the `kubebird.github.io/replication-config-hash` annotation), so any
change restarts the pod. Async mode renders its own configuration through the same function (see
"Async mode"), so the Secret, the mount and the hash are shared between the two modes.

### The proxy, in sync mode

Built on 2026-12-27 (`internal/fence/proxy.go`); the measurements are in
[replication-research.md](replication-research.md), section 5, "A silent sync replica". In sync mode
every commit waits for the replicas. One that refuses connections, or whose name doesn't resolve,
only delays it by seconds, but one that stops answering (its node lost, its network cut) held it until
Linux gave up: 136s for a new connection, 956s for an established one. Firebird's `ConnectionTimeout`
changes neither. So the primary reaches its replicas through a proxy in the fencing sidecar, which
gives up sooner:

- **Connecting** fails after 3s, the name's lookup included (`ProxyConnectTimeout`).
- **An established connection** is dropped after 10s of data left unacknowledged
  (`TCP_USER_TIMEOUT`), or about as long without an answer to keepalive probes when nothing is left
  to send. The replica's kernel acknowledges, not its server, so a busy replica isn't taken for a
  lost one.

The replica is told by the loopback address the primary connects to, `127.1.0.0` plus the member's
number (`ProxyAddress`), on port 13050. The sidecar's one argument, `-proxy=<name>-%d-0.<name>-members.<namespace>.svc:3050`,
is the same whatever the replicas, so scaling doesn't change the primary's pod template for it. The
port is bound on every address, since a loopback range can't be bound as a whole, but the proxy closes
any connection not made to `127.1.0.0/16`: it's no way to the replicas from elsewhere.

**Which replicas are seeded again** depends on when the replica was lost:

- **Before the session connects**, only that one. The proxy answers the connection request with the
  error Firebird raises itself for a host it can't reach (`networkErrorResponse`), naming the proxy's
  address, so the `replication.log` entry names the replica (`replicasForLogError` knows both its
  proxy address and its own name). Merely closing the connection would log an error naming none.
- **Under a connected session**, every one. The entry names no host, and that's right: Firebird stops
  sending the session's changes to all of its replicas, and a healthy one was seen missing a row.

So a network cut longer than about 10s now means a reseed, where commits used to wait for it to end.

`addFencingToPodTemplate` adds the argument to the primary's sidecar when `proxyEnabled` (replicas, in
sync mode). With `failover.enabled: false` there's no fencing, but the sidecar still runs, only as a
proxy: without a Lease, a token or a ServiceAccount (`proxySidecar`). Being the first init container, it
runs before the server starts and until after it stops. An operator upgrade adding the proxy restarts
every sync primary once, and needs a sidecar image that has it: an older one exits on the unknown flag.

Covered by `proxy_test.go`, `TestReplicationConfig`, `TestFencedPodTemplate`,
`TestUnfencedPodTemplate`, and the two silent-replica specs of the sync e2e suite.

### Publishing the databases

A database only replicates once it's published: `ALTER DATABASE ENABLE PUBLICATION` and
`ALTER DATABASE INCLUDE ALL TO PUBLICATION` (`replicationPublishScript`), both idempotent (confirmed).
`INCLUDE ALL` also publishes tables created later (`RDB$AUTO_ENABLE = 1`). `reconcilePublications`,
which runs after `reconcileDatabases` once the primary's pod is ready, runs it through the server
(`isql localhost:<path>`, the password passed through `execInPodWithSecrets`) for every
`status.databases` entry not yet in `status.replication.publishedDatabases`, and records them there.
`reconcileDatabases` removes a dropped database, and one it has just created or restored, from that
list (`forgetPublications`), so a new file is always published again.

The security database can't be published through the server ("no permission for remote access",
by alias or by path), only embedded, with no server running. So while `spec.replicas` is greater than
0, `security-database-init` (see [reconcile-flow.md](reconcile-flow.md), step 2) runs
`securityDatabasePublishScript` on every start, after seeding the security database and under the
same `set -e`, and `reconcilePublications` records it once the ready pod runs the current pod
template (`podTemplateRolledOut`). A published database with no block in `replication.conf`, or an
empty one, replicates nothing and logs no error (confirmed), which is what makes publishing every
database harmless.

At `spec.replicas: 0`, `reconcilePublications` clears `status.replication`, and the Secret, the mount
and the init step go away, restarting the pod once. The databases stay published, which is harmless.

### The replica pods

`internal/controller/instance_replica.go`. While `spec.replicas` is greater than 0, each replica is a
*member* of the `Instance` (see [reconcile-flow.md](reconcile-flow.md), section 2a), a single-pod
StatefulSet of a read-only Firebird server, `<name>-<n>` (pod `<name>-<n>-0`), on its own
`<name>-<n>-data` PVC, mounted at the primary's data path so every database keeps its path, sized by
`replication.storage` or else `storage.primary`. One StatefulSet per member rather than one of
`replicas` pods is failover's layout ([replication-research.md](replication-research.md), section 6,
"Promotion: design"): roles follow pods, so a promotion only changes two members' templates. Built on
2026-12-22, it replaced a `<name>-replica` StatefulSet with a `data` volumeClaimTemplate, never
released.

Which members are replicas is `replicaMembers`, recorded in `status.replication.replicas` (by pod
name): the recorded ones, in order, the first `spec.replicas` of them, then new ones for the rest, each
the lowest ordinal neither the primary nor another replica uses. So a new `Instance` gets `<name>-1`,
`<name>-2`, ..., after its primary `<name>-0`; scaling down removes the replicas added last; and a
replica's name never changes while it's one. The replication Secret, written earlier in the reconcile
than `syncReplicaStatuses` records them, gets the same answer from the same status. A member's data
PVC is explicit, created by the operator and never owner-referenced, like the primary's (decided
2026-12-21): `removeStaleMembers` deletes the StatefulSet and PVCs of every member that is neither the
primary nor a replica member, found by the `kubebird.github.io/member` label both carry (a StatefulSet
only when the `Instance` controls it), and `reconcileDeletion` the same with no replica kept, since a
replica's data is only a copy of the primary's. A member added back while its old PVC is still being
deleted waits for it to go (`reconcileReplicaMembers`), since a pod can't start on a PVC being
deleted.

The selector and the `serviceName` are immutable, so they're only set when the StatefulSet is
created, and neither depends on the role, which a promotion moves: the selector is the instance and
member labels (`memberSelector`), the same for the primary's member, and `serviceName` is the headless
`<name>-members` Service, which selects every member's pod through `kubebird.github.io/server:
firebird`, a label of every member's pod template but a legacy `<name>` StatefulSet's (whose template
is left as 0.5.0 made it). A later change to `replication.storage`, like one to `storage.primary`,
doesn't resize anything. The pod template carries the role's labels (`memberPodLabels`):
`app.kubernetes.io/component: firebird-replica`, so `firebirdPodSelector` (which the scheduled
backups' pod affinity uses) never matches a replica, and `kubebird.github.io/role: replica`, which
`<name>-ro` selects on (`replicaServiceSelector`) while the primary's `<name>` Service selects on
`role: primary`; and nothing else in the controller lists pods or StatefulSets by `labelsForInstance`
alone, so the replicas don't leak into existing flows. `spec.affinity` is copied into their pod
template as into the primary's.

A replica member's update strategy is `OnDelete`. A change to the replicas' pod template (e.g.
`spec.affinity`, or an operator upgrade's scripts) reaches every member's StatefulSet at once, which,
with the default rolling update, would restart every replica at once, where one StatefulSet of all
the replicas restarted them one at a time. Instead `rollOutdatedReplicas` (after the rollout step)
restarts the replica pods not on their StatefulSet's update revision itself, one at a time, the last
member first, each once every streaming replica is ready again (`restartOutdatedReplicas`, which the
rollout with sync replicas uses too). It doesn't run while a seed or a rollout does, which restart
their replicas themselves, and never waits, so a replica that stays down doesn't hold up a seed of the
others. As before, a sync replica restarted while the primary takes writes misses changes and is
seeded again.

The replica pods don't set `FIREBIRD_ROOT_PASSWORD`: the image's entrypoint exits 1 when it tries to
change SYSDBA's password in a read-only replica security database (confirmed), and SYSDBA's password
reaches the replicas through the replicated security database anyway. They keep
`FIREBIRD_CONF_SecurityDatabase`, and have their own `security-database-init`
(`replicaSecurityDatabaseInitScript`), which copies in the image's default security database when
there's none yet, to be replaced by seeding, followed by a `replica-seed` init container
(`replicaSeedScript`, with `FIREBIRD_CONF_SecurityDatabase` too; see "Seeding a replica"). Their
probes are a user decision: a TCP liveness probe on port 3050, and a readiness probe on
`replicaSeededMarker` (`/var/lib/firebird/data/.kubebird-replica-seeded`, written by seeding), so
`<name>-ro` only routes to seeded replicas.

Next to the members, `reconcileReplicas` keeps three objects. The `<name>-replica-aliases`
ConfigMap holds the replicas' `databases.conf` (`aliasesConfig(instance, true)`): the primary's
aliases, but with the `security.db` alias at `RemoteAccess = true`, since `sync_replica` connects to
a replica's security database remotely (confirmed: refused otherwise). The headless `<name>-members`
Service gives each member's pod the DNS name `replicaHost` renders, with `PublishNotReadyAddresses`,
since a replica is reached while it's being seeded, before its readiness probe passes. And `<name>-ro`
(`replication.service`) load-balances clients across the ready replicas.

`syncReplicaStatuses` keeps one `status.replication.replicas` entry per replica member's pod: a new
member's entry starts `Pending`, an existing entry keeps its state, and entries beyond the count are
dropped. `status.replicas` follows the number of `Streaming` ones. At `spec.replicas: 0`,
`deleteReplicaResources` deletes every replica member's StatefulSet and PVCs (`removeStaleMembers`),
both Services and the ConfigMap (each looked up in the cache first), and sets `status.replicas` back
to 0.

### Seeding a replica

`internal/controller/instance_replica_seed.go`; the plan, the Phase 0 findings and the user decisions
behind it are in [replication-research.md](replication-research.md), section 4. A replica starts with
no database and the image's default security database, and only serves once it holds a copy of each
of the primary's databases. Firebird needs that copy to be physical, keeping each database's GUID,
and taken while nothing changes. Online copies (`BEGIN BACKUP` with `nbackup -F`, or `nbackup -B 0`
and `-R`) lose the replication sequence in the database header (confirmed for async mode), and
seeding while the primary keeps writes flowing would leave a gap. So a seed holds the primary and
every target replica in a `replica-seed` init container while the operator copies the database files
between them over `execRelay` (see [reconcile-flow.md](reconcile-flow.md), step 4). The primary's
`replica-seed` runs after `security-database-init`, so its server isn't running and a raw copy of
every file, the security database included, is consistent and keeps its GUID; its server only starts
once the replicas hold their copies, with a `replication.conf` already listing them (`replicaTargets`),
so no write is missed. A replica's `replica-seed` installs the copies before its own server starts,
which is the only way to replace its security database. Holding the primary stops its server for the
whole copy, reads included: that's a user decision, replacing an earlier plan of shutting each
database down with `gfix`, which the research log explains. Phase 0 confirmed that a raw copy of a
cleanly stopped database, chowned to `firebird`, then marked with an embedded
`gfix -replica read_only`, streams rows, DDL and users.

Two init container scripts implement the hold. On the primary, `primaryReplicaSeedScript(seedID)`
removes the done markers of other seeds (`.kubebird-seed-done-<id>`) and waits for its own, which the
operator writes once every target holds its copy. The seed's ID stays in the pod template after the
seed ends, so a later restart finds its marker and goes straight on: finishing a seed doesn't restart
the primary. On a replica, `replicaSeedScript` goes straight on when `replicaSeededMarker` exists
(the operator removes it to seed the replica again). Otherwise it waits for the manifest,
`.kubebird-seed/complete`, one file name per line, which the operator only writes once every copied
`<file>.partial` matched the primary's checksum and was renamed. It refuses a name with a path or a
leading dot, then, for each file: removes the member's stale shadow file of that name when a fresh
copy is there to install, moves the copy into place, `chown firebird:firebird`, runs `gfix -kill`
with its failure ignored (the primary's shadow file isn't copied, and a copy whose shadow file is
missing fails its first attach, which drops the shadow; confirmed against 4.0.3 and 5.0.4), gives the
database a shadow of its own if `.kubebird-seed/.shadows` lists it (`replicaShadowFunction`, below),
and `gfix -replica read_only`. Finally it writes the seeded marker, holding the seed's ID copied from
`.kubebird-seed/.seed-id` (`replicaSeedIDName`) before the seed directory is removed, so the operator
can tell a replica this seed installed from one seeded earlier. Every step can run again, so a
container stopped midway resumes where it was.

**Each member's own shadow** (built on 2026-12-22, as decided in
[replication-research.md](replication-research.md), section 6, "Shadows on every member"). With
`storage.shadow` set, each replica member gets its own `<name>-<n>-shadow` PVC, sized by it, mounted
at the primary's shadow path in `replica-seed` and `firebird`, and released like the data PVC. The
operator writes the databases with `shadow: true` among a target's (`replicaShadowedDatabases`) into
`.kubebird-seed/.shadows` (`replicaSeedShadowsName`) with the seed's ID, as data rather than in the
script, so a database's `shadow` setting never changes the replicas' pod template. For each,
`replicaShadowFunction` pipes an embedded `CREATE SHADOW 1 '<path>'` into `isql`, inside an `EXECUTE
BLOCK` that runs it only when `RDB$FILES` has no shadow 1, so a rerun doesn't fail with "Shadow 1
already exists", then chowns the new file to `firebird`, since the embedded engine creates it as root.
It must run before `gfix -replica read_only`, after which `CREATE SHADOW` is refused. Creating the
shadow on the replica, rather than copying the primary's file, keeps the transfer and the primary's
hold as they were.

The stale file is removed before the copy is moved into place because the copy still names the
shadow in `RDB$FILES` until `gfix -kill`, and its first attach takes any file at that path for its
shadow: confirmed against 4.0.3 (2026-12-22), where a seed over a shadow file left by an earlier copy
kept it, the replica then running on a shadow 500 rows behind (an activated copy of it held 500 rows
of 1001). Removed first, a container stopped in between finds the copy not yet installed and starts
again. The same Docker run, on 4.0.3 and 5.0.4, with the rendered script: the replica's server opens
the database with its shadow in `RDB$FILES` (`MON$REPLICA_MODE` 1), the script runs again on an
installed copy without error, and after `gfix -replica none` and an insert, an activated copy of the
replica's shadow holds every row (1001), the new one included.

`reconcileReplicaSeed` drives a seed, reading every step back from the pods so an operator restart
resumes where it was. `startReplicaSeed` waits until the primary's ready pod runs its current template
(`podTemplateRolledOut`), every `spec.databases` entry is created, every replicated database is
published, and neither a major upgrade nor a rollout is in progress. Then every replica needing a
seed becomes a target, marked `Seeding`, under a new random `seedID`. A replica that isn't streaming
(`Pending`, `Failed`, or `Seeding` with no seed recorded) needs every replicated database, and a
`Streaming` one the ones it lacks (`replicaSeedDatabases`); only a replica whose pod is up counts
(`seedPodStateOf`: held in `replica-seed`, or with its `firebird` container started), never one still
starting, which would hold the primary for a pod that may never come. `seedID` is random rather than
a counter: `status.replication` is cleared at `replicas: 0`, and a counter would then match a done
marker an earlier seed left on the primary's PVC. It identifies the latest seed, in progress or
finished, for the primary's pod template to carry, while `status.replication.seed` is only set while
one runs, from its start until the primary is ready again after the copy (`released` once the done
marker is written). With a `seedID` set and `spec.replicas` greater than 0,
`addReplicaSeedToPodTemplate` adds the primary's `replica-seed` init container after
`security-database-init` and the `kubebird.github.io/replica-seed-id` annotation, so the primary
restarts into the copy window.

`driveReplicaSeed` then moves the seed on. It drops from the seed the targets scaled away and the
databases dropped since it started. It waits for the primary to be held for this seed. Only then does
it restart each target still serving whose seeded marker isn't this seed's (`restartReplicaForSeed`:
marker removed, pod deleted), since a streaming target restarted while the primary still takes writes
would miss them in the databases it keeps. Once every remaining target is held, `startSeedRunIfNeeded`
starts a `seedRun` goroutine copying to the targets that have no manifest yet, so a multi-gigabyte
copy doesn't hold up the controller's worker. `copySeed` first runs `replicaSeedPrepareScript` in
each target, clearing what an abandoned copy left except verified copies. For a full seed (every
replicated database, `seedCopy.fullSeed`; a partial seed never includes the security database), it
then runs `replicaSeedCleanScript`, which removes from the held replica's data directory every
non-hidden regular file that isn't one of the copied databases, e.g. a database dropped while the
replica was `Failed` and never ready. That's done through exec rather than in the replica's own init
script, because changing that script changes the replica pod template and so restarts every replica
on an operator upgrade. For each file, it takes the primary's sha256, skips the file when the
replica's verified copy already matches, otherwise relays it into `<file>.partial` with a live byte
counter, and `replicaSeedVerifyScript` renames it only when its sha256 matches. Last,
`replicaSeedManifestScript` writes the seed's ID and, through a temporary file, the manifest, which the
replica's init container installs. The copy's progress is reported in the targets' status messages,
a failed copy is retried after `replicaSeedRetryDelay` (30s), and its end triggers a reconcile through
`seedEvents`, a `source.Channel`. Throughput is bound by the API server's exec streams, about 75 MB/s
on a single-node Kind cluster.

Once every target is ready with this seed's marker, the operator `touch`es the primary's done marker
and `releaseReplicaSeed` records `status.replication.seed.released`. The targets stay `Seeding` until
the primary's pod is ready again (user decision), when `finishReplicaSeedOnceServing` reads their
markers and `finishReplicaSeed` sets those holding this seed's ID `Streaming` with their databases and
any other target `Failed` (a target already set `Failed` in between stays so), then clears `seed`.
The replicas are only reported `Streaming` once the primary's pod is ready, i.e. its TCP probe passes;
`isql` may answer a moment later. A primary found serving for this seed without `released` recorded
(the done marker written, the status update lost) is released the same way. While a seed runs, the
Instance's phase is `Seeding` (see [reconcile-flow.md](reconcile-flow.md), step 6).

Two more pieces keep seeds from getting stuck. `releaseStaleSeedHold` (in `reconcileInstance`, after
the primary's StatefulSet) deletes a primary pod held for a seed that isn't the current one, e.g.
after `replicas: 0` mid-seed: the StatefulSet controller never replaces it itself, since with
`OrderedReady` pod management it doesn't roll an update onto a pod that isn't ready. And the
controller watches pods (`findInstanceForPod`, for the `firebird` and `firebird-replica` components
only, mapped through `kubebird.github.io/instance`), since nothing changes in a StatefulSet's status
when a pod that isn't ready reaches an init container. Without that watch, found by e2e, a replica
first seen still starting was never seeded.

`forgetReplicaSeed` clears `status.replication.seedID`, `seed` and `rollout`, and resets `logOffset`,
for a fresh primary PVC, which holds no done marker: the major upgrade's move to `Restoring` (user
decision; see [version-upgrades.md](version-upgrades.md)). A recreated Instance starts with an empty
status anyway.

### Dropped and recreated databases

A database removed from `spec.databases` is dropped on the primary by `reconcileDatabases`, and leaves
`replication.conf` with it, but stays in each replica's `databases` until `dropReplicaDatabases` drops
it there too (user decision). That happens once the replica's server is running and its pod is ready,
through the server, as SYSDBA (`replicaDropScript`): `gfix -shut single -force 0`, its status ignored,
then `DROP DATABASE` over `localhost:`, skipped when the file is already gone. Confirmed against 4.0.3
and 5.0.4: a `read_only` replica accepts `DROP DATABASE` as is, but not while anything is attached
("object ... is in use"), which the shutdown takes care of; a repeated shutdown fails ("Target shutdown
mode is invalid") while the drop then works. In async mode the script also removes the database's
receive marker and pending segments (see "Async mode"). A replica that's down keeps the name listed
until it's back; a full reseed keeps the names still to drop, and removes any such file it finds
anyway (`replicaSeedCleanScript`).

A database created or restored on the primary is a new file, whatever a replica held under that name,
so `reconcileDatabases` removes it from every replica's list (`forgetReplicaCopies`), and the next
seed copies it again over the older copy.

### Missed changes

`internal/controller/instance_replication_log.go`; [replication-research.md](replication-research.md),
section 5. Firebird's defaults are `disable_on_error = true` and `report_errors = false`, which Kubebird
keeps. With them, confirmed against 4.0.3 and 5.0.4, a sync replica the primary can't reach (its name
not resolving, nothing listening, not answering, or gone while attached) doesn't fail the primary's
commits (the proxy bounds how long they wait), but replication of that database stops until it's next attached afresh,
and the next attachment replicates again without what changed meanwhile: the replica silently has a
gap, and has to be seeded again. A conflict applying a change on the replica (e.g. a row missing
there) is only a `WARNING` in the replica's own log, never an error on the primary. What the primary
does leave is an entry in `/opt/firebird/replication.log` (a fixed path, with no setting for it),
entries being separated by an empty line:

```
<host> (primary) Sat Dec  5 17:10:30 2026
	Database: /var/lib/firebird/data/test.fdb
	ERROR: Unable to complete network request to host "127.1.0.<member>".
```

So while `spec.replicas` is greater than 0, `security-database-init` creates
`.kubebird-replication.log` on the primary's PVC (`replicationLogInitScript`: `touch`, `chown`,
`chmod`, since a `subPath` mount of a missing file would be created as a directory), and
`addReplicationToPodTemplate` mounts it over the log's path. The log survives a restart before the
operator read it, and can be read from the primary's `replica-seed` container as well as from its
server. `reconcileReplicationLog` (in `reconcileReplicas`, after `syncReplicaStatuses`, before the
drop and seed steps) execs `replicationLogReadScript` into the ready primary's `firebird` container or
its held `replica-seed` one; in neither state the read waits, since no server writes meanwhile. It
reads from `status.replication.logOffset`, starting over at 0 when the log is shorter (a fresh PVC),
whole lines only, up to `replicationLogReadLimit` (1 MiB). A read stopped by the limit ends at an
entry boundary, so an error is never parsed without its database, and returns a `waitingError`, so a
seed never starts on a stale read.

`parseReplicationLog` keeps the `ERROR` entries, and `replicasForLogError` maps each to replicas: the
one whose host the error quotes, none when it quotes another host (e.g. a replica scaled away), or,
when it quotes none, every replica `replicaTargets` sends the database to. `applyReplicationLogErrors`
then marks each through `markMissedChanges`. A `Streaming` replica becomes `Failed`, with `failedAt`
stamped, and the next seed copies every database to it (`startReplicaSeed` clears `failedAt`). A
`Seeding` replica whose seed isn't released yet missed changes to the databases it already held,
before the primary stopped for the seed (the log is read before every seed step, so before any copy
starts): its seed target is widened to every replicated database, and its own list keeps only the
names still to drop. Once the seed is `released` (the primary serves again with the copy installed),
a `Seeding` replica becomes `Failed` like a `Streaming` one, keeping its seed's databases too, so
`replication.conf` doesn't change. A `Pending` or `Failed` replica is ignored: it's seeded in full
anyway.

A `Failed` replica with `failedAt` stays in `replicaTargets` for its databases, so the seed that
follows lists the same replicas and only the primary's hold restarts it: one restart instead of two
(user request, 2026-12-16; `TestMissedChangesRestartPrimaryOnce`, and the e2e reseed step checks the
primary's StatefulSet gains exactly one ControllerRevision, `primaryRevision`). But each fresh
attachment on the primary tries to reach every replica it lists, up to 3s when it doesn't
answer, so `detachUnreachableReplicas` (after the fence) clears `failedAt`, leaving the replica out of
`replication.conf` (a restart), once it's older than `replicaRejoinTimeout` (3 minutes) and the
replica's server is neither running nor held for a seed (`replicaServerRunning`).
`failReplicasForUpgrade` and a seed's unseeded target set `Failed` without `failedAt`, so they leave
`replication.conf` as before. `fenceFailedReplicas` then removes the seeded marker from every ready
`Failed` replica, so its readiness probe takes it out of `<name>-ro`, since it may lack the primary's
latest changes.

Nothing signals a new log entry, so `Reconcile` requeues while `spec.replicas` is greater than 0
(`replicationLogPoll`) after `InstanceReconciler.ReplicationLogPollInterval`. That comes from the
manager's `--replication-log-poll-interval` flag (`cmd/main.go`): `DefaultReplicationLogPollInterval`
(30s) by default, refused at startup below 1s, with zero (as in tests) meaning the default. With the
Helm chart it's set through `manager.args`.

### Async mode

`internal/controller/instance_replication_async.go`; Phase 0, the design and the user decisions are
in [replication-research.md](replication-research.md), "Async mode". In async mode the primary writes
each replicated database's changes into journal segments, archives each one once it's full or after
the archive timeout, and the replicas apply the archived segments from a directory of their own. Three
findings, confirmed against 4.0.3 and 5.0.4, shape the design. A replica deletes every segment it
applies and keeps its progress in a `{<GUID>}` control file in its source directory, so replicas can't
share one. Online copies lose the replication sequence, so async seeds hold the primary exactly like
sync ones. And a replica that was down catches up with no gap. Firebird runs as root in the image and
in Kubebird's pods, so on an NFS replication volume what matters is root squashing, not uid 84.

On the primary, `asyncReplicationConfig` is what `replicationConfig` returns in async mode. It has one
block per database `asyncJournaledDatabases` lists, which are those `replicaTargets` sends somewhere,
as in sync mode, so the file only changes when a seed restarts the primary anyway. Each block sets
`journal_directory` on the primary's PVC (`.kubebird-journal/<db>`, `replicationJournalDir`);
`journal_archive_command`, running `asyncArchiveScript`; and `journal_archive_timeout` and
`journal_segment_count` from `async.archiveTimeoutSeconds` and `async.maxPendingSegments`
(`asyncReplicationSettings`, falling back to 60 and 64 when the CRD defaults weren't applied). The
archive script is a second key of the `<name>-replication` Secret, `kubebird-archive.sh`, hashed with
the configuration (`replicationConfigHash`). In async mode the whole Secret is also mounted as a
directory at `replicationAsyncDir` (`addAsyncReplicationToPodTemplate`), executable
(`replicationArchiveScriptMode`), so its third key, `replicas`, the replica pod names from
`spec.replicas`, unhashed, follows scaling without restarting the primary, which a `subPath` mount
wouldn't.

`asyncArchiveScript` copies a segment into every `archive/<replica pod>/<db>/` on the replication
volume that holds a `.kubebird-receive` marker (`replicaReceiveMarkerName`, written by the replica
side), through a temporary file staged in `archive/<replica pod>/`, above the replica's source
directory, and renamed into place (a replica opens every file in its source directory, hidden ones
too, and one renamed between its listing and its open fails it: see "Temporary copies in the source
directory" in `replication-research.md`), and skips a
copy already there, so a retry goes on where it stopped. A failed copy fails the command at once, and
Firebird retries it; the script never pauses or retries itself, because commits wait for the
archiver to go through the waiting segments, so any pause is paid once per segment by every commit
(confirmed against 4.0.3 and 5.0.4 on images built 2026-12-08: a 1s pause made commits take up to
~20s with 20 segments waiting, 20s of retries ~90s; failing at once, 0.2s). The cost is the log:
Firebird 5.0 retries a failed command in a tight loop, logging each failure (80 MB of `replication.log`
in 15 minutes of the replication volume being unavailable), so the operator trims the log (see
"Missed changes in async mode"). The script also deletes, best effort, the directory of any replica
missing from `replicas` (scaled away), since nothing else would and segments would pile up there;
without a readable list it deletes nothing.

Every access the script makes to the replication volume runs under `timeout`, as a command of its own
(`find`, `test`, `rm`, `cp`, `mv`, never a glob or a shell builtin, which `timeout` can't bound): 2s
each (`replicationVolumeTimeoutSeconds`), 30s for copying a segment
(`replicationCopyTimeoutSeconds`). An unreachable NFS server hangs a hard mount rather than failing
it, and the unbounded script used to hang with it, which stopped the primary: Firebird waited on the
command at the last detach, and new logins failed (4.0.3) or hung (5.0.4) until the volume answered
again (section 6 of `replication-research.md`, "Fencing"). NFS waits are killable, so `timeout`'s
`SIGTERM` ends them. A timed out access fails the whole command (exit 1, which Firebird retries)
rather than reading as a missing file: a timed out marker check read as false would skip the replica
and report the segment archived. So a hung volume now behaves like one that fails outright, except
that each retry costs the timeout: every commit pays it once per waiting segment (4.0.3 and 5.0.4 on Kind: 2s,
then 6, 8, 10 and 12s for the next commits, each in a session of its own). Firebird retries the
command only while the database is attached: once the last session detaches, the waiting segments
stay on the primary until the next attachment, as with any failed archive command. A missing archive
root now fails the command too, where the glob used to find nothing and report success; the init
container always creates it.

Firebird creates neither the journal nor the archive directory, and a missing one is an `ERROR`, with
the commits made meanwhile never journaled. So `security-database-init` also runs
`asyncReplicationInitScript` (`mkdir -p` and `chown firebird` of the archive root, the journal root
and each journal directory), with the replication volume mounted, and `addAsyncReplicationToPodTemplate`
mounts it at `replicationDataMountPath` in the `firebird` container too. The e2e spec, the first run
on real pods, found the script chowning a journal root it never created when no database was journaled
yet, i.e. before every first seed. The `<name>-replication` PVC itself is kept by
`reconcileReplicationPVC`, from `reconcilePVCs`: `ReadWriteMany` through `reconcilePVCWithAccessMode`,
size and class from `async.storage`, create-only and not owner-referenced, like the other PVCs. It
exists while the Instance has async replicas and is deleted otherwise (after a cache `Get`), and on the
Instance's deletion (`releaseReplicationStorage`, after `releasePrimaryAndShadowStorage`), but not on a
major upgrade.

On the replica side (`addAsyncReplicationToReplicaPodTemplate`, same file), each replica mounts its
own `archive/<pod>/` of the replication volume at `replicationDataMountPath`, through a `subPathExpr`
on a downward API `POD_NAME`, into `replica-seed` and `firebird`. Its `replication.conf` has a
`journal_source_directory` per database file the replica holds. `replicaSeedScript(true)` writes it
(`replicaAsyncSeedScript`'s `async_dirs`) onto the replica's data PVC as `.kubebird-replication.conf`
(`replicaReplicationConfFileName`, through a temporary file), creating each directory owned by
`firebird` (a block whose directory is missing logs an `ERROR` every ~30s), and the `firebird`
container mounts it with a `subPath`. `replica-seed` is the last init container, so this runs right
before the server starts, on both of the script's paths, already seeded or not. Replicas only read
the file when they start, which seeding a database into one does, since the pod is deleted. It used to
be a key of the `<name>-replica-aliases` ConfigMap rendered from `status.databases`, but a ConfigMap
mounted with `subPath` is never updated, and the replica pods are created with the Instance, before
its database, so CI found a replica (2 legs of 6) whose server started without `repl.fdb` and silently
never applied its segments; the e2e spec now checks the replica's file. The replicas' `databases.conf`
is still a `subPath` of that ConfigMap, with the same staleness for aliases on a replica's first start.

The seed script has two more async steps. When the replica isn't seeded yet, it first removes the
source directories of databases the replica has no file of (stale ones from an earlier replica of the
same name), while a partial seed keeps the other databases' pending segments and markers. And
installing each file of the manifest, it empties that database's directory and writes
`.kubebird-receive`, while the primary is still held, so no segment is missed or applied twice. In
async mode, `replicaDropScript` takes the database's source directory as `$3`: its marker and segments
are removed, so the archive command stops delivering there, but the directory stays, since the
running replica still lists it until it restarts.

### The spill directory, in async mode

Built on 2026-12-26 (`asyncArchiveScript`). A segment the archive command can't deliver, the
replication volume failing or hanging, goes to `.kubebird-spill/<database>/` on the primary's data
PVC, flushed to disk, and the command succeeds: Firebird keeps nothing waiting, so commits don't slow
down with every segment.

- **Order.** Replicas apply segments only in sequence, so while anything is spilled, new segments go
  there too, without touching the volume.
- **Draining** (`addSpillDrainToPodTemplate`). Every 5 seconds, `--drain` delivers what's spilled,
  oldest first, stopping at the first failure. So an idle database ships its last changes too, which
  Firebird, retrying only while the database is attached, never did. No lock is needed: a segment is
  deleted only once delivered, so a new one either finds it and queues behind, or is next.
- **In the firebird container, not the sidecar**, as the design had it: an instance with
  `failover.enabled: false` has no sidecar, and the container already has both volumes, the right user
  and the epoch. The loop wraps the server's command, the fencing wrapper or the image's own.
- **The limit**, `maxPendingSegments` per database. Past it, everything spilled is dropped, and every
  later segment, leaving a `.overflow` marker. Once the volume is back, the drain logs an error to
  `replication.log`, which has every replica of the database marked `Failed` and seeded again like any
  other. Not before: a seed restarts the primary, whose init container would hang on the volume.
  Until then the replicas stay `Streaming`, serving old data.
- **The epoch** covers the drain too: an old primary's spilled segments stay where they are. Without a
  valid epoch the archive command fails rather than spill, as before.
- The directory is deleted when async mode starts over with no replica seeded.

Confirmed on Kind on 2026-12-26 (4.0.3 and 5.0.4, the e2e spec): with the volume hung, the first
commit took 2.2 seconds, its one timeout, and the next four about 0.2 each (up to 12 before), and the
idle database shipped every row once the volume was back.

Covered by `TestAsyncSpillKeepsOrder`, `TestAsyncSpillOverflow`, `TestAsyncSpillEpoch`,
`TestSpillDrainCommand`, `TestAsyncArchiveScriptHungVolume`, and the async e2e suite's hung volume spec.

### Missed changes in async mode

On the primary's log, `transientAsyncLogError` drops archive command failures ("Unexpected result
(256) while executing journal archive command: ..."): the segment waits and the command is retried,
nothing is lost. They're rare now that such segments are spilled: a full data PVC, or an old
primary's epoch. What's left is what happens once `maxPendingSegments` segments wait: "Out of available
space in journal segments", then "Replication is stopped due to critical error(s)" (confirmed on 4.0.3
and 5.0.4, each with the database's `Database:` line, and repeated on every later attachment).
Replication of the database stops until it's next attached, so every replica holding it misses what
changed meanwhile. These errors name no host, so `applyReplicationLogErrors` marks every replica the
database is sent to.

A replica's own `replication.log` reports what it can't apply, e.g. "Required segment N is missing".
In async mode it's kept on the replica's data PVC (`replicationLogInitScript` in the replica's
`security-database-init`, mounted like the primary's), and `reconcileReplicaLogs` (in
`reconcileReplicas`, right after `reconcileReplicationLog`, async only) reads it from every replica
whose server runs, through `readReplicationLog` (shared with the primary), from
`status.replication.replicas[].logOffset`. Any error there goes through `markMissedChanges`, with the
rules above. The async seed script appends a line starting with `replicaLogSeededPrefix`
(`Kubebird: installed a seeded copy of <db>`) for every database it installs, and
`parseReplicaReplicationLog` drops the errors about that database logged before it: they're about the
copy it replaced, and would otherwise fail a reseeded replica again.

Once a log, the primary's or a replica's, reaches `replicationLogTrimSize` (16 MiB), the reader trims
it right after the read (`trimReplicationLog`, `replicationLogTrimScript`). Only the unread part is
kept, rewritten in place with `cat >`, since the file is bind-mounted into the `firebird` container
and replacing it would leave Firebird writing to the old one. On an async primary, the failing archive
commands' entries are dropped from what's kept (`awk` in paragraph mode, `mawk` in both images).
Reading then goes on from offset 0. Lines Firebird appends during the rewrite are lost, a user
decision over a spool or a pause. The read limit keeps up with the flood: reads go on every
`waitRequeueInterval` (5s) while more is left, so ~200 KB/s against the flood's ~90 KB/s.

### Scheduled backups from a replica

`spec.backup.source: replica` takes the scheduled backups (`spec.backup.retention`, see
[scheduled-backups.md](scheduled-backups.md)) from a replica, to keep their load off the primary. It
was researched and confirmed against the 4.0.3 and 5.0.4 images on 2026-12-19 (see
[replication-research.md](replication-research.md), section 5, "Scheduled backups from a replica"):
`gbak` backs up a `read_only` replica, sync or async, through its Services API, while the primary
commits at its usual rate and the replica keeps applying its changes.

`backupFromReplica` is true with `source: replica` and `spec.replicas` above 0 (and a logical mode,
which the CRD already requires: `source: replica` with `mode.type: physical` is refused, since
`nbackup` on a replica records its level 0 in the replica's own `RDB$BACKUP_HISTORY`, which a reseed
discards). With 0 replicas, the CronJobs are rendered exactly as without the field; scaling renders
them again on the next reconcile. The delete-time backup (`backupOnDelete`) and a major upgrade's
backup still come from the primary.

When it's true, the scheduled backup script (`scheduledBackupScript`, or
`streamingScheduledBackupScript` for an S3-only `Instance`) first runs `backupSourceScript`: an
`fbsvcmgr <name>-ro/<port>:service_mgr -info_server_version` probe (`replicaBackupServiceConnection`,
`spec.replication.service.port`, 3050 by default) under `timeout -s KILL 10`
(`backupSourceProbeTimeout`), killed rather than terminated since a connection to a replica that just
went away can get no answer, and `isql` was found to ignore SIGTERM while connecting to such an
address (see "Sync replication" in [testing.md](testing.md)); `fbsvcmgr` uses the same client
library. If it answers, `$CONN` is the replicas' Service, else the
primary's (`backupServiceConnection`), and the script says which in its log. `<name>-ro` only routes
to ready replicas, and a replica is only ready once seeded (its readiness checks the seeded marker,
which fencing and a reseed remove), so a seeding, fenced or failed replica is never picked. The choice
is made once per run: a replica failing in the middle of a backup fails the run (`gbak` exits 1,
"Error reading data from the connection", confirmed by killing the replica's server mid-backup),
without trying the primary.

Which replica serves a backup is left to Kubernetes: `mutateReplicaReadOnlyService` sets no
`sessionAffinity`, so kube-proxy picks a ready endpoint of `<name>-ro` per TCP connection (randomly in
iptables mode, round robin in IPVS mode). A `gbak` backup through the Services API is one connection,
so each database's backup comes whole from one replica, but the probe and each database's `gbak` are
separate connections: with several replicas, a run's databases can come from different ones, and the
log doesn't name the pod. In sync mode that changes nothing; in async mode the replicas may lag by
different amounts, which only matters as much as the databases of a run being taken in turn, each its
own snapshot, already does. Pinning the backups to one replica (e.g. the highest-numbered one,
through the headless Service) was considered on 2026-12-19 and left out.

A replica has no backup volume, so the server can't write the backup itself the way
`-action_backup`'s `-bkp_file` has the primary do. `writeReplicaBackup` streams it instead: `gbak
-backup -se "$CONN" <database> stdout`, redirected into the same `<frequency>/<database>-$TS.fbk` on
the Job's mount of the backup PVC, the file deleted before the script fails when `gbak` does, so a
truncated backup is never left looking like a good one. The Job still runs on the primary's node,
since the backup PVC is `ReadWriteOnce`; the backup's bytes cross the network from the replica. The
file is written by the Job, as its user, rather than by the server. Compression (`gzip -f` after the
backup), the timestamp claim and pruning are unchanged. Without a `local` destination, the streaming
script passes `"$CONN"` to the same `gbak ... stdout` it already pipes into the bucket. Falling back
to the primary also streams with `gbak` rather than using `-action_backup`, so that a run takes the
same path whichever server answers.

Restoring: a backup taken from a replica keeps the replica flag ("read-only replica" in `gstat -h`)
and restores as a read-only replica, refusing every write ("attempted update during read-only
transaction"), unless restored with `gbak -create -replica none`, which restores it writable and
changes nothing for a backup of the primary (confirmed on both images: publications, replica mode
and writability come out the same as without it). Kubebird's own restore
(`gbakRestoreArgs`, used by `restoreDatabaseIfBackedUp` after a delete/recreate, a major upgrade or a
restore from S3) only restores `base/` backups, always taken from the primary, but adds `-replica
none` whenever `gbakHasReplicaSwitch`: Firebird 4.0 or later by `spec.version`'s major, else by the
detected version, the switch left out when neither says. Firebird 3.0's `gbak` refuses the switch
("found unknown switch", confirmed against 3.0.14). The security database's restore in
`security-database-init` is left alone: scheduled backups never include it.

Async replicas lag behind the primary, so their backups do too: in the Phase 0 run, with
`journal_archive_timeout = 2`, a backup taken from the replica under writes held about 100 fewer
commits than the primary had made; with Kubebird's default `archiveTimeoutSeconds` of 60, expect up
to a minute or more. A database added to `spec.databases` is in `status.databases` before its seed
has copied it to the replicas; the seed takes them out of `<name>-ro` while it runs, but a run
starting in between fails on that database.

### Testing

The unit tests are plain Go tests on a fake client, most of them running the rendered shell scripts
under `sh` with stub binaries on `PATH`.

`instance_replication_test.go` covers `replicationConfig` (`TestReplicationConfig`,
`TestReplicationConfigSeeding`), `checkReplicationSupported`, the primary's pod template (no trace
without replicas, a seeding replica not changing the hash, a streaming one changing it),
`reconcileReplicationSecret` (owner reference, deleted at 0), `reconcilePublications` without exec
(the security database only recorded once rolled out, status cleared at 0), `forgetPublications`, and
runs `securityDatabasePublishScript` under `sh` with a stub `isql` (embedded, no password, a failure
stopping the script). `instance_replica_test.go` covers a replica member's StatefulSet (no
`FIREBIRD_ROOT_PASSWORD`, probes, a role-neutral selector, `OnDelete`, the member's data PVC from
`storage.primary` or `replication.storage`, labelled with its member and not owned, immutable fields
kept on update, affinity), the aliases (`RemoteAccess` true only for replicas), both Services,
`reconcileReplicas` (statuses kept across scaling, the member scaled away deleted with its PVC,
everything deleted at 0 but the primary's PVC; spec changes must be stored with `Update`, since the
fake `Status().Update` reads the stored spec back), `rollOutdatedReplicas` (one at a time, the last
member first, waiting for a streaming one to be back and ready, nothing during a seed),
`TestReconcileReplicaMembersWaitsForDeletedPVC`, and runs `replicaSecurityDatabaseInitScript` under
`sh`. `instance_members_test.go` covers `replicaMembers` (order kept, the last dropped, the lowest free
ordinal, never the primary's), `removeStaleMembers` (never the primary's, another Instance's, a
StatefulSet the Instance doesn't control, or the backup PVC) and `TestDeletionReleasesReplicaMembers`;
each was seen failing against the behaviour broken on purpose.

`instance_replica_seed_test.go` runs both seed scripts under `sh` with stub `gfix` and `chown` and the
data path moved into a temporary directory: waiting, stale markers, resuming after a failed `gfix`,
and manifests with paths, hidden or missing files. It also has `TestMajorUpgradeForgetsReplicaSeed`.
Both rendered scripts were also run in the 4.0.3 and 5.0.4 images, under dash with the real `gfix`.
`instance_replica_seed_driver_test.go` drives seeds on a fake client with every exec run on the test
machine against a temporary directory per pod (`podFS`, the data path moved there): a whole seed
(start, primary template, copy, the real `replicaSeedScript` installing it, resuming without copying
again after an operator restart, the release staying `Seeding` until the primary is ready, finish), a
database added to a streaming replica, `copySeed` reusing verified copies and never renaming a corrupt
one, what keeps a seed from starting, finishing after the window (released first, finished once the
primary is ready), a target `Failed` after the release staying so, `replicaSeedInProgress`,
scaled-down targets, `releaseStaleSeedHold`, `dropReplicaDatabases` with stub `gfix` and `isql`,
`findInstanceForPod`, and a full seed removing stale databases (`TestCopySeedRemovesStaleDatabases`).

`instance_replication_log_test.go` covers missed changes: parsing real log samples, the read script
under `sh`, attribution to replicas, a released seed's target set `Failed`, reading from a held
primary, a log longer than one read, fencing, the log's mount, the poll interval,
`forgetReplicaSeed` resetting the offset, `TestMissedChangesRestartPrimaryOnce` and
`TestDetachUnreachableReplicas`. `instance_replication_async_test.go` runs the archive script under
`sh` (marked replicas only, no temporary file left, never one in the source directory
(`TestAsyncArchiveScriptStagesOutsideSource`), retries, no replica, a failed copy, a scaled-away
replica's directory deleted, every access to a hung volume bounded and failing the command
(`TestAsyncArchiveScriptHungVolume`)), the async seed script (stale directory removed, installed databases
marked, an unseeded one's directory empty, a seeded restart keeping pending segments and creating new
directories) and the drop script, and covers both configurations, the init script, both pod
templates, the Secret (replica list unhashed) and the replication PVC's lifecycle.
`instance_replication_async_log_test.go` covers the primary's async log with real 4.0.3 entries, the
replica log parser around an install line, `reconcileReplicaLogs` (a serving `Streaming` replica
failed, a held one not read, an entry read once, nothing in sync mode), the trim script (same file
kept, unread part only, archive failures filtered), and a reconcile trimming past the size and reading
on from 0. All three rendered async scripts were also run under dash in the 5.0.4 image. The rollout
and version label tests (`TestFenceBeforeMajorChange`, `TestLabelReplicaVersions`) are described in
[version-upgrades.md](version-upgrades.md) and [reconcile-flow.md](reconcile-flow.md), step 6a.

`instance_backup_replica_test.go` covers scheduled backups from a replica: `backupFromReplica`, the
`-ro` connection's port, and runs the rendered scripts under `sh` with stub `fbsvcmgr` (the probe,
answering or not) and `gbak` against a temporary backup volume: backups streamed from the replica, or
from the primary when none answers, the expired backup pruned, a failed `gbak` leaving no partial
file and pruning nothing, compression, the primary's `-action_backup` kept for `source: primary` or
0 replicas, and the S3 streaming script through either connection. `TestGbakRestoreArgs` and
`TestGbakHasReplicaSwitch` cover `-replica none`. The rendered local script was also run in the 4.0.3
and 5.0.4 images against a real primary and sync replica: from the replica, falling back when the
replica was stopped or paused (the probe killed after 10 seconds), and failing with no file left
when the replica was killed mid-backup; its backup, restored with `gbakRestoreArgs`'s exact flags,
was writable and held every row.

The envtest `Context("When validating spec.replicas and spec.replication", ...)` covers the CEL
rules, and `Context("When validating spec.backup.source", ...)` the `source` default, its enum and
its refusal with `mode.type: physical`. The e2e specs `instanceReplicationSpecs` (sync) and `instanceAsyncReplicationSpecs` (async)
run every flow above on Kind, including deleting a replica's pod under writes; what each checks is in
[testing.md](testing.md).

### Moving a legacy Instance onto member names

`internal/controller/instance_promotion.go`. An `Instance` created by Kubebird 0.5.0
(`status.names: Legacy`, see [reconcile-flow.md](reconcile-flow.md), section 2a) keeps 0.5.0's names
only while standalone: enabling replicas moves it onto member names, seeding a replica member and
then promoting it, as decided on 2026-12-21 ([replication-research.md](replication-research.md),
section 6). Built on 2026-12-22.

1. **One member, seeded.** While `legacyMigration` (replicas enabled, names still `Legacy`),
   `replicaMembers` asks for a single replica member whatever `spec.replicas` says. The legacy
   primary has no ordinal, so it's `<name>-0`. It's seeded like any replica, with the primary held.
2. **The primary stays held.** Once the member holds its copy and is ready, `driveReplicaSeed` calls
   `startLegacyPromotion` instead of writing the primary's done marker: the primary, stopped since
   the copy started, holds nothing the copy lacks, so no change can be lost, in sync or async mode,
   and nothing needs fencing. It records `status.replication.promotion` (`member`, `from`, the
   databases copied, stage `Fencing`) and clears the seed. The downtime is the seed's hold, which
   enabling replicas costs anyway, plus the promoted member's restart.
3. **`Fencing`.** `reconcilePromotion` deletes the legacy `<name>` StatefulSet (only one the
   `Instance` controls) and waits for its pod to be gone.
4. **`Promoting`.** Through the member's running replica server's pod, it writes the databases to
   promote to `.kubebird-promote` on its data volume (`promoteListScript`), then, in one status
   update, makes the member `status.primaryMember`, sets `status.names` to `Members`, drops the
   member's replica entry and `status.replication.seedID` (else the new primary's template would hold
   it for a done marker its volume never had), and clears the promotion.
5. **Restart as the primary.** The next reconcile renders the member's StatefulSet as the primary's
   (`mutateStatefulSet`, which also switches it from the replicas' `OnDelete` to `RollingUpdate`), so
   its pod restarts with the primary's template. `promoteDatabasesScript`, first in its
   `security-database-init` init container (on every member's template, never a legacy
   StatefulSet's, whose template an operator upgrade mustn't change), runs an embedded
   `gfix -replica none` on each listed database, then removes the replica's seeded marker and the
   list. Every step can run again: `gfix -replica none` on a database out of replica mode succeeds.
   The init container mounts the member's shadow volume (with `storage.shadow`), which it otherwise
   doesn't need: `gfix -replica none` attaches the database, and one whose shadow file it can't see
   drops its shadow, gfix failing but leaving the database out of replica mode, so the next start
   succeeds with no shadow (found by e2e, then confirmed against 4.0.3 and 5.0.4 on 2026-12-22).
6. **Release.** Once the new primary is ready on its current template, `releaseLegacyStorage` deletes
   `<name>-primary` and `<name>-shadow` (only with names `Members`, and only PVCs labelled with this
   `Instance`); deleting the `Instance` does too, should its new primary never become ready. The
   other replicas are then seeded from the new primary as new members, `<name>-1` on, a second hold
   of the primary. Seeding them with `<name>-0` in the first seed would save it in sync mode, where
   replicas follow a promoted primary (Phase 0 of 2026-12-19), but not in async mode, where their
   apply state would need resetting; one path for both modes was kept.

**Offline, not online** (Phase 0, 2026-12-22, against 4.0.3 and 5.0.4, in Docker containers laid out
like a replica pod). The plan was `gfix -replica none` through the running replica's server. Over
`localhost`, it fails with "lock time-out on wait transaction, object ... is in use" while any other
attachment to the database is open, such as a client reading through `<name>-ro`, and it always fails
for the security database, which the server keeps attached. With the server stopped, an embedded
`gfix -replica none` succeeds on both, twice in a row; ownership is kept; the server then starts as a
primary (the security database without `RemoteAccess`), takes inserts and `CREATE USER`, the new user
logs in, and `RDB$DEFAULT` stays published. Since the role's labels live in the pod template, the
member restarts to take the role anyway, so doing it offline costs nothing.

Not handled: the member's pod scheduled on a node other than the backup PVC's, with node-bound
storage. The new primary mounts the backup volume, which the legacy primary had, so a
`ReadWriteOnce` backup PVC on node-local storage keeps it `Pending`. Failover has the same problem.

### Failover

Built so far (2026-12-26): the API, the primary's probes and failure detection. A failed primary is
only reported; nothing is promoted until the old primary can be fenced.

**API.** `spec.replication.failover` has `enabled` (default true) and `after` (default `5m`, at
least `1m`, checked by a CEL rule: it must stay well above the 30s readiness window below). An
omitted `failover` gets no CRD defaults (`omitzero`), so `failoverEnabled` and `failoverAfter` apply
them too.

**Probes.** Every primary, standalone and legacy ones included, gets a liveness probe (6 x 10s, after
30s, the replicas' own) and a readiness probe (3 x 10s), both TCP on 3050. The windows are the W and
T fencing will use ([replication-research.md](replication-research.md), "Fencing"). Upgrading the
operator from 0.5.0 already restarts the primary once for the role label, so they add no restart;
the replicas' template doesn't change. Confirmed against 3.0.14, 4.0.3 and 5.0.4 (2026-12-26): 200
connections opened and closed at once leave no thread or descriptor behind in the server, and
nothing in `firebird.log`.

**Detection.** `trackPrimaryReadiness`, right after `reconcilePromotion` and so before any step that
fails or waits because the primary is down, records in `status.replication.primaryNotReadySince` when
the operator first saw the primary's pod not ready or missing. It's cleared once the pod is ready,
and never set while an operation holds the primary on purpose (`primaryHeld`: a seed, a rollout with
sync replicas, a major upgrade, a promotion), with failover disabled, or with no streaming replica,
which leaves nothing to promote. Past `failover.after` (`primaryFailed`), the `Available` condition
turns to reason `PrimaryFailed`.

Two limits to settle with the promotion: a primary lost for good during one of those operations is
never counted, since the operation stays recorded; and a count recorded before the operator itself
stopped goes on when it starts again, even if the primary was ready in between.

Covered by `TestPrimaryProbes`, `TestTrackPrimaryReadiness`, `TestPrimaryFailed`,
`TestReconcileReportsFailedPrimary` and the envtest spec on the field's defaults and validation.

### Fencing: the sidecar and the server wrapper

Built on 2026-12-26 as programs of their own: `internal/fence`, the
sidecar `cmd/fence` and its image (`Dockerfile.fence`, `make docker-build-fence`, `FENCE_IMG`
defaulting to `quay.io/kubebird/fence:dev`; published by `fence-X.Y.Z` tags, see
[release.md](release.md)). The design is in [replication-research.md](replication-research.md),
"Fencing".

**The Lease.** `Renewer` updates the Lease's `renewTime` every 5s, each request bounded to 4s, as
long as `holderIdentity` is its own member. It never creates the Lease nor takes it: only the
operator says who holds it, so the sidecar's Role needs `get` and `update` on that one name. A
renewal is a single update of the copy last read, so a holder changed by the operator shows up as a
conflict, and the Lease is read again at once.

**The permit.** The two containers share a file in an `emptyDir`, `<boot id> <uptime>`: the server
may run until that second of the node's uptime. Each renewal grants 30s (T) from just before it was
sent. The design had a plain signal file; a permit that expires also fences the server when the
sidecar itself dies or hangs, and the boot ID voids one left over by a node reboot, which the
`emptyDir` survives while the uptime starts again. Another holder, or no Lease, revokes it at once;
any other failure lets it expire.

**The wrapper** (`WrapperCommand`, the Firebird container's command to be) checks the permit every
second, and runs the image's `entrypoint.sh firebird` only while it's valid. Otherwise it holds, the
container running. To stop the server it signals `fbguard` and waits for `firebird` to be gone: the
image's entrypoint, signalled itself, exits without waiting for either. After 20s it kills them, so a
fenced server is gone within about 52s, inside the 60s of W. Deleting the pod stops the server the
same way.

Confirmed on 2026-12-26 against 3.0.14, 4.0.3 and 5.0.4 in Docker: without a permit no server starts;
revoking it stops the server in about half a second with an attachment open, the container not
restarted; a new permit starts it again with the committed row there; stopping the container takes
about 2s and exits 0. On Kind with 5.0.4 and the sidecar's image as a native sidecar, not root: no
server without the Lease; serving a second after it's created; fenced 5s after it moves to another
member, serving again 5s after it comes back; fenced 30s after renewals start being refused; no
container restarted throughout.

Covered by `internal/fence`'s tests, the wrapper's run under `sh` with stub `entrypoint.sh`, `pkill`
and `pgrep`.

### Fencing in the primary's pod

Wired in on 2026-12-26 (`instance_fencing.go`), when `fencingEnabled`: replicas, failover enabled, and
not a legacy instance's primary, which the move onto member names holds and deletes. Turning it on or
off changes the primary's template, so it restarts.

- **The pod** (`addFencingToPodTemplate`). The sidecar is the first init container, with
  `restartPolicy: Always`, so it renews the Lease through the other init containers' holds and stops
  after the server. The design's startup probe, holding Firebird until the first renewal, was left
  out: the wrapper holds the server anyway. The pod runs as `<name>-firebird`, whose token is mounted
  in the sidecar only. Without fencing, `serviceAccountName` and the deprecated `serviceAccount` are
  both cleared: the API server copies either into the other.
- **Liveness.** `LivenessCommand`, an exec probe, replaces the TCP one: it passes while the server is
  held without a permit, since restarting the container would only delay it by the kubelet's backoff,
  and otherwise connects to 3050 with bash.
- **The Lease** (`reconcilePrimaryLease`), `<name>-primary`, is created and moved by the operator
  before the StatefulSet is touched. The holder is patched, since an update would keep conflicting
  with the renewals.
- **Self-repair.** The operator watches the ServiceAccount, Role, RoleBinding and Lease (its holder
  and deletion only, `leaseHolderChanged`, not every renewal): losing any of them stops a healthy
  primary. They are owned by the `Instance`, and deleted once a primary without the sidecar has
  rolled out (`releaseFencing`).
- **Without fencing**, a sync primary still runs the sidecar, only as a proxy (see "The proxy, in sync
  mode").
- **The image** is `fence.DefaultImage`, or the manager's `FENCE_IMAGE`, e.g. for a private registry.

Covered by `instance_fencing_test.go`, `TestLivenessScript`, and an e2e spec of the sync replication
suite moving the Lease away with the operator stopped.

### The failsafe's protocol

Built on 2026-12-26 (`internal/fence/failsafe.go`). The same sidecar image runs either side: `-lease` with `-failsafe` on the primary, `-listen`
with `-failsafe` on a replica.

- **The primary** (`Confirmer`) asks every replica at once when a renewal fails for any reason but
  the Lease being another member's. If each confirms within 3s, the permit is extended by T, 30s,
  from before they were asked; otherwise it's left to expire. No replica to ask, a name that doesn't
  resolve, or a list that can't be read count as a refusal. A failed renewal and a round take up to
  7s, so at least three are tried before a permit expires.
- **A replica** (`Answerer`) records when it confirms before answering, and must then refuse to be
  promoted for W, 60s (`PromotableIn`): longer than T plus the up to 22s the server takes to be gone.
  A sidecar that just started doesn't know what it confirmed before, so it counts as having just
  confirmed.
- **Messages** are HTTP on port 3055, signed with HMAC-SHA256 with the instance's key, over a prefix
  telling a request from an answer. A request names its target, and carries the sidecar's random boot
  ID and a growing counter, so a replica refuses a replay; an answer carries its request's signature
  and the replica's name. The key and the list of replicas are read again at each use, from a mounted
  Secret. A replayed request can still be accepted once by a replica whose sidecar restarted since:
  that only delays a promotion.

**What the promotion must respect**, for there never to be two primaries:

- **Every member is asked, not only the candidate.** The primary's mounted list lags behind a scale
  by up to a minute or so: it may be serving on the confirmations of older replicas, without having
  asked a new one, which would then agree to be promoted. So no replica member may still be within
  its W, pods being deleted included, and scaling must wait while the primary isn't ready.
- **Agreeing is final.** A replica that agreed to a promotion must refuse every later confirmation,
  its sidecar restarting included.

Covered by `failsafe_test.go`, each side against the other over HTTP, forged and replayed messages
included.

### The failsafe in the pods

Wired in on 2026-12-26 (`instance_fencing.go`), when `fencingEnabled`.

- **The replicas** (`addFailsafeToReplicaPodTemplate`) carry the sidecar as their first init container,
  so it confirms through the seed's hold too.
  Adding it, or changing `failover.enabled`, changes the replicas' template: each restarts once, and
  in sync mode is seeded again.
- **The Secret** (`reconcileFailsafeSecret`), `<name>-fence`, holds the key, generated once, and the
  replicas (`failsafePeers`): every member `spec.replicas` asks for, seeded or not. Only the sidecars
  mount it. Kubelets refresh a mounted Secret after up to a minute or so, without restarting anything.
  Deleting the Secret rotates the key; until every pod has the new one, replicas don't confirm, which
  only matters if the API server is lost in that minute.
- **What still stops the primary** in an API server outage: any replica down, not scheduled yet or
  restarting, or CoreDNS not answering. That's the price of never having two primaries.
- **No NetworkPolicy**, unlike the design's plan. Selecting the Firebird pods would block all their
  other inbound traffic, so it would have to allow 3050 from everywhere, and policies only add up: it
  would undo a user's own policy restricting 3050. The signatures protect the port already. Where the
  user's policies restrict the Firebird pods, they must allow 3055 between them (README).

Covered by `TestFailsafeReplicaPodTemplate` and `TestReconcileFailsafeSecret`, and by the replication
e2e suites for the pods starting and seeding with it.

Confirmed on Kind on 2026-12-26 (5.0.4, sync, two replicas), by moving the API server's static pod
manifest away: with it gone, the primary accepted connections throughout 108 seconds; with one
replica's sidecar frozen (`SIGSTOP`) too, it stopped 31 seconds later and stayed down; it served again
within seconds of the sidecar resuming, and through the API server's return. No Firebird or sidecar
container restarted. No e2e spec does this yet: it also takes down the operator and the cluster's
controllers.

### A Lease per member

Built on 2026-12-26 (`reconcileMemberLeases`, `internal/fence/heartbeat.go`). Each member's sidecar,
whatever the member's role, renews a Lease named after the member (`<name>-<n>`) every 10 seconds, on
its own: it grants nothing and never delays the primary's. It tells the operator that a member's node
reaches the API server again, which a fenced old primary's readiness never does. **Nothing reads it
yet**: the promotion will.

- The operator creates the Leases and deletes those of members gone, or all of them once fencing is
  off. Their label is `kubebird.github.io/member`; the primary's Lease doesn't carry it.
- The replicas' sidecars now need a token, so their pods run as `<name>-firebird` too, whose Role
  lists every Lease by name, following `spec.replicas`.

### The epoch, in async mode

Built on 2026-12-26. It stops what timing can't: an old primary frozen (a paused VM, say) through a
promotion, waking up to ship a segment before it notices the lost Lease.

- **The epoch** (`replicationEpoch`) is `<Instance UID> <n>`, `n` being `status.replication.epoch`,
  incremented in the same status update that moves the role. The UID makes a volume left by an earlier
  `Instance` of the same name start over.
- **The primary's own** is in its pod's environment (`KUBEBIRD_EPOCH`), fixed for the pod's life, and
  inherited by the archive command (confirmed against 4.0.3 and 5.0.4). Not in the replication Secret:
  the old primary mounts that too, and would get the new epoch as soon as the kubelet refreshed it.
- **The volume's** is `.kubebird-epoch`, written by `security-database-init` before the server starts
  (`replicationEpochScript`), over anything but a newer one.
- **The archive command** refuses, failing, unless both are equal: first of all, before deleting the
  directory of a replica missing from its list (an old primary's list is outdated too), and right
  before each rename. So the old primary keeps its segments, for a manual recovery.
- **What's left open:** a primary frozen between that last check and the rename itself, a single short
  call, still delivers that one segment.
- An epoch file deleted by hand stops the shipping until the primary restarts.

**What the promotion must respect:** the epoch must be on the volume before the replicas apply their
last segments and reset, not only once the new primary's pod starts.

Covered by `TestReconcileMemberLeases`, `TestHeartbeat`, `TestReplicationEpochScript` and
`TestAsyncArchiveScriptEpoch`, and by both replication e2e suites: the members' Leases renewed while
the primary is fenced, and nothing shipped while the volume holds another epoch.

### Not done yet

The promotion itself is still open. The open items are listed in [replication-research.md](replication-research.md), section 6.
