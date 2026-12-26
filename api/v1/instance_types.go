/*
Copyright 2026 Enrico Bianchi.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// InstanceSpec defines the desired state of Instance
// +kubebuilder:validation:XValidation:rule="!self.databases.exists(d, d.shadow) || has(self.storage.shadow)",message="storage.shadow is required when any database has shadow enabled"
// +kubebuilder:validation:XValidation:rule="!has(self.backup) || !self.backup.enabled || size(self.backup.destinations) > 0",message="backup.destinations must contain at least one entry when backup.enabled is true"
// +kubebuilder:validation:XValidation:rule="self.databases.all(d, !has(d.owner) || d.owner == 'sysdba' || d.owner == 'SYSDBA' || (has(self.authentication) && d.owner in self.authentication))",message="databases[].owner must be sysdba or a user declared in authentication"
// +kubebuilder:validation:XValidation:rule="!has(self.replicas) || self.replicas == 0 || !self.version.startsWith('3.')",message="replicas needs Firebird 4.0 or later: Firebird 3 has no replication"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.replicas) || oldSelf.replicas == 0 || (has(self.replication) && has(self.replication.mode) ? self.replication.mode : 'sync') == (has(oldSelf.replication) && has(oldSelf.replication.mode) ? oldSelf.replication.mode : 'sync')",message="replication.mode can't change while replicas is greater than 0: scale the replicas to 0 first"
type InstanceSpec struct {
	// image is the container image used to run the Firebird instance.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// version is the Firebird version to deploy, used as the image tag.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Version string `json:"version"`

	// databases is the list of databases to create on the instance.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinItems=1
	// +listType=map
	// +listMapKey=name
	Databases []DatabaseSpec `json:"databases"`

	// service configures the Service exposing the instance.
	// +optional
	Service ServiceSpec `json:"service,omitzero"`

	// storage configures the persistent volumes backing the instance.
	// +kubebuilder:validation:Required
	Storage StorageSpec `json:"storage"`

	// authentication configures the instance's Firebird users, keyed by
	// user name: "sysdba" for SYSDBA itself, any other key for a regular
	// user Kubebird creates (and keeps the password of) in the security
	// database.
	// +optional
	Authentication AuthenticationSpec `json:"authentication,omitempty"`

	// backup configures backing up the instance's databases.
	// +optional
	Backup BackupSpec `json:"backup,omitzero"`

	// replicas is the number of read-only replicas of the instance, not
	// counting the primary, kept up to date by Firebird's own replication
	// (see replication). Needs Firebird 4.0 or later. 0 (the default)
	// disables replication. Each replica is seeded with a copy of the
	// primary's database files, taken while the primary's server is
	// stopped: adding replicas, or a database while there are some,
	// restarts the primary, which serves nothing until the copy is done.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=8
	// +optional
	Replicas int32 `json:"replicas,omitempty"`

	// replication configures how the replicas are kept up to date; see
	// ReplicationSpec. Only takes effect when replicas is greater than 0.
	// +optional
	Replication ReplicationSpec `json:"replication,omitzero"`

	// affinity is copied as is into the Firebird pods' spec.affinity, e.g.
	// a pod anti-affinity keeping the primary and the replicas on different
	// nodes. Changing it restarts the pods. Kubebird's Firebird pods carry
	// the labels kubebird.github.io/instance: <name> and
	// app.kubernetes.io/component: firebird; select on both in a required
	// pod anti-affinity term: the scheduled backup Jobs' pods carry
	// kubebird.github.io/instance too and, with a local backup destination,
	// have to run on the Firebird pod's node, so a term selecting on that
	// label alone would leave them Pending (the scheduler applies a running
	// pod's required anti-affinity to the pods coming after it too). The scheduled backup Jobs and the delete-time backup Pod
	// don't get this affinity: they follow the Firebird pod's volumes.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
}

// ReplicationMode is how the primary sends its changes to the replicas.
// +kubebuilder:validation:Enum=sync;async
type ReplicationMode string

const (
	// ReplicationModeSync has the primary push every change to each replica
	// over the network, a commit waiting until every replica has it.
	ReplicationModeSync ReplicationMode = "sync"
	// ReplicationModeAsync has the primary archive its replication journal
	// on a shared ReadWriteMany volume, which the replicas apply from.
	ReplicationModeAsync ReplicationMode = "async"
)

// ReplicationSpec configures how an instance's read-only replicas are kept
// up to date with the primary, through Firebird's own replication.
// +kubebuilder:validation:XValidation:rule="(has(self.mode) && self.mode == 'async') == has(self.async)",message="replication.async must be set exactly when replication.mode is async"
type ReplicationSpec struct {
	// mode is sync (the default: the primary pushes every change to each
	// replica, so every commit waits on the replicas, and needs nothing
	// else) or async (journal shipping through the volume configured in
	// async, which needs a StorageClass supporting ReadWriteMany). Can't
	// change while replicas is greater than 0: scale the replicas to 0
	// first.
	// +kubebuilder:default=sync
	// +optional
	Mode ReplicationMode `json:"mode,omitempty"`

	// storage is each replica's own data volume. Defaults to the class and
	// size of storage.primary.
	// +optional
	Storage *StorageVolumeSpec `json:"storage,omitempty"`

	// service configures the "<name>-ro" Service, load-balancing across the
	// replicas.
	// +optional
	Service ServiceSpec `json:"service,omitzero"`

	// async configures async replication. Required when mode is async,
	// refused otherwise.
	// +optional
	Async *AsyncReplicationSpec `json:"async,omitempty"`

	// failover configures what happens when the primary fails; see
	// FailoverSpec.
	// +optional
	Failover FailoverSpec `json:"failover,omitzero"`
}

// FailoverSpec configures how a failed primary is detected. A primary has
// failed once its pod has been not ready for longer than after, while at
// least one replica is streaming. A primary Kubebird holds on purpose,
// while seeding replicas or changing version, never counts as failed.
// Today a failed primary is only reported, in the Available condition: no
// replica is promoted yet.
type FailoverSpec struct {
	// enabled turns failure detection on. Defaults to true; set it to
	// false when the replicas only scale reads.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// after is how long the primary's pod must have been not ready before
	// the primary has failed, e.g. "5m" (the default) or "90s"; at least
	// one minute.
	// +kubebuilder:default="5m"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m')",message="failover.after must be at least 1m"
	// +optional
	After *metav1.Duration `json:"after,omitempty"`
}

// AsyncReplicationSpec configures async replication: the primary archives
// its replication journal segments on a shared volume, and every replica
// applies them from it.
type AsyncReplicationSpec struct {
	// archiveTimeoutSeconds is how long the primary waits before archiving
	// a journal segment that isn't full yet, and so how far behind the
	// replicas can fall when there's little traffic.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=60
	// +optional
	ArchiveTimeoutSeconds int32 `json:"archiveTimeoutSeconds,omitempty"`

	// maxPendingSegments is how many journal segments may wait on the
	// primary's volume for archiving, e.g. while the replication volume
	// is unavailable (Firebird's journal_segment_count). Each holds up to
	// 16 MiB, so size the primary's storage for it. Past it, replication
	// stops (Firebird 5.0 also blocks every commit for minutes meanwhile)
	// and every replica is seeded again.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=64
	// +optional
	MaxPendingSegments int32 `json:"maxPendingSegments,omitempty"`

	// storage is the "<name>-replication" volume holding the archived
	// journal segments and the replicas' seeds, mounted by the primary and
	// every replica. Its StorageClass must support ReadWriteMany.
	// +kubebuilder:validation:Required
	Storage StorageVolumeSpec `json:"storage"`
}

// DatabaseSpec defines a single database to create on the instance.
// +kubebuilder:validation:XValidation:rule="has(self.owner) == has(oldSelf.owner) && (!has(self.owner) || self.owner == oldSelf.owner)",message="owner can't be changed: Firebird can't change a database's owner"
type DatabaseSpec struct {
	// name is the database file name, e.g. "instance.fdb".
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// alias is the database alias clients use to connect.
	// Defaults to the database name if not specified.
	// +optional
	Alias *string `json:"alias,omitempty"`

	// shadow enables a shadow (mirror) database for this database.
	// Requires storage.shadow to be set.
	// +kubebuilder:default=false
	// +optional
	Shadow bool `json:"shadow,omitempty"`

	// pageSize is the database page size in bytes.
	// +kubebuilder:validation:Enum=4096;8192;16384
	// +kubebuilder:default=8192
	// +optional
	PageSize int32 `json:"pageSize,omitempty"`

	// charset is the database character set.
	// +kubebuilder:default="UTF8"
	// +optional
	Charset string `json:"charset,omitempty"`

	// collation is the database collation.
	// +kubebuilder:default="UTF8"
	// +optional
	Collation string `json:"collation,omitempty"`

	// owner is the user the database is created (or restored from its
	// backup) as, and so owned by: "sysdba" (or "SYSDBA"), or a user
	// declared in authentication, spelled exactly as its key. Defaults to
	// SYSDBA. Firebird can't change a database's owner afterwards, so it
	// can't be set, changed or unset once the database is declared.
	// +kubebuilder:validation:Pattern=`^[A-Za-z][A-Za-z0-9_]*$`
	// +kubebuilder:validation:MaxLength=31
	// +optional
	Owner string `json:"owner,omitempty"`
}

// ServiceSpec configures the Service exposing the instance.
type ServiceSpec struct {
	// type is the Service type.
	// +kubebuilder:validation:Enum=ClusterIP;NodePort;LoadBalancer
	// +kubebuilder:default="ClusterIP"
	// +optional
	Type corev1.ServiceType `json:"type,omitempty"`

	// port is the port the Service exposes the instance on.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:default=3050
	// +optional
	Port int32 `json:"port,omitempty"`
}

// StorageSpec configures the persistent volumes backing the instance.
type StorageSpec struct {
	// primary is the volume storing the instance's primary databases.
	// +kubebuilder:validation:Required
	Primary StorageVolumeSpec `json:"primary"`

	// shadow is the volume storing shadow databases. Required if any
	// database in spec.databases has shadow set to true.
	// +optional
	Shadow *StorageVolumeSpec `json:"shadow,omitempty"`
}

// BackupSpec configures backing up the instance's databases.
// +kubebuilder:validation:XValidation:rule="!has(self.mode) || !has(self.mode.type) || self.mode.type != 'physical' || !has(self.destinations) || !self.destinations.exists(d, has(d.s3)) || self.destinations.exists(d, has(d.local))",message="mode.type physical needs a local destination: nbackup backups can't be streamed to an s3 destination"
// +kubebuilder:validation:XValidation:rule="!has(self.source) || self.source != 'replica' || !has(self.mode) || !has(self.mode.type) || self.mode.type != 'physical'",message="source replica needs mode.type logical: nbackup backups are only taken from the primary"
// +kubebuilder:validation:XValidation:rule="!has(self.mode) || !has(self.mode.incremental) || !self.mode.incremental || !has(self.retention) || [has(self.retention.hour) ? self.retention.hour : '0', has(self.retention.day) ? self.retention.day : '0', has(self.retention.week) ? self.retention.week : '0', has(self.retention.month) ? self.retention.month : '0', has(self.retention.year) ? self.retention.year : '0'].filter(r, r.matches('[1-9]')).size() <= 1",message="retention can enable at most one frequency when mode.incremental is true"
type BackupSpec struct {
	// enabled turns on backing up the instance's databases. It only makes
	// the ability available; a destination still has to be configured in
	// destinations for anything to actually happen — e.g. a dedicated PVC
	// is only created and mounted into the instance when destinations has
	// a "local" entry. When false (the default), backing up is off
	// entirely.
	// +kubebuilder:default=false
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// destinations lists the backup destinations to configure: "local" (a
	// dedicated PVC, where every backup is taken) and "s3" (an
	// S3-compatible bucket; with a local destination too, the local
	// backups are copied to it, and without one, every backup is streamed
	// straight into it). Required to be non-empty when enabled is true.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=8
	// +kubebuilder:validation:XValidation:rule="self.filter(d, has(d.s3)).size() <= 1",message="at most one s3 destination can be configured"
	Destinations []BackupDestinationSpec `json:"destinations,omitempty"`

	// image is the container image (including tag) used to run the
	// short-lived Pod that backs up the instance's databases on deletion.
	// Defaults to "<spec.image>:<spec.version>" if not specified.
	// +optional
	Image string `json:"image,omitempty"`

	// backupOnDelete controls whether deleting the Instance runs one last
	// backup into destinations before releasing the primary/shadow
	// storage. Only takes effect when a destination exists (see
	// destinations); has no effect otherwise. With an s3 destination and no
	// local one, the bucket then holds the only copy, so deleting the
	// Instance waits until that backup has been uploaded; set this to
	// false to delete it without one. Defaults to true; a pointer
	// so an explicit false is distinguishable from an omitted field once
	// serialized (a plain bool would otherwise be indistinguishable from
	// its own zero value and get overwritten back to the default by CRD
	// defaulting on every submission).
	// +kubebuilder:default=true
	// +optional
	BackupOnDelete *bool `json:"backupOnDelete,omitempty"`

	// compress gzip-compresses every scheduled backup (see retention) once
	// it's been taken, turning "<database>-<timestamp>.fbk" into
	// "<database>-<timestamp>.fbk.gz". gzip is used because it's the only
	// compressor the firebirdsql/firebird image ships. Backups streamed to
	// an s3 destination without a local one are compressed on the fly
	// instead. Defaults to false, leaving backups uncompressed.
	// +kubebuilder:default=false
	// +optional
	Compress bool `json:"compress,omitempty"`

	// mode selects how scheduled backups (see retention) are taken; see
	// BackupModeSpec. Defaults to logical (gbak) full backups. The
	// delete-time backupOnDelete backup is always a gbak one, whatever
	// the mode.
	// +optional
	Mode BackupModeSpec `json:"mode,omitzero"`

	// source is where scheduled backups (see retention) are taken from:
	// primary (the default) or replica, a read-only replica reached
	// through the "<name>-ro" Service, to keep the backups' load off the
	// primary. With replica, a run takes its backups from the primary
	// instead when spec.replicas is 0 or no replica answers as the run
	// starts. Only allowed with mode.type logical. A replica's backup is
	// as old as the replica, which in async mode lags behind the primary,
	// and it restores as a read-only replica unless restored with
	// "gbak -create -replica none". The backupOnDelete backup always
	// comes from the primary.
	// +kubebuilder:default=primary
	// +optional
	Source BackupSource `json:"source,omitempty"`

	// retention configures recurring scheduled backups, one frequency at
	// a time; see RetentionSpec. Only takes effect when a destination
	// exists (see destinations); has no effect otherwise, matching
	// backupOnDelete. Defaults to every frequency disabled.
	// +optional
	Retention RetentionSpec `json:"retention,omitzero"`
}

// BackupModeType is the kind of backup scheduled backups take.
// +kubebuilder:validation:Enum=logical;physical
type BackupModeType string

const (
	// BackupModeLogical takes gbak backups ("<database>-<timestamp>.fbk").
	BackupModeLogical BackupModeType = "logical"
	// BackupModePhysical takes nbackup backups ("<database>-<timestamp>.nbk").
	BackupModePhysical BackupModeType = "physical"
)

// BackupSource is where scheduled backups are taken from.
// +kubebuilder:validation:Enum=primary;replica
type BackupSource string

const (
	// BackupSourcePrimary takes scheduled backups from the primary.
	BackupSourcePrimary BackupSource = "primary"
	// BackupSourceReplica takes scheduled backups from a read-only
	// replica, falling back to the primary when none answers.
	BackupSourceReplica BackupSource = "replica"
)

// BackupModeSpec selects how scheduled backups (see RetentionSpec) are
// taken.
// +kubebuilder:validation:XValidation:rule="!has(self.incremental) || !self.incremental || (has(self.type) && self.type == 'physical')",message="mode.incremental requires mode.type to be physical"
type BackupModeSpec struct {
	// type is logical (gbak, the default) or physical (nbackup). A
	// physical backup copies the database's pages, so it's faster to take
	// and restore than a logical one, but it puts the database into
	// physical backup mode while it runs and can only be restored
	// (nbackup -R) by a server of the same Firebird major version.
	// +kubebuilder:default=logical
	// +optional
	Type BackupModeType `json:"type,omitempty"`

	// incremental, only allowed when type is physical, keeps each
	// frequency's backups in a pool: the first run of a pool takes a full
	// level 0 nbackup into "<frequency>/pool-<timestamp>/<database>-level0.nbk",
	// every later run a level 1 one, holding only the pages changed since
	// that level 0, into "<database>-level1-<timestamp>.nbk". Once the
	// pool's level 0 is older than the frequency's retention, the next run
	// starts a new pool with a new level 0 and, once that succeeds,
	// deletes the old pool. On Firebird 4.0 and later, every level 0 backup
	// also prunes the database's backup history down to itself. Since
	// Firebird bases a level 1 backup on the
	// database's latest level 0, whichever frequency took it, only one
	// retention frequency may be enabled. Defaults to false, every run
	// taking a full level 0 backup.
	// +kubebuilder:default=false
	// +optional
	Incremental bool `json:"incremental,omitempty"`
}

// RetentionSpec configures recurring scheduled backups of the instance's
// databases, one field per frequency. Each field is both the switch
// (empty, the default, or a zero duration such as "0d", disables that
// frequency entirely) and how long its backups are kept, as "<n><unit>"
// where unit is h (hours), d (days), w (weeks), m (months) or y (years):
// e.g. day: "3d" takes a backup at 00:00 UTC every day and deletes any of
// that frequency's backups older than three days. Every due run takes a
// gbak backup of each database into
// "<frequency>/<database>-<timestamp>.fbk" on the backup volume (gzip
// compressed to ".fbk.gz" afterwards when compress is true), where
// <timestamp> is the run's own UTC start time (YYYYMMDDTHHMMSSZ), or, when
// mode.type is physical, an nbackup one into ".nbk" (see BackupModeSpec
// for mode.incremental's pools). Unlike
// backupOnDelete's gbak backup, which needs the instance stopped first,
// these run inside the instance's own live server through the Services
// API, so the instance is never restarted or made unavailable for them,
// and the databases stay writable throughout.
type RetentionSpec struct {
	// hour takes a backup on the hour, every hour, keeping those newer
	// than the given duration (e.g. "12h").
	// +kubebuilder:validation:Pattern=`^([0-9]+[hdwmy])?$`
	// +kubebuilder:validation:MaxLength=16
	// +optional
	Hour string `json:"hour,omitempty"`

	// day takes a backup at 00:00 UTC every day, keeping those newer than
	// the given duration (e.g. "3d").
	// +kubebuilder:validation:Pattern=`^([0-9]+[hdwmy])?$`
	// +kubebuilder:validation:MaxLength=16
	// +optional
	Day string `json:"day,omitempty"`

	// week takes a backup at 00:00 UTC every Sunday, keeping those newer
	// than the given duration (e.g. "4w").
	// +kubebuilder:validation:Pattern=`^([0-9]+[hdwmy])?$`
	// +kubebuilder:validation:MaxLength=16
	// +optional
	Week string `json:"week,omitempty"`

	// month takes a backup at 00:00 UTC on the first day of every month,
	// keeping those newer than the given duration (e.g. "6m").
	// +kubebuilder:validation:Pattern=`^([0-9]+[hdwmy])?$`
	// +kubebuilder:validation:MaxLength=16
	// +optional
	Month string `json:"month,omitempty"`

	// year takes a backup at 00:00 UTC on the first of January, keeping
	// those newer than the given duration (e.g. "2y").
	// +kubebuilder:validation:Pattern=`^([0-9]+[hdwmy])?$`
	// +kubebuilder:validation:MaxLength=16
	// +optional
	Year string `json:"year,omitempty"`
}

// BackupDestinationSpec selects one backup destination for the instance.
type BackupDestinationSpec struct {
	// local backs up to a dedicated PVC mounted into the instance at
	// /var/lib/firebird/backup.
	// +optional
	Local *LocalBackupSpec `json:"local,omitempty"`

	// s3 backs up into an S3-compatible bucket, as plain objects; see
	// S3BackupSpec. With a local destination too, the local
	// backups are copied into it; without one, backups are streamed into
	// it directly.
	// +optional
	S3 *S3BackupSpec `json:"s3,omitempty"`
}

// S3BackupSpec configures backing up to an S3-compatible bucket (AWS S3,
// MinIO, Silo, Ceph, R2, ...), as plain objects uploaded with the AWS CLI,
// under prefix: each backup's object has the path, relative to
// prefix, its file has (or would have) relative to the backup volume, e.g.
// "<prefix>/hour/<database>-<timestamp>.fbk" or "<prefix>/base/<database>.fbk".
// Objects aren't encrypted by Kubebird: use the bucket's own default
// encryption if needed. Every object records the Firebird version its
// backup was taken with in its "Firebird-Version" metadata.
//
// With a local destination too, the local backup volume stays the staging
// area: every scheduled backup run (see RetentionSpec) syncs its
// frequency's directory into the bucket, then deletes that frequency's
// objects whose name's timestamp is older than its retention, the same way
// local backups are pruned; every delete-time or major upgrade backup
// syncs the "base" directory, replacing the objects of the backups it
// changed. When an Instance starts with an empty backup volume (e.g. it was
// lost along with its cluster) and the bucket holds "base" objects,
// they're restored into the backup volume first, so the security database
// and every database are restored from them as from a local backup.
//
// Without a local destination, no backup volume is created: gbak streams
// every backup straight into the object its file would have been synced
// to (gzip compressed on the fly when compress is true, for scheduled
// backups), uploaded under a temporary ".partial" name and renamed once
// the whole backup made it. Each frequency's objects are pruned under its
// retention as above. The delete-time and major upgrade backups then hold
// the only copy, so they wait until the upload succeeds. Whenever the
// Instance starts on fresh primary storage (a new or recreated Instance,
// or a major upgrade), the "base" objects are restored into a temporary
// volume first, so the security database and every database are restored
// from them; they're deleted once every database has been restored. A
// database added to spec.databases later on restarts the pod, so that it's
// restored the same way. mode.type physical needs a local destination.
type S3BackupSpec struct {
	// endpoint is the S3 endpoint, as host[:port] (HTTPS) or a full
	// http:// or https:// URL. Defaults to AWS S3 (s3.amazonaws.com).
	// +kubebuilder:validation:Pattern=`^((https?://)?[A-Za-z0-9.-]+(:[0-9]+)?)?$`
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// bucket is the bucket holding the backups; it's created when it
	// doesn't exist yet.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9][a-z0-9.-]*[a-z0-9]$`
	Bucket string `json:"bucket"`

	// prefix is the path of the backups inside the bucket. Defaults to
	// "<namespace>/<name>" of the Instance. Point it at another Instance's
	// prefix to restore that Instance's backups into this one, e.g. in
	// another cluster.
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._/-]*$`
	// +kubebuilder:validation:MaxLength=512
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// region is the region requests are signed for, e.g. "eu-west-1", and
	// the one a missing bucket is created in. "us-east-1" when empty: AWS
	// S3 redirects a request to the bucket's own region, and S3-compatible
	// stores mostly ignore it.
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9-]*$`
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Region string `json:"region,omitempty"`

	// forcePathStyle addresses the bucket as "<endpoint>/<bucket>" instead
	// of "<bucket>.<endpoint>". When false, the AWS CLI picks the style
	// itself: "<bucket>.<endpoint>" for AWS S3, "<endpoint>/<bucket>" for a
	// custom endpoint (MinIO, Silo, ...). Defaults to false.
	// +kubebuilder:default=false
	// +optional
	ForcePathStyle bool `json:"forcePathStyle,omitempty"`

	// insecureSkipTLSVerify skips verifying the endpoint's TLS certificate
	// (the AWS CLI's --no-verify-ssl), e.g. for a self-signed one. The connection
	// is still encrypted, but open to man-in-the-middle attacks. Has no
	// effect on a plain http:// endpoint. Defaults to false.
	// +kubebuilder:default=false
	// +optional
	InsecureSkipTLSVerify bool `json:"insecureSkipTLSVerify,omitempty"`

	// credentials configures the S3 credentials.
	// +optional
	Credentials S3CredentialsSpec `json:"credentials,omitzero"`

	// image is the AWS CLI (v2) container image (including tag) that
	// uploads and restores backups, and whose AWS CLI distribution (the
	// directory "aws" resolves to, CA bundle included) is copied into the
	// Firebird image to stream backups. Its scripts need a POSIX shell,
	// GNU date and coreutils. Defaults to the AWS CLI version Kubebird was
	// tested with.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	Image string `json:"image,omitempty"`
}

// S3CredentialsSpec configures the credentials used to reach the bucket.
type S3CredentialsSpec struct {
	// secretRef is the name of a Secret holding the AWS_ACCESS_KEY_ID and
	// AWS_SECRET_ACCESS_KEY keys. When empty, the AWS CLI's default
	// credential chain is used: IAM roles for service accounts, EKS Pod
	// Identity, EC2 instance profiles, and so on.
	// +optional
	SecretRef string `json:"secretRef,omitempty"`
}

// LocalBackupSpec configures the dedicated PVC used to stage backups.
// Whenever this is configured, deleting the Instance backs up every
// database (plus the security database) into the PVC via gbak before the
// primary and shadow volumes are removed, and leaves the PVC itself in
// place so a later Instance recreated under the same name can restore
// from it.
type LocalBackupSpec struct {
	// storage configures the backup PVC.
	// +kubebuilder:validation:Required
	Storage StorageVolumeSpec `json:"storage"`
}

// StorageVolumeSpec configures a single persistent volume.
type StorageVolumeSpec struct {
	// class is the StorageClass name to use. If empty, the cluster's
	// default StorageClass is used.
	// +optional
	Class string `json:"class,omitempty"`

	// size is the requested volume size.
	// +kubebuilder:validation:Required
	Size resource.Quantity `json:"size"`
}

// SysdbaUserName is the authentication key configuring SYSDBA itself;
// every other key names a regular user.
const SysdbaUserName = "sysdba"

// AuthenticationSpec maps a Firebird user name to its credentials. The
// "sysdba" key configures SYSDBA; any other key a regular user. Firebird
// user names are case-insensitive, so two keys differing only in case
// would name the same user and are rejected.
// +kubebuilder:validation:MaxProperties=32
// +kubebuilder:validation:XValidation:rule="self.all(u, u.matches('^[A-Za-z][A-Za-z0-9_]{0,30}$'))",message="authentication keys must be Firebird user names: a letter, then letters, digits or underscores, at most 31 characters"
// +kubebuilder:validation:XValidation:rule="self.all(u, u.lowerAscii() != 'sysdba' || u == 'sysdba')",message="SYSDBA must be configured with the lowercase key sysdba"
// +kubebuilder:validation:XValidation:rule="self.all(u, self.filter(v, v.lowerAscii() == u.lowerAscii()).size() == 1)",message="authentication keys must differ in more than letter case: Firebird user names are case-insensitive"
type AuthenticationSpec map[string]UserAuthSpec

// UserAuthSpec configures one Firebird user's credentials.
type UserAuthSpec struct {
	// secretRef is the name of the Secret holding the user's password
	// under its "password" key. Defaults to "<instance-name>-user-<user>"
	// (the user name lowercased, underscores turned into dashes), created with
	// a generated password if it doesn't exist yet. When set, the Secret
	// must already exist.
	// +optional
	SecretRef string `json:"secretRef,omitempty"`
}

// InstanceStatus defines the observed state of Instance.
type InstanceStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// For Kubernetes API conventions, see:
	// https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md#typical-status-properties

	// conditions represent the current state of the Instance resource.
	// Each condition has a unique type and reflects the status of a specific aspect of the resource.
	//
	// Standard condition types include:
	// - "Available": the resource is fully functional
	// - "Progressing": the resource is being created or updated
	// - "Degraded": the resource failed to reach or maintain its desired state
	//
	// The status of each condition is one of True, False, or Unknown.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// databases lists the databases from spec.databases that have
	// already been created on the instance, so they are not recreated
	// on subsequent reconciles.
	// +optional
	Databases []string `json:"databases,omitempty"`

	// databaseCount is the number of databases currently managed by the
	// instance, i.e. len(databases).
	// +optional
	DatabaseCount int32 `json:"databaseCount"`

	// phase is a high-level summary of the Instance's lifecycle state:
	// "Provisioning" while the StatefulSet or its databases aren't ready
	// yet, "Ready" once the pod is ready and every database in
	// spec.databases has been created, "Upgrading" while spec.version is
	// being upgraded to a new Firebird major version (see upgrade),
	// "Seeding" while replicas are seeded from the primary (see
	// replication.seed), which serves nothing until its server is ready
	// again, or "Deleting" while owned resources are being garbage
	// collected.
	// +optional
	Phase string `json:"phase,omitempty"`

	// error is the message from the most recent reconcile failure, if
	// any. Cleared automatically once the Instance reconciles
	// successfully again.
	// +optional
	Error string `json:"error,omitempty"`

	// message is a human-readable summary of the Instance's current
	// state: the reconcile error when the last reconcile failed, the
	// warning when one is set and there is no error, otherwise a
	// description of what phase it's in (e.g. why it isn't Ready yet).
	// +optional
	Message string `json:"message,omitempty"`

	// warning is a non-fatal notice from the most recent reconcile that
	// touched spec.databases, e.g. that the backup volume holds a backup
	// for a database no longer in spec.databases (so it was left
	// unrestored) because the Instance was recreated, or had that
	// database removed, since the backup was taken. Cleared the next time
	// spec.databases changes and the condition no longer applies.
	// +optional
	Warning string `json:"warning,omitempty"`

	// firebirdVersion is the version the running Firebird server itself
	// reports (e.g. "3.0.14"), detected once per server pod. Copied into
	// the kubebird.github.io/firebird-version label on the objects
	// Kubebird generates for the Instance.
	// +optional
	FirebirdVersion string `json:"firebirdVersion,omitempty"`

	// names is how the Instance's Firebird StatefulSets and their PVCs are
	// named, decided once, on the first reconcile, and never changed:
	// "Members", one StatefulSet per member named "<name>-<n>" with its
	// own "<name>-<n>-data" (and "<name>-<n>-shadow") PVC, or "Legacy",
	// for an Instance created by Kubebird 0.5.0 (told by its
	// "<name>-primary" PVC): the "<name>" StatefulSet on "<name>-primary"
	// (and "<name>-shadow").
	// +optional
	Names InstanceNames `json:"names,omitempty"`

	// primaryMember is the name of the StatefulSet holding the primary
	// role, whose pod every primary-side step (provisioning, users,
	// backups, upgrades, replication) targets.
	// +optional
	PrimaryMember string `json:"primaryMember,omitempty"`

	// upgrade tracks an upgrade of spec.version to a new Firebird major
	// version while it's in progress; cleared once the Instance is Ready
	// on the new version. A change within the same major version (e.g.
	// 4.0.3 to 4.0.5, or back) needs no tracking: the StatefulSet just
	// restarts its pod on the new image.
	// +optional
	Upgrade *UpgradeStatus `json:"upgrade,omitempty"`

	// users lists the regular users (every authentication key but sysdba)
	// Kubebird has created in the security database, with the version of
	// the Secret whose password each was last given: a user whose Secret
	// changed gets the new password, and one no longer in authentication
	// is deleted.
	// +listType=map
	// +listMapKey=name
	// +optional
	Users []UserStatus `json:"users,omitempty"`

	// replicas is the number of replicas currently streaming, i.e. up to
	// date with the primary. It's the scale subresource's status replicas.
	// +optional
	Replicas int32 `json:"replicas"`

	// replication tracks the replicas while spec.replicas is greater than
	// 0, or while there are replicas left to remove.
	// +optional
	Replication *ReplicationStatus `json:"replication,omitempty"`
}

// ReplicationStatus describes the replication of an instance.
type ReplicationStatus struct {
	// publishedDatabases lists the databases (the security database
	// included) already published for replication on the primary, so each
	// is only published once.
	// +optional
	PublishedDatabases []string `json:"publishedDatabases,omitempty"`

	// replicas lists every replica and how far it is in following the
	// primary.
	// +listType=map
	// +listMapKey=name
	// +optional
	Replicas []ReplicaStatus `json:"replicas,omitempty"`

	// seedID identifies the latest seed of replicas from the primary, in
	// progress or finished. The primary's pod template carries it, so
	// starting a seed restarts the primary into a copy window, while
	// finishing one doesn't restart it again. Random rather than a counter,
	// so it never matches a marker left on the primary's volume by an
	// earlier seed. A rollout with sync replicas (rollout) holds the
	// primary the same way, under a new seedID.
	// +optional
	SeedID string `json:"seedID,omitempty"`

	// seed is the seed in progress, if any: the databases being copied to
	// each replica while the primary's server is stopped.
	// +optional
	Seed *ReplicaSeed `json:"seed,omitempty"`

	// logOffset is how far, in bytes, the operator has read the primary's
	// replication.log, which records the replicas the primary couldn't
	// reach. A replica it names lost the primary's changes and is seeded
	// again.
	// +kubebuilder:validation:Minimum=0
	// +optional
	LogOffset int64 `json:"logOffset,omitempty"`

	// rollout is the move to another release of the same major version in
	// progress with sync replicas, if any: the primary waits on the new
	// release, its server stopped, while the replicas restart on it one at
	// a time, so no change is written while their versions differ.
	// +optional
	Rollout *ReplicaRollout `json:"rollout,omitempty"`

	// promotion is the move of the primary role to a replica member in
	// progress, if any. Today only enabling replicas on an Instance with
	// Kubebird 0.5.0's names starts one: the first replica member, seeded
	// while the old primary is held, becomes the primary, and the old one
	// is removed, so the Instance moves onto member names.
	// +optional
	Promotion *Promotion `json:"promotion,omitempty"`

	// epoch counts the moves of the primary role. In async mode, only the
	// primary of the current epoch archives journal segments to the
	// replication volume, so an old primary's never reach the replicas.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Epoch int64 `json:"epoch,omitempty"`

	// primaryNotReadySince is when the operator first saw the primary's pod
	// not ready, while failover is enabled and a replica is streaming.
	// Unset while the pod is ready, or held on purpose (a seed, a version
	// change, a promotion): the count starts again after that.
	// +optional
	PrimaryNotReadySince *metav1.Time `json:"primaryNotReadySince,omitempty"`
}

// PromotionStage is the step a promotion is at.
// +kubebuilder:validation:Enum=Fencing;Promoting
type PromotionStage string

const (
	// PromotionStageFencing removes the old primary's StatefulSet and
	// waits for its pod to be gone, so it never serves again.
	PromotionStageFencing PromotionStage = "Fencing"
	// PromotionStagePromoting tells the promoted member which databases
	// to take out of replica mode as it next starts, then moves the
	// primary role to it.
	PromotionStagePromoting PromotionStage = "Promoting"
)

// Promotion is a promotion of a replica member to primary in progress.
type Promotion struct {
	// member is the replica member becoming the primary.
	Member string `json:"member"`
	// from is the member losing the primary role.
	From string `json:"from"`
	// stage is the step the promotion is at.
	Stage PromotionStage `json:"stage"`
	// databases are the database files the promoted member holds, the
	// security database included, each taken out of replica mode before
	// its server starts as the primary.
	// +optional
	Databases []string `json:"databases,omitempty"`
}

// ReplicaRolloutStage is the step a rollout with sync replicas is at.
// +kubebuilder:validation:Enum=Holding;Restarting;Releasing
type ReplicaRolloutStage string

const (
	// ReplicaRolloutStageHolding restarts the primary on the new release,
	// held before its server starts.
	ReplicaRolloutStageHolding ReplicaRolloutStage = "Holding"
	// ReplicaRolloutStageRestarting restarts the replicas on the new
	// release, one at a time, while the primary is held.
	ReplicaRolloutStageRestarting ReplicaRolloutStage = "Restarting"
	// ReplicaRolloutStageReleasing lets the primary's server start, and
	// waits for it to be ready.
	ReplicaRolloutStageReleasing ReplicaRolloutStage = "Releasing"
)

// ReplicaRollout is a rollout with sync replicas in progress.
type ReplicaRollout struct {
	// version is the Firebird version the primary and the replicas move to.
	Version string `json:"version"`
	// stage is the step the rollout is at.
	Stage ReplicaRolloutStage `json:"stage"`
}

// ReplicaSeed is a seed of replicas in progress.
type ReplicaSeed struct {
	// replicas lists every replica being seeded, with the databases copied
	// to it.
	// +listType=map
	// +listMapKey=name
	Replicas []ReplicaSeedTarget `json:"replicas"`

	// released is set once the copy window is over: the primary's server
	// was let start. The targets stay Seeding until it's ready.
	// +optional
	Released bool `json:"released,omitempty"`
}

// ReplicaSeedTarget is one replica being seeded.
type ReplicaSeedTarget struct {
	// name is the replica's pod name, e.g. "test-replica-0".
	Name string `json:"name"`
	// databases lists the databases (the security database included)
	// copied to the replica by this seed, by file name.
	// +optional
	Databases []string `json:"databases,omitempty"`
}

// InstanceNames is how an Instance's Firebird StatefulSets and PVCs are
// named (see InstanceStatus.Names).
// +kubebuilder:validation:Enum=Legacy;Members
type InstanceNames string

const (
	// InstanceNamesMembers names each member "<name>-<n>", its PVCs
	// "<name>-<n>-data" and "<name>-<n>-shadow".
	InstanceNamesMembers InstanceNames = "Members"
	// InstanceNamesLegacy keeps Kubebird 0.5.0's names: the "<name>"
	// StatefulSet on "<name>-primary" and "<name>-shadow".
	InstanceNamesLegacy InstanceNames = "Legacy"
)

// ReplicaState is how far a replica is in following the primary.
// +kubebuilder:validation:Enum=Pending;Seeding;Streaming;Failed
type ReplicaState string

const (
	// ReplicaStatePending waits to be seeded: for its pod to start, or for
	// the primary to be ready with every database published.
	ReplicaStatePending ReplicaState = "Pending"
	// ReplicaStateSeeding copies the primary's databases onto the replica.
	// The primary's replication.conf already lists it for them, so it
	// streams as soon as the primary's server starts again.
	ReplicaStateSeeding ReplicaState = "Seeding"
	// ReplicaStateStreaming applies the primary's changes as they happen.
	ReplicaStateStreaming ReplicaState = "Streaming"
	// ReplicaStateFailed lost the primary's changes, or wasn't seeded by
	// the seed that targeted it, and is seeded again.
	ReplicaStateFailed ReplicaState = "Failed"
)

// ReplicaStatus describes one replica.
type ReplicaStatus struct {
	// name is the replica's pod name, e.g. "test-replica-0".
	Name string `json:"name"`
	// state is how far the replica is in following the primary.
	State ReplicaState `json:"state"`
	// databases lists the databases (the security database included)
	// already seeded on the replica, by file name. The primary only
	// replicates these to it, plus those of a seed in progress.
	// +optional
	Databases []string `json:"databases,omitempty"`
	// message is a human-readable detail of the state, e.g. why the replica
	// failed.
	// +optional
	Message string `json:"message,omitempty"`
	// logOffset is how far the operator has read the replica's own
	// replication.log, in bytes (async mode only).
	// +optional
	LogOffset int64 `json:"logOffset,omitempty"`
	// failedAt is when a replica that missed the primary's changes was set
	// Failed. While it's set, the primary's replication.conf keeps listing
	// the replica, so seeding it again restarts the primary only once; it's
	// cleared once the replica is seeded again, or once its pod hasn't come
	// back within a few minutes, which leaves it out of replication.conf
	// (restarting the primary) until it's back.
	// +optional
	FailedAt *metav1.Time `json:"failedAt,omitempty"`
}

// UserStatus records a regular user Kubebird manages in the security
// database.
type UserStatus struct {
	// name is the user's authentication key.
	Name string `json:"name"`

	// secretVersion is the resourceVersion of the user's Secret when its
	// password was last applied.
	SecretVersion string `json:"secretVersion"`
}

// UpgradeStage is the step an in-progress major version upgrade is at.
// +kubebuilder:validation:Enum=BackingUp;Releasing;Restoring
type UpgradeStage string

const (
	// UpgradeStageBackingUp stops the pod still running fromVersion and
	// backs up every database, plus the security database, with that
	// version's gbak into the backup volume, the same way deleting the
	// Instance does.
	UpgradeStageBackingUp UpgradeStage = "BackingUp"
	// UpgradeStageReleasing deletes the primary and shadow storage, whose
	// databases BackingUp has backed up, and waits for it to be gone.
	UpgradeStageReleasing UpgradeStage = "Releasing"
	// UpgradeStageRestoring starts toVersion on fresh storage, which
	// restores the backups taken while BackingUp.
	UpgradeStageRestoring UpgradeStage = "Restoring"
)

// UpgradeStatus describes an in-progress upgrade to a new Firebird major
// version.
type UpgradeStatus struct {
	// fromVersion is the version running when the upgrade started.
	FromVersion string `json:"fromVersion"`

	// toVersion is the spec.version being upgraded to.
	ToVersion string `json:"toVersion"`

	// stage is the step the upgrade is at.
	Stage UpgradeStage `json:"stage"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.replicas,statuspath=.status.replicas
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=".spec.version"
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Databases",type=integer,JSONPath=".status.databaseCount"
// +kubebuilder:printcolumn:name="Replicas",type=integer,JSONPath=".status.replicas"
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=".status.message"

// Instance is the Schema for the instances API
type Instance struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of Instance
	// +required
	Spec InstanceSpec `json:"spec"`

	// status defines the observed state of Instance
	// +optional
	Status InstanceStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// InstanceList contains a list of Instance
type InstanceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Instance `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Instance{}, &InstanceList{})
		return nil
	})
}
