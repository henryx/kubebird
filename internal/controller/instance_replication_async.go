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

package controller

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Primary side of async replication (spec.replication.mode: async).
// Confirmed against the 4.0.3 and 5.0.4 images
// (docs/design/replication-research.md, "Async mode"):
//   - the primary writes each replicated database's changes into journal
//     segments in its journal_directory, and archives each one through
//     journal_archive_command once full or after journal_archive_timeout;
//     Firebird creates neither directory, so security-database-init does;
//   - a replica deletes every segment it applied and keeps its progress in
//     a control file in its source directory, so every replica needs its
//     own directory: the archive command (asyncArchiveScript) copies each
//     segment into archive/<replica pod>/<database>/ on the
//     "<name>-replication" ReadWriteMany volume, for every replica marked
//     as holding that database (replicaReceiveMarkerName);
//   - a segment that can't be archived is spilled onto the primary's PVC
//     instead, and drained from there (asyncArchiveScript); when even that
//     fails, Firebird keeps it and retries, and past journal_segment_count of them, replication of that database
//     stops (and Firebird 5.0 blocks every commit for minutes before it
//     does), so it comes from async.maxPendingSegments, 64 by default ("0",
//     documented as unlimited, behaves like 8 on 5.0.4).
const (
	// replicationDataMountPath is where the "<name>-replication" volume
	// is mounted in the primary's pod.
	replicationDataMountPath = "/var/lib/firebird/replication"

	// replicationArchiveDirName is the directory on the replication volume
	// holding archive/<replica pod>/<database>/.
	replicationArchiveDirName = "archive"

	// replicationJournalDirName is the directory on the primary's PVC
	// holding each replicated database's journal_directory.
	replicationJournalDirName = ".kubebird-journal"

	// replicationSpillDirName is the directory on the primary's PVC where
	// asyncArchiveScript puts, per database, the segments it can't deliver,
	// and replicationOverflowName, in a database's, marks more than
	// async.maxPendingSegments of them: the replicas need a new seed.
	replicationSpillDirName = ".kubebird-spill"
	replicationOverflowName = ".overflow"

	// replicationDrainPeriodSeconds is how often the spilled segments are
	// tried again (see addSpillDrainToPodTemplate).
	replicationDrainPeriodSeconds = 5

	// replicaReceiveMarkerName, in archive/<replica pod>/<database>/, marks
	// that replica as holding the database, so the archive command copies
	// its segments there. Replicas ignore hidden files (confirmed).
	replicaReceiveMarkerName = ".kubebird-receive"

	// replicationEpochFileName, on the replication volume, holds the epoch
	// of the primary allowed to archive there (see replicationEpoch), and
	// replicationEpochEnvName, in the primary's pod, that pod's own.
	replicationEpochFileName = ".kubebird-epoch"
	replicationEpochEnvName  = "KUBEBIRD_EPOCH"

	// replicationArchiveScriptKey is the archive command's key in the
	// replication Secret, and replicationReplicasKey the list of the
	// replica pods (one name per line), both in replicationAsyncDir, where
	// the primary mounts the whole Secret: unlike a subPath mount, it
	// follows the Secret, so the archive command sees replicas scaled away
	// without the primary restarting.
	replicationArchiveScriptKey = "kubebird-archive.sh"
	replicationReplicasKey      = "replicas"
	replicationAsyncDir         = "/opt/firebird/kubebird-replication"

	// replicationDataVolumeName is the pod volume of the
	// "<name>-replication" PVC.
	replicationDataVolumeName = "replication-data"

	// defaultArchiveTimeoutSeconds and defaultMaxPendingSegments stand in
	// for the CRD's defaults when they weren't applied (e.g. objects built
	// in tests).
	defaultArchiveTimeoutSeconds = 60
	defaultMaxPendingSegments    = 64

	// replicationArchiveScriptMode lets the firebird user run the archive
	// command from the Secret volume.
	replicationArchiveScriptMode = 0o555

	// replicationVolumeTimeoutSeconds bounds each listing, check, rename
	// and deletion asyncArchiveScript makes on the replication volume, and
	// replicationCopyTimeoutSeconds its copy of a segment (up to 16MiB).
	replicationVolumeTimeoutSeconds = "2"
	replicationCopyTimeoutSeconds   = "30"
)

// asyncArchiveScript is the primary's journal_archive_command: "<script>
// <segment path> <segment file name> <archive root> <database file name>
// <replica list> <spill root> <max spilled>". It copies the segment into every
// <archive root>/<replica>/<database>/ holding replicaReceiveMarkerName,
// through a temporary file renamed into place, so a replica never reads a
// partial segment. The temporary file is staged in <replica>/, the
// directory above the one the replica reads from, not next to the segment:
// a replica opens every file in its source directory, hidden ones too, so a
// temporary file renamed between its listing and its open failed the
// replica (confirmed against 5.0.4, see "Async mode" in
// docs/design/replication-research.md). A copy already there is skipped, so a retry
// after a failure goes on where it stopped; one a replica applied and
// deleted meanwhile is copied again, and skipped by the replica as already
// applied.
//
// A segment that can't be delivered goes to <spill root>/<database>/, on
// the primary's PVC, and the command succeeds. While anything waits there,
// new segments go there too, without touching the volume: replicas only
// apply them in sequence. With --drain, the script delivers them, oldest
// first, deleting each only once delivered, so the two need no lock. Past
// <max spilled>, they're all dropped, and every later one, until the
// volume is back: only then is the error logged that has the replicas
// seeded again (applyReplicationLogErrors), since a seed restarts the
// primary, which can't start while the volume hangs. Failing the command
// instead would have Firebird keep the segments and retry, and
// commits wait for the archiver to go through the segments waiting, so
// any pause in it is paid once per segment by every commit (confirmed
// against 4.0.3 and 5.0.4: with a 1 second pause, commits took up to 20
// seconds with 20 segments waiting; with 20 seconds of retries, ~90). The
// cost is the log: Firebird 5.0 retries a failed command at once, in a
// loop, logging each failure (80 MB of replication.log, on the primary's
// PVC, in 15 minutes of the replication volume being unavailable). The directory of a replica
// missing from the replica list (scaled away) is deleted instead, best
// effort: nothing else would, and segments would pile up there. Without a
// readable list nothing is deleted.
//
// A primary whose epoch isn't the volume's archives nothing, nor deletes
// any directory (its replica list is outdated too): another member was
// promoted. It's checked again right before each rename, the copy before
// it being the only slow step. The command fails, so the old primary keeps
// its segments (exit status 3 inside the script: never spilled for it).
//
// Every access to the replication volume runs under timeout, as a command
// of its own (find, test, rm, cp, mv; never a glob or a shell builtin, which
// timeout can't bound): an unreachable NFS server tends to hang a hard
// mount rather than fail, and a hung archive command stopped the primary,
// Firebird waiting on it at the last detach while new logins failed (4.0.3)
// or hung (5.0.4) (confirmed against both on Kind, see "Fencing" in section
// 6 of docs/design/replication-research.md). The kernel waits on NFS in a
// killable state, so timeout's SIGTERM ends the access. A timed out access
// fails the delivery, never reads as a missing file: a marker check
// read as false would skip a replica and report the segment archived. The
// timeouts are short (replicationVolumeTimeoutSeconds, and
// replicationCopyTimeoutSeconds for a segment's copy), since every commit
// pays them once per waiting segment while the volume hangs.
const asyncArchiveScript = `#!/bin/sh
# Generated by Kubebird: copies a journal segment to every replica holding
# its database, or, when it can't, to the spill directory, which --drain
# empties. Every access to the replication volume runs under timeout, so a
# volume that hangs never holds the server.
vol() {
	t=$1
	shift
	timeout -k 1 "$t" "$@"
	s=$?
	[ "$s" -lt 124 ] || exit 1
	return "$s"
}
current() {
	[ -n "$` + replicationEpochEnvName + `" ] || exit 3
	e=$(vol ` + replicationVolumeTimeoutSeconds + ` cat "$epoch") || exit 1
	[ "$e" = "$` + replicationEpochEnvName + `" ] || exit 3
}
deliver() {
	current
	replicas=$(vol ` + replicationVolumeTimeoutSeconds + ` find "$3" -mindepth 1 -maxdepth 1 -type d ! -name '.*') || return 1
	for r in $replicas; do
		if [ -f "$5" ] && ! grep -qxF "$(basename "$r")" "$5"; then
			current
			vol ` + replicationVolumeTimeoutSeconds + ` rm -rf "$r" || true
			continue
		fi
		d="$r/$4/"
		vol ` + replicationVolumeTimeoutSeconds + ` test -f "$d` + replicaReceiveMarkerName + `" || continue
		vol ` + replicationVolumeTimeoutSeconds + ` test -f "$d$2" && continue
		vol ` + replicationCopyTimeoutSeconds + ` cp "$1" "$r/.$4.$2.tmp" || return 1
		current
		vol ` + replicationVolumeTimeoutSeconds + ` mv -f "$r/.$4.$2.tmp" "$d$2" || return 1
	done
}
spilled() {
	find "$1" -mindepth 1 -maxdepth 1 -type f ! -name '.*' 2>/dev/null | sort
}
spill() {
	[ ! -e "$3/$overflow" ] || return 0
	mkdir -p "$3" || return 1
	if [ "$(spilled "$3" | wc -l)" -ge "$4" ]; then
		: > "$3/$overflow" || return 1
		for f in $(spilled "$3"); do
			rm -f "$f"
		done
		return 0
	fi
	cp "$1" "$3/.$2.tmp" && sync "$3/.$2.tmp" && mv -f "$3/.$2.tmp" "$3/$2" && sync "$3"
}
drain() {
	for d in $(find "$3" -mindepth 1 -maxdepth 1 -type d 2>/dev/null); do
		db=$(basename "$d")
		if [ -e "$d/$overflow" ]; then
			( current ) || continue
			printf '\n%s (primary) %s\n\tDatabase: %s/%s\n\tERROR: %s\n\n' "$(hostname)" "$(date)" "$5" "$db" \
				"Kubebird dropped journal segments: more than maxPendingSegments waited for the replication volume" >> "$4" &&
				rm -f "$d/$overflow"
			continue
		fi
		for f in $(spilled "$d"); do
			( deliver "$f" "$(basename "$f")" "$1" "$db" "$2" ) || break
			rm -f "$f"
		done
	done
}
IFS='
'
set -f
overflow=` + replicationOverflowName + `
if [ "$1" = --drain ]; then
	shift
	epoch="${1%/*}/` + replicationEpochFileName + `"
	drain "$@"
	exit 0
fi
epoch="${3%/*}/` + replicationEpochFileName + `"
dir="$6/$4"
if [ ! -e "$dir/$overflow" ] && [ -z "$(spilled "$dir")" ]; then
	( deliver "$@" )
	case $? in
	0) exit 0 ;;
	3) exit 1 ;;
	esac
fi
spill "$1" "$2" "$dir" "$7"
`

// replicationArchiveScriptPath and replicationReplicasPath are where the
// primary finds the archive command and the replica list.
var (
	replicationArchiveScriptPath = path.Join(replicationAsyncDir, replicationArchiveScriptKey)
	replicationReplicasPath      = path.Join(replicationAsyncDir, replicationReplicasKey)
)

// replicaPodNames returns the names of the replica members' pods
// (replicaMemberPods), one per line, for replicationReplicasKey.
func replicaPodNames(instance *kubebirdv1.Instance) string {
	var b strings.Builder
	for _, name := range replicaMemberPods(instance) {
		b.WriteString(name + "\n")
	}
	return b.String()
}

// asyncReplication reports whether the Instance has replicas in async
// mode.
func asyncReplication(instance *kubebirdv1.Instance) bool {
	return replicationEnabled(instance) && replicationMode(instance) == kubebirdv1.ReplicationModeAsync
}

// replicationPVCName returns the name of the async mode's ReadWriteMany
// PVC.
func replicationPVCName(instance *kubebirdv1.Instance) string {
	return instance.Name + "-replication"
}

// replicationArchiveRoot is the archive directory in the primary's pod.
var replicationArchiveRoot = path.Join(replicationDataMountPath, replicationArchiveDirName)

// replicationSpillDir is asyncArchiveScript's spill root.
var replicationSpillDir = path.Join(primaryDataMountPath, replicationSpillDirName)

// addSpillDrainToPodTemplate runs, in async mode, asyncArchiveScript's
// --drain every few seconds next to the server, whose command (the fencing
// wrapper's, or the image's own) it wraps. In the firebird container,
// rather than the sidecar the design named: it has both volumes and the
// epoch already, and an instance without failover has no sidecar. A
// segment is otherwise only retried when Firebird archives another one, so
// an idle database would never ship its last ones.
func addSpillDrainToPodTemplate(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance) {
	if !asyncReplication(instance) {
		return
	}
	server := &sts.Spec.Template.Spec.Containers[0]
	command := server.Command
	if len(command) == 0 {
		command = []string{"tini", "--", "entrypoint.sh", "firebird"}
	}
	server.Command = append([]string{"tini", "--", "sh", "-c", replicationDrainLoop, "sh"}, command[2:]...)
}

// replicationDrainLoop runs --drain in the background, then becomes the
// command it's given.
var replicationDrainLoop = fmt.Sprintf(`while sleep %d; do
	%s --drain %s %s %s %s %s
done &
exec "$@"
`, replicationDrainPeriodSeconds, replicationArchiveScriptPath, replicationArchiveRoot, replicationReplicasPath,
	replicationSpillDir, replicationLogMountPath, primaryDataMountPath)

// replicationEpoch returns the primary's epoch, "<Instance UID> <n>", n
// growing with every move of the role (status.replication.epoch): the UID
// makes a volume left by another Instance of the same name start over. It
// reaches the archive command through the pod's environment, fixed for the
// pod's life, never through the replication Secret: an old primary's pod
// mounts that too, and would get the new epoch as soon as it's refreshed.
func replicationEpoch(instance *kubebirdv1.Instance) string {
	epoch := int64(0)
	if instance.Status.Replication != nil {
		epoch = instance.Status.Replication.Epoch
	}
	return fmt.Sprintf("%s %d", instance.UID, epoch)
}

// replicationEpochScript claims the replication volume for this primary,
// from security-database-init, so before it writes anything: its epoch
// ($KUBEBIRD_EPOCH) replaces an older one, another Instance's or a damaged
// one, never a newer one, which an old primary restarting would find. The
// file is written in place, not renamed: an NFS client checks a file it
// opens with the server, but may look up the name it had for a while. A
// reader catching it half written refuses to archive, and tries again.
var replicationEpochScript = fmt.Sprintf(`EPOCH_FILE=%[1]s
current=
if [ -f "$EPOCH_FILE" ]; then
	current=$(cat "$EPOCH_FILE") || exit 1
fi
if [ "${current%%%% *}" = "${%[2]s%%%% *}" ] && [ "${current##* }" -gt "${%[2]s##* }" ] 2>/dev/null; then
	echo "Another member was promoted since: this one no longer archives (epoch $%[2]s, now $current)"
else
	printf '%%s\n' "$%[2]s" > "$EPOCH_FILE" || exit 1
fi
`, shellQuote(path.Join(replicationDataMountPath, replicationEpochFileName)), replicationEpochEnvName)

// replicationJournalDir returns the journal_directory of a replicated
// database, on the primary's PVC.
func replicationJournalDir(database string) string {
	return path.Join(primaryDataMountPath, replicationJournalDirName, database)
}

// asyncReplicationSettings returns async.archiveTimeoutSeconds and
// async.maxPendingSegments, defaulted.
func asyncReplicationSettings(instance *kubebirdv1.Instance) (archiveTimeout, maxPendingSegments int32) {
	archiveTimeout, maxPendingSegments = defaultArchiveTimeoutSeconds, defaultMaxPendingSegments
	if async := instance.Spec.Replication.Async; async != nil {
		if async.ArchiveTimeoutSeconds > 0 {
			archiveTimeout = async.ArchiveTimeoutSeconds
		}
		if async.MaxPendingSegments > 0 {
			maxPendingSegments = async.MaxPendingSegments
		}
	}
	return archiveTimeout, maxPendingSegments
}

// asyncJournaledDatabases returns the databases the primary journals in
// async mode: the same as sync mode lists (some replica holds it or is
// being seeded with it, see replicaTargets), so replication.conf, and so
// the primary's pod, only changes when a seed restarts it anyway.
func asyncJournaledDatabases(instance *kubebirdv1.Instance) []string {
	targets := replicaTargets(instance)
	var names []string
	for _, name := range replicatedDatabases(instance) {
		if len(targets[name]) > 0 {
			names = append(names, name)
		}
	}
	return names
}

// asyncReplicationConfig renders the primary's replication.conf in async
// mode: one block per journaled database (asyncJournaledDatabases).
func asyncReplicationConfig(instance *kubebirdv1.Instance) string {
	archiveTimeout, maxPendingSegments := asyncReplicationSettings(instance)
	var b strings.Builder
	b.WriteString("# Generated by Kubebird: changes are overwritten.\n")
	for _, name := range asyncJournaledDatabases(instance) {
		fmt.Fprintf(&b, "\ndatabase = %s\n{\n", path.Join(primaryDataMountPath, name))
		fmt.Fprintf(&b, "\tjournal_directory = %s\n", replicationJournalDir(name))
		fmt.Fprintf(&b, "\tjournal_archive_command = %s $(pathname) $(filename) %s %s %s %s %d\n",
			replicationArchiveScriptPath, replicationArchiveRoot, name, replicationReplicasPath,
			replicationSpillDir, maxPendingSegments)
		fmt.Fprintf(&b, "\tjournal_archive_timeout = %d\n", archiveTimeout)
		fmt.Fprintf(&b, "\tjournal_segment_count = %d\n", maxPendingSegments)
		b.WriteString("}\n")
	}
	return b.String()
}

// asyncReplicationInitScript creates, from security-database-init, the
// journal directories replication.conf names (Firebird doesn't, and
// commits made without one are never journaled), and the archive root on
// the replication volume, owned by the firebird user the archive command
// runs as, then claims the volume (replicationEpochScript). With no
// database journaled, no replica is seeded yet: whatever an earlier use of
// async mode left spilled is deleted.
func asyncReplicationInitScript(instance *kubebirdv1.Instance) string {
	databases := asyncJournaledDatabases(instance)
	// The journal root is listed on its own: before the first seed no
	// database is journaled, and it must exist (and be Firebird's) anyway.
	dirs := make([]string, 0, len(databases)+2)
	dirs = append(dirs, shellQuote(replicationArchiveRoot),
		shellQuote(path.Join(primaryDataMountPath, replicationJournalDirName)))
	for _, name := range databases {
		dirs = append(dirs, shellQuote(replicationJournalDir(name)))
	}
	cleanup := ""
	if len(databases) == 0 {
		cleanup = "rm -rf " + shellQuote(replicationSpillDir) + "\n"
	}
	return cleanup + fmt.Sprintf("mkdir -p %[1]s\nchown %[2]s %[1]s\n", strings.Join(dirs, " "), fileOwner) +
		replicationEpochScript
}

// addAsyncReplicationToPodTemplate mounts, in async mode, the archive
// command from the replication Secret and the replication volume into the
// firebird container, and the replication volume into
// security-database-init too (see asyncReplicationInitScript).
func addAsyncReplicationToPodTemplate(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance) {
	if !asyncReplication(instance) {
		return
	}
	spec := &sts.Spec.Template.Spec
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == replicationVolumeName && spec.Volumes[i].Secret != nil {
			spec.Volumes[i].Secret.DefaultMode = ptr.To(int32(replicationArchiveScriptMode))
		}
	}
	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name: replicationDataVolumeName,
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: replicationPVCName(instance)},
		},
	})
	data := corev1.VolumeMount{Name: replicationDataVolumeName, MountPath: replicationDataMountPath}
	epoch := corev1.EnvVar{Name: replicationEpochEnvName, Value: replicationEpoch(instance)}
	for i := range spec.Containers {
		if spec.Containers[i].Name == containerName {
			spec.Containers[i].Env = append(spec.Containers[i].Env, epoch)
			spec.Containers[i].VolumeMounts = append(spec.Containers[i].VolumeMounts, corev1.VolumeMount{
				Name:      replicationVolumeName,
				MountPath: replicationAsyncDir,
				ReadOnly:  true,
			}, data)
		}
	}
	for i := range spec.InitContainers {
		if spec.InitContainers[i].Name == securityDatabaseInitContainerName {
			spec.InitContainers[i].Env = append(spec.InitContainers[i].Env, epoch)
			spec.InitContainers[i].VolumeMounts = append(spec.InitContainers[i].VolumeMounts, data)
		}
	}
}

// reconcileReplicationPVC keeps the async mode's ReadWriteMany PVC in step
// with spec.replication: created (size and class from async.storage,
// create-only like the other PVCs) while replicas run in async mode,
// deleted otherwise. Like the primary's PVC, it isn't owner-referenced:
// reconcileDeletion deletes it.
func (r *InstanceReconciler) reconcileReplicationPVC(ctx context.Context, instance *kubebirdv1.Instance) error {
	name := replicationPVCName(instance)
	if !asyncReplication(instance) || instance.Spec.Replication.Async == nil {
		// Checked in the cache first, so an Instance that never had async
		// replicas costs no API call per reconcile.
		pvc := &corev1.PersistentVolumeClaim{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: name}, pvc); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("failed to get replication PVC: %w", err)
		}
		if pvc.DeletionTimestamp != nil {
			return nil
		}
		if err := r.deletePVC(ctx, instance, name); err != nil {
			return err
		}
		logf.FromContext(ctx).Info("Deleted replication PVC, since the Instance has no async replicas")
		return nil
	}
	return r.reconcilePVCWithAccessMode(ctx, instance, name, instance.Spec.Replication.Async.Storage,
		corev1.ReadWriteMany)
}

// releaseReplicationStorage deletes the async mode's replication PVC on
// the Instance's deletion, whatever its mode now, ignoring a missing one.
func (r *InstanceReconciler) releaseReplicationStorage(ctx context.Context, instance *kubebirdv1.Instance) error {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: replicationPVCName(instance), Namespace: instance.Namespace}}
	if err := r.Get(ctx, client.ObjectKeyFromObject(pvc), pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to get replication PVC: %w", err)
	}
	return r.deletePVC(ctx, instance, pvc.Name)
}

// replicaReplicationConfFileName is the replicas' replication.conf in
// async mode, on each replica's data PVC, mounted at replicationMountPath.
// replicaSeedScript writes it on every start, right before the server
// starts, listing the databases the replica holds (see
// replicaAsyncSeedScript). Not a ConfigMap key: a ConfigMap mounted with
// subPath is never updated, so a replica pod created before a database
// (with the Instance, say) started its server without it, and silently
// never applied its segments (found by the async e2e spec in CI).
const replicaReplicationConfFileName = ".kubebird-replication.conf"

// replicaArchiveSubPathExpr mounts each replica's own archive/<pod>/ of
// the replication volume at replicationDataMountPath, so one
// replication.conf serves every replica.
const replicaArchiveSubPathExpr = replicationArchiveDirName + "/$(" + podNameEnvName + ")"

// podNameEnvName is the downward API variable replicaArchiveSubPathExpr
// expands.
const podNameEnvName = "POD_NAME"

// addAsyncReplicationToReplicaPodTemplate mounts, in async mode, the
// replica's own archive directory into the replica-seed and firebird
// containers, and the replication.conf replica-seed writes on the data PVC
// into the firebird container.
func addAsyncReplicationToReplicaPodTemplate(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance) {
	if !asyncReplication(instance) {
		return
	}
	spec := &sts.Spec.Template.Spec
	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name: replicationDataVolumeName,
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: replicationPVCName(instance)},
		},
	})
	add := func(c *corev1.Container) {
		c.Env = append(c.Env, corev1.EnvVar{
			Name:      podNameEnvName,
			ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}},
		})
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name: replicationDataVolumeName, MountPath: replicationDataMountPath, SubPathExpr: replicaArchiveSubPathExpr,
		})
	}
	for i := range spec.InitContainers {
		switch spec.InitContainers[i].Name {
		case securityDatabaseInitContainerName:
			// Creates the replica's replication.log on its data PVC
			// (see reconcileReplicaLogs).
			c := &spec.InitContainers[i]
			c.Command[len(c.Command)-1] += replicationLogInitScript()
		case replicaSeedContainerName:
			add(&spec.InitContainers[i])
		}
	}
	for i := range spec.Containers {
		if spec.Containers[i].Name == containerName {
			add(&spec.Containers[i])
			spec.Containers[i].VolumeMounts = append(spec.Containers[i].VolumeMounts,
				// Kept on the data PVC, so an error survives a restart
				// before the operator read it.
				corev1.VolumeMount{Name: replicaDataVolumeName, MountPath: replicationLogMountPath, SubPath: replicationLogFileName},
				corev1.VolumeMount{
					Name: replicaDataVolumeName, MountPath: replicationMountPath,
					SubPath: replicaReplicationConfFileName, ReadOnly: true,
				},
			)
		}
	}
}

// replicaLogSeededPrefix starts the line replicaSeedScript appends to a
// replica's replication.log for every database it installs: errors logged
// before it are about the data the seed replaced (see
// parseReplicaReplicationLog).
const replicaLogSeededPrefix = "Kubebird: installed a seeded copy of"

// replicaAsyncSeedScript returns replicaSeedScript's async mode parts:
// a function, async_dirs, writing the replica's replication.conf (see
// replicaReplicationConfFileName) with a journal_source_directory for
// every database file the replica holds, and creating each of those
// directories, owned by the firebird user (a block whose directory is
// missing logs an ERROR every ~30s; confirmed against 4.0.3 and 5.0.4);
// the reset script, which empties the
// directories of databases the replica has no file of (stale ones from an
// earlier replica of the same name, or databases about to be seeded), and
// replicaAsyncReceiveScript, which marks an installed database's emptied
// directory as receiving the primary's segments, while the primary is
// still held for the seed, so none is missed or applied twice.
func replicaAsyncSeedScript() (dirsFunction, reset, receive string) {
	dirsFunction = fmt.Sprintf(`REPL=%[1]s
async_dirs() {
	chown %[2]s "$REPL"
	{
		echo "# Generated by Kubebird: changes are overwritten."
		for f in "$DATA"/*; do
			[ -f "$f" ] || continue
			name=$(basename "$f")
			mkdir -p "$REPL/$name"
			chown %[2]s "$REPL/$name"
			printf '\ndatabase = %%s\n{\n\tjournal_source_directory = %%s\n}\n' "$f" "$REPL/$name"
		done
	} > "$DATA/%[3]s.tmp"
	mv -f "$DATA/%[3]s.tmp" "$DATA/%[3]s"
}
`, shellQuote(replicationDataMountPath), fileOwner, replicaReplicationConfFileName)
	reset = `for d in "$REPL"/*/; do
	[ -d "$d" ] || continue
	[ -f "$DATA/$(basename "$d")" ] || rm -rf "$d"
done
`
	receive = fmt.Sprintf(`	rm -rf "$REPL/$name"
	mkdir -p "$REPL/$name"
	: > "$REPL/$name/%[1]s"
	chown -R %[2]s "$REPL/$name"
	printf '\n%%s %%s\n\n' %[3]s "$name" >> %[4]s
`, replicaReceiveMarkerName, fileOwner, shellQuote(replicaLogSeededPrefix), shellQuote(replicationLogPath))
	return dirsFunction, reset, receive
}

// Missed changes in async mode (docs/design/replication-research.md, "Async
// mode"; confirmed against 4.0.3 and 5.0.4). On the primary's
// replication.log, an archive command failing ("Unexpected result (256)
// while executing journal archive command") is transient: the segment waits
// in the journal directory and the command is retried, nothing is lost.
// Once async.maxPendingSegments segments wait, though, the primary logs
// "Out of available space in journal segments", then "Replication is
// stopped due to critical error(s)", with the database: replication of it
// stops until it's next attached, and every replica holding it misses what
// changed meanwhile. Those, like any other error, name no host, so
// applyReplicationLogErrors marks every replica the database is sent to. A
// replica's own replication.log (kept on its data PVC, see
// addAsyncReplicationToReplicaPodTemplate) reports what it can't apply,
// e.g. "Required segment N is missing": any error there marks that replica
// (reconcileReplicaLogs).

// transientAsyncLogError reports whether an error of the primary's
// replication.log is an archive command failing, which Firebird retries
// without losing anything.
func transientAsyncLogError(entry replicationLogError) bool {
	return strings.Contains(entry.message, "journal archive command")
}

// parseReplicaReplicationLog returns the error entries of a piece of a
// replica's replication.log, like parseReplicationLog, but without the
// errors about a database logged before a replicaLogSeededPrefix line
// installing a new copy of it: they're about the copy it replaced.
func parseReplicaReplicationLog(text string) []replicationLogError {
	var errs []replicationLogError
	var chunk strings.Builder
	for line := range strings.SplitSeq(text, "\n") {
		name, seeded := strings.CutPrefix(strings.TrimSpace(line), replicaLogSeededPrefix+" ")
		if !seeded {
			chunk.WriteString(line + "\n")
			continue
		}
		errs = append(errs, parseReplicationLog(chunk.String())...)
		chunk.Reset()
		errs = slices.DeleteFunc(errs, func(entry replicationLogError) bool { return entry.database == name })
	}
	return append(errs, parseReplicationLog(chunk.String())...)
}

// reconcileReplicaLogs reads, in async mode, the new entries of every
// replica's own replication.log, from its server (a replica held in its
// replica-seed init container runs none, so nothing is added meanwhile),
// and marks a replica with an error there as having missed changes
// (markMissedChanges), recording how far it read in its logOffset (reset
// to 0 when the log is shorter, i.e. a fresh PVC). With more than
// replicationLogReadLimit bytes left on one, it reads on before anything
// else happens.
func (r *InstanceReconciler) reconcileReplicaLogs(ctx context.Context, instance *kubebirdv1.Instance) error {
	if !asyncReplication(instance) || instance.Status.Replication == nil {
		return nil
	}
	changed, more := false, false
	for i := range instance.Status.Replication.Replicas {
		replica := &instance.Status.Replication.Replicas[i]
		pod, err := r.getPod(ctx, instance, replica.Name)
		if err != nil {
			return err
		}
		if seedPodStateOf(pod) != seedPodServing {
			continue
		}
		text, next, size, left, err := r.readReplicationLog(ctx, pod, containerName, replica.LogOffset)
		if err != nil {
			return fmt.Errorf("failed to read replica %s's replication.log: %w", replica.Name, err)
		}
		if size >= replicationLogTrimSize {
			if err := r.trimReplicationLog(ctx, pod, containerName, next, false); err != nil {
				return fmt.Errorf("failed to trim replica %s's replication.log: %w", replica.Name, err)
			}
			next = 0
		}
		more = more || left
		name := replica.Name
		if next != replica.LogOffset {
			replica.LogOffset = next
			changed = true
		}
		for _, entry := range parseReplicaReplicationLog(text) {
			message := fmt.Sprintf("Couldn't apply the primary's changes to %s: %s", entry.database, entry.message)
			if markMissedChanges(instance, name, message) {
				changed = true
				logf.FromContext(ctx).Info("Found a replica that couldn't apply the primary's changes in its replication.log",
					"pod", name, "database", entry.database)
			}
		}
	}
	if changed {
		if err := r.Status().Update(ctx, instance); err != nil {
			return fmt.Errorf("failed to record the replicas' replication.log errors: %w", err)
		}
	}
	if more {
		return waiting("Reading the replicas' replication.log")
	}
	return nil
}
