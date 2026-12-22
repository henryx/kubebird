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
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Seeding sync replicas (docs/design/replication-research.md, section 4).
// A seed holds the primary and every target replica in a "replica-seed"
// init container while the operator copies the database files from one to
// the other over exec (execRelay):
//   - the primary's runs after security-database-init, so its server isn't
//     running and a raw copy of every file (the security database
//     included) is consistent and keeps the database GUID; its server only
//     starts once the replicas hold their copies, with a replication.conf
//     already listing them (see replicaTargets), so no write is missed;
//   - a replica's installs the copies before its own server starts, which
//     is the only way to replace its security database.
//
// Confirmed against the 4.0.3 and 5.0.4 images
// (docs/design/replication-research.md, section 4, Phase 0): a raw
// copy of a cleanly stopped database, chowned to firebird, then marked with
// an embedded gfix -replica read_only, streams rows, DDL and users. A
// shadow's file isn't copied: the first attach to the copy fails but drops
// the shadow (gfix -kill, whose failure is ignored), after which gfix
// -replica read_only succeeds.
const (
	// replicaSeedDoneMarkerPrefix, followed by the seed's ID
	// (status.replication.seedID), names the marker on the primary's data
	// PVC the operator writes once every replica holds its copy, letting
	// the primary's server start.
	replicaSeedDoneMarkerPrefix = ".kubebird-seed-done-"

	// replicaSeedDirName is the directory on a replica's data PVC the
	// operator copies the databases into, as "<file>.partial" renamed to
	// "<file>" once its checksum matches the primary's.
	replicaSeedDirName = ".kubebird-seed"

	// replicaSeedManifestName, in replicaSeedDirName, lists the copied
	// files, one name per line. The operator writes it last, once every
	// file is verified: it's what the replica's init container waits for.
	replicaSeedManifestName = "complete"

	// replicaSeedIDName, in replicaSeedDirName, holds the seed's ID,
	// written by the operator just before the manifest. The replica's init
	// container copies it into replicaSeededMarker. Hidden, so the manifest
	// can never list it.
	replicaSeedIDName = ".seed-id"

	// replicaSeedShadowsName, in replicaSeedDirName, lists the databases
	// the replica gives a shadow of its own (shadow: true, with
	// spec.storage.shadow), one name per line, written by the operator
	// with the seed's ID. Data rather than part of replicaSeedScript, so
	// a database's shadow setting never changes the replicas' pod
	// template.
	replicaSeedShadowsName = ".shadows"

	// replicaSeedPollSeconds is how often the init containers look for the
	// marker or manifest they wait for.
	replicaSeedPollSeconds = 2

	binGfix = "gfix"

	// fileOwner owns the database files the Firebird server opens.
	fileOwner = "firebird:firebird"
)

var (
	// replicaSeedDir is replicaSeedDirName's path in a replica's pod.
	replicaSeedDir = path.Join(primaryDataMountPath, replicaSeedDirName)
	// replicaSeedManifest is replicaSeedManifestName's path in a replica's
	// pod.
	replicaSeedManifest = path.Join(replicaSeedDir, replicaSeedManifestName)
)

// replicaSeedDoneMarker returns the path, in the primary's pod, of the
// marker ending the copy window of the seed with the given ID.
func replicaSeedDoneMarker(seedID string) string {
	return path.Join(primaryDataMountPath, replicaSeedDoneMarkerPrefix+seedID)
}

// primaryReplicaSeedScript holds the primary's pod until the seed with the
// given ID is done. The ID stays in the pod template after the seed ends,
// so a later restart finds its marker and goes straight on: finishing a
// seed doesn't restart the primary. Markers of other seeds are removed
// first, so none is ever mistaken for this one's.
func primaryReplicaSeedScript(seedID string) string {
	return fmt.Sprintf(`set -e
DONE=%[1]s
for f in %[2]s*; do
	if [ -e "$f" ] && [ "$f" != "$DONE" ]; then
		rm -f "$f"
	fi
done
if [ -f "$DONE" ]; then
	echo "Replica seed %[3]s already done"
	exit 0
fi
echo "Waiting for the operator to copy the databases to the replicas (seed %[3]s)"
while [ ! -f "$DONE" ]; do
	sleep %[4]d
done
echo "Replica seed %[3]s done, starting the server"
`, shellQuote(replicaSeedDoneMarker(seedID)), shellQuote(path.Join(primaryDataMountPath, replicaSeedDoneMarkerPrefix)),
		seedID, replicaSeedPollSeconds)
}

// replicaSeedScript installs the databases the operator copied into a
// replica, before its server starts: it waits for the manifest, then moves
// every file it lists into place, chowns it, drops a shadow whose file
// isn't there (gfix -kill fails doing so, hence the ignored status), gives
// the databases replicaSeedShadowsName lists a shadow of their own on the
// replica's shadow volume (replicaShadowFunction), and marks each a
// read-only replica, and finally writes replicaSeededMarker,
// which the readiness probe waits for, holding the seed's ID (from
// replicaSeedIDName), so the operator can tell a replica it seeded from one
// seeded earlier. The marker is written before the seed directory goes,
// so a container stopped in between doesn't wait for a manifest that's
// gone. A replica already seeded goes
// straight on; to seed it again, the operator removes the marker and
// restarts it. Every step can run again, so a container stopped midway
// resumes where it was on its next start.
//
// A fresh copy's stale shadow file, left by an earlier seed, is removed
// before the copy is moved into place: the copy still names it in
// RDB$FILES, and its first attach would take the old file for its shadow.
// Removed first, so a container stopped in between never finds the copy
// in place with the old file still there.
//
// In async mode (async), it also creates the source directory of every
// database the replica's replication.conf lists before the server starts,
// and marks each installed database's directory as receiving the
// primary's segments (see replicaAsyncSeedScript).
func replicaSeedScript(async bool) string {
	var dirsFunction, reset, receive, dirs string
	if async {
		dirsFunction, reset, receive = replicaAsyncSeedScript()
		dirs = "async_dirs\n"
	}
	return fmt.Sprintf(`set -e
SEED=%[1]s
MANIFEST=%[2]s
DATA=%[3]s
SHADOW=%[15]s
%[16]s%[11]sif [ -f %[4]s ]; then
	%[14]secho "Replica already seeded"
	exit 0
fi
%[12]smkdir -p "$SEED"
if [ ! -f "$MANIFEST" ]; then
	echo "Waiting for the operator to copy the primary's databases"
	while [ ! -f "$MANIFEST" ]; do
		sleep %[5]d
	done
fi
while IFS= read -r name; do
	case "$name" in
	'') continue ;;
	*/*|.*) echo "Refusing to install $name: not a database file name" >&2; exit 1 ;;
	esac
	if [ -f "$SEED/$name" ]; then
		rm -f "$SHADOW/$name"
		mv -f "$SEED/$name" "$DATA/$name"
	elif [ ! -f "$DATA/$name" ]; then
		echo "The seed has no copy of $name" >&2
		exit 1
	fi
	chown %[6]s "$DATA/$name"
	%[7]s %[8]s %[9]s -kill "$DATA/$name" >/dev/null 2>&1 || true
	if [ -f "$SEED/%[17]s" ] && grep -qxF -- "$name" "$SEED/%[17]s"; then
		shadow "$name"
	fi
	%[7]s %[8]s %[9]s -replica read_only "$DATA/$name"
%[13]s	echo "Installed $name"
done < "$MANIFEST"
if [ -f "$SEED/%[10]s" ]; then
	cp "$SEED/%[10]s" %[4]s.tmp
else
	: > %[4]s.tmp
fi
mv -f %[4]s.tmp %[4]s
rm -rf "$SEED"
%[14]secho "Replica seeded"
`, shellQuote(replicaSeedDir), shellQuote(replicaSeedManifest), shellQuote(primaryDataMountPath),
		shellQuote(replicaSeededMarker), replicaSeedPollSeconds, fileOwner, binGfix, flagUser, sysdbaUsername,
		replicaSeedIDName, dirsFunction, reset, receive, dirs, shellQuote(shadowDataMountPath), replicaShadowFunction,
		replicaSeedShadowsName)
}

// replicaShadowFunction defines the shell function replicaSeedScript runs
// for a database ($1, in $DATA) that gets a shadow on the replica: an
// embedded CREATE SHADOW 1 at the shadow's path on the primary, in the
// replica's own shadow volume ($SHADOW), only when RDB$FILES has no
// shadow 1, like restoredShadowScript, so a container stopped after it
// runs it again without "Shadow 1 already exists"; then the file is
// chowned like the database, since the embedded engine creates it as
// root. It runs after gfix -kill dropped the primary's shadow, whose file
// isn't copied, and before gfix -replica read_only, after which CREATE
// SHADOW is refused ("attempted update during read-only transaction").
// The replica's own shadow, rather than a copy of the primary's file,
// halves the transfer and the primary's hold
// (docs/design/replication-research.md, section 6, "Shadows on every
// member"). The path is quoted twice, for CREATE SHADOW and for EXECUTE
// STATEMENT.
const replicaShadowFunction = `shadow() {
	file=$SHADOW/$1
	stmt=$(printf "CREATE SHADOW 1 '%s'" "$(printf '%s' "$file" | sed "s/'/''/g")" | sed "s/'/''/g")
	printf 'SET BAIL ON;\nSET TERM ^ ;\nEXECUTE BLOCK AS\nBEGIN\n  IF (NOT EXISTS(SELECT 1 FROM RDB$FILES WHERE RDB$SHADOW_NUMBER = 1)) THEN\n    EXECUTE STATEMENT '"'"'%s'"'"';\nEND^\nSET TERM ; ^\nCOMMIT;\nQUIT;\n' "$stmt" |
		` + binIsql + ` -q ` + flagUser + ` ` + sysdbaUsername + ` "$DATA/$1"
	if [ -f "$file" ]; then
		chown ` + fileOwner + ` "$file"
	fi
	echo "Created the shadow of $1"
}
`

// forgetReplicaSeed clears status.replication.seedID and seed, for a fresh
// primary PVC (the major upgrade's Restoring stage): it holds no done
// marker, so the primary's replica-seed init container would wait for one
// forever, and the replicas need seeding anew anyway. The fresh PVC's
// replication.log starts empty too. A rollout with sync replicas, which
// holds the primary the same way, is dropped with it.
func forgetReplicaSeed(instance *kubebirdv1.Instance) {
	if instance.Status.Replication == nil {
		return
	}
	instance.Status.Replication.SeedID = ""
	instance.Status.Replication.Seed = nil
	instance.Status.Replication.Rollout = nil
	instance.Status.Replication.LogOffset = 0
}

// Driving a seed (reconcileReplicaSeed). The steps, each read back from the
// pods on every reconcile so an operator restart resumes where it was:
//  1. startReplicaSeed: once the primary is ready, rolled out and every
//     database is published, the replicas needing a seed whose pod is up
//     become targets (status.replication.seed), with a new seedID. The
//     primary's pod template then carries the seedID and a replica-seed init
//     container, so the primary restarts into the copy window.
//  2. Every target pod still running a server is restarted into its own
//     replica-seed init container, its seeded marker removed first.
//  3. With the primary and every target held, a goroutine (seedRun) copies
//     the files over execRelay, then writes each target's seed ID and
//     manifest; the replicas install them and become ready.
//  4. With every target ready and seeded by this seed, the primary's done
//     marker lets its server start (status.replication.seed.released), and
//     once the primary is ready, the targets become Streaming.
const (
	// replicaSeedContainerName names the init container holding the primary
	// and the replicas during a seed.
	replicaSeedContainerName = "replica-seed"

	// replicaSeedIDAnnotationKey, on the primary's pod template, carries the
	// seedID its replica-seed init container waits for, so the operator can
	// tell which seed a pod is held for.
	replicaSeedIDAnnotationKey = "kubebird.github.io/replica-seed-id"

	// replicaSeedRetryDelay is how long a failed copy waits before it's
	// tried again.
	replicaSeedRetryDelay = 30 * time.Second

	// replicaSeedEventBuffer is the size of the channel a finished copy
	// triggers a reconcile through.
	replicaSeedEventBuffer = 16

	// replicaSeedIDBytes is the number of random bytes in a seed ID.
	replicaSeedIDBytes = 6

	binSha256sum = "sha256sum"
	binCat       = "cat"
)

// Scripts the operator runs in a replica's replica-seed init container, with
// their arguments passed positionally ("sh -c <script> sh <args...>").
const (
	// replicaSeedPrepareScript clears what an abandoned copy left in the
	// seed directory ($1), except verified copies, which are reused when
	// their checksum still matches.
	replicaSeedPrepareScript = `set -e
mkdir -p "$1"
rm -f "$1/` + replicaSeedManifestName + `" "$1/` + replicaSeedManifestName + `.tmp" "$1/` + replicaSeedIDName + `" "$1"/*.partial
`

	// replicaSeedCleanScript removes, from a replica's data directory ($1),
	// every regular file that isn't hidden (Kubebird's markers, logs and
	// seed directory are) and isn't one of the rest of the arguments: in a
	// full seed, the databases copied to it. What's left is a database the
	// replica held that the primary no longer has, e.g. one dropped while
	// the replica was Failed and never ready (dropReplicaDatabases only
	// drops through a ready replica's server).
	replicaSeedCleanScript = `set -e
DATA=$1
shift
find "$DATA" -mindepth 1 -maxdepth 1 -type f ! -name '.*' | while IFS= read -r f; do
	name=${f##*/}
	keep=
	for k in "$@"; do
		if [ "$k" = "$name" ]; then
			keep=1
			break
		fi
	done
	if [ -z "$keep" ]; then
		rm -f "$f"
		echo "Removed $name, which the primary no longer replicates"
	fi
done
`

	// replicaSeedChecksumScript prints the sha256 of $1, or nothing when
	// it doesn't exist.
	replicaSeedChecksumScript = `if [ -f "$1" ]; then ` + binSha256sum + ` < "$1"; fi
`

	// replicaSeedReceiveScript writes its stdin into $1. It never renames
	// anything: a source failing mid-stream still ends in a clean EOF here.
	replicaSeedReceiveScript = `cat > "$1"
`

	// replicaSeedVerifyScript renames the copy $1 to $3 only when its sha256
	// is $2, the primary's.
	replicaSeedVerifyScript = `set -e
SUM=$(` + binSha256sum + ` < "$1" | cut -d ' ' -f 1)
if [ "$SUM" != "$2" ]; then
	echo "checksum mismatch: got $SUM, want $2" >&2
	exit 1
fi
mv -f "$1" "$3"
`

	// replicaSeedManifestScript writes the seed's ID ($2), the databases
	// given a shadow on the replica ($3, one per line, possibly empty) and
	// then, through a temporary file, the manifest listing the rest of the
	// arguments, into the seed directory ($1).
	replicaSeedManifestScript = `set -e
DIR=$1
printf '%s' "$2" > "$DIR/` + replicaSeedIDName + `"
printf '%s' "$3" > "$DIR/` + replicaSeedShadowsName + `"
shift 3
printf '%s\n' "$@" > "$DIR/` + replicaSeedManifestName + `.tmp"
mv -f "$DIR/` + replicaSeedManifestName + `.tmp" "$DIR/` + replicaSeedManifestName + `"
`

	// replicaSeedMarkerScript prints the seeded marker ($1), or nothing
	// when there's none.
	replicaSeedMarkerScript = `if [ -f "$1" ]; then cat "$1"; fi
`
)

// newReplicaSeedID returns a random seed ID.
func newReplicaSeedID() (string, error) {
	b := make([]byte, replicaSeedIDBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("failed to generate a replica seed ID: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// addReplicaSeedToPodTemplate adds the primary's replica-seed init container
// (after security-database-init) and the seedID annotation while replication
// is enabled and a seed was ever started. Both stay once the seed is done:
// a later restart finds its done marker and goes straight on. image is the
// primary's (see primaryFirebirdVersion).
func addReplicaSeedToPodTemplate(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance, image string) {
	if !replicationEnabled(instance) || instance.Status.Replication == nil || instance.Status.Replication.SeedID == "" {
		return
	}
	seedID := instance.Status.Replication.SeedID
	template := &sts.Spec.Template
	template.Annotations[replicaSeedIDAnnotationKey] = seedID
	template.Spec.InitContainers = append(template.Spec.InitContainers, corev1.Container{
		Name:            replicaSeedContainerName,
		Image:           image,
		SecurityContext: firebirdSecurityContext(),
		Command:         []string{"sh", "-c", primaryReplicaSeedScript(seedID)},
		VolumeMounts:    []corev1.VolumeMount{{Name: primaryVolumeName, MountPath: primaryDataMountPath}},
	})
}

// seedPodState is how far a pod is in starting, as far as a seed cares.
type seedPodState int

const (
	// seedPodStarting: missing, terminating, or before its replica-seed
	// init container.
	seedPodStarting seedPodState = iota
	// seedPodHeld: its replica-seed init container is running.
	seedPodHeld
	// seedPodServing: its firebird container has started.
	seedPodServing
)

// seedPodStateOf returns how far pod is in starting.
func seedPodStateOf(pod *corev1.Pod) seedPodState {
	if pod == nil || pod.DeletionTimestamp != nil {
		return seedPodStarting
	}
	for _, s := range pod.Status.ContainerStatuses {
		if s.Name == containerName && (s.State.Running != nil || s.State.Terminated != nil || s.RestartCount > 0) {
			return seedPodServing
		}
	}
	for _, s := range pod.Status.InitContainerStatuses {
		if s.Name == replicaSeedContainerName && s.State.Running != nil {
			return seedPodHeld
		}
	}
	return seedPodStarting
}

// getPod returns the named pod in the Instance's namespace, nil when it
// doesn't exist.
func (r *InstanceReconciler) getPod(ctx context.Context, instance *kubebirdv1.Instance, name string) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: name}, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get pod %s: %w", name, err)
	}
	return pod, nil
}

// execScript runs script with args in the given pod and container, returning
// its stdout.
func (r *InstanceReconciler) execScript(ctx context.Context, namespace, pod, container, script string, args ...string) (string, error) {
	var stdout bytes.Buffer
	target := execTarget{namespace: namespace, pod: pod, container: container,
		command: append([]string{"sh", "-c", script, "sh"}, args...)}
	if err := r.execStream(ctx, target, nil, &stdout); err != nil {
		return "", err
	}
	return stdout.String(), nil
}

// releaseStaleSeedHold restarts the primary's pod when it's held in a
// replica-seed init container for a seed that's no longer the current one,
// e.g. replicas scaled to 0 during a seed. The StatefulSet controller never
// replaces it itself: with OrderedReady pod management, it doesn't roll an
// update onto a pod that isn't ready.
func (r *InstanceReconciler) releaseStaleSeedHold(ctx context.Context, instance *kubebirdv1.Instance) error {
	want := ""
	if replicationEnabled(instance) && instance.Status.Replication != nil {
		want = instance.Status.Replication.SeedID
	}
	pod, err := r.getPod(ctx, instance, firebirdPodName(instance))
	if err != nil || seedPodStateOf(pod) != seedPodHeld || pod.Annotations[replicaSeedIDAnnotationKey] == want {
		return err
	}
	if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("failed to restart the Firebird pod held for an abandoned replica seed: %w", err)
	}
	logf.FromContext(ctx).Info("Restarted the Firebird pod held for an abandoned replica seed",
		"pod", pod.Name, "seedID", pod.Annotations[replicaSeedIDAnnotationKey])
	return nil
}

// reconcileReplicaSeed starts a seed when replicas need one, or drives the
// one in progress (see the steps above). primary is the primary's
// StatefulSet.
func (r *InstanceReconciler) reconcileReplicaSeed(ctx context.Context, instance *kubebirdv1.Instance, primary *appsv1.StatefulSet) error {
	status := instance.Status.Replication
	key := client.ObjectKeyFromObject(instance)
	if status == nil || status.Seed == nil {
		r.stopSeedRun(key, "")
		return r.startReplicaSeed(ctx, instance, primary)
	}
	r.stopSeedRun(key, status.SeedID)
	return r.driveReplicaSeed(ctx, instance)
}

// replicaSeedDatabases returns the databases a replica needs copied: every
// replicated database for one that isn't streaming (its whole data is
// replaced), the ones it lacks for a streaming one.
func replicaSeedDatabases(instance *kubebirdv1.Instance, replica kubebirdv1.ReplicaStatus) []string {
	all := replicatedDatabases(instance)
	if replica.State != kubebirdv1.ReplicaStateStreaming {
		return all
	}
	return slices.DeleteFunc(all, func(name string) bool { return slices.Contains(replica.Databases, name) })
}

// startReplicaSeed starts a seed for every replica needing one whose pod is
// up, once the primary is ready, runs its current pod template, and has
// created and published every database. A replica whose pod isn't up waits
// for the next seed: holding the primary for a pod that may never start
// would keep it down.
func (r *InstanceReconciler) startReplicaSeed(ctx context.Context, instance *kubebirdv1.Instance, primary *appsv1.StatefulSet) error {
	status := instance.Status.Replication
	if status == nil || status.Rollout != nil || instance.Status.Upgrade != nil || !podTemplateRolledOut(primary) {
		return nil
	}
	for _, db := range instance.Spec.Databases {
		if !slices.Contains(instance.Status.Databases, db.Name) {
			return nil
		}
	}
	for _, name := range replicatedDatabases(instance) {
		if !slices.Contains(status.PublishedDatabases, name) {
			return nil
		}
	}

	var targets []kubebirdv1.ReplicaSeedTarget
	changed := false
	for i := range status.Replicas {
		replica := &status.Replicas[i]
		databases := replicaSeedDatabases(instance, *replica)
		if len(databases) == 0 {
			continue
		}
		pod, err := r.getPod(ctx, instance, replica.Name)
		if err != nil {
			return err
		}
		outdated, err := r.replicaPodOutdated(ctx, instance, pod)
		if err != nil {
			return err
		}
		if seedPodStateOf(pod) == seedPodStarting || outdated {
			// A Failed replica keeps the reason it failed.
			if replica.State == kubebirdv1.ReplicaStatePending {
				changed = setReplicaMessage(replica, "Waiting for the replica pod to start before seeding it") || changed
			}
			continue
		}
		targets = append(targets, kubebirdv1.ReplicaSeedTarget{Name: replica.Name, Databases: databases})
		if replica.State != kubebirdv1.ReplicaStateStreaming {
			// Its whole data is replaced, except databases dropped on the
			// primary, still to be dropped from it (dropReplicaDatabases).
			replica.Databases = droppedReplicaDatabases(instance, replica.Databases)
		}
		replica.State = kubebirdv1.ReplicaStateSeeding
		replica.Message = "Seeding from the primary"
		replica.FailedAt = nil
		changed = true
	}
	if len(targets) == 0 {
		if changed {
			return r.Status().Update(ctx, instance)
		}
		return nil
	}

	seedID, err := newReplicaSeedID()
	if err != nil {
		return err
	}
	status.SeedID = seedID
	status.Seed = &kubebirdv1.ReplicaSeed{Replicas: targets}
	instance.Status.Replicas = streamingReplicas(status.Replicas)
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to record the replica seed: %w", err)
	}
	names := make([]string, 0, len(targets))
	for _, target := range targets {
		names = append(names, target.Name)
	}
	logf.FromContext(ctx).Info("Started seeding replicas from the primary", "seedID", seedID, "replicas", names)
	return waiting("Restarting the primary to seed replicas %s", strings.Join(names, ", "))
}

// replicaPodOutdated reports whether a replica's pod (nil when missing)
// doesn't run its member's StatefulSet's update revision yet, or whether
// that's still unknown (the StatefulSet's status not caught up). Such a
// pod isn't seeded: with OnDelete (see mutateReplicaStatefulSet) it's
// only replaced once rollOutdatedReplicas deletes it, which doesn't run
// during a seed, and its old template may be another release's (a major
// upgrade's Restoring stage). A member whose StatefulSet doesn't exist
// has nothing to compare with.
func (r *InstanceReconciler) replicaPodOutdated(ctx context.Context, instance *kubebirdv1.Instance, pod *corev1.Pod) (bool, error) {
	if pod == nil {
		return false, nil
	}
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, client.ObjectKey{Name: podMember(instance, pod.Name), Namespace: instance.Namespace}, sts)
	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("failed to get the StatefulSet of replica %s: %w", pod.Name, err)
	case sts.Status.ObservedGeneration != sts.Generation || sts.Status.UpdateRevision == "":
		return true, nil
	}
	return pod.Labels[appsv1.ControllerRevisionHashLabelKey] != sts.Status.UpdateRevision, nil
}

// replicaSeedInProgress reports whether replicas are being seeded, from the
// primary's restart into the copy window until it serves again.
func replicaSeedInProgress(instance *kubebirdv1.Instance) bool {
	return replicationEnabled(instance) && instance.Status.Replication != nil && instance.Status.Replication.Seed != nil
}

// setReplicaMessage sets replica's message, reporting whether it changed.
func setReplicaMessage(replica *kubebirdv1.ReplicaStatus, message string) bool {
	if replica.Message == message {
		return false
	}
	replica.Message = message
	return true
}

// streamingReplicas counts the streaming replicas.
func streamingReplicas(replicas []kubebirdv1.ReplicaStatus) int32 {
	n := int32(0)
	for _, replica := range replicas {
		if replica.State == kubebirdv1.ReplicaStateStreaming {
			n++
		}
	}
	return n
}

// driveReplicaSeed moves the seed in progress on by one step.
func (r *InstanceReconciler) driveReplicaSeed(ctx context.Context, instance *kubebirdv1.Instance) error {
	status := instance.Status.Replication
	seed := status.Seed

	// Targets scaled away leave the seed, and so do databases dropped on
	// the primary between the seed's start and the primary's restart; a
	// copy running for them fails and is retried without them.
	kept := slices.DeleteFunc(slices.Clone(seed.Replicas), func(target kubebirdv1.ReplicaSeedTarget) bool {
		return !slices.ContainsFunc(status.Replicas, func(replica kubebirdv1.ReplicaStatus) bool { return replica.Name == target.Name })
	})
	pruned := len(kept) != len(seed.Replicas)
	for i := range kept {
		if dropped := droppedReplicaDatabases(instance, kept[i].Databases); len(dropped) > 0 {
			kept[i].Databases = slices.DeleteFunc(slices.Clone(kept[i].Databases),
				func(name string) bool { return slices.Contains(dropped, name) })
			pruned = true
		}
	}
	if pruned {
		seed.Replicas = kept
		if err := r.Status().Update(ctx, instance); err != nil {
			return err
		}
		return waiting("Dropped scaled-down replicas and dropped databases from the replica seed")
	}

	primary, err := r.getPod(ctx, instance, firebirdPodName(instance))
	if err != nil {
		return err
	}
	if seed.Released {
		return r.finishReplicaSeedOnceServing(ctx, instance, primary)
	}
	primaryState := seedPodStateOf(primary)
	if primaryState == seedPodStarting || primary.Annotations[replicaSeedIDAnnotationKey] != status.SeedID {
		return waiting("Restarting the primary to seed replicas")
	}
	if primaryState == seedPodServing {
		// The done marker was written (only the operator writes it), but
		// the end of the copy window wasn't recorded.
		return r.releaseReplicaSeed(ctx, instance)
	}

	seeded := map[string]bool{}
	ready := 0
	var heldTargets []kubebirdv1.ReplicaSeedTarget
	for _, target := range seed.Replicas {
		pod, err := r.getPod(ctx, instance, target.Name)
		if err != nil {
			return err
		}
		switch seedPodStateOf(pod) {
		case seedPodHeld:
			heldTargets = append(heldTargets, target)
		case seedPodServing:
			marker, err := r.replicaSeedMarker(ctx, pod)
			if err != nil {
				return err
			}
			if marker == status.SeedID {
				seeded[target.Name] = true
				if podReady(pod) {
					ready++
				}
				continue
			}
			// Only once the primary is held, as it is here: a streaming
			// target restarted while the primary still takes writes would
			// miss them in the databases it already holds, which aren't
			// copied again.
			if err := r.restartReplicaForSeed(ctx, pod); err != nil {
				return err
			}
		}
	}

	if ready == len(seed.Replicas) {
		if legacyMigration(instance) {
			// The primary stays held: the member just seeded takes its
			// role (see startLegacyPromotion).
			return r.startLegacyPromotion(ctx, instance)
		}
		if _, err := r.execScript(ctx, instance.Namespace, primary.Name, replicaSeedContainerName,
			`touch "$1"`, replicaSeedDoneMarker(status.SeedID)); err != nil {
			return fmt.Errorf("failed to end the replica seed's copy window: %w", err)
		}
		return r.releaseReplicaSeed(ctx, instance)
	}

	if len(heldTargets) == len(seed.Replicas)-len(seeded) && len(heldTargets) > 0 {
		if err := r.startSeedRunIfNeeded(ctx, instance, heldTargets); err != nil {
			return err
		}
	}
	if err := r.reportSeedProgress(ctx, instance); err != nil {
		return err
	}
	return waiting("Seeding replicas from the primary (%d of %d ready)", ready, len(seed.Replicas))
}

// restartReplicaForSeed removes a replica's seeded marker and deletes its
// pod, so it comes back held in its replica-seed init container.
func (r *InstanceReconciler) restartReplicaForSeed(ctx context.Context, pod *corev1.Pod) error {
	if _, err := r.execScript(ctx, pod.Namespace, pod.Name, containerName, `rm -f "$1"`, replicaSeededMarker); err != nil {
		return fmt.Errorf("failed to remove the seeded marker of replica %s: %w", pod.Name, err)
	}
	if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("failed to restart replica %s for seeding: %w", pod.Name, err)
	}
	logf.FromContext(ctx).Info("Restarted replica pod to seed it", "pod", pod.Name)
	return nil
}

// replicaSeedMarker returns the seed ID in a serving replica's seeded
// marker, empty when it has none.
func (r *InstanceReconciler) replicaSeedMarker(ctx context.Context, pod *corev1.Pod) (string, error) {
	marker, err := r.execScript(ctx, pod.Namespace, pod.Name, containerName, replicaSeedMarkerScript, replicaSeededMarker)
	if err != nil {
		return "", fmt.Errorf("failed to read the seeded marker of replica %s: %w", pod.Name, err)
	}
	return strings.TrimSpace(marker), nil
}

// releaseReplicaSeed records that the seed's copy window is over: the
// primary's done marker is written, so its server starts.
func (r *InstanceReconciler) releaseReplicaSeed(ctx context.Context, instance *kubebirdv1.Instance) error {
	instance.Status.Replication.Seed.Released = true
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to record the end of the replica seed's copy window: %w", err)
	}
	r.stopSeedRun(client.ObjectKeyFromObject(instance), "")
	return waiting("Waiting for the primary to serve again after seeding replicas")
}

// finishReplicaSeedOnceServing finishes a released seed once the primary
// is ready, so a replica is only reported Streaming once the primary
// serves. The targets seeded by it are those whose seeded marker holds its
// ID.
func (r *InstanceReconciler) finishReplicaSeedOnceServing(ctx context.Context, instance *kubebirdv1.Instance, primary *corev1.Pod) error {
	if !podReady(primary) {
		return waiting("Waiting for the primary to serve again after seeding replicas")
	}
	status := instance.Status.Replication
	seeded := map[string]bool{}
	for _, target := range status.Seed.Replicas {
		pod, err := r.getPod(ctx, instance, target.Name)
		if err != nil {
			return err
		}
		if seedPodStateOf(pod) != seedPodServing {
			continue
		}
		marker, err := r.replicaSeedMarker(ctx, pod)
		if err != nil {
			return err
		}
		seeded[target.Name] = marker == status.SeedID
	}
	return r.finishReplicaSeed(ctx, instance, seeded)
}

// finishReplicaSeed records the end of the seed in progress: the targets
// seeded by it are Streaming with its databases, the others Failed, to be
// seeded again. A target already Failed (it missed changes once the
// primary served again, see applyReplicationLogErrors) stays so.
func (r *InstanceReconciler) finishReplicaSeed(ctx context.Context, instance *kubebirdv1.Instance, seeded map[string]bool) error {
	status := instance.Status.Replication
	copied := map[string][]string{}
	for _, target := range status.Seed.Replicas {
		copied[target.Name] = target.Databases
	}
	order := replicatedDatabases(instance)
	for i := range status.Replicas {
		replica := &status.Replicas[i]
		databases, ok := copied[replica.Name]
		if !ok || replica.State != kubebirdv1.ReplicaStateSeeding {
			continue
		}
		if !seeded[replica.Name] {
			replica.State = kubebirdv1.ReplicaStateFailed
			replica.Message = "The replica seed ended before the replica held its copy"
			continue
		}
		held := append(slices.Clone(replica.Databases), databases...)
		replica.Databases = append(slices.DeleteFunc(slices.Clone(order), func(name string) bool { return !slices.Contains(held, name) }),
			// Dropped on the primary, still to be dropped from the replica.
			droppedReplicaDatabases(instance, replica.Databases)...)
		replica.State = kubebirdv1.ReplicaStateStreaming
		replica.Message = "Streaming from the primary"
	}
	status.Seed = nil
	instance.Status.Replicas = streamingReplicas(status.Replicas)
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to record the end of the replica seed: %w", err)
	}
	r.stopSeedRun(client.ObjectKeyFromObject(instance), "")
	logf.FromContext(ctx).Info("Finished seeding replicas from the primary", "seedID", status.SeedID)
	return nil
}

// seedRun is a copy of a seed's databases to some of its targets, running in
// its own goroutine so a multi-gigabyte copy doesn't hold up the
// controller's worker.
type seedRun struct {
	seedID  string
	targets []string
	cancel  context.CancelFunc
	// done is closed once the copy returns.
	done chan struct{}

	mu       sync.Mutex
	err      error
	finished time.Time
	progress map[string]*seedProgress
}

// seedProgress is how far the copy to one replica is.
type seedProgress struct {
	mu    sync.Mutex
	file  string
	index int
	count int
	bytes atomic.Int64
	// installing is set once the manifest is written.
	installing bool
}

// message renders the progress for the replica's status message.
func (p *seedProgress) message() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	copied := formatBytes(p.bytes.Load())
	if p.installing {
		return fmt.Sprintf("Copied %d databases (%s), installing them", p.count, copied)
	}
	if p.file == "" {
		return "Seeding from the primary"
	}
	return fmt.Sprintf("Copying %s (%d of %d), %s copied", p.file, p.index, p.count, copied)
}

// formatBytes renders n bytes in binary units.
func formatBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit && exp < 4; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTP"[exp])
}

// seedRuns tracks the copy of each Instance's seed, if any.
type seedRuns struct {
	mu   sync.Mutex
	runs map[client.ObjectKey]*seedRun
}

// seedRunFor returns the Instance's copy, nil if none.
func (r *InstanceReconciler) seedRunFor(key client.ObjectKey) *seedRun {
	r.seeds.mu.Lock()
	defer r.seeds.mu.Unlock()
	return r.seeds.runs[key]
}

// stopSeedRun cancels and forgets the Instance's copy unless it belongs to
// seedID ("" stops any).
func (r *InstanceReconciler) stopSeedRun(key client.ObjectKey, seedID string) {
	r.seeds.mu.Lock()
	defer r.seeds.mu.Unlock()
	run := r.seeds.runs[key]
	if run == nil || (seedID != "" && run.seedID == seedID) {
		return
	}
	run.cancel()
	delete(r.seeds.runs, key)
}

// startSeedRunIfNeeded starts copying to the held targets that don't hold a
// manifest yet, unless a copy is running, or failed less than
// replicaSeedRetryDelay ago. A copy to a target scaled away meanwhile fails
// and is retried without it.
func (r *InstanceReconciler) startSeedRunIfNeeded(ctx context.Context, instance *kubebirdv1.Instance,
	held []kubebirdv1.ReplicaSeedTarget) error {
	key := client.ObjectKeyFromObject(instance)
	seedID := instance.Status.Replication.SeedID
	run := r.seedRunFor(key)
	if run != nil {
		run.mu.Lock()
		runErr, finished := run.err, run.finished
		run.mu.Unlock()
		switch {
		case finished.IsZero():
			return nil // still copying
		case runErr != nil && time.Since(finished) < replicaSeedRetryDelay:
			return nil
		}
	}

	var targets []kubebirdv1.ReplicaSeedTarget
	for _, target := range held {
		manifest, err := r.execScript(ctx, instance.Namespace, target.Name, replicaSeedContainerName,
			`if [ -f "$1" ]; then echo yes; fi`, replicaSeedManifest)
		if err != nil {
			return fmt.Errorf("failed to look for the seed manifest on replica %s: %w", target.Name, err)
		}
		if strings.TrimSpace(manifest) == "" {
			targets = append(targets, target)
		}
	}
	if len(targets) == 0 {
		// Every held target is installing what was copied: a successful
		// copy is kept, for its progress.
		return nil
	}
	if run != nil {
		r.stopSeedRun(key, "")
	}

	logger := logf.FromContext(ctx)
	runCtx, cancel := context.WithCancel(logf.IntoContext(context.Background(), logger))
	run = &seedRun{seedID: seedID, cancel: cancel, done: make(chan struct{}), progress: map[string]*seedProgress{}}
	for _, target := range targets {
		run.targets = append(run.targets, target.Name)
		run.progress[target.Name] = &seedProgress{count: len(target.Databases)}
	}
	r.seeds.mu.Lock()
	if r.seeds.runs == nil {
		r.seeds.runs = map[client.ObjectKey]*seedRun{}
	}
	r.seeds.runs[key] = run
	r.seeds.mu.Unlock()

	plan := seedCopy{namespace: instance.Namespace, primaryPod: firebirdPodName(instance), seedID: seedID, targets: targets,
		replicated: replicatedDatabases(instance), shadowed: replicaShadowedDatabases(instance)}
	logger.Info("Copying databases to replicas", "seedID", seedID, "replicas", run.targets)
	go func() {
		defer close(run.done)
		err := r.copySeed(runCtx, plan, run.progress)
		run.mu.Lock()
		run.err, run.finished = err, time.Now()
		run.mu.Unlock()
		if err != nil {
			logger.Error(err, "Failed to copy databases to replicas", "seedID", seedID)
		} else {
			logger.Info("Copied databases to replicas", "seedID", seedID, "replicas", run.targets)
		}
		r.notifySeedDone(key)
	}()
	return nil
}

// notifySeedDone triggers a reconcile of the Instance once its copy
// returns. Never blocks: a full channel only delays the reconcile until the
// requeue driveReplicaSeed's waiting asks for.
func (r *InstanceReconciler) notifySeedDone(key client.ObjectKey) {
	if r.seedEvents == nil {
		return
	}
	select {
	case r.seedEvents <- event.GenericEvent{Object: &kubebirdv1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
	}}:
	default:
	}
}

// reportSeedProgress copies the running copy's progress, or its failure,
// into the targets' status messages.
func (r *InstanceReconciler) reportSeedProgress(ctx context.Context, instance *kubebirdv1.Instance) error {
	run := r.seedRunFor(client.ObjectKeyFromObject(instance))
	if run == nil {
		return nil
	}
	run.mu.Lock()
	runErr := run.err
	messages := make(map[string]string, len(run.progress))
	for name, progress := range run.progress {
		messages[name] = progress.message()
	}
	run.mu.Unlock()

	changed := false
	for i := range instance.Status.Replication.Replicas {
		replica := &instance.Status.Replication.Replicas[i]
		message, ok := messages[replica.Name]
		if !ok || replica.State != kubebirdv1.ReplicaStateSeeding {
			continue
		}
		if runErr != nil {
			message = fmt.Sprintf("Copy failed, retrying: %v", runErr)
		}
		changed = setReplicaMessage(replica, message) || changed
	}
	if !changed {
		return nil
	}
	return r.Status().Update(ctx, instance)
}

// seedCopy is what a seedRun copies: from the primary's pod, held in its
// replica-seed init container, to each target's, held in theirs.
type seedCopy struct {
	namespace  string
	primaryPod string
	seedID     string
	targets    []kubebirdv1.ReplicaSeedTarget
	// replicated lists every database the primary replicates: a target
	// copied all of them gets a full seed, which also removes any other
	// database file from it (see replicaSeedCleanScript).
	replicated []string
	// shadowed lists the databases each replica gives a shadow of its own
	// (replicaShadowedDatabases).
	shadowed []string
}

// replicaShadowedDatabases returns the databases every member carries a
// shadow of (decided 2026-12-19, docs/design/replication-research.md,
// section 6, "Shadows on every member"): those with shadow: true, when
// spec.storage.shadow gives each member a shadow volume.
func replicaShadowedDatabases(instance *kubebirdv1.Instance) []string {
	if instance.Spec.Storage.Shadow == nil {
		return nil
	}
	var names []string
	for _, db := range instance.Spec.Databases {
		if db.Shadow {
			names = append(names, db.Name)
		}
	}
	return names
}

// fullSeed reports whether target is copied every replicated database
// (the security database included, which only a full seed copies).
func (plan seedCopy) fullSeed(target kubebirdv1.ReplicaSeedTarget) bool {
	return len(plan.replicated) > 0 && !slices.ContainsFunc(plan.replicated, func(name string) bool {
		return !slices.Contains(target.Databases, name)
	})
}

// copySeed copies every target's databases from the primary, one target
// after the other. Each file goes into the target's seed directory as
// "<file>.partial", renamed only once its sha256 matches the primary's (a
// verified copy left by an earlier attempt is kept when it still matches),
// then the seed ID and the manifest are written, which the target's init
// container installs. A full seed first removes the database files the
// primary no longer replicates from the target. Throughput is bound by the API server's exec streams
// (about 75 MB/s on a single-node Kind cluster).
func (r *InstanceReconciler) copySeed(ctx context.Context, plan seedCopy, progress map[string]*seedProgress) error {
	sums := map[string]string{}
	for _, target := range plan.targets {
		p := progress[target.Name]
		if p == nil {
			p = &seedProgress{count: len(target.Databases)}
		}
		if err := r.copySeedTo(ctx, plan, target, sums, p); err != nil {
			return fmt.Errorf("failed to seed replica %s: %w", target.Name, err)
		}
	}
	return nil
}

// copySeedTo copies one target's databases (see copySeed).
func (r *InstanceReconciler) copySeedTo(ctx context.Context, plan seedCopy, target kubebirdv1.ReplicaSeedTarget,
	sums map[string]string, p *seedProgress) error {
	replica := func(script string, args ...string) (string, error) {
		return r.execScript(ctx, plan.namespace, target.Name, replicaSeedContainerName, script, args...)
	}
	if _, err := replica(replicaSeedPrepareScript, replicaSeedDir); err != nil {
		return fmt.Errorf("failed to prepare the seed directory: %w", err)
	}
	if plan.fullSeed(target) {
		// Held, so its server isn't running.
		out, err := replica(replicaSeedCleanScript, append([]string{primaryDataMountPath}, target.Databases...)...)
		if err != nil {
			return fmt.Errorf("failed to remove the databases the primary no longer replicates: %w", err)
		}
		if out = strings.TrimSpace(out); out != "" {
			logf.FromContext(ctx).Info("Removed stale database files from replica", "pod", target.Name, "output", out)
		}
	}
	for i, name := range target.Databases {
		source := path.Join(primaryDataMountPath, name)
		dest := path.Join(replicaSeedDir, name)
		sum, ok := sums[name]
		if !ok {
			out, err := r.execScript(ctx, plan.namespace, plan.primaryPod, replicaSeedContainerName,
				replicaSeedChecksumScript, source)
			if err != nil {
				return fmt.Errorf("failed to checksum %s on the primary: %w", name, err)
			}
			if sum = checksumField(out); sum == "" {
				return fmt.Errorf("the primary has no %s", name)
			}
			sums[name] = sum
		}
		out, err := replica(replicaSeedChecksumScript, dest)
		if err != nil {
			return fmt.Errorf("failed to checksum the copy of %s: %w", name, err)
		}
		if checksumField(out) == sum {
			continue // verified by an earlier attempt
		}

		p.mu.Lock()
		p.file, p.index = name, i+1
		p.mu.Unlock()
		src := execTarget{namespace: plan.namespace, pod: plan.primaryPod, container: replicaSeedContainerName,
			command: []string{binCat, source}}
		dst := execTarget{namespace: plan.namespace, pod: target.Name, container: replicaSeedContainerName,
			command: []string{"sh", "-c", replicaSeedReceiveScript, "sh", dest + ".partial"}}
		if _, err := r.execRelay(ctx, src, dst, nil, &p.bytes); err != nil {
			return fmt.Errorf("failed to copy %s: %w", name, err)
		}
		if _, err := replica(replicaSeedVerifyScript, dest+".partial", sum, dest); err != nil {
			return fmt.Errorf("failed to verify the copy of %s: %w", name, err)
		}
	}
	var shadowed []string
	for _, name := range target.Databases {
		if slices.Contains(plan.shadowed, name) {
			shadowed = append(shadowed, name)
		}
	}
	args := append([]string{replicaSeedDir, plan.seedID, strings.Join(shadowed, "\n")}, target.Databases...)
	if _, err := replica(replicaSeedManifestScript, args...); err != nil {
		return fmt.Errorf("failed to write the seed manifest: %w", err)
	}
	p.mu.Lock()
	p.installing = true
	p.mu.Unlock()
	return nil
}

// checksumField returns the sha256 sha256sum printed, "" if none.
func checksumField(out string) string {
	fields := strings.Fields(out)
	if len(fields) == 0 || len(fields[0]) != sha256.Size*2 {
		return ""
	}
	return fields[0]
}
