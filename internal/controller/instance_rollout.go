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
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Version changes within a major version with async replicas
// (docs/design/replication-research.md, section 5; user decision). A
// replica is never older than the primary while changes flow between them,
// so the side moving to the newer version goes first: on an upgrade (e.g.
// 4.0.3 to 4.0.5) the replicas roll onto it one at a time while the primary
// keeps taking writes, then the primary follows; on a downgrade the primary
// goes first. An async replica that was down catches up from its archive
// directory with no gap, and a replica on another patch release of the same
// major version applies the primary's segments (both confirmed against
// 4.0.3/4.0.5 and 5.0.3/5.0.4, both directions). Neither StatefulSet moves
// while a seed runs, so a seed's copy is never interrupted by a rollout.
//
// Sync replicas can't restart while the primary takes writes: one that's
// down misses changes, which Firebird skips once it's back (confirmed), so
// it's seeded again. Instead, a version change within a major version holds
// the primary (see reconcileVersionRollout). Major upgrades are left to
// reconcileMajorUpgrade.

// firebirdImage returns the image running Firebird version.
func firebirdImage(instance *kubebirdv1.Instance, version string) string {
	return fmt.Sprintf("%s:%s", instance.Spec.Image, version)
}

// compareFirebirdVersions compares two versions of dot-separated numbers,
// ignoring anything from the first "-" (e.g. "5.0.4-noble"), reporting
// false when either isn't one. Missing parts count as 0.
func compareFirebirdVersions(a, b string) (int, bool) {
	parse := func(v string) ([]int, bool) {
		v, _, _ = strings.Cut(v, "-")
		var parts []int
		for p := range strings.SplitSeq(v, ".") {
			n, err := strconv.Atoi(p)
			if err != nil || n < 0 {
				return nil, false
			}
			parts = append(parts, n)
		}
		return parts, true
	}
	pa, okA := parse(a)
	pb, okB := parse(b)
	if !okA || !okB {
		return 0, false
	}
	for i := range max(len(pa), len(pb)) {
		var x, y int
		if i < len(pa) {
			x = pa[i]
		}
		if i < len(pb) {
			y = pb[i]
		}
		if x != y {
			if x < y {
				return -1, true
			}
			return 1, true
		}
	}
	return 0, true
}

// orderedVersionChange reports whether moving a StatefulSet running
// version running to spec.version is a change the primary and the replicas
// take in turn, returning how spec.version compares to running: async
// replicas, two versions of the same major version telling which is newer.
func orderedVersionChange(instance *kubebirdv1.Instance, running string) (int, bool) {
	if !asyncReplication(instance) || running == "" || running == instance.Spec.Version {
		return 0, false
	}
	from, okFrom := firebirdMajorVersion(running)
	to, okTo := firebirdMajorVersion(instance.Spec.Version)
	if !okFrom || !okTo || from != to {
		return 0, false
	}
	cmp, ok := compareFirebirdVersions(instance.Spec.Version, running)
	if !ok || cmp == 0 {
		return 0, false
	}
	return cmp, true
}

// primaryRunsVersion reports whether the primary's ready pod runs version.
func primaryRunsVersion(primary *appsv1.StatefulSet, version string) bool {
	return primary != nil && statefulSetFirebirdVersion(primary) == version && podTemplateRolledOut(primary)
}

// replicasRunVersion reports whether every replica pod has been recreated
// on version. The last one may still be starting: an async replica catches
// up once it's back.
func replicasRunVersion(replica *appsv1.StatefulSet, version string) bool {
	return statefulSetFirebirdVersion(replica) == version &&
		replica.Status.ObservedGeneration == replica.Generation &&
		replica.Spec.Replicas != nil && replica.Status.UpdatedReplicas == *replica.Spec.Replicas
}

// primaryFirebirdVersion returns the version the primary's StatefulSet
// (primary, as currently stored) runs next: spec.version, unless it's an
// upgrade the replicas haven't all been recreated on yet (replica, nil
// when there's no replica StatefulSet), or a seed is running.
func primaryFirebirdVersion(instance *kubebirdv1.Instance, primary, replica *appsv1.StatefulSet) string {
	running := statefulSetFirebirdVersion(primary)
	if rollout := replicaRollout(instance); rollout != nil {
		return rollout.Version
	}
	if versionHoldNeeded(instance, running) {
		return running
	}
	cmp, ok := orderedVersionChange(instance, running)
	switch {
	case !ok:
		return instance.Spec.Version
	case replicaSeedInProgress(instance):
		return running
	case cmp < 0:
		return instance.Spec.Version
	case replica == nil || replicasRunVersion(replica, instance.Spec.Version):
		return instance.Spec.Version
	}
	return running
}

// replicaFirebirdVersion returns the version the replicas' StatefulSet
// (replica, as currently stored) runs next: spec.version, unless it's a
// downgrade the primary's pod (primary) doesn't run yet, or a seed is
// running.
func replicaFirebirdVersion(instance *kubebirdv1.Instance, primary, replica *appsv1.StatefulSet) string {
	running := statefulSetFirebirdVersion(replica)
	if rollout := replicaRollout(instance); rollout != nil {
		if rollout.Stage == kubebirdv1.ReplicaRolloutStageHolding && running != "" {
			return running
		}
		return rollout.Version
	}
	if versionHoldNeeded(instance, running) {
		return running
	}
	cmp, ok := orderedVersionChange(instance, running)
	switch {
	case !ok:
		return instance.Spec.Version
	case replicaSeedInProgress(instance):
		return running
	case cmp > 0:
		return instance.Spec.Version
	case primaryRunsVersion(primary, instance.Spec.Version):
		return instance.Spec.Version
	}
	return running
}

// primaryFirebirdVersionFor is primaryFirebirdVersion reading the replicas'
// StatefulSet from the cache, only when there are async replicas to order
// the change with.
func (r *InstanceReconciler) primaryFirebirdVersionFor(ctx context.Context, instance *kubebirdv1.Instance,
	primary *appsv1.StatefulSet) (string, error) {
	var replica *appsv1.StatefulSet
	if _, ok := orderedVersionChange(instance, statefulSetFirebirdVersion(primary)); ok {
		replica = &appsv1.StatefulSet{}
		err := r.Get(ctx, client.ObjectKey{Name: replicaServiceName(instance), Namespace: instance.Namespace}, replica)
		switch {
		case apierrors.IsNotFound(err):
			replica = nil
		case err != nil:
			return "", fmt.Errorf("failed to get replica StatefulSet: %w", err)
		}
	}
	version := primaryFirebirdVersion(instance, primary, replica)
	if version != instance.Spec.Version {
		logf.FromContext(ctx).Info("Keeping the primary StatefulSet on another Firebird version until the replicas can follow",
			"version", version, "specVersion", instance.Spec.Version)
	}
	return version, nil
}

// Version changes within a major version with sync replicas
// (docs/design/replication-research.md, section 5; user decision): no
// change may be written while the primary and a replica run different
// releases, and a sync replica restarted while the primary takes writes
// misses changes. So the primary restarts on the new release held before
// its server starts, in the same replica-seed init container a seed holds
// it in (under a new status.replication.seedID, so releaseStaleSeedHold and
// the done marker work unchanged), the replicas restart on it one at a time
// ("<name>-ro" keeps serving reads, at the cost of a longer write outage),
// and the primary is released once every streaming replica is ready again.
// One primary restart, no reseed, in either direction (the order doesn't
// matter, since nothing is written meanwhile). The stages are
// status.replication.rollout's:
//  1. Holding: the primary's template takes the new release and the new
//     hold, the replicas' keeps the old one until the primary is held.
//  2. Restarting: the replicas' template takes the new release, and
//     restartReplicasForRollout restarts their pods.
//  3. Releasing: the done marker is written; the rollout ends once the
//     primary is ready.
//
// A replica that doesn't stream (Pending, Failed) holds nothing to keep in
// step: without a streaming one, both StatefulSets move at once, as before.
// Neither moves while a seed runs, and a seed never starts during a
// rollout.

// heldVersionChange reports whether moving a StatefulSet running version
// running to spec.version needs the primary held: sync replicas, two
// versions of the same major version.
func heldVersionChange(instance *kubebirdv1.Instance, running string) bool {
	if !replicationEnabled(instance) || asyncReplication(instance) || running == "" || running == instance.Spec.Version {
		return false
	}
	from, okFrom := firebirdMajorVersion(running)
	to, okTo := firebirdMajorVersion(instance.Spec.Version)
	return okFrom && okTo && from == to
}

// versionHoldNeeded reports whether a StatefulSet running version running
// must wait before moving to spec.version: a held version change, while a
// seed runs or a replica streams.
func versionHoldNeeded(instance *kubebirdv1.Instance, running string) bool {
	if !heldVersionChange(instance, running) || instance.Status.Replication == nil {
		return false
	}
	return replicaSeedInProgress(instance) || slices.ContainsFunc(instance.Status.Replication.Replicas,
		func(replica kubebirdv1.ReplicaStatus) bool { return replica.State == kubebirdv1.ReplicaStateStreaming })
}

// replicaRollout returns the rollout with sync replicas in progress, nil if
// none.
func replicaRollout(instance *kubebirdv1.Instance) *kubebirdv1.ReplicaRollout {
	if !replicationEnabled(instance) || asyncReplication(instance) || instance.Status.Replication == nil {
		return nil
	}
	return instance.Status.Replication.Rollout
}

// reconcileVersionRollout starts a rollout with sync replicas when either
// StatefulSet must move to another release of spec.version's major version
// while a replica streams, or drives the one in progress (see the stages
// above). A rollout to another version than spec.version (changed
// meanwhile) starts over under a new hold. primary and replica are the two
// StatefulSets.
func (r *InstanceReconciler) reconcileVersionRollout(ctx context.Context, instance *kubebirdv1.Instance,
	primary, replica *appsv1.StatefulSet) error {
	if asyncReplication(instance) || instance.Status.Replication == nil || instance.Status.Upgrade != nil {
		return nil
	}
	status := instance.Status.Replication
	rollout := status.Rollout
	if rollout != nil && rollout.Version == instance.Spec.Version {
		return r.driveVersionRollout(ctx, instance, replica)
	}
	if rollout == nil {
		if replicaSeedInProgress(instance) ||
			(!versionHoldNeeded(instance, statefulSetFirebirdVersion(primary)) &&
				!versionHoldNeeded(instance, statefulSetFirebirdVersion(replica))) {
			return nil
		}
	}

	holdID, err := newReplicaSeedID()
	if err != nil {
		return err
	}
	status.SeedID = holdID
	status.Rollout = &kubebirdv1.ReplicaRollout{Version: instance.Spec.Version, Stage: kubebirdv1.ReplicaRolloutStageHolding}
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to record the rollout with replicas: %w", err)
	}
	logf.FromContext(ctx).Info("Started rolling the primary and the replicas onto a Firebird version",
		"version", instance.Spec.Version, "seedID", holdID)
	return waiting("Restarting the primary on Firebird %s, held until the replicas run it", instance.Spec.Version)
}

// driveVersionRollout moves the rollout in progress on by one step.
func (r *InstanceReconciler) driveVersionRollout(ctx context.Context, instance *kubebirdv1.Instance, replica *appsv1.StatefulSet) error {
	status := instance.Status.Replication
	rollout := status.Rollout
	pod, err := r.getPod(ctx, instance, firebirdPodName(instance))
	if err != nil {
		return err
	}
	heldForRollout := seedPodStateOf(pod) == seedPodHeld && pod.Annotations[replicaSeedIDAnnotationKey] == status.SeedID

	switch rollout.Stage {
	case kubebirdv1.ReplicaRolloutStageHolding:
		if !heldForRollout {
			return waiting("Restarting the primary on Firebird %s, held until the replicas run it", rollout.Version)
		}
		rollout.Stage = kubebirdv1.ReplicaRolloutStageRestarting
		if err := r.Status().Update(ctx, instance); err != nil {
			return fmt.Errorf("failed to record the rollout's stage: %w", err)
		}
		logf.FromContext(ctx).Info("Holding the primary while the replicas restart on a Firebird version",
			"version", rollout.Version)
		return waiting("Restarting the replicas on Firebird %s", rollout.Version)

	case kubebirdv1.ReplicaRolloutStageRestarting:
		if msg, err := r.restartReplicasForRollout(ctx, instance, replica); err != nil || msg != "" {
			if err != nil {
				return err
			}
			return waiting("%s", msg)
		}
		if !heldForRollout {
			// Restarted meanwhile: it comes back held for this rollout.
			return waiting("Waiting for the primary to be held on Firebird %s", rollout.Version)
		}
		if _, err := r.execScript(ctx, instance.Namespace, pod.Name, replicaSeedContainerName,
			`touch "$1"`, replicaSeedDoneMarker(status.SeedID)); err != nil {
			return fmt.Errorf("failed to release the primary after restarting the replicas: %w", err)
		}
		rollout.Stage = kubebirdv1.ReplicaRolloutStageReleasing
		if err := r.Status().Update(ctx, instance); err != nil {
			return fmt.Errorf("failed to record the rollout's stage: %w", err)
		}
		logf.FromContext(ctx).Info("Released the primary, since every replica runs the Firebird version",
			"version", rollout.Version)
		return waiting("Waiting for the primary to serve on Firebird %s", rollout.Version)
	}

	if pod == nil || pod.Annotations[replicaSeedIDAnnotationKey] != status.SeedID || !podReady(pod) {
		return waiting("Waiting for the primary to serve on Firebird %s", rollout.Version)
	}
	status.Rollout = nil
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to record the end of the rollout: %w", err)
	}
	logf.FromContext(ctx).Info("Rolled the primary and the replicas onto a Firebird version", "version", rollout.Version)
	return nil
}

// restartReplicasForRollout restarts the replica pods not yet on the
// replicas' StatefulSet's update revision, one at a time, highest ordinal
// first, each once every streaming replica is ready again, returning what
// it waits for ("" once every pod runs the update revision and every
// streaming replica is ready). The StatefulSet controller's own rolling
// update would stall behind an updated pod that's never ready, e.g. a
// Failed replica, fenced out of "<name>-ro": only streaming replicas are
// waited for. A deleted pod comes back on the update revision (the
// partition is 0), even when the controller deletes it too.
func (r *InstanceReconciler) restartReplicasForRollout(ctx context.Context, instance *kubebirdv1.Instance,
	replica *appsv1.StatefulSet) (string, error) {
	version := instance.Status.Replication.Rollout.Version
	if replica == nil || statefulSetFirebirdVersion(replica) != version ||
		replica.Status.ObservedGeneration != replica.Generation || replica.Status.UpdateRevision == "" {
		return fmt.Sprintf("Waiting for the replica StatefulSet to take Firebird %s", version), nil
	}
	streaming := map[string]bool{}
	for _, status := range instance.Status.Replication.Replicas {
		streaming[status.Name] = status.State == kubebirdv1.ReplicaStateStreaming
	}
	var outdated *corev1.Pod
	for n := range instance.Spec.Replicas {
		name := replicaPodName(instance, n)
		pod, err := r.getPod(ctx, instance, name)
		if err != nil {
			return "", err
		}
		switch {
		case pod == nil || pod.DeletionTimestamp != nil:
			return fmt.Sprintf("Waiting for replica %s to restart on Firebird %s", name, version), nil
		case pod.Labels[appsv1.ControllerRevisionHashLabelKey] != replica.Status.UpdateRevision:
			outdated = pod // the highest ordinal wins
		case streaming[name] && !podReady(pod):
			return fmt.Sprintf("Waiting for replica %s to serve on Firebird %s", name, version), nil
		}
	}
	if outdated == nil {
		return "", nil
	}
	if err := r.Delete(ctx, outdated, client.Preconditions{UID: &outdated.UID}); client.IgnoreNotFound(err) != nil {
		return "", fmt.Errorf("failed to restart replica %s on Firebird %s: %w", outdated.Name, version, err)
	}
	logf.FromContext(ctx).Info("Restarted replica pod on a Firebird version", "pod", outdated.Name, "version", version)
	return fmt.Sprintf("Restarting replica %s on Firebird %s", outdated.Name, version), nil
}
