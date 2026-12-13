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
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Version changes within a major version with async replicas (TODO.md,
// section 5; user decision). A replica is never older than the primary
// while changes flow between them, so the side moving to the newer
// version goes first: on an upgrade (e.g. 4.0.3 to 4.0.5) the replicas
// roll onto it one at a time while the primary keeps taking writes, then
// the primary follows; on a downgrade the primary goes first. An async
// replica that was down catches up from its archive directory with no gap,
// and a replica on another patch release of the same major version applies
// the primary's segments (both confirmed against 4.0.3/4.0.5 and
// 5.0.3/5.0.4, both directions). Neither StatefulSet moves while a seed
// runs, so a seed's copy is never interrupted by a rollout.
//
// Sync replicas still move with the primary in the same reconcile: one
// restarted while the primary takes writes misses changes and is seeded
// again (a hold of the primary is planned for them). Major upgrades are
// left to reconcileMajorUpgrade.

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
	if _, ok := orderedVersionChange(instance, statefulSetFirebirdVersion(primary)); !ok {
		return instance.Spec.Version, nil
	}
	replica := &appsv1.StatefulSet{}
	err := r.Get(ctx, client.ObjectKey{Name: replicaServiceName(instance), Namespace: instance.Namespace}, replica)
	switch {
	case apierrors.IsNotFound(err):
		replica = nil
	case err != nil:
		return "", fmt.Errorf("failed to get replica StatefulSet: %w", err)
	}
	version := primaryFirebirdVersion(instance, primary, replica)
	if version != instance.Spec.Version {
		logf.FromContext(ctx).Info("Keeping the primary StatefulSet on its Firebird version until the replicas run the new one",
			"version", version, "replicasVersion", instance.Spec.Version)
	}
	return version, nil
}
