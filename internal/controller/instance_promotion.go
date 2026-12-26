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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Promotion (docs/design/replication-research.md, section 6, "Promotion:
// design"; docs/design/replication.md, "Moving a legacy Instance onto
// member names"). Enabling replicas on an Instance with Kubebird 0.5.0's
// names (status.names Legacy) moves it onto member names: replicaMembers
// asks for a single replica member, "<name>-0", seeded from the legacy
// primary like any replica; once it holds its copy and is ready, the seed
// doesn't release the primary, held since the copy started and so holding
// nothing the copy lacks, but records status.replication.promotion
// (startLegacyPromotion). reconcilePromotion then takes over the
// reconcile:
//
//  1. Fencing: the legacy "<name>" StatefulSet is deleted, and the stage
//     waits for its pod to be gone, so the old primary never serves again.
//  2. Promoting: the databases the member holds are written to
//     promoteListName on its data volume, through its running replica
//     server's pod; then, in one status update, the member becomes
//     status.primaryMember, status.names becomes Members, its replica
//     entry and the seed ID are dropped, and the promotion is cleared.
//
// The next reconcile renders the member's StatefulSet as the primary's
// (mutateStatefulSet), which restarts its pod; promoteDatabasesScript, at
// the start of its security-database-init init container, takes every
// listed database out of replica mode with an embedded gfix -replica none
// before the server starts. Offline, rather than online through the
// replica's server as first planned, since an online gfix -replica none
// fails while any other attachment is open, and always for the security
// database, which the server keeps attached (confirmed against 4.0.3 and
// 5.0.4, 2026-12-22); the role's labels being in the pod template, the
// member restarts to take the role anyway. Once the new primary is ready,
// releaseLegacyStorage deletes "<name>-primary" and "<name>-shadow", and
// the remaining replicas are seeded from it as new members, "<name>-1" on.
const (
	// promoteListName, on a member's data volume, lists the database
	// files promoteDatabasesScript takes out of replica mode, one per
	// line. Hidden, like the seed's files, so no database can be named
	// after it.
	promoteListName = ".kubebird-promote"
)

// promoteList is promoteListName's path, on the data volume.
var promoteList = path.Join(primaryDataMountPath, promoteListName)

// promoteListScript writes its arguments to promoteList ($1), one per
// line, through a temporary file.
const promoteListScript = `set -e
LIST=$1
shift
printf '%s\n' "$@" > "$LIST.tmp"
mv -f "$LIST.tmp" "$LIST"
`

// promoteDatabasesScript, run by a member's security-database-init init
// container before anything else, takes every database promoteList names
// out of replica mode with an embedded gfix -replica none (the server
// isn't running yet), then removes the replica's seeded marker and the
// list. Every step can run again: gfix -replica none on a database out of
// replica mode already succeeds (confirmed against 4.0.3 and 5.0.4). A
// listed file that's missing is skipped: there's nothing to promote.
func promoteDatabasesScript() string {
	return fmt.Sprintf(`set -e
LIST=%[1]s
if [ -f "$LIST" ]; then
	while IFS= read -r name; do
		case "$name" in
		'') continue ;;
		*/*|.*) echo "Refusing to promote $name: not a database file name" >&2; exit 1 ;;
		esac
		if [ ! -f %[2]s/"$name" ]; then
			echo "Skipping $name: not on the volume"
			continue
		fi
		%[3]s %[4]s %[5]s -replica none %[2]s/"$name"
		echo "Promoted $name"
	done < "$LIST"
	rm -f %[6]s
	rm -f "$LIST"
fi
`, shellQuote(promoteList), shellQuote(primaryDataMountPath), binGfix, flagUser, sysdbaUsername,
		shellQuote(replicaSeededMarker))
}

// legacyMigration reports whether the Instance is moving onto member
// names: replicas enabled while it still has Kubebird 0.5.0's names.
func legacyMigration(instance *kubebirdv1.Instance) bool {
	return replicationEnabled(instance) && instance.Status.Names == kubebirdv1.InstanceNamesLegacy
}

// startLegacyPromotion ends a seed of a legacy Instance's first replica
// member, its copy installed and the member ready, by recording the
// member's promotion instead of releasing the held primary.
func (r *InstanceReconciler) startLegacyPromotion(ctx context.Context, instance *kubebirdv1.Instance) error {
	status := instance.Status.Replication
	if len(status.Seed.Replicas) != 1 {
		return fmt.Errorf("moving onto member names needs one replica member seeded, not %d", len(status.Seed.Replicas))
	}
	target := status.Seed.Replicas[0]
	member := podMember(instance, target.Name)
	if member == "" {
		return fmt.Errorf("replica pod %s belongs to no member", target.Name)
	}
	status.Promotion = &kubebirdv1.Promotion{
		Member:    member,
		From:      primaryMemberName(instance),
		Stage:     kubebirdv1.PromotionStageFencing,
		Databases: slices.Clone(target.Databases),
	}
	status.Seed = nil
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to record the promotion of %s: %w", member, err)
	}
	r.stopSeedRun(client.ObjectKeyFromObject(instance), "")
	logf.FromContext(ctx).Info("Started promoting replica member to primary", "member", member,
		"from", status.Promotion.From)
	return waiting("Stopping the old primary %s to promote %s", status.Promotion.From, member)
}

// reconcilePromotion drives the promotion in progress, if any (see the
// steps above), reporting whether it took over the reconcile.
func (r *InstanceReconciler) reconcilePromotion(ctx context.Context, instance *kubebirdv1.Instance) (bool, error) {
	if instance.Status.Replication == nil || instance.Status.Replication.Promotion == nil {
		return false, nil
	}
	promotion := instance.Status.Replication.Promotion
	switch promotion.Stage {
	case kubebirdv1.PromotionStageFencing:
		gone, err := r.stopOldPrimary(ctx, instance, promotion.From)
		if err != nil || !gone {
			return true, err
		}
		promotion.Stage = kubebirdv1.PromotionStagePromoting
		if err := r.Status().Update(ctx, instance); err != nil {
			return true, fmt.Errorf("failed to record the promotion's stage: %w", err)
		}
		return true, waiting("Promoting %s to primary", promotion.Member)
	case kubebirdv1.PromotionStagePromoting:
		return true, r.moveRoleToPromoted(ctx, instance)
	default:
		return true, fmt.Errorf("unknown promotion stage %q", promotion.Stage)
	}
}

// stopOldPrimary deletes the old primary's StatefulSet (only one the
// Instance controls) and reports whether its pod is gone.
func (r *InstanceReconciler) stopOldPrimary(ctx context.Context, instance *kubebirdv1.Instance, from string) (bool, error) {
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: from}, sts)
	switch {
	case err == nil:
		if !metav1.IsControlledBy(sts, instance) {
			return false, fmt.Errorf("the old primary's StatefulSet %s isn't controlled by this Instance", from)
		}
		if sts.DeletionTimestamp == nil {
			if err := r.Delete(ctx, sts, client.Preconditions{UID: &sts.UID}); client.IgnoreNotFound(err) != nil {
				return false, fmt.Errorf("failed to delete the old primary's StatefulSet %s: %w", from, err)
			}
			logf.FromContext(ctx).Info("Deleted the old primary's StatefulSet", "statefulSet", from)
		}
	case !apierrors.IsNotFound(err):
		return false, fmt.Errorf("failed to get the old primary's StatefulSet %s: %w", from, err)
	}
	pod, err := r.getPod(ctx, instance, memberPodName(from))
	if err != nil {
		return false, err
	}
	if pod != nil {
		return false, waiting("Waiting for the old primary's pod %s to stop", pod.Name)
	}
	return true, nil
}

// moveRoleToPromoted writes the promoted member's promoteList, through its
// running server's pod, then moves the primary role to it.
func (r *InstanceReconciler) moveRoleToPromoted(ctx context.Context, instance *kubebirdv1.Instance) error {
	status := instance.Status.Replication
	promotion := status.Promotion
	pod, err := r.getPod(ctx, instance, memberPodName(promotion.Member))
	if err != nil {
		return err
	}
	if seedPodStateOf(pod) != seedPodServing || pod.Status.Phase != corev1.PodRunning {
		return waiting("Waiting for %s to run before promoting it", memberPodName(promotion.Member))
	}
	if _, err := r.execScript(ctx, instance.Namespace, pod.Name, containerName, promoteListScript,
		append([]string{promoteList}, promotion.Databases...)...); err != nil {
		return fmt.Errorf("failed to list the databases to promote on %s: %w", pod.Name, err)
	}

	from := promotion.From
	instance.Status.Names = kubebirdv1.InstanceNamesMembers
	instance.Status.PrimaryMember = promotion.Member
	status.Replicas = slices.DeleteFunc(status.Replicas, func(replica kubebirdv1.ReplicaStatus) bool {
		return replica.Name == pod.Name
	})
	status.SeedID = ""
	status.Epoch++
	status.Promotion = nil
	instance.Status.Replicas = streamingReplicas(status.Replicas)
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to move the primary role to %s: %w", promotion.Member, err)
	}
	logf.FromContext(ctx).Info("Moved the primary role to the promoted member", "member", instance.Status.PrimaryMember,
		"from", from)
	return waiting("Restarting %s as the primary", instance.Status.PrimaryMember)
}

// releaseLegacyStorage deletes the "<name>-primary" and "<name>-shadow"
// PVCs a move onto member names left behind, once status.names is Members:
// a promotion recorded the move, and the new primary is ready (force, on
// deletion, skips that check). They're never deleted while the names are
// Legacy, and an Instance created with member names never has them.
func (r *InstanceReconciler) releaseLegacyStorage(ctx context.Context, instance *kubebirdv1.Instance, primaryReady bool) error {
	if instance.Status.Names != kubebirdv1.InstanceNamesMembers || !primaryReady {
		return nil
	}
	for _, name := range []string{memberDataPVCName(instance, instance.Name), memberShadowPVCName(instance, instance.Name)} {
		pvc := &corev1.PersistentVolumeClaim{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: name}, pvc); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("failed to get the legacy PVC %s: %w", name, err)
		}
		if pvc.DeletionTimestamp != nil || pvc.Labels[instanceLabelKey] != instance.Name {
			continue
		}
		if err := r.deletePVC(ctx, instance, name); err != nil {
			return err
		}
		logf.FromContext(ctx).Info("Released the legacy PVC after moving onto member names", "pvc", name)
	}
	return nil
}
