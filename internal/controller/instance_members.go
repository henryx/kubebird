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
	"maps"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Members (docs/design/replication-research.md, section 6, "Promotion:
// design"). Each member of an Instance, primary or replica, is a
// single-pod StatefulSet named by position, "<name>-<n>", with its own
// "<name>-<n>-data" (and "<name>-<n>-shadow") PVC, never owner-referenced;
// which member is the primary is status.primaryMember, so a promotion
// moves the role rather than data. An Instance created by Kubebird 0.5.0
// keeps its names, the "<name>" StatefulSet on "<name>-primary" (and
// "<name>-shadow"), while it stays standalone: StatefulSet names are
// immutable, and renaming a PVC means copying its data. status.names
// records which, once (reconcileNames), so the choice never flips: a
// legacy instance's "<name>-primary" is deleted and recreated by a major
// upgrade, for instance. Every name comes from the helpers below, so no
// caller hardcodes either form.
//
// A member's StatefulSet selects its pod by the instance and member labels
// alone (memberSelector), and its serviceName is the headless
// "<name>-members" Service: both are immutable, and a promotion turns a
// replica member into the primary, so neither may depend on the role. The
// role's labels (app.kubernetes.io/component, kubebird.github.io/role) are
// in the pod template only.
const (
	// memberDataPVCSuffix and memberShadowPVCSuffix name a member's data
	// and shadow PVCs after the member.
	memberDataPVCSuffix   = "-data"
	memberShadowPVCSuffix = "-shadow"

	// membersServiceSuffix names the headless Service governing every
	// member's StatefulSet, "<name>-members", which gives each member's
	// pod the DNS name "<name>-<n>-0.<name>-members.<namespace>.svc"
	// whatever its role (see replicaHost).
	membersServiceSuffix = "-members"

	// serverLabelKey marks the pods of every member but a legacy
	// instance's "<name>" StatefulSet, for the "<name>-members" Service
	// to select: unlike the component and role labels, it doesn't change
	// with the role. The backup Jobs' pods don't carry it.
	serverLabelKey   = "kubebird.github.io/server"
	serverLabelValue = "firebird"
)

// membersServiceName returns the name of the members' headless Service.
func membersServiceName(instance *kubebirdv1.Instance) string {
	return instance.Name + membersServiceSuffix
}

// memberSelector returns the labels a member's StatefulSet selects its pod
// on: the instance's, plus the member's name, except for a legacy
// instance's "<name>" StatefulSet, created before members, whose selector
// (immutable) is firebirdPodSelector's.
func memberSelector(instance *kubebirdv1.Instance, member string) map[string]string {
	if legacyMember(instance, member) {
		return firebirdPodSelector(instance.Name)
	}
	labels := labelsForInstance(instance.Name)
	labels[memberLabelKey] = member
	return labels
}

// memberPodLabels returns the labels of a member's pod template holding
// role (rolePrimary or roleReplica): memberSelector's, the component
// label (firebirdComponentValue for the primary, replicaComponentValue for
// a replica), the role, and serverLabelKey except on a legacy member.
func memberPodLabels(instance *kubebirdv1.Instance, member, role string) map[string]string {
	labels := maps.Clone(memberSelector(instance, member))
	labels[firebirdComponentLabelKey] = firebirdComponentValue
	if role == roleReplica {
		labels[firebirdComponentLabelKey] = replicaComponentValue
	}
	if !legacyMember(instance, member) {
		labels[serverLabelKey] = serverLabelValue
	}
	return withRole(labels, role)
}

// memberOrdinal returns n for the member "<name>-<n>", false for any other
// name (a legacy "<name>" member included).
func memberOrdinal(instance *kubebirdv1.Instance, member string) (int, bool) {
	suffix, ok := strings.CutPrefix(member, instance.Name+"-")
	if !ok || suffix == "" || (len(suffix) > 1 && suffix[0] == '0') {
		return 0, false
	}
	n, err := strconv.Atoi(suffix)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// podMember returns the member whose single pod is podName, "" when
// podName isn't a member's pod ("<member>-0").
func podMember(instance *kubebirdv1.Instance, podName string) string {
	member, ok := strings.CutSuffix(podName, "-0")
	if !ok {
		return ""
	}
	if _, ok := memberOrdinal(instance, member); !ok {
		return ""
	}
	return member
}

// replicaMembers returns the members holding the replica role, in
// status.replication.replicas' order: the ones recorded there (by pod
// name), the first spec.replicas of them, then new members for the rest,
// each the lowest ordinal neither the primary nor another replica member
// uses. So scaling down removes the replicas added last, and a member's
// name never changes while it's a replica. Recorded by syncReplicaStatuses;
// the same answer before that, from the same status, for the replication
// Secret written earlier in the reconcile. Empty without replicas.
func replicaMembers(instance *kubebirdv1.Instance) []string {
	if !replicationEnabled(instance) {
		return nil
	}
	want := int(instance.Spec.Replicas)
	if legacyMigration(instance) {
		// The first replica member becomes the primary (see
		// startLegacyPromotion); the others are seeded from it.
		want = 1
	}
	used := map[int]bool{}
	if n, ok := memberOrdinal(instance, primaryMemberName(instance)); ok {
		used[n] = true
	}
	members := make([]string, 0, want)
	if instance.Status.Replication != nil {
		for _, replica := range instance.Status.Replication.Replicas {
			member := podMember(instance, replica.Name)
			if member == "" || len(members) == want {
				continue
			}
			n, _ := memberOrdinal(instance, member)
			if used[n] {
				continue
			}
			used[n] = true
			members = append(members, member)
		}
	}
	for n := 0; len(members) < want; n++ {
		if !used[n] {
			used[n] = true
			members = append(members, memberName(instance, n))
		}
	}
	return members
}

// replicaPodNames returns the pods of replicaMembers, in the same order.
func replicaMemberPods(instance *kubebirdv1.Instance) []string {
	members := replicaMembers(instance)
	pods := make([]string, len(members))
	for i, member := range members {
		pods[i] = memberPodName(member)
	}
	return pods
}

// replicaMemberStatefulSets returns the StatefulSets of the replica
// members (replicaMembers), from the cache, skipping any not created yet.
func (r *InstanceReconciler) replicaMemberStatefulSets(ctx context.Context, instance *kubebirdv1.Instance) ([]*appsv1.StatefulSet, error) {
	var sets []*appsv1.StatefulSet
	for _, member := range replicaMembers(instance) {
		sts := &appsv1.StatefulSet{}
		err := r.Get(ctx, client.ObjectKey{Name: member, Namespace: instance.Namespace}, sts)
		switch {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			return nil, fmt.Errorf("failed to get the StatefulSet of replica member %s: %w", member, err)
		}
		sets = append(sets, sts)
	}
	return sets, nil
}

// removeStaleMembers deletes the StatefulSet and PVCs of every member that
// is neither the primary nor one of keep (replica members), found by the
// member label: replicas scaled away, or every replica at spec.replicas 0.
// A member's PVCs hold only a copy of the primary's databases, and are
// never owner-referenced, so they're deleted here. Each StatefulSet and
// PVC is listed from the cache, so an Instance with nothing to remove
// costs no API call.
func (r *InstanceReconciler) removeStaleMembers(ctx context.Context, instance *kubebirdv1.Instance, keep []string) error {
	stale := func(obj client.Object) bool {
		member := obj.GetLabels()[memberLabelKey]
		return member != "" && member != primaryMemberName(instance) && !slices.Contains(keep, member)
	}
	selector := client.MatchingLabels{instanceLabelKey: instance.Name}
	var sets appsv1.StatefulSetList
	if err := r.List(ctx, &sets, client.InNamespace(instance.Namespace), selector, client.HasLabels{memberLabelKey}); err != nil {
		return fmt.Errorf("failed to list member StatefulSets: %w", err)
	}
	for i := range sets.Items {
		sts := &sets.Items[i]
		if !stale(sts) || !metav1.IsControlledBy(sts, instance) {
			continue
		}
		if err := r.Delete(ctx, sts); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("failed to delete the StatefulSet of member %s: %w", sts.Name, err)
		}
		logf.FromContext(ctx).Info("Deleted StatefulSet of a removed replica member", "name", sts.Name)
	}
	var pvcs corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &pvcs, client.InNamespace(instance.Namespace), selector, client.HasLabels{memberLabelKey}); err != nil {
		return fmt.Errorf("failed to list member PVCs: %w", err)
	}
	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		if !stale(pvc) || pvc.DeletionTimestamp != nil {
			continue
		}
		if err := r.deletePVC(ctx, instance, pvc.Name); err != nil {
			return err
		}
	}
	return nil
}

// memberName returns the name of the Instance's n-th member.
func memberName(instance *kubebirdv1.Instance, n int) string {
	return fmt.Sprintf("%s-%d", instance.Name, n)
}

// legacyMember reports whether member is a legacy instance's "<name>"
// StatefulSet: a member's name is "<name>-<n>" otherwise.
func legacyMember(instance *kubebirdv1.Instance, member string) bool {
	return member == instance.Name
}

// primaryMemberName returns the name of the StatefulSet holding the primary
// role: status.primaryMember once recorded, else the one reconcileNames
// will record.
func primaryMemberName(instance *kubebirdv1.Instance) string {
	if instance.Status.PrimaryMember != "" {
		return instance.Status.PrimaryMember
	}
	if instance.Status.Names == kubebirdv1.InstanceNamesLegacy {
		return instance.Name
	}
	return memberName(instance, 0)
}

// memberPodName returns the name of member's single pod.
func memberPodName(member string) string {
	return member + "-0"
}

// memberDataPVCName returns the name of member's data PVC.
func memberDataPVCName(instance *kubebirdv1.Instance, member string) string {
	if legacyMember(instance, member) {
		return instance.Name + "-" + primaryVolumeName
	}
	return member + memberDataPVCSuffix
}

// memberShadowPVCName returns the name of member's shadow PVC.
func memberShadowPVCName(instance *kubebirdv1.Instance, member string) string {
	if legacyMember(instance, member) {
		return instance.Name + "-" + shadowVolumeName
	}
	return member + memberShadowPVCSuffix
}

// firebirdPodName returns the name of the primary's pod, the target of
// every primary-side step.
func firebirdPodName(instance *kubebirdv1.Instance) string {
	return memberPodName(primaryMemberName(instance))
}

// primaryPVCName returns the name of the primary's data PVC.
func primaryPVCName(instance *kubebirdv1.Instance) string {
	return memberDataPVCName(instance, primaryMemberName(instance))
}

// shadowPVCName returns the name of the primary's shadow PVC.
func shadowPVCName(instance *kubebirdv1.Instance) string {
	return memberShadowPVCName(instance, primaryMemberName(instance))
}

// reconcileNames records, once, how the Instance's StatefulSets and PVCs
// are named (status.names) and which member is the primary
// (status.primaryMember): legacy names when the "<name>-primary" PVC of
// an Instance created by Kubebird 0.5.0 exists, else member names. It runs
// before anything else, deletion included, so a legacy Instance first seen
// while being deleted still backs up and releases its own PVCs.
func (r *InstanceReconciler) reconcileNames(ctx context.Context, instance *kubebirdv1.Instance) error {
	if instance.Status.Names != "" && instance.Status.PrimaryMember != "" {
		return nil
	}
	if instance.Status.Names == "" {
		legacy := &corev1.PersistentVolumeClaim{}
		err := r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: instance.Name + "-" + primaryVolumeName}, legacy)
		switch {
		case err == nil:
			instance.Status.Names = kubebirdv1.InstanceNamesLegacy
		case apierrors.IsNotFound(err):
			instance.Status.Names = kubebirdv1.InstanceNamesMembers
		default:
			return fmt.Errorf("failed to get the legacy primary PVC: %w", err)
		}
	}
	instance.Status.PrimaryMember = primaryMemberName(instance)
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to record the Instance's names: %w", err)
	}
	logf.FromContext(ctx).Info("Recorded Instance names", "names", instance.Status.Names,
		"primaryMember", instance.Status.PrimaryMember)
	return nil
}
