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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
const (
	// memberDataPVCSuffix and memberShadowPVCSuffix name a member's data
	// and shadow PVCs after the member.
	memberDataPVCSuffix   = "-data"
	memberShadowPVCSuffix = "-shadow"
)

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
