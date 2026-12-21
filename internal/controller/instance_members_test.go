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
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// legacyPrimaryPVC returns the "<name>-primary" PVC of an Instance created
// by Kubebird 0.5.0.
func legacyPrimaryPVC(instance *kubebirdv1.Instance) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: instance.Name + "-primary", Namespace: instance.Namespace}}
}

// TestMemberNames checks the names every caller gets, for a new Instance
// (member names) and one created by 0.5.0 (legacy names).
func TestMemberNames(t *testing.T) {
	members := versionTestInstance("")
	members.Status.Names = kubebirdv1.InstanceNamesMembers
	legacy := versionTestInstance("")
	legacy.Status.Names = kubebirdv1.InstanceNamesLegacy
	n := members.Name // "test"
	cases := []struct {
		name     string
		instance *kubebirdv1.Instance
		want     [5]string // member, pod, data PVC, shadow PVC, member 1
	}{
		{"members", members, [5]string{n + "-0", n + "-0-0", n + "-0-data", n + "-0-shadow", n + "-1"}},
		{"legacy", legacy, [5]string{n, n + "-0", n + "-primary", n + "-shadow", n + "-1"}},
	}
	for _, c := range cases {
		got := [5]string{primaryMemberName(c.instance), firebirdPodName(c.instance), primaryPVCName(c.instance),
			shadowPVCName(c.instance), memberName(c.instance, 1)}
		if got != c.want {
			t.Errorf("%s: names = %v, want %v", c.name, got, c.want)
		}
	}

	// status.primaryMember, once recorded, wins: a promotion moves it.
	members.Status.PrimaryMember = memberName(members, 1)
	if got := firebirdPodName(members); got != n+"-1-0" {
		t.Errorf("primary pod with primaryMember test-1 = %s, want test-1-0", got)
	}
	if got := primaryPVCName(members); got != n+"-1-data" {
		t.Errorf("primary PVC with primaryMember test-1 = %s, want test-1-data", got)
	}
}

// TestReconcileNames checks the names are decided from the legacy
// "<name>-primary" PVC, recorded in status, and never decided again.
func TestReconcileNames(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name        string
		legacy      bool
		wantNames   kubebirdv1.InstanceNames
		wantPrimary string
	}{
		{"new", false, kubebirdv1.InstanceNamesMembers, testScheduleInstanceName + "-0"},
		{"created by 0.5.0", true, kubebirdv1.InstanceNamesLegacy, testScheduleInstanceName},
	} {
		t.Run(c.name, func(t *testing.T) {
			instance := versionTestInstance("")
			objs := []client.Object{instance}
			if c.legacy {
				objs = append(objs, legacyPrimaryPVC(instance))
			}
			r := replicationTestReconciler(t, instance, objs...)
			if err := r.reconcileNames(ctx, instance); err != nil {
				t.Fatal(err)
			}
			stored := &kubebirdv1.Instance{}
			if err := r.Get(ctx, client.ObjectKeyFromObject(instance), stored); err != nil {
				t.Fatal(err)
			}
			if stored.Status.Names != c.wantNames || stored.Status.PrimaryMember != c.wantPrimary {
				t.Errorf("status names = %q, primaryMember = %q; want %q, %q",
					stored.Status.Names, stored.Status.PrimaryMember, c.wantNames, c.wantPrimary)
			}

			// The legacy PVC coming or going later (a major upgrade
			// recreates it) changes nothing.
			if c.legacy {
				if err := r.Delete(ctx, legacyPrimaryPVC(instance)); err != nil {
					t.Fatal(err)
				}
			} else if err := r.Create(ctx, legacyPrimaryPVC(instance)); err != nil {
				t.Fatal(err)
			}
			if err := r.reconcileNames(ctx, stored); err != nil {
				t.Fatal(err)
			}
			if stored.Status.Names != c.wantNames || stored.Status.PrimaryMember != c.wantPrimary {
				t.Errorf("after the legacy PVC changed: names = %q, primaryMember = %q; want %q, %q",
					stored.Status.Names, stored.Status.PrimaryMember, c.wantNames, c.wantPrimary)
			}
		})
	}
}

// TestMutateStatefulSetMemberSelector checks a member's StatefulSet selects
// its own pod alone, through the member label, so members' StatefulSets
// never select each other's pods, while a legacy StatefulSet keeps the
// selector it was created with (selectors are immutable).
func TestMutateStatefulSetMemberSelector(t *testing.T) {
	for _, c := range []struct {
		names kubebirdv1.InstanceNames
		want  string
	}{
		{kubebirdv1.InstanceNamesMembers, testScheduleInstanceName + "-0"},
		{kubebirdv1.InstanceNamesLegacy, ""},
	} {
		instance := versionTestInstance(testVersion)
		instance.Status.Names = c.names
		r := replicationTestReconciler(t, instance)
		sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: primaryMemberName(instance), Namespace: instance.Namespace}}
		if err := r.mutateStatefulSet(context.Background(), sts, instance); err != nil {
			t.Fatal(err)
		}
		if got := sts.Spec.Selector.MatchLabels[memberLabelKey]; got != c.want {
			t.Errorf("%s: selector's member label = %q, want %q", c.names, got, c.want)
		}
		for k, v := range sts.Spec.Selector.MatchLabels {
			if sts.Spec.Template.Labels[k] != v {
				t.Errorf("%s: pod template labels %v don't match the selector %v",
					c.names, sts.Spec.Template.Labels, sts.Spec.Selector.MatchLabels)
			}
		}
		if got := sts.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim; got == nil || got.ClaimName != primaryPVCName(instance) {
			t.Errorf("%s: data volume = %+v, want claim %s", c.names, got, primaryPVCName(instance))
		}
	}
}

// TestReconcileLegacyFirstSeenDeleting checks an Instance created by 0.5.0
// whose first reconcile under this operator is its deletion still releases
// its own "<name>-primary" PVC: the names are decided before the deletion
// is handled.
func TestReconcileLegacyFirstSeenDeleting(t *testing.T) {
	instance := versionTestInstance("")
	instance.Finalizers = []string{finalizerName}
	instance.DeletionTimestamp = &metav1.Time{Time: metav1.Now().Time}
	r := replicationTestReconciler(t, instance, instance, legacyPrimaryPVC(instance))
	ctx := context.Background()
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(instance)}); err != nil {
		t.Fatal(err)
	}
	err := r.Get(ctx, client.ObjectKeyFromObject(legacyPrimaryPVC(instance)), &corev1.PersistentVolumeClaim{})
	if err == nil {
		t.Error("the legacy primary PVC was kept on deletion")
	}
}
