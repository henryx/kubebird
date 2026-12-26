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
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

const (
	rolloutOld = testFirebird4Version
	rolloutNew = "4.0.5"

	// The StatefulSet revisions of rolloutTestStatefulSet.
	rolloutCurrentRevision = "current"
	rolloutUpdateRevision  = "update"
)

func TestCompareFirebirdVersions(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want int
		ok   bool
	}{
		{rolloutOld, rolloutNew, -1, true},
		{"4.0.10", "4.0.9", 1, true},
		{testFirebird5Version, testFirebird5Version, 0, true},
		{"5.0", "5.0.0", 0, true},
		{"5.0.4-noble", "5.0.3", 1, true},
		{testLatestVersion, testFirebird5Version, 0, false},
		{testFirebird5Version, "5.x", 0, false},
	} {
		got, ok := compareFirebirdVersions(tc.a, tc.b)
		if got != tc.want || ok != tc.ok {
			t.Errorf("compareFirebirdVersions(%q, %q) = %d, %v, want %d, %v", tc.a, tc.b, got, ok, tc.want, tc.ok)
		}
	}
}

// rolloutTestStatefulSet returns a StatefulSet whose template runs version,
// with replicas pods, updated of them recreated on the template and, for
// the primary, rolledOut when its ready pod runs it.
func rolloutTestStatefulSet(instance *kubebirdv1.Instance, version string, replicas, updated int32, rolledOut bool) *appsv1.StatefulSet {
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Generation: 2},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(replicas),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: containerName, Image: firebirdImage(instance, version)}},
			}},
		},
		Status: appsv1.StatefulSetStatus{
			ObservedGeneration: 2, UpdatedReplicas: updated, ReadyReplicas: replicas,
			CurrentRevision: rolloutCurrentRevision, UpdateRevision: rolloutUpdateRevision,
		},
	}
	if rolledOut {
		sts.Status.CurrentRevision = rolloutUpdateRevision
	}
	return sts
}

func TestOrderedVersionChange(t *testing.T) {
	async := func(version string) *kubebirdv1.Instance {
		instance := asyncTestInstance(2)
		instance.Spec.Version = version
		return instance
	}
	seeding := async(rolloutNew)
	seeding.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{}
	sync := replicationTestInstance(2, streamingTestDatabaseA)
	sync.Spec.Version = rolloutNew

	for _, tc := range []struct {
		name               string
		instance           *kubebirdv1.Instance
		primary, replica   *appsv1.StatefulSet
		wantPrimary, wantR string
	}{{
		name:     "upgrade: replicas first",
		instance: async(rolloutNew),
		primary:  rolloutTestStatefulSet(async(rolloutNew), rolloutOld, 1, 1, true),
		replica:  rolloutTestStatefulSet(async(rolloutNew), rolloutOld, 2, 2, true),
		// The replicas' template moves now; the primary's waits.
		wantPrimary: rolloutOld, wantR: rolloutNew,
	}, {
		name:        "upgrade: replicas still being recreated",
		instance:    async(rolloutNew),
		primary:     rolloutTestStatefulSet(async(rolloutNew), rolloutOld, 1, 1, true),
		replica:     rolloutTestStatefulSet(async(rolloutNew), rolloutNew, 2, 1, false),
		wantPrimary: rolloutOld, wantR: rolloutNew,
	}, {
		name:        "upgrade: every replica recreated, the primary follows",
		instance:    async(rolloutNew),
		primary:     rolloutTestStatefulSet(async(rolloutNew), rolloutOld, 1, 1, true),
		replica:     rolloutTestStatefulSet(async(rolloutNew), rolloutNew, 2, 2, false),
		wantPrimary: rolloutNew, wantR: rolloutNew,
	}, {
		name:        "upgrade: no replica StatefulSet yet",
		instance:    async(rolloutNew),
		primary:     rolloutTestStatefulSet(async(rolloutNew), rolloutOld, 1, 1, true),
		wantPrimary: rolloutNew, wantR: rolloutNew,
	}, {
		name:        "downgrade: the primary first",
		instance:    async(rolloutOld),
		primary:     rolloutTestStatefulSet(async(rolloutOld), rolloutNew, 1, 1, true),
		replica:     rolloutTestStatefulSet(async(rolloutOld), rolloutNew, 2, 2, true),
		wantPrimary: rolloutOld, wantR: rolloutNew,
	}, {
		name:        "downgrade: the primary's template moved, its pod not yet",
		instance:    async(rolloutOld),
		primary:     rolloutTestStatefulSet(async(rolloutOld), rolloutOld, 1, 0, false),
		replica:     rolloutTestStatefulSet(async(rolloutOld), rolloutNew, 2, 2, true),
		wantPrimary: rolloutOld, wantR: rolloutNew,
	}, {
		name:        "downgrade: the primary runs it, the replicas follow",
		instance:    async(rolloutOld),
		primary:     rolloutTestStatefulSet(async(rolloutOld), rolloutOld, 1, 1, true),
		replica:     rolloutTestStatefulSet(async(rolloutOld), rolloutNew, 2, 2, true),
		wantPrimary: rolloutOld, wantR: rolloutOld,
	}, {
		name:        "a seed running: neither moves",
		instance:    seeding,
		primary:     rolloutTestStatefulSet(seeding, rolloutOld, 1, 1, true),
		replica:     rolloutTestStatefulSet(seeding, rolloutOld, 2, 2, true),
		wantPrimary: rolloutOld, wantR: rolloutOld,
	}, {
		name:        "sync: both move at once",
		instance:    sync,
		primary:     rolloutTestStatefulSet(sync, rolloutOld, 1, 1, true),
		replica:     rolloutTestStatefulSet(sync, rolloutOld, 2, 2, true),
		wantPrimary: rolloutNew, wantR: rolloutNew,
	}, {
		name:        "another major version: left to the major upgrade",
		instance:    async(testFirebird5Version),
		primary:     rolloutTestStatefulSet(async(testFirebird5Version), rolloutOld, 1, 1, true),
		replica:     rolloutTestStatefulSet(async(testFirebird5Version), rolloutOld, 2, 2, true),
		wantPrimary: testFirebird5Version, wantR: testFirebird5Version,
	}, {
		name:        "a tag without a version: both move at once",
		instance:    async(testLatestVersion),
		primary:     rolloutTestStatefulSet(async(testLatestVersion), rolloutOld, 1, 1, true),
		replica:     rolloutTestStatefulSet(async(testLatestVersion), rolloutOld, 2, 2, true),
		wantPrimary: testLatestVersion, wantR: testLatestVersion,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			var replicas []*appsv1.StatefulSet
			if tc.replica != nil {
				replicas = []*appsv1.StatefulSet{tc.replica}
			}
			if got := primaryFirebirdVersion(tc.instance, tc.primary, replicas); got != tc.wantPrimary {
				t.Errorf("primary version = %s, want %s", got, tc.wantPrimary)
			}
			if tc.replica == nil {
				return
			}
			if got := replicaFirebirdVersion(tc.instance, tc.primary, tc.replica); got != tc.wantR {
				t.Errorf("replica version = %s, want %s", got, tc.wantR)
			}
		})
	}
}

// templateImages returns the image of every container and init container
// of sts's pod template but the fencing sidecar's.
func templateImages(sts *appsv1.StatefulSet) map[string]string {
	images := map[string]string{}
	for _, c := range append(sts.Spec.Template.Spec.InitContainers, sts.Spec.Template.Spec.Containers...) {
		if c.Name != fenceContainerName {
			images[c.Name] = c.Image
		}
	}
	return images
}

func TestMutateStatefulSetsOrderVersionChange(t *testing.T) {
	ctx := context.Background()
	instance := asyncTestInstance(2)
	instance.Spec.Version = rolloutNew
	instance.Status.Replication.SeedID = "seed"
	replica := rolloutTestStatefulSet(instance, rolloutOld, 1, 1, true)
	replica.Name, replica.Namespace = testReplicaMember, instance.Namespace
	r := replicationTestReconciler(t, instance, replica)

	// The primary, every container (replica-seed's included) on the old
	// version, waits for the replicas.
	primary := rolloutTestStatefulSet(instance, rolloutOld, 1, 1, true)
	primary.Name, primary.Namespace = primaryMemberName(instance), instance.Namespace
	if err := r.mutateStatefulSet(ctx, primary, instance); err != nil {
		t.Fatal(err)
	}
	images := templateImages(primary)
	if _, ok := images[replicaSeedContainerName]; !ok {
		t.Fatalf("primary has no replica-seed container: %v", images)
	}
	for name, image := range images {
		if image != firebirdImage(instance, rolloutOld) {
			t.Errorf("primary %s = %s, want the old version until the replicas run the new one", name, image)
		}
	}
	// The replicas move first.
	if err := r.mutateReplicaStatefulSet(replica, instance, primary); err != nil {
		t.Fatal(err)
	}
	for name, image := range templateImages(replica) {
		if image != firebirdImage(instance, rolloutNew) {
			t.Errorf("replica %s = %s, want the new version", name, image)
		}
	}
	if err := r.Update(ctx, replica); err != nil {
		t.Fatal(err)
	}

	// Every replica recreated: the primary follows.
	stored := &appsv1.StatefulSet{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(replica), stored); err != nil {
		t.Fatal(err)
	}
	stored.Status.ObservedGeneration = stored.Generation
	stored.Status.UpdatedReplicas = 1
	if err := r.Status().Update(ctx, stored); err != nil {
		t.Fatal(err)
	}
	primary = rolloutTestStatefulSet(instance, rolloutOld, 1, 1, true)
	primary.Name, primary.Namespace = primaryMemberName(instance), instance.Namespace
	if err := r.mutateStatefulSet(ctx, primary, instance); err != nil {
		t.Fatal(err)
	}
	for name, image := range templateImages(primary) {
		if image != firebirdImage(instance, rolloutNew) {
			t.Errorf("primary %s = %s once the replicas run the new version, want it too", name, image)
		}
	}
}
