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
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/remotecommand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// rolloutOther is a third release of rolloutOld's major version.
const rolloutOther = "4.0.4"

// syncRolloutTestInstance returns a sync Instance moving to version, with
// two replicas in the given states.
func syncRolloutTestInstance(version string, state0, state1 kubebirdv1.ReplicaState) *kubebirdv1.Instance {
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: state0},
		kubebirdv1.ReplicaStatus{Name: testReplica1, State: state1})
	instance.Spec.Version = version
	return instance
}

func TestSyncVersionChange(t *testing.T) {
	streaming := kubebirdv1.ReplicaStateStreaming
	pending := kubebirdv1.ReplicaStatePending
	withRollout := func(stage kubebirdv1.ReplicaRolloutStage, version string) *kubebirdv1.Instance {
		instance := syncRolloutTestInstance(rolloutNew, streaming, streaming)
		instance.Status.Replication.Rollout = &kubebirdv1.ReplicaRollout{Version: version, Stage: stage}
		return instance
	}
	seeding := syncRolloutTestInstance(rolloutNew, streaming, kubebirdv1.ReplicaStateSeeding)
	seeding.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{}
	major := syncRolloutTestInstance(testFirebird5Version, streaming, streaming)

	for _, tc := range []struct {
		name               string
		instance           *kubebirdv1.Instance
		wantPrimary, wantR string
	}{
		{"a streaming replica: both wait for the rollout",
			syncRolloutTestInstance(rolloutNew, streaming, pending), rolloutOld, rolloutOld},
		{"no streaming replica: both move at once",
			syncRolloutTestInstance(rolloutNew, pending, kubebirdv1.ReplicaStateFailed), rolloutNew, rolloutNew},
		{"a seed running: neither moves", seeding, rolloutOld, rolloutOld},
		{"holding: the primary first", withRollout(kubebirdv1.ReplicaRolloutStageHolding, rolloutNew), rolloutNew, rolloutOld},
		{"restarting: the replicas follow", withRollout(kubebirdv1.ReplicaRolloutStageRestarting, rolloutNew), rolloutNew, rolloutNew},
		{"releasing", withRollout(kubebirdv1.ReplicaRolloutStageReleasing, rolloutNew), rolloutNew, rolloutNew},
		// spec.version changed again: the rollout's version holds until
		// reconcileVersionRollout starts over.
		{"spec.version changed during a rollout", withRollout(kubebirdv1.ReplicaRolloutStageRestarting, rolloutOther), rolloutOther, rolloutOther},
		{"another major version: left to the major upgrade", major, testFirebird5Version, testFirebird5Version},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := rolloutTestStatefulSet(tc.instance, rolloutOld, 1, 1, true)
			replica := rolloutTestStatefulSet(tc.instance, rolloutOld, 1, 1, true)
			if got := primaryFirebirdVersion(tc.instance, primary, nil); got != tc.wantPrimary {
				t.Errorf("primary version = %s, want %s", got, tc.wantPrimary)
			}
			if got := replicaFirebirdVersion(tc.instance, primary, replica); got != tc.wantR {
				t.Errorf("replica version = %s, want %s", got, tc.wantR)
			}
		})
	}
}

// rolloutTestReplicaSets returns one rolloutTestStatefulSet per replica
// member of instance, on version, the first updated of them with their pod
// updated.
func rolloutTestReplicaSets(instance *kubebirdv1.Instance, version string, updated int, rolledOut bool) []*appsv1.StatefulSet {
	members := replicaMembers(instance)
	sets := make([]*appsv1.StatefulSet, 0, len(members))
	for i, member := range members {
		n := int32(0)
		if i < updated {
			n = 1
		}
		sts := rolloutTestStatefulSet(instance, version, 1, n, rolledOut)
		sts.Name, sts.Namespace = member, instance.Namespace
		sets = append(sets, sts)
	}
	return sets
}

// rolloutTestReplicaPod returns a serving replica pod on the given
// StatefulSet revision.
func rolloutTestReplicaPod(name, revision string, ready bool) *corev1.Pod {
	pod := seedTestPod(name, seedPodServing, ready, "")
	pod.Labels = map[string]string{appsv1.ControllerRevisionHashLabelKey: revision}
	return pod
}

// TestSyncVersionRolloutFlow drives a rollout from start to finish: the
// primary held on the new release, the replicas restarted one at a time
// (a Failed one's pod, never ready, not waited for), then the primary
// released.
func TestSyncVersionRolloutFlow(t *testing.T) {
	ctx := context.Background()
	instance := syncRolloutTestInstance(rolloutNew, kubebirdv1.ReplicaStateStreaming, kubebirdv1.ReplicaStateFailed)
	instance.Status.Replication.SeedID = "earlier"
	env := newSeedTestEnv(t, instance, []string{testReplica0, testReplica1},
		seedTestPod(seedTestPrimaryPod, seedPodServing, true, "earlier"),
		rolloutTestReplicaPod(testReplica0, rolloutCurrentRevision, true),
		rolloutTestReplicaPod(testReplica1, rolloutCurrentRevision, false))
	r := env.r
	primary := rolloutTestStatefulSet(instance, rolloutOld, 1, 1, true)
	oldReplicas := rolloutTestReplicaSets(instance, rolloutOld, 2, true)

	// Start: a new hold, and the phase.
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, oldReplicas), "starting the rollout")
	holdID := instance.Status.Replication.SeedID
	if instance.Status.Replication.Rollout == nil || instance.Status.Replication.Rollout.Version != rolloutNew || instance.Status.Replication.Rollout.Stage != kubebirdv1.ReplicaRolloutStageHolding ||
		holdID == "earlier" || holdID == "" {
		t.Fatalf("rollout = %+v, seedID %q; want Holding on %s under a new hold", instance.Status.Replication.Rollout, holdID, rolloutNew)
	}
	if got := readyPhase(instance); got != phaseUpgrading {
		t.Errorf("phase = %s, want %s", got, phaseUpgrading)
	}
	// No seed starts meanwhile, although a replica is Failed.
	if err := r.startReplicaSeed(ctx, instance, primary); err != nil || instance.Status.Replication.Seed != nil {
		t.Fatalf("startReplicaSeed during a rollout = %v, seed %+v; want none", err, instance.Status.Replication.Seed)
	}

	// The primary's template takes the new release and the hold.
	sts := replicationTestStatefulSet(t, r, instance)
	for name, image := range templateImages(sts) {
		if image != firebirdImage(instance, rolloutNew) {
			t.Errorf("primary %s = %s, want %s", name, image, rolloutNew)
		}
	}
	if got := sts.Spec.Template.Annotations[replicaSeedIDAnnotationKey]; got != holdID {
		t.Errorf("hold annotation = %q, want %q", got, holdID)
	}

	// Until the primary is held, nothing else moves.
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, oldReplicas), "waiting for the hold")
	if instance.Status.Replication.Rollout.Stage != kubebirdv1.ReplicaRolloutStageHolding {
		t.Fatalf("stage = %s before the primary is held", instance.Status.Replication.Rollout.Stage)
	}
	env.setPod(t, seedTestPod(seedTestPrimaryPod, seedPodHeld, false, holdID))
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, oldReplicas), "primary held")
	if instance.Status.Replication.Rollout.Stage != kubebirdv1.ReplicaRolloutStageRestarting {
		t.Fatalf("stage = %s once the primary is held, want Restarting", instance.Status.Replication.Rollout.Stage)
	}

	// Restarting: nothing deleted until the replicas' template moved.
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, oldReplicas), "replica template")
	if !env.podExists(t, testReplica0) || !env.podExists(t, testReplica1) {
		t.Fatal("a replica restarted before its StatefulSet took the new release")
	}
	replicas := rolloutTestReplicaSets(instance, rolloutNew, 0, false)

	// The highest ordinal first.
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, replicas), "restarting replica 1")
	if env.podExists(t, testReplica1) || !env.podExists(t, testReplica0) {
		t.Fatal("want test-2-0 restarted first, alone")
	}
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, replicas), "replica 1 missing")
	if !env.podExists(t, testReplica0) {
		t.Fatal("test-1-0 restarted while test-2-0 was missing")
	}
	// Back on the update revision but never ready (Failed, fenced): not
	// waited for.
	env.setPod(t, rolloutTestReplicaPod(testReplica1, rolloutUpdateRevision, false))
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, replicas), "restarting replica 0")
	if env.podExists(t, testReplica0) {
		t.Fatal("test-1-0 not restarted once test-2-0 ran the update revision")
	}
	// A streaming replica is waited for until it's ready.
	env.setPod(t, rolloutTestReplicaPod(testReplica0, rolloutUpdateRevision, false))
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, replicas), "replica 0 not ready")
	doneMarker := filepath.Join(env.primary, replicaSeedDoneMarkerPrefix+holdID)
	if _, err := os.Stat(doneMarker); err == nil {
		t.Fatal("primary released before the streaming replica was ready")
	}

	// Every replica on the new release: the primary is released.
	env.setPod(t, rolloutTestReplicaPod(testReplica0, rolloutUpdateRevision, true))
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, replicas), "releasing")
	if _, err := os.Stat(doneMarker); err != nil {
		t.Fatalf("done marker: %v", err)
	}
	if instance.Status.Replication.Rollout.Stage != kubebirdv1.ReplicaRolloutStageReleasing {
		t.Fatalf("stage = %s, want Releasing", instance.Status.Replication.Rollout.Stage)
	}

	// Done once the primary serves.
	env.setPod(t, seedTestPod(seedTestPrimaryPod, seedPodServing, false, holdID))
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, replicas), "primary not ready")
	env.setPod(t, seedTestPod(seedTestPrimaryPod, seedPodServing, true, holdID))
	if err := r.reconcileVersionRollout(ctx, instance, primary, replicas); err != nil {
		t.Fatal(err)
	}
	if instance.Status.Replication.Rollout != nil || instance.Status.Replication.SeedID != holdID {
		t.Fatalf("rollout = %+v, seedID %q; want none, the hold ID kept", instance.Status.Replication.Rollout, instance.Status.Replication.SeedID)
	}
	if got := instance.Status.Replication.Replicas[0].State; got != kubebirdv1.ReplicaStateStreaming {
		t.Errorf("test-1-0 = %s, want still Streaming", got)
	}
	if got := readyPhase(instance); got != phaseReady {
		t.Errorf("phase = %s, want %s", got, phaseReady)
	}

	// Both StatefulSets on spec.version: no new rollout.
	if err := r.reconcileVersionRollout(ctx, instance, rolloutTestStatefulSet(instance, rolloutNew, 1, 1, true), replicas); err != nil ||
		instance.Status.Replication.Rollout != nil {
		t.Fatalf("after the rollout: %v, rollout %+v; want none", err, instance.Status.Replication.Rollout)
	}
}

// TestSyncVersionRolloutStartsOver checks a rollout whose version is no
// longer spec.version starts over under a new hold, and that nothing
// starts without a streaming replica, with async replicas, or during a seed.
func TestSyncVersionRolloutStartsOver(t *testing.T) {
	ctx := context.Background()
	instance := syncRolloutTestInstance(rolloutOther, kubebirdv1.ReplicaStateStreaming, kubebirdv1.ReplicaStateStreaming)
	instance.Status.Replication.SeedID = "hold"
	instance.Status.Replication.Rollout = &kubebirdv1.ReplicaRollout{Version: rolloutNew,
		Stage: kubebirdv1.ReplicaRolloutStageRestarting}
	env := newSeedTestEnv(t, instance, nil)
	primary := rolloutTestStatefulSet(instance, rolloutNew, 1, 0, false)
	replicas := rolloutTestReplicaSets(instance, rolloutNew, 1, false)

	wantWaiting(t, env.r.reconcileVersionRollout(ctx, instance, primary, replicas), "starting over")
	if instance.Status.Replication.Rollout.Version != rolloutOther || instance.Status.Replication.Rollout.Stage != kubebirdv1.ReplicaRolloutStageHolding || instance.Status.Replication.SeedID == "hold" {
		t.Fatalf("rollout = %+v, seedID %q; want Holding on 4.0.4 under a new hold", instance.Status.Replication.Rollout, instance.Status.Replication.SeedID)
	}

	for name, instance := range map[string]*kubebirdv1.Instance{
		"no streaming replica": syncRolloutTestInstance(rolloutNew, kubebirdv1.ReplicaStatePending, kubebirdv1.ReplicaStateFailed),
		"async": func() *kubebirdv1.Instance {
			instance := asyncTestInstance(2)
			instance.Spec.Version = rolloutNew
			return instance
		}(),
		"a seed running": func() *kubebirdv1.Instance {
			instance := syncRolloutTestInstance(rolloutNew, kubebirdv1.ReplicaStateStreaming, kubebirdv1.ReplicaStateSeeding)
			instance.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{}
			return instance
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			env := newSeedTestEnv(t, instance, nil)
			primary := rolloutTestStatefulSet(instance, rolloutOld, 1, 1, true)
			replicas := rolloutTestReplicaSets(instance, rolloutOld, 2, true)
			if err := env.r.reconcileVersionRollout(ctx, instance, primary, replicas); err != nil ||
				instance.Status.Replication.Rollout != nil {
				t.Fatalf("got %v, rollout %+v; want none", err, instance.Status.Replication.Rollout)
			}
		})
	}
}

func TestMajorUpgradeForgetsRollout(t *testing.T) {
	instance := syncRolloutTestInstance(rolloutNew, kubebirdv1.ReplicaStateStreaming, kubebirdv1.ReplicaStateStreaming)
	instance.Status.Replication.Rollout = &kubebirdv1.ReplicaRollout{Version: rolloutNew,
		Stage: kubebirdv1.ReplicaRolloutStageRestarting}
	forgetReplicaSeed(instance)
	if instance.Status.Replication.Rollout != nil {
		t.Fatal("rollout kept on a fresh primary PVC")
	}
}

// TestFenceBeforeMajorChange checks that, in a major upgrade's Restoring
// stage, the Failed replicas are fenced before the replicas' StatefulSet
// takes the new major version, so no pod restarted on it keeps its seeded
// marker; and that nothing is fenced early within a major version.
func TestFenceBeforeMajorChange(t *testing.T) {
	ctx := context.Background()
	instance := replicaTestInstance(2)
	instance.Spec.Version = testFirebird5Version
	instance.Status.Upgrade = &kubebirdv1.UpgradeStatus{FromVersion: rolloutOld, ToVersion: testFirebird5Version,
		Stage: kubebirdv1.UpgradeStageRestoring}
	instance.Status.Replication = &kubebirdv1.ReplicationStatus{Replicas: []kubebirdv1.ReplicaStatus{
		{Name: testReplica0, State: kubebirdv1.ReplicaStateFailed},
		{Name: testReplica1, State: kubebirdv1.ReplicaStateFailed},
	}}
	olds := rolloutTestReplicaSets(instance, rolloutOld, 2, true)

	var r *InstanceReconciler
	var fenced []string
	handler := func(pod string) fakeExecHandler {
		return func(ctx context.Context, query url.Values, _ remotecommand.StreamOptions) error {
			sts := &appsv1.StatefulSet{}
			if err := r.Get(ctx, client.ObjectKey{Name: podMember(instance, pod), Namespace: instance.Namespace}, sts); err != nil {
				return err
			}
			fenced = append(fenced, pod+"@"+statefulSetFirebirdVersion(sts))
			return nil
		}
	}
	r, _ = fakeExecReconciler(t, map[string]fakeExecHandler{
		testReplica0 + "/" + containerName: handler(testReplica0),
		testReplica1 + "/" + containerName: handler(testReplica1),
	})
	pods := make([]client.Object, 0, 5)
	pods = append(pods, instance, olds[0], olds[1])
	for _, name := range []string{testReplica0, testReplica1} {
		pod := seedTestPod(name, seedPodServing, true, "")
		pod.Namespace = instance.Namespace
		pods = append(pods, pod)
	}
	base := replicationTestReconciler(t, instance, pods...)
	r.Client, r.Scheme = base.Client, base.Scheme

	if err := r.reconcileReplicas(ctx, instance, &appsv1.StatefulSet{}); err != nil {
		t.Fatal(err)
	}
	if len(fenced) < 2 || fenced[0] != testReplica0+"@"+rolloutOld || fenced[1] != testReplica1+"@"+rolloutOld {
		t.Fatalf("fenced = %v, want both replicas fenced while their StatefulSet still ran %s", fenced, rolloutOld)
	}
	for _, old := range olds {
		stored := &appsv1.StatefulSet{}
		if err := r.Get(ctx, client.ObjectKeyFromObject(old), stored); err != nil {
			t.Fatal(err)
		}
		if got := statefulSetFirebirdVersion(stored); got != testFirebird5Version {
			t.Errorf("replica StatefulSet %s = %s, want %s after the fence", old.Name, got, testFirebird5Version)
		}
	}

	// Within a major version, nothing is fenced before the StatefulSet.
	fenced = nil
	instance.Spec.Version = "5.0.3"
	if err := r.fenceBeforeMajorChange(ctx, instance); err != nil || len(fenced) != 0 {
		t.Fatalf("fenceBeforeMajorChange within a major = %v, fenced %v; want nothing", err, fenced)
	}
}

// TestFenceBeforeMajorChangeDiscardsUnreadyReplicas checks that, before the
// replicas' StatefulSet moves to another major, a Failed replica whose pod
// isn't ready, or is missing, loses its data PVC and its pod, since it
// can't be fenced, while a ready one is fenced and keeps them.
func TestFenceBeforeMajorChangeDiscardsUnreadyReplicas(t *testing.T) {
	ctx := context.Background()
	const testReplica2 = "test-3-0"
	instance := replicaTestInstance(3)
	instance.Spec.Version = testFirebird5Version
	instance.Status.Replication = &kubebirdv1.ReplicationStatus{Replicas: []kubebirdv1.ReplicaStatus{
		{Name: testReplica0, State: kubebirdv1.ReplicaStateFailed},
		{Name: testReplica1, State: kubebirdv1.ReplicaStateFailed}, // not ready
		{Name: testReplica2, State: kubebirdv1.ReplicaStateFailed}, // no pod
	}}
	olds := rolloutTestReplicaSets(instance, rolloutOld, 3, true)

	var fenced []string
	r, _ := fakeExecReconciler(t, map[string]fakeExecHandler{
		testReplica0 + "/" + containerName: func(context.Context, url.Values, remotecommand.StreamOptions) error {
			fenced = append(fenced, testReplica0)
			return nil
		},
	})
	objs := make([]client.Object, 0, 9)
	objs = append(objs, instance)
	for _, old := range olds {
		objs = append(objs, old)
	}
	for _, name := range []string{testReplica0, testReplica1, testReplica2} {
		objs = append(objs, &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
			Name: podMember(instance, name) + "-data", Namespace: instance.Namespace}})
	}
	for name, ready := range map[string]bool{testReplica0: true, testReplica1: false} {
		pod := seedTestPod(name, seedPodServing, ready, "")
		pod.Namespace = instance.Namespace
		objs = append(objs, pod)
	}
	base := replicationTestReconciler(t, instance, objs...)
	r.Client, r.Scheme = base.Client, base.Scheme

	if err := r.fenceBeforeMajorChange(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(fenced, []string{testReplica0}) {
		t.Errorf("fenced = %v, want only the ready %s", fenced, testReplica0)
	}
	exists := func(obj client.Object) bool {
		err := r.Get(ctx, client.ObjectKeyFromObject(obj), obj)
		if err != nil && !apierrors.IsNotFound(err) {
			t.Fatal(err)
		}
		return err == nil
	}
	pvc := func(name string) client.Object {
		return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: podMember(instance, name) + "-data",
			Namespace: instance.Namespace}}
	}
	pod := func(name string) client.Object {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: instance.Namespace}}
	}
	if !exists(pvc(testReplica0)) || !exists(pod(testReplica0)) {
		t.Errorf("the ready, fenced %s lost its pod or PVC", testReplica0)
	}
	if exists(pvc(testReplica1)) || exists(pod(testReplica1)) {
		t.Errorf("the unready %s kept its pod or its PVC", testReplica1)
	}
	if exists(pvc(testReplica2)) {
		t.Errorf("%s, with no pod, kept its PVC", testReplica2)
	}

	// Within a major version, no data is discarded.
	instance.Spec.Version = "4.0.5"
	objs = []client.Object{instance, olds[1], pvc(testReplica1)}
	base = replicationTestReconciler(t, instance, objs...)
	r.Client = base.Client
	if err := r.fenceBeforeMajorChange(ctx, instance); err != nil || !exists(pvc(testReplica1)) {
		t.Errorf("within a major: fenceBeforeMajorChange() = %v, PVC kept %v; want it kept", err, exists(pvc(testReplica1)))
	}
}

// TestLabelReplicaVersions checks that every ready replica pod not labelled
// yet is labelled with the version its server reports, and that a labelled,
// not ready or failing one holds nothing up.
func TestLabelReplicaVersions(t *testing.T) {
	ctx := context.Background()
	const replica2 = "test-3-0"
	instance := replicaTestInstance(3)
	instance.Status.Replication = &kubebirdv1.ReplicationStatus{Replicas: []kubebirdv1.ReplicaStatus{
		{Name: testReplica0, State: kubebirdv1.ReplicaStateStreaming},
		{Name: testReplica1, State: kubebirdv1.ReplicaStateStreaming},
		{Name: replica2, State: kubebirdv1.ReplicaStateSeeding},
	}}
	asked := map[string]int{}
	reply := func(pod, output string) fakeExecHandler {
		return func(_ context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
			asked[pod]++
			_, err := opts.Stdout.Write([]byte(output))
			return err
		}
	}
	r, _ := fakeExecReconciler(t, map[string]fakeExecHandler{
		testReplica0 + "/" + containerName: reply(testReplica0, "Server version: LI-V5.0.4.1693 Firebird 5.0\n"),
		testReplica1 + "/" + containerName: reply(testReplica1, "garbage"),
		replica2 + "/" + containerName:     reply(replica2, "Server version: LI-V5.0.4.1693 Firebird 5.0\n"),
	})
	objs := make([]client.Object, 0, 4)
	objs = append(objs, instance)
	for name, ready := range map[string]bool{testReplica0: true, testReplica1: true, replica2: false} {
		pod := seedTestPod(name, seedPodServing, ready, "")
		pod.Namespace = instance.Namespace
		objs = append(objs, pod)
	}
	base := replicationTestReconciler(t, instance, objs...)
	r.Client, r.Scheme = base.Client, base.Scheme

	r.labelReplicaVersions(ctx, instance)
	label := func(name string) string {
		pod := &corev1.Pod{}
		if err := r.Get(ctx, client.ObjectKey{Name: name, Namespace: instance.Namespace}, pod); err != nil {
			t.Fatal(err)
		}
		return pod.Labels[firebirdVersionLabelKey]
	}
	if got := label(testReplica0); got != testFirebird5Version {
		t.Errorf("%s label = %q, want %s", testReplica0, got, testFirebird5Version)
	}
	if got := label(testReplica1); got != "" {
		t.Errorf("%s label = %q with an unparseable version, want none", testReplica1, got)
	}
	if asked[replica2] != 0 {
		t.Errorf("asked %s, not ready, for its version", replica2)
	}

	// Labelled: never asked again; the failing one is asked again.
	r.labelReplicaVersions(ctx, instance)
	if asked[testReplica0] != 1 || asked[testReplica1] != 2 {
		t.Errorf("asked = %v, want %s once and %s twice", asked, testReplica0, testReplica1)
	}
}
