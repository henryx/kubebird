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
	"os"
	"path/filepath"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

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
			replica := rolloutTestStatefulSet(tc.instance, rolloutOld, 2, 2, true)
			if got := primaryFirebirdVersion(tc.instance, primary, nil); got != tc.wantPrimary {
				t.Errorf("primary version = %s, want %s", got, tc.wantPrimary)
			}
			if got := replicaFirebirdVersion(tc.instance, primary, replica); got != tc.wantR {
				t.Errorf("replica version = %s, want %s", got, tc.wantR)
			}
		})
	}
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
	oldReplicas := rolloutTestStatefulSet(instance, rolloutOld, 2, 2, true)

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
	replicas := rolloutTestStatefulSet(instance, rolloutNew, 2, 0, false)

	// The highest ordinal first.
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, replicas), "restarting replica 1")
	if env.podExists(t, testReplica1) || !env.podExists(t, testReplica0) {
		t.Fatal("want test-replica-1 restarted first, alone")
	}
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, replicas), "replica 1 missing")
	if !env.podExists(t, testReplica0) {
		t.Fatal("test-replica-0 restarted while test-replica-1 was missing")
	}
	// Back on the update revision but never ready (Failed, fenced): not
	// waited for.
	env.setPod(t, rolloutTestReplicaPod(testReplica1, rolloutUpdateRevision, false))
	wantWaiting(t, r.reconcileVersionRollout(ctx, instance, primary, replicas), "restarting replica 0")
	if env.podExists(t, testReplica0) {
		t.Fatal("test-replica-0 not restarted once test-replica-1 ran the update revision")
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
		t.Errorf("test-replica-0 = %s, want still Streaming", got)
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
	replicas := rolloutTestStatefulSet(instance, rolloutNew, 2, 1, false)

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
			replicas := rolloutTestStatefulSet(instance, rolloutOld, 2, 2, true)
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
