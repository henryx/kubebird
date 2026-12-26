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
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// TestPrimaryProbes checks the primary's probes, on a member's and on a
// legacy StatefulSet, and that the liveness window outlasts the readiness
// one, as fencing needs.
func TestPrimaryProbes(t *testing.T) {
	for _, names := range []kubebirdv1.InstanceNames{kubebirdv1.InstanceNamesMembers, kubebirdv1.InstanceNamesLegacy} {
		instance := replicationTestInstance(0)
		instance.Status.Names = names
		sts := replicationTestStatefulSet(t, replicationTestReconciler(t, instance), instance)
		firebird := sts.Spec.Template.Spec.Containers[0]
		window := map[string]int32{}
		for name, probe := range map[string]*corev1.Probe{"liveness": firebird.LivenessProbe, "readiness": firebird.ReadinessProbe} {
			if probe == nil || probe.TCPSocket == nil || probe.TCPSocket.Port.IntValue() != firebirdPort {
				t.Fatalf("%s: %s probe = %+v, want TCP %d", names, name, probe, firebirdPort)
			}
			window[name] = probe.PeriodSeconds * probe.FailureThreshold
		}
		if window["readiness"] != 30 || window["liveness"] != 60 {
			t.Errorf("%s: probe windows = %v, want readiness 30s and liveness 60s", names, window)
		}
	}
}

// failoverTestInstance returns an Instance with one streaming replica.
func failoverTestInstance() *kubebirdv1.Instance {
	return withReplicaStates(replicationTestInstance(1, streamingTestDatabaseA),
		map[string]kubebirdv1.ReplicaState{testReplica0: kubebirdv1.ReplicaStateStreaming})
}

// TestTrackPrimaryReadiness checks when the primary counts as not ready,
// and that a count in progress is cleared whenever it doesn't.
func TestTrackPrimaryReadiness(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	earlier := now.Add(-time.Hour)
	for _, c := range []struct {
		name    string
		pod     bool
		ready   bool
		mutate  func(*kubebirdv1.Instance)
		tracked bool
	}{
		{name: "ready", pod: true, ready: true},
		{name: "not ready", pod: true, tracked: true},
		{name: "pod missing", tracked: true},
		{name: "failover disabled", mutate: func(i *kubebirdv1.Instance) {
			i.Spec.Replication.Failover.Enabled = ptr.To(false)
		}},
		{name: "scaled to 0", mutate: func(i *kubebirdv1.Instance) { i.Spec.Replicas = 0 }},
		{name: "no streaming replica", mutate: func(i *kubebirdv1.Instance) {
			i.Status.Replication.Replicas[0].State = kubebirdv1.ReplicaStateFailed
		}},
		{name: "seeding", mutate: func(i *kubebirdv1.Instance) {
			i.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{Replicas: []kubebirdv1.ReplicaSeedTarget{}}
		}},
		{name: "rollout", mutate: func(i *kubebirdv1.Instance) {
			i.Status.Replication.Rollout = &kubebirdv1.ReplicaRollout{Version: rolloutNew, Stage: kubebirdv1.ReplicaRolloutStageHolding}
		}},
		{name: "promotion", mutate: func(i *kubebirdv1.Instance) {
			i.Status.Replication.Promotion = &kubebirdv1.Promotion{Stage: kubebirdv1.PromotionStageFencing}
		}},
		{name: "major upgrade", mutate: func(i *kubebirdv1.Instance) {
			i.Status.Upgrade = &kubebirdv1.UpgradeStatus{Stage: kubebirdv1.UpgradeStageBackingUp}
		}},
	} {
		for _, counting := range []bool{false, true} {
			instance := failoverTestInstance()
			if c.mutate != nil {
				c.mutate(instance)
			}
			want := now
			if counting {
				instance.Status.Replication.PrimaryNotReadySince = &metav1.Time{Time: earlier}
				want = earlier // The first sighting is kept.
			}
			objs := []client.Object{instance}
			if c.pod {
				objs = append(objs, seedTestPod(firebirdPodName(instance), seedPodServing, c.ready, ""))
			}
			r := replicationTestReconciler(t, instance, objs...)
			if err := r.trackPrimaryReadiness(context.Background(), instance, now); err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			stored := &kubebirdv1.Instance{}
			if err := r.Get(context.Background(), client.ObjectKeyFromObject(instance), stored); err != nil {
				t.Fatal(err)
			}
			got := stored.Status.Replication.PrimaryNotReadySince
			if c.tracked != (got != nil) || got != nil && !got.Time.Equal(want) {
				t.Errorf("%s (already counting %v): primaryNotReadySince = %v, want recorded %v (at %v)",
					c.name, counting, got, c.tracked, want)
			}
		}
	}

	// Without a replication status there's nothing to track.
	instance := replicationTestInstance(1)
	if err := replicationTestReconciler(t, instance).trackPrimaryReadiness(context.Background(), instance, now); err != nil {
		t.Error(err)
	}
}

// TestPrimaryFailed checks the primary only counts as failed once
// spec.replication.failover.after has gone by.
func TestPrimaryFailed(t *testing.T) {
	now := time.Now()
	for _, c := range []struct {
		name  string
		after *metav1.Duration
		down  time.Duration
		want  bool
	}{
		{"never down", nil, 0, false},
		{"default, under 5m", nil, 5*time.Minute - time.Second, false},
		{"default, 5m", nil, 5 * time.Minute, true},
		{"90s, under", &metav1.Duration{Duration: 90 * time.Second}, 89 * time.Second, false},
		{"90s, over", &metav1.Duration{Duration: 90 * time.Second}, 91 * time.Second, true},
	} {
		instance := failoverTestInstance()
		instance.Spec.Replication.Failover.After = c.after
		if c.down > 0 {
			instance.Status.Replication.PrimaryNotReadySince = &metav1.Time{Time: now.Add(-c.down)}
		}
		if got := primaryFailed(instance, now); got != c.want {
			t.Errorf("%s: primaryFailed = %v, want %v", c.name, got, c.want)
		}
		instance.Spec.Replication.Failover.Enabled = ptr.To(false)
		if primaryFailed(instance, now) {
			t.Errorf("%s: failed with failover disabled", c.name)
		}
	}
}

// TestReconcileReportsFailedPrimary checks a whole reconcile with the
// primary's pod gone: the first records when, and the Available condition
// says the primary has failed once failover.after has gone by.
func TestReconcileReportsFailedPrimary(t *testing.T) {
	ctx := context.Background()
	instance := replicaTestInstance(1)
	withReplicaStates(instance, map[string]kubebirdv1.ReplicaState{testReplica0: kubebirdv1.ReplicaStateStreaming})
	controllerutil.AddFinalizer(instance, finalizerName)
	r := replicationTestReconciler(t, instance, instance)
	reconcile := func() *kubebirdv1.Instance {
		t.Helper()
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(instance)}); err != nil {
			t.Fatal(err)
		}
		stored := &kubebirdv1.Instance{}
		if err := r.Get(ctx, client.ObjectKeyFromObject(instance), stored); err != nil {
			t.Fatal(err)
		}
		return stored
	}
	reason := func(instance *kubebirdv1.Instance) string {
		if cond := apimeta.FindStatusCondition(instance.Status.Conditions, conditionTypeAvailable); cond != nil {
			return cond.Reason
		}
		return ""
	}

	stored := reconcile()
	if stored.Status.Replication.PrimaryNotReadySince == nil || reason(stored) != "StatefulSetNotReady" {
		t.Fatalf("just gone: primaryNotReadySince %v, reason %q (message %q); want it recorded, StatefulSetNotReady",
			stored.Status.Replication.PrimaryNotReadySince, reason(stored), stored.Status.Message)
	}
	stored.Status.Replication.PrimaryNotReadySince = &metav1.Time{Time: time.Now().Add(-6 * time.Minute)}
	if err := r.Status().Update(ctx, stored); err != nil {
		t.Fatal(err)
	}
	if stored = reconcile(); reason(stored) != "PrimaryFailed" {
		t.Errorf("after 6 minutes: reason %q (message %q), want PrimaryFailed", reason(stored), stored.Status.Message)
	}
}
